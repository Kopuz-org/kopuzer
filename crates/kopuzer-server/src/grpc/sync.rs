use std::collections::HashSet;
use std::pin::Pin;

use futures_util::StreamExt;
use kopuzer_proto::v1::sync_service_server::SyncService;
use kopuzer_proto::v1::{
    EncryptedOp, GetSnapshotRequest, GetSyncStatsRequest, GetSyncStatsResponse, IncomingOp,
    NamespaceStats, PruneOpsRequest, PruneOpsResponse, PullOpsRequest, PullOpsResponse,
    PushOpsRequest, PushOpsResponse, PutSnapshotRequest, SnapshotMeta, SnapshotResponse,
    WatchOpsRequest,
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio_stream::Stream;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};
use uuid::Uuid;

use crate::db::{Database, DbError, NewSyncOp, NewSyncSnapshot, SyncOpRow, SyncSnapshotRow};
use crate::grpc::AppState;
use crate::redis_store::sync_channel;

const WATCH_PAGE: i64 = 500;
const MAX_PUSH_OPS: usize = 500;
const MAX_OP_CIPHERTEXT: usize = 64 * 1024;
const MAX_SNAPSHOT_CIPHERTEXT: usize = 2 * 1024 * 1024;
const MAX_NONCE: usize = 64;
const MAX_TAG: usize = 64;
const MAX_SNAPSHOT_NAMESPACES: usize = 32;

/// The device a write is recorded under. It must be the one the access token
/// was issued to: otherwise a session could push ops as another device, and
/// that device would skip them as its own echoes.
pub(crate) fn writing_device(auth_device: String, claimed: &str) -> Result<String, Status> {
    let claimed = claimed.trim();
    if claimed.is_empty() || claimed == auth_device {
        return Ok(auth_device);
    }
    if auth_device.is_empty() {
        return Ok(claimed.to_string());
    }
    Err(Status::permission_denied(
        "device_id does not match the authenticated device",
    ))
}

fn check_tag(what: &str, tag: &str) -> Result<(), Status> {
    if tag.trim().is_empty() || tag.len() > MAX_TAG {
        return Err(Status::invalid_argument(format!(
            "{what} must be 1 to {MAX_TAG} bytes"
        )));
    }
    Ok(())
}

fn check_sealed(what: &str, ciphertext: &[u8], nonce: &[u8], max: usize) -> Result<(), Status> {
    if ciphertext.len() > max {
        return Err(Status::invalid_argument(format!(
            "{what} ciphertext exceeds {max} bytes"
        )));
    }
    if nonce.len() > MAX_NONCE {
        return Err(Status::invalid_argument(format!(
            "{what} nonce exceeds {MAX_NONCE} bytes"
        )));
    }
    Ok(())
}

fn check_ops(ops: &[IncomingOp]) -> Result<(), Status> {
    if ops.len() > MAX_PUSH_OPS {
        return Err(Status::invalid_argument(format!(
            "at most {MAX_PUSH_OPS} ops can be pushed per request"
        )));
    }
    for (index, op) in ops.iter().enumerate() {
        let what = format!("op {index}");
        check_tag(&format!("{what} namespace"), &op.namespace)?;
        check_sealed(&what, &op.ciphertext, &op.nonce, MAX_OP_CIPHERTEXT)?;
    }
    Ok(())
}

fn check_namespaces(namespaces: &[String]) -> Result<(), Status> {
    if namespaces.len() > MAX_SNAPSHOT_NAMESPACES {
        return Err(Status::invalid_argument(format!(
            "at most {MAX_SNAPSHOT_NAMESPACES} namespaces can be declared per request"
        )));
    }
    let mut seen = HashSet::with_capacity(namespaces.len());
    for (index, namespace) in namespaces.iter().enumerate() {
        check_tag(&format!("namespace {index}"), namespace)?;
        if !seen.insert(namespace.as_str()) {
            return Err(Status::invalid_argument(format!(
                "duplicate namespace: {namespace}"
            )));
        }
    }
    Ok(())
}

#[derive(Serialize, Deserialize)]
struct PublishedOp {
    server_seq: u64,
    device_id: String,
    client_seq: u64,
    hlc_ms: i64,
    namespace: String,
    ciphertext: Vec<u8>,
    nonce: Vec<u8>,
    key_version: u32,
    received_at_unix_ms: i64,
}

#[derive(Clone)]
pub struct SyncGrpc {
    state: AppState,
}

impl SyncGrpc {
    pub fn new(state: AppState) -> Self {
        Self { state }
    }
}

#[tonic::async_trait]
impl SyncService for SyncGrpc {
    type WatchOpsStream = Pin<Box<dyn Stream<Item = Result<EncryptedOp, Status>> + Send>>;

    #[tracing::instrument(skip(self, request))]
    async fn push_ops(
        &self,
        request: Request<PushOpsRequest>,
    ) -> Result<Response<PushOpsResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let device_id = writing_device(auth.device_id, &req.device_id)?;
        check_ops(&req.ops)?;

        let new_ops: Vec<NewSyncOp> = req
            .ops
            .into_iter()
            .map(|op| NewSyncOp {
                client_seq: op.client_seq as i64,
                hlc_ms: op.hlc_ms,
                namespace: op.namespace,
                ciphertext: op.ciphertext,
                nonce: op.nonce,
                key_version: op.key_version as i32,
            })
            .collect();

        let (inserted, deduplicated, highest) = self
            .state
            .db
            .push_sync_ops(auth.user_id, &device_id, &new_ops)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;

        let channel = sync_channel(&auth.user_id.to_string());
        for row in &inserted {
            let published = PublishedOp {
                server_seq: row.server_seq as u64,
                device_id: row.device_id.clone(),
                client_seq: row.client_seq as u64,
                hlc_ms: row.hlc_ms,
                namespace: row.namespace.clone(),
                ciphertext: row.ciphertext.clone(),
                nonce: row.nonce.clone(),
                key_version: row.key_version as u32,
                received_at_unix_ms: row.received_at.timestamp_millis(),
            };
            if let Ok(json) = serde_json::to_string(&published) {
                let _ = self.state.redis.publish(&channel, &json).await;
            }
        }
        self.state
            .metrics
            .sync_ops_pushed_total
            .inc_by(inserted.len() as u64);

        Ok(Response::new(PushOpsResponse {
            highest_server_seq: highest as u64,
            accepted_count: inserted.len() as u32,
            deduplicated_count: deduplicated,
        }))
    }

    #[tracing::instrument(skip(self, request))]
    async fn pull_ops(
        &self,
        request: Request<PullOpsRequest>,
    ) -> Result<Response<PullOpsResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let limit = if req.limit == 0 {
            250
        } else {
            i64::from(req.limit.min(1000))
        };
        let ns = (!req.namespace.trim().is_empty()).then_some(req.namespace.trim());

        let (rows, latest, has_more) = self
            .state
            .db
            .pull_sync_ops(auth.user_id, req.since_server_seq as i64, ns, limit)
            .await
            .map_err(pull_ops_error)?;

        Ok(Response::new(PullOpsResponse {
            ops: rows.into_iter().map(op_to_proto).collect(),
            latest_server_seq: latest as u64,
            has_more,
        }))
    }

    #[tracing::instrument(skip(self, request))]
    async fn watch_ops(
        &self,
        request: Request<WatchOpsRequest>,
    ) -> Result<Response<Self::WatchOpsStream>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let own_device = if req.device_id.trim().is_empty() {
            auth.device_id
        } else {
            req.device_id.trim().to_string()
        };

        let mut pubsub = self
            .state
            .redis
            .open_pubsub()
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        let channel = sync_channel(&auth.user_id.to_string());
        pubsub
            .subscribe(&channel)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;

        let (tx, rx) = mpsc::channel::<Result<EncryptedOp, Status>>(128);
        let notifications = pubsub.into_on_message().map(|msg| {
            msg.get_payload::<String>()
                .ok()
                .and_then(|payload| serde_json::from_str::<PublishedOp>(&payload).ok())
                .map(|op| op.server_seq)
        });
        tokio::spawn(follow_log(
            self.state.db.clone(),
            auth.user_id,
            req.since_server_seq as i64,
            own_device,
            notifications,
            tx,
        ));

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    async fn put_snapshot(
        &self,
        request: Request<PutSnapshotRequest>,
    ) -> Result<Response<SnapshotMeta>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        check_tag("snapshot kind", &req.kind)?;
        check_namespaces(&req.namespaces)?;
        check_sealed(
            "snapshot",
            &req.ciphertext,
            &req.nonce,
            MAX_SNAPSHOT_CIPHERTEXT,
        )?;
        let device_id = writing_device(auth.device_id, &req.device_id)?;
        let row = self
            .state
            .db
            .put_snapshot_conditional(
                &NewSyncSnapshot {
                    user_id: auth.user_id,
                    device_id: &device_id,
                    kind: req.kind.trim(),
                    through_server_seq: req.through_server_seq as i64,
                    ciphertext: &req.ciphertext,
                    nonce: &req.nonce,
                    key_version: req.key_version as i32,
                    namespaces: req.namespaces,
                },
                req.expected_updated_at_unix_ms,
            )
            .await
            .map_err(put_snapshot_error)?;
        Ok(Response::new(snapshot_meta(&row)))
    }

    async fn get_snapshot(
        &self,
        request: Request<GetSnapshotRequest>,
    ) -> Result<Response<SnapshotResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let maybe = self
            .state
            .db
            .get_snapshot(auth.user_id, req.kind.trim())
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        Ok(Response::new(match maybe {
            Some(row) => SnapshotResponse {
                found: true,
                meta: Some(snapshot_meta(&row)),
                ciphertext: row.ciphertext,
                nonce: row.nonce,
            },
            None => SnapshotResponse {
                found: false,
                meta: None,
                ciphertext: Vec::new(),
                nonce: Vec::new(),
            },
        }))
    }

    #[tracing::instrument(skip(self, request))]
    async fn prune_ops(
        &self,
        request: Request<PruneOpsRequest>,
    ) -> Result<Response<PruneOpsResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        check_tag("snapshot kind", &req.snapshot_kind)?;
        check_namespaces(&req.namespaces)?;
        let through = i64::try_from(req.through_server_seq)
            .map_err(|_| Status::invalid_argument("through_server_seq is too large"))?;
        let result = self
            .state
            .db
            .prune_sync_ops(
                auth.user_id,
                req.snapshot_kind.trim(),
                &req.namespaces,
                through,
            )
            .await
            .map_err(prune_ops_error)?;
        self.state
            .metrics
            .sync_ops_pruned_total
            .inc_by(result.deleted_count);
        self.state
            .metrics
            .sync_ops_pruned_bytes_total
            .inc_by(result.deleted_bytes);
        Ok(Response::new(PruneOpsResponse {
            deleted_count: result.deleted_count,
            deleted_bytes: result.deleted_bytes,
            remaining_count: result.remaining_count,
            highest_server_seq: result.highest_server_seq,
        }))
    }

    #[tracing::instrument(skip(self, request))]
    async fn get_sync_stats(
        &self,
        request: Request<GetSyncStatsRequest>,
    ) -> Result<Response<GetSyncStatsResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        let stats = self
            .state
            .db
            .sync_stats(auth.user_id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        Ok(Response::new(GetSyncStatsResponse {
            op_count: stats.op_count,
            total_ciphertext_bytes: stats.total_ciphertext_bytes,
            oldest_server_seq: stats.oldest_server_seq,
            newest_server_seq: stats.newest_server_seq,
            snapshot_count: stats.snapshot_count,
            namespaces: stats
                .namespaces
                .into_iter()
                .map(|namespace| NamespaceStats {
                    namespace: namespace.namespace,
                    op_count: namespace.op_count,
                    ciphertext_bytes: namespace.ciphertext_bytes,
                })
                .collect(),
        }))
    }
}

fn op_to_proto(row: SyncOpRow) -> EncryptedOp {
    EncryptedOp {
        server_seq: row.server_seq as u64,
        device_id: row.device_id,
        client_seq: row.client_seq as u64,
        hlc_ms: row.hlc_ms,
        namespace: row.namespace,
        ciphertext: row.ciphertext,
        nonce: row.nonce,
        key_version: row.key_version as u32,
        received_at_unix_ms: row.received_at.timestamp_millis(),
    }
}

fn snapshot_meta(row: &SyncSnapshotRow) -> SnapshotMeta {
    SnapshotMeta {
        kind: row.kind.clone(),
        device_id: row.device_id.clone(),
        through_server_seq: row.through_server_seq as u64,
        key_version: row.key_version as u32,
        updated_at_unix_ms: row.updated_at.timestamp_millis(),
        namespaces: row.namespaces.clone(),
    }
}

fn put_snapshot_error(error: DbError) -> Status {
    match error {
        DbError::SnapshotConflict => Status::aborted(
            "snapshot does not match expected_updated_at_unix_ms; pull, merge and retry",
        ),
        other => Status::internal(other.to_string()),
    }
}

/// A cursor behind pruned ops maps to OUT_OF_RANGE so a client can tell it
/// apart from a transient failure: it must reload the snapshots and resume
/// from their `through_server_seq` instead of retrying the same cursor.
fn pull_ops_error(error: DbError) -> Status {
    match error {
        DbError::CursorPruned {
            since,
            pruned_through,
        } => {
            let mut status = Status::out_of_range(format!(
                "since_server_seq {since} is behind ops pruned through {pruned_through}; \
                 load the snapshots and pull from their through_server_seq"
            ));
            if let Ok(value) = pruned_through.to_string().parse() {
                status
                    .metadata_mut()
                    .insert("kopuzer-pruned-through", value);
            }
            status
        }
        other => Status::internal(other.to_string()),
    }
}

fn prune_ops_error(error: DbError) -> Status {
    match error {
        DbError::SnapshotNotFound => Status::failed_precondition("snapshot not found"),
        DbError::SnapshotInvalidThrough => {
            Status::failed_precondition("snapshot through_server_seq must be greater than zero")
        }
        DbError::SnapshotNoNamespaces => {
            Status::failed_precondition("snapshot does not declare any namespaces")
        }
        DbError::SnapshotThroughExceeded => Status::failed_precondition(
            "requested through_server_seq exceeds the snapshot's through_server_seq",
        ),
        DbError::SnapshotNamespaceNotCovered(namespace) => {
            Status::failed_precondition(format!("snapshot does not cover namespace {namespace}"))
        }
        other => Status::internal(other.to_string()),
    }
}

/// Streams the user's ops after `cursor` to `tx`, excluding `own_device`'s,
/// and reads the log again after each notification. The log is the source of
/// truth: notifications only say "look again", so a burst larger than one
/// page or two pushes published out of order cannot make a watcher skip ops.
/// A notification carries the published op's `server_seq` when it parsed, so
/// one already delivered costs no query.
async fn follow_log(
    db: Database,
    user_id: Uuid,
    mut cursor: i64,
    own_device: String,
    notifications: impl Stream<Item = Option<u64>>,
    tx: mpsc::Sender<Result<EncryptedOp, Status>>,
) {
    tokio::pin!(notifications);
    loop {
        loop {
            let (rows, _, has_more) =
                match db.pull_sync_ops(user_id, cursor, None, WATCH_PAGE).await {
                    Ok(page) => page,
                    Err(error) => {
                        let _ = tx.send(Err(pull_ops_error(error))).await;
                        return;
                    }
                };
            for row in rows {
                cursor = cursor.max(row.server_seq);
                if row.device_id == own_device {
                    continue;
                }
                if tx.send(Ok(op_to_proto(row))).await.is_err() {
                    return;
                }
            }
            if !has_more {
                break;
            }
        }
        loop {
            tokio::select! {
                _ = tx.closed() => return,
                note = notifications.next() => match note {
                    None => return,
                    Some(Some(seq)) if seq as i64 <= cursor => continue,
                    Some(_) => break,
                },
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::tests::{test_db, test_user};

    fn ops(range: std::ops::Range<i64>) -> Vec<NewSyncOp> {
        range
            .map(|client_seq| NewSyncOp {
                client_seq,
                hlc_ms: client_seq,
                namespace: "favorites".into(),
                ciphertext: vec![1],
                nonce: vec![2],
                key_version: 1,
            })
            .collect()
    }

    async fn take(rx: &mut mpsc::Receiver<Result<EncryptedOp, Status>>, n: usize) -> Vec<u64> {
        let mut client_seqs = Vec::new();
        while client_seqs.len() < n {
            let op = tokio::time::timeout(std::time::Duration::from_secs(5), rx.recv())
                .await
                .expect("watch stream stalled")
                .expect("watch stream closed")
                .expect("watch stream error");
            client_seqs.push(op.client_seq);
        }
        client_seqs
    }

    #[tokio::test]
    async fn a_watcher_gets_a_backlog_past_one_page_and_every_later_push() {
        let Some(db) = test_db().await else { return };
        let user = test_user(&db).await;
        db.push_sync_ops(user, "phone", &ops(0..500)).await.unwrap();
        db.push_sync_ops(user, "phone", &ops(500..700))
            .await
            .unwrap();
        db.push_sync_ops(user, "desktop", &ops(0..5)).await.unwrap();

        let (notify, notes) = mpsc::channel(8);
        let (tx, mut rx) = mpsc::channel(1024);
        tokio::spawn(follow_log(
            db.clone(),
            user,
            0,
            "desktop".into(),
            ReceiverStream::new(notes),
            tx,
        ));
        assert_eq!(take(&mut rx, 700).await, (0..700).collect::<Vec<_>>());

        // Only the later op's notification arrives, as when two pushes
        // publish out of order: the earlier op must still be delivered.
        let (first, _, _) = db
            .push_sync_ops(user, "phone", &ops(700..701))
            .await
            .unwrap();
        let (second, _, _) = db
            .push_sync_ops(user, "phone", &ops(701..702))
            .await
            .unwrap();
        assert!(first[0].server_seq < second[0].server_seq);
        notify
            .send(Some(second[0].server_seq as u64))
            .await
            .unwrap();
        assert_eq!(take(&mut rx, 2).await, vec![700, 701]);
    }
}

#[cfg(test)]
mod validation_tests {
    use super::*;

    #[test]
    fn writes_belong_to_the_token_device() {
        assert_eq!(writing_device("phone".into(), "").unwrap(), "phone");
        assert_eq!(writing_device("phone".into(), " phone ").unwrap(), "phone");
        assert_eq!(writing_device(String::new(), "phone").unwrap(), "phone");
        assert_eq!(
            writing_device("phone".into(), "desktop")
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );
    }

    #[test]
    fn oversized_or_untagged_ops_are_refused() {
        let op = |namespace: &str, size: usize| IncomingOp {
            namespace: namespace.into(),
            ciphertext: vec![0; size],
            nonce: vec![0; 12],
            ..Default::default()
        };
        assert!(check_ops(&[op("listens", MAX_OP_CIPHERTEXT)]).is_ok());
        assert!(check_ops(&[op("listens", MAX_OP_CIPHERTEXT + 1)]).is_err());
        assert!(check_ops(&[op(" ", 1)]).is_err());
        assert!(check_ops(&vec![op("favorites", 1); MAX_PUSH_OPS + 1]).is_err());
    }

    #[test]
    fn snapshot_conflicts_map_to_aborted() {
        assert_eq!(
            put_snapshot_error(DbError::SnapshotConflict).code(),
            tonic::Code::Aborted
        );
        assert_eq!(
            put_snapshot_error(DbError::NotFound).code(),
            tonic::Code::Internal
        );
    }

    #[test]
    fn snapshot_namespaces_are_bounded_and_unique() {
        assert!(check_namespaces(&[]).is_ok());
        assert!(check_namespaces(&["favorites".to_string()]).is_ok());
        assert!(check_namespaces(&["".to_string()]).is_err());
        assert!(check_namespaces(&["  ".to_string()]).is_err());
        assert!(check_namespaces(&["a".repeat(MAX_TAG)]).is_ok());
        assert!(check_namespaces(&["a".repeat(MAX_TAG + 1)]).is_err());
        assert!(check_namespaces(&["favorites".to_string(), "favorites".to_string()]).is_err());
        let at_limit: Vec<String> = (0..MAX_SNAPSHOT_NAMESPACES)
            .map(|i| format!("ns-{i}"))
            .collect();
        assert!(check_namespaces(&at_limit).is_ok());
        let over_limit: Vec<String> = (0..=MAX_SNAPSHOT_NAMESPACES)
            .map(|i| format!("ns-{i}"))
            .collect();
        assert!(check_namespaces(&over_limit).is_err());
    }

    #[test]
    fn pruned_cursors_map_to_out_of_range() {
        let status = pull_ops_error(DbError::CursorPruned {
            since: 3,
            pruned_through: 9,
        });
        assert_eq!(status.code(), tonic::Code::OutOfRange);
        assert_eq!(
            status.metadata().get("kopuzer-pruned-through").unwrap(),
            "9"
        );
        assert_eq!(
            pull_ops_error(DbError::NotFound).code(),
            tonic::Code::Internal
        );
    }

    #[test]
    fn prune_rejections_map_to_failed_precondition() {
        assert_eq!(
            prune_ops_error(DbError::SnapshotNotFound).code(),
            tonic::Code::FailedPrecondition
        );
        assert_eq!(
            prune_ops_error(DbError::SnapshotInvalidThrough).code(),
            tonic::Code::FailedPrecondition
        );
        assert_eq!(
            prune_ops_error(DbError::SnapshotNoNamespaces).code(),
            tonic::Code::FailedPrecondition
        );
        assert_eq!(
            prune_ops_error(DbError::SnapshotThroughExceeded).code(),
            tonic::Code::FailedPrecondition
        );
        assert_eq!(
            prune_ops_error(DbError::SnapshotNamespaceNotCovered("listens".into())).code(),
            tonic::Code::FailedPrecondition
        );
    }
}
