use std::pin::Pin;

use futures_util::StreamExt;
use kopuzer_proto::v1::sync_service_server::SyncService;
use kopuzer_proto::v1::{
    EncryptedOp, GetSnapshotRequest, PullOpsRequest, PullOpsResponse, PushOpsRequest,
    PushOpsResponse, PutSnapshotRequest, SnapshotMeta, SnapshotResponse, WatchOpsRequest,
};
use serde::{Deserialize, Serialize};
use tokio::sync::mpsc;
use tokio_stream::Stream;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};
use uuid::Uuid;

use crate::db::{Database, NewSyncOp, NewSyncSnapshot, SyncOpRow, SyncSnapshotRow};
use crate::grpc::AppState;
use crate::redis_store::sync_channel;

const WATCH_PAGE: i64 = 500;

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
        let device_id = if req.device_id.trim().is_empty() {
            auth.device_id
        } else {
            req.device_id.trim().to_string()
        };
        if req.ops.len() > 500 {
            return Err(Status::invalid_argument(
                "at most 500 ops can be pushed per request",
            ));
        }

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
            .map_err(|e| Status::internal(e.to_string()))?;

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
        if req.kind.trim().is_empty() {
            return Err(Status::invalid_argument("snapshot kind is required"));
        }
        let device_id = if req.device_id.trim().is_empty() {
            auth.device_id
        } else {
            req.device_id.trim().to_string()
        };
        let row = self
            .state
            .db
            .put_snapshot(&NewSyncSnapshot {
                user_id: auth.user_id,
                device_id: &device_id,
                kind: req.kind.trim(),
                through_server_seq: req.through_server_seq as i64,
                ciphertext: &req.ciphertext,
                nonce: &req.nonce,
                key_version: req.key_version as i32,
            })
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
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
                        let _ = tx.send(Err(Status::internal(error.to_string()))).await;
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
