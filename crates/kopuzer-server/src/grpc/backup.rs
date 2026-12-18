use kopuzer_proto::v1::backup_service_server::BackupService;
use kopuzer_proto::v1::{
    BackupMeta, BackupPayload, DeleteBackupRequest, Empty, GetBackupRequest, ListBackupsRequest,
    ListBackupsResponse, UploadBackupRequest,
};
use tonic::{Request, Response, Status};
use uuid::Uuid;

use crate::db::{BackupMetaRow, BackupRow, DbError, NewBackup};
use crate::grpc::AppState;
use crate::grpc::sync::writing_device;

const MAX_NONCE: usize = 64;
const MAX_LABEL: usize = 128;

#[derive(Debug, Clone)]
struct ValidatedUpload {
    label: String,
    schema_version: i32,
    key_version: i32,
}

fn validate_upload(req: &UploadBackupRequest, max_bytes: usize) -> Result<ValidatedUpload, Status> {
    if req.label.len() > MAX_LABEL {
        return Err(Status::invalid_argument(format!(
            "label must be at most {MAX_LABEL} bytes"
        )));
    }
    if req.ciphertext.is_empty() {
        return Err(Status::invalid_argument(
            "backup ciphertext must not be empty",
        ));
    }
    if req.ciphertext.len() > max_bytes {
        return Err(Status::invalid_argument(format!(
            "backup ciphertext exceeds {max_bytes} bytes"
        )));
    }
    if req.nonce.len() > MAX_NONCE {
        return Err(Status::invalid_argument(format!(
            "backup nonce exceeds {MAX_NONCE} bytes"
        )));
    }
    let schema_version = if req.schema_version == 0 {
        1
    } else {
        req.schema_version
    };
    if schema_version > i32::MAX as u32 {
        return Err(Status::invalid_argument("schema_version is too large"));
    }
    if req.key_version == 0 {
        return Err(Status::invalid_argument("key_version must be at least 1"));
    }
    if req.key_version > i32::MAX as u32 {
        return Err(Status::invalid_argument("key_version is too large"));
    }
    Ok(ValidatedUpload {
        label: req.label.clone(),
        schema_version: schema_version as i32,
        key_version: req.key_version as i32,
    })
}

fn meta_to_proto(row: &BackupMetaRow) -> BackupMeta {
    BackupMeta {
        id: row.id.to_string(),
        device_id: row.device_id.clone(),
        label: row.label.clone(),
        schema_version: row.schema_version as u32,
        size_bytes: row.size_bytes.max(0) as u64,
        key_version: row.key_version as u32,
        created_at_unix_ms: row.created_at.timestamp_millis(),
    }
}

fn row_meta(row: &BackupRow) -> BackupMeta {
    BackupMeta {
        id: row.id.to_string(),
        device_id: row.device_id.clone(),
        label: row.label.clone(),
        schema_version: row.schema_version as u32,
        size_bytes: row.size_bytes.max(0) as u64,
        key_version: row.key_version as u32,
        created_at_unix_ms: row.created_at.timestamp_millis(),
    }
}

fn upload_error(error: DbError) -> Status {
    match error {
        DbError::BackupQuotaExceeded(limit) => Status::resource_exhausted(format!(
            "at most {limit} backups can be stored per user; delete old backups first"
        )),
        other => Status::internal(other.to_string()),
    }
}

fn parse_id(id: &str) -> Result<Uuid, Status> {
    Uuid::parse_str(id.trim()).map_err(|_| Status::invalid_argument("invalid backup id"))
}

#[derive(Clone)]
pub struct BackupGrpc {
    state: AppState,
}

impl BackupGrpc {
    pub fn new(state: AppState) -> Self {
        Self { state }
    }
}

#[tonic::async_trait]
impl BackupService for BackupGrpc {
    #[tracing::instrument(skip(self, request))]
    async fn upload_backup(
        &self,
        request: Request<UploadBackupRequest>,
    ) -> Result<Response<BackupMeta>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let device_id = writing_device(auth.device_id, &req.device_id)?;
        let validated = validate_upload(&req, self.state.config.backup.max_bytes)?;

        let row = self
            .state
            .db
            .upload_backup(
                &NewBackup {
                    user_id: auth.user_id,
                    device_id: &device_id,
                    label: &validated.label,
                    schema_version: validated.schema_version,
                    ciphertext: &req.ciphertext,
                    nonce: &req.nonce,
                    key_version: validated.key_version,
                },
                self.state.config.backup.max_per_device,
                self.state.config.backup.max_per_user,
            )
            .await
            .map_err(upload_error)?;

        self.state.metrics.backups_uploaded_total.inc();
        Ok(Response::new(meta_to_proto(&row)))
    }

    #[tracing::instrument(skip(self, request))]
    async fn list_backups(
        &self,
        request: Request<ListBackupsRequest>,
    ) -> Result<Response<ListBackupsResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        let req = request.into_inner();
        let device_id = req.device_id.trim();
        let filter = (!device_id.is_empty()).then_some(device_id);
        let rows = self
            .state
            .db
            .list_backups(auth.user_id, filter)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        Ok(Response::new(ListBackupsResponse {
            backups: rows.iter().map(meta_to_proto).collect(),
        }))
    }

    #[tracing::instrument(skip(self, request))]
    async fn get_backup(
        &self,
        request: Request<GetBackupRequest>,
    ) -> Result<Response<BackupPayload>, Status> {
        let auth = self.state.authenticate(&request)?;
        let backup_id = parse_id(&request.into_inner().id)?;
        let maybe = self
            .state
            .db
            .get_backup(auth.user_id, backup_id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        Ok(Response::new(match maybe {
            Some(row) => BackupPayload {
                found: true,
                meta: Some(row_meta(&row)),
                ciphertext: row.ciphertext,
                nonce: row.nonce,
            },
            None => BackupPayload {
                found: false,
                meta: None,
                ciphertext: Vec::new(),
                nonce: Vec::new(),
            },
        }))
    }

    #[tracing::instrument(skip(self, request))]
    async fn delete_backup(
        &self,
        request: Request<DeleteBackupRequest>,
    ) -> Result<Response<Empty>, Status> {
        let auth = self.state.authenticate(&request)?;
        let backup_id = parse_id(&request.into_inner().id)?;
        let deleted = self
            .state
            .db
            .delete_backup(auth.user_id, backup_id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        if !deleted {
            return Err(Status::not_found("backup not found"));
        }
        self.state.metrics.backups_deleted_total.inc();
        Ok(Response::new(Empty {}))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::db::Database;
    use crate::db::tests::{test_db, test_user};
    use std::time::Duration;

    async fn upload(
        db: &Database,
        user: Uuid,
        device: &str,
        data: &[u8],
        keep: i64,
    ) -> BackupMetaRow {
        db.upload_backup(
            &NewBackup {
                user_id: user,
                device_id: device,
                label: "daily",
                schema_version: 2,
                ciphertext: data,
                nonce: &[9; 12],
                key_version: 3,
            },
            keep,
            100,
        )
        .await
        .expect("upload backup")
    }

    #[tokio::test]
    async fn backup_upload_list_get_delete() {
        let Some(db) = test_db().await else { return };
        let user = test_user(&db).await;
        let meta = upload(&db, user, "phone", b"cipher-a", 5).await;
        assert_eq!(meta.size_bytes, 8);
        assert_eq!(meta.label, "daily");
        assert_eq!(meta.schema_version, 2);
        assert_eq!(meta.key_version, 3);

        let listed = db.list_backups(user, None).await.unwrap();
        assert_eq!(listed.len(), 1);
        assert_eq!(listed[0].id, meta.id);
        assert!(
            db.list_backups(user, Some("desktop"))
                .await
                .unwrap()
                .is_empty()
        );

        let got = db.get_backup(user, meta.id).await.unwrap().unwrap();
        assert_eq!(got.ciphertext, b"cipher-a");
        assert_eq!(got.nonce, vec![9; 12]);
        assert_eq!(got.device_id, "phone");

        let other = test_user(&db).await;
        assert!(db.list_backups(other, None).await.unwrap().is_empty());
        assert!(db.get_backup(other, meta.id).await.unwrap().is_none());
        assert!(!db.delete_backup(other, meta.id).await.unwrap());
        assert!(db.get_backup(user, meta.id).await.unwrap().is_some());

        assert!(db.delete_backup(user, meta.id).await.unwrap());
        assert!(db.get_backup(user, meta.id).await.unwrap().is_none());
        assert!(!db.delete_backup(user, meta.id).await.unwrap());
    }

    #[tokio::test]
    async fn backup_retention_keeps_newest_per_device() {
        let Some(db) = test_db().await else { return };
        let user = test_user(&db).await;
        let mut ids = Vec::new();
        for value in 0..4u8 {
            let meta = upload(&db, user, "phone", &[value; 4], 2).await;
            ids.push(meta.id);
            tokio::time::sleep(Duration::from_millis(3)).await;
        }
        let other = upload(&db, user, "desktop", b"other", 2).await;

        let phone = db.list_backups(user, Some("phone")).await.unwrap();
        assert_eq!(phone.len(), 2);
        assert_eq!(phone[0].id, ids[3]);
        assert_eq!(phone[1].id, ids[2]);
        assert!(db.get_backup(user, ids[0]).await.unwrap().is_none());
        assert!(db.get_backup(user, ids[1]).await.unwrap().is_none());

        let all = db.list_backups(user, None).await.unwrap();
        assert_eq!(all.len(), 3);
        assert!(all.iter().any(|row| row.id == other.id));

        // A retention cap below one is treated as one.
        let newest = upload(&db, user, "phone", b"keep", 0).await;
        let phone = db.list_backups(user, Some("phone")).await.unwrap();
        assert_eq!(phone.len(), 1);
        assert_eq!(phone[0].id, newest.id);
    }

    fn request(ciphertext_len: usize) -> UploadBackupRequest {
        UploadBackupRequest {
            device_id: String::new(),
            label: String::new(),
            schema_version: 1,
            ciphertext: vec![7; ciphertext_len],
            nonce: vec![3; 12],
            key_version: 1,
        }
    }

    #[test]
    fn validates_backup_size_and_fields() {
        let max = 1024;
        let ok = validate_upload(&request(1024), max).unwrap();
        assert_eq!(ok.schema_version, 1);
        assert_eq!(ok.key_version, 1);

        let err = validate_upload(&request(0), max).unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);

        let err = validate_upload(&request(1025), max).unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);

        let mut req = request(8);
        req.nonce = vec![0; 65];
        let err = validate_upload(&req, max).unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);

        let mut req = request(8);
        req.label = "a".repeat(129);
        let err = validate_upload(&req, max).unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);

        let mut req = request(8);
        req.label = "a".repeat(128);
        assert!(validate_upload(&req, max).is_ok());

        let mut req = request(8);
        req.key_version = 0;
        let err = validate_upload(&req, max).unwrap_err();
        assert_eq!(err.code(), tonic::Code::InvalidArgument);

        let mut req = request(8);
        req.schema_version = 0;
        assert_eq!(validate_upload(&req, max).unwrap().schema_version, 1);
    }

    #[tokio::test]
    async fn backup_uploads_stop_at_the_per_user_limit() {
        let Some(db) = test_db().await else { return };
        let user = test_user(&db).await;
        let new = |device: &'static str| NewBackup {
            user_id: user,
            device_id: device,
            label: "",
            schema_version: 1,
            ciphertext: b"x",
            nonce: &[],
            key_version: 1,
        };
        // Fresh device ids each time: per-device retention never trims.
        for device in ["a", "b", "c"] {
            db.upload_backup(&new(device), 5, 3).await.unwrap();
        }
        let err = db.upload_backup(&new("d"), 5, 3).await.unwrap_err();
        assert!(matches!(err, DbError::BackupQuotaExceeded(3)));
        assert_eq!(upload_error(err).code(), tonic::Code::ResourceExhausted);
        assert_eq!(db.list_backups(user, None).await.unwrap().len(), 3);
        // An upload that replaces an old one on the same device still fits.
        db.upload_backup(&new("a"), 1, 3).await.unwrap();
        assert_eq!(db.list_backups(user, None).await.unwrap().len(), 3);
    }

    #[test]
    fn uploads_bind_to_the_token_device() {
        assert_eq!(writing_device("phone".into(), "").unwrap(), "phone");
        assert_eq!(
            writing_device("phone".into(), " desktop ")
                .unwrap_err()
                .code(),
            tonic::Code::PermissionDenied
        );
        assert_eq!(writing_device(String::new(), "desktop").unwrap(), "desktop");
    }
}
