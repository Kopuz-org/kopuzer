//! PostgreSQL persistence layer for `kopuzer`.

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgPoolOptions;
use sqlx::{FromRow, PgPool};
use thiserror::Error;
use uuid::Uuid;

#[derive(Debug, Error)]
pub enum DbError {
    #[error("email is already registered")]
    EmailAlreadyExists,
    #[error(
        "account with this email exists; verify email or sign in with your existing method to link"
    )]
    UnverifiedEmailConflict,
    #[error("not found")]
    NotFound,
    #[error("snapshot was modified since the expected version")]
    SnapshotConflict,
    #[error("snapshot not found")]
    SnapshotNotFound,
    #[error("snapshot through_server_seq must be greater than zero")]
    SnapshotInvalidThrough,
    #[error("snapshot does not declare any namespaces")]
    SnapshotNoNamespaces,
    #[error("requested through_server_seq exceeds the snapshot's through_server_seq")]
    SnapshotThroughExceeded,
    #[error("snapshot does not cover namespace {0}")]
    SnapshotNamespaceNotCovered(String),
    #[error("cursor {since} is behind ops pruned through {pruned_through}")]
    CursorPruned { since: i64, pruned_through: i64 },
    #[error("database error: {0}")]
    Sqlx(#[from] sqlx::Error),
}

#[derive(Debug, Clone, FromRow)]
pub struct UserRow {
    pub id: Uuid,
    pub email: Option<String>,
    pub email_verified: bool,
    pub password_hash: Option<String>,
    pub display_name: String,
    pub avatar_url: String,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, FromRow)]
pub struct IdentityRow {
    pub id: Uuid,
    pub user_id: Uuid,
    pub provider: String,
    pub provider_subject: String,
    pub email: Option<String>,
    pub email_verified: bool,
    pub linked_at: DateTime<Utc>,
}

#[derive(Debug, Clone, FromRow)]
pub struct PasskeyRow {
    pub id: Uuid,
    pub user_id: Uuid,
    pub credential_id: Vec<u8>,
    pub name: String,
    pub passkey_json: serde_json::Value,
    pub created_at: DateTime<Utc>,
    pub last_used_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, FromRow)]
pub struct DeviceRow {
    pub id: String,
    pub user_id: Uuid,
    pub name: String,
    pub platform: String,
    pub public_key: Vec<u8>,
    pub created_at: DateTime<Utc>,
    pub last_seen_at: DateTime<Utc>,
}

#[derive(Debug, Clone, FromRow)]
pub struct RefreshTokenRow {
    pub id: Uuid,
    pub user_id: Uuid,
    pub device_id: String,
    pub expires_at: DateTime<Utc>,
    pub revoked_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, FromRow)]
pub struct SyncOpRow {
    pub server_seq: i64,
    pub user_id: Uuid,
    pub device_id: String,
    pub client_seq: i64,
    pub hlc_ms: i64,
    pub namespace: String,
    pub ciphertext: Vec<u8>,
    pub nonce: Vec<u8>,
    pub key_version: i32,
    pub received_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct NewSyncOp {
    pub client_seq: i64,
    pub hlc_ms: i64,
    pub namespace: String,
    pub ciphertext: Vec<u8>,
    pub nonce: Vec<u8>,
    pub key_version: i32,
}

#[derive(Debug, Clone)]
pub struct NewSyncSnapshot<'a> {
    pub user_id: Uuid,
    pub device_id: &'a str,
    pub kind: &'a str,
    pub through_server_seq: i64,
    pub ciphertext: &'a [u8],
    pub nonce: &'a [u8],
    pub key_version: i32,
    pub namespaces: Vec<String>,
}

#[derive(Debug, Clone, FromRow)]
pub struct SyncSnapshotRow {
    pub user_id: Uuid,
    pub kind: String,
    pub device_id: String,
    pub through_server_seq: i64,
    pub ciphertext: Vec<u8>,
    pub nonce: Vec<u8>,
    pub key_version: i32,
    pub updated_at: DateTime<Utc>,
    pub namespaces: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PruneSyncOpsResult {
    pub deleted_count: u64,
    pub deleted_bytes: u64,
    pub remaining_count: u64,
    pub highest_server_seq: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamespaceSyncStats {
    pub namespace: String,
    pub op_count: u64,
    pub ciphertext_bytes: u64,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SyncStats {
    pub op_count: u64,
    pub total_ciphertext_bytes: u64,
    pub oldest_server_seq: u64,
    pub newest_server_seq: u64,
    pub snapshot_count: u64,
    pub namespaces: Vec<NamespaceSyncStats>,
}

#[derive(Debug, Clone, FromRow)]
pub struct JamRoomRow {
    pub id: Uuid,
    pub invite_code: String,
    pub name: String,
    pub host_user_id: Uuid,
    pub policy: i16,
    pub state_json: serde_json::Value,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct StoredJamState {
    pub rev: u64,
    pub current_index: u32,
    pub playing: bool,
    pub anchor_server_ms: i64,
    pub anchor_position_ms: u64,
    pub queue: Vec<StoredJamTrack>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct StoredJamTrack {
    pub entry_id: String,
    pub title: String,
    pub artist: String,
    pub album: String,
    pub duration_ms: u64,
    pub musicbrainz_recording_id: String,
    pub isrc: String,
    pub source_hints: std::collections::HashMap<String, String>,
    pub added_by_user_id: String,
    pub added_by_name: String,
}

#[derive(Debug, Clone)]
pub struct OAuthUserInfo {
    pub provider: &'static str,
    pub subject: String,
    pub email: Option<String>,
    pub email_verified: bool,
    pub display_name: Option<String>,
    pub avatar_url: Option<String>,
}

#[derive(Clone)]
pub struct Database {
    pool: PgPool,
}

/// The highest `server_seq` a cursor can stand on for one user: the newest
/// op still in the log, or the newest pruned one if pruning emptied it, so
/// `latest_server_seq` never moves backwards when ops are deleted.
const HIGHEST_SEQ_SQL: &str = r#"
    SELECT GREATEST(
        COALESCE((SELECT MAX(server_seq) FROM sync_ops WHERE user_id = $1), 0),
        COALESCE((SELECT MAX(pruned_through) FROM sync_prune_marks WHERE user_id = $1), 0)
    )::bigint
"#;

impl Database {
    pub async fn connect(database_url: &str) -> Result<Self> {
        let pool = PgPoolOptions::new()
            .max_connections(20)
            .connect(database_url)
            .await
            .context("failed to connect to PostgreSQL")?;
        Ok(Self { pool })
    }

    pub async fn migrate(&self) -> Result<()> {
        sqlx::migrate!("./migrations")
            .run(&self.pool)
            .await
            .context("failed to run PostgreSQL migrations")?;
        Ok(())
    }

    pub async fn ping(&self) -> Result<()> {
        sqlx::query_scalar::<_, i32>("SELECT 1")
            .fetch_one(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn create_user_with_password(
        &self,
        email: &str,
        password_hash: &str,
        display_name: &str,
    ) -> Result<UserRow, DbError> {
        let normalized = normalize_email(email);
        let id = Uuid::new_v4();
        let res = sqlx::query_as::<_, UserRow>(
            r#"
            INSERT INTO users (id, email, email_verified, password_hash, display_name)
            VALUES ($1, $2, FALSE, $3, $4)
            RETURNING id, email, email_verified, password_hash, display_name, avatar_url, created_at
            "#,
        )
        .bind(id)
        .bind(&normalized)
        .bind(password_hash)
        .bind(display_name)
        .fetch_one(&self.pool)
        .await;

        match res {
            Ok(user) => Ok(user),
            Err(sqlx::Error::Database(db_err)) if db_err.code().as_deref() == Some("23505") => {
                Err(DbError::EmailAlreadyExists)
            }
            Err(e) => Err(DbError::Sqlx(e)),
        }
    }

    pub async fn find_user_by_email(&self, email: &str) -> Result<Option<UserRow>, DbError> {
        let normalized = normalize_email(email);
        let row = sqlx::query_as::<_, UserRow>(
            r#"
            SELECT id, email, email_verified, password_hash, display_name, avatar_url, created_at
            FROM users
            WHERE LOWER(email) = LOWER($1)
            "#,
        )
        .bind(&normalized)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    pub async fn find_user_by_id(&self, user_id: Uuid) -> Result<Option<UserRow>, DbError> {
        let row = sqlx::query_as::<_, UserRow>(
            r#"
            SELECT id, email, email_verified, password_hash, display_name, avatar_url, created_at
            FROM users
            WHERE id = $1
            "#,
        )
        .bind(user_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    pub async fn list_identities(&self, user_id: Uuid) -> Result<Vec<IdentityRow>, DbError> {
        let rows = sqlx::query_as::<_, IdentityRow>(
            r#"
            SELECT id, user_id, provider, provider_subject, email, email_verified, linked_at
            FROM user_identities
            WHERE user_id = $1
            ORDER BY linked_at ASC
            "#,
        )
        .bind(user_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

    /// Resolve an OAuth sign-in across Google, Apple, and Facebook:
    /// 1. Existing `(provider, subject)` -> logs straight into that user.
    /// 2. Matching normalized email on an existing user -> auto-links ONLY when
    ///    both the incoming OAuth provider and existing account have verified
    ///    emails (preventing cross-provider account takeover).
    /// 3. Otherwise creates a fresh account and links the OAuth identity.
    pub async fn resolve_or_link_oauth_user(
        &self,
        info: &OAuthUserInfo,
    ) -> Result<(UserRow, bool), DbError> {
        let mut tx = self.pool.begin().await?;

        if let Some(existing_identity) = sqlx::query_as::<_, IdentityRow>(
            r#"
            SELECT id, user_id, provider, provider_subject, email, email_verified, linked_at
            FROM user_identities
            WHERE provider = $1 AND provider_subject = $2
            "#,
        )
        .bind(info.provider)
        .bind(&info.subject)
        .fetch_optional(&mut *tx)
        .await?
        {
            let user = sqlx::query_as::<_, UserRow>(
                r#"
                SELECT id, email, email_verified, password_hash, display_name, avatar_url, created_at
                FROM users
                WHERE id = $1
                "#,
            )
            .bind(existing_identity.user_id)
            .fetch_one(&mut *tx)
            .await?;
            tx.commit().await?;
            return Ok((user, false));
        }

        let normalized_email = info
            .email
            .as_deref()
            .map(normalize_email)
            .filter(|e| !e.is_empty());

        if let Some(email) = normalized_email.as_deref()
            && let Some(existing_user) = sqlx::query_as::<_, UserRow>(
                r#"
                SELECT id, email, email_verified, password_hash, display_name, avatar_url, created_at
                FROM users
                WHERE LOWER(email) = LOWER($1)
                FOR UPDATE
                "#,
            )
            .bind(email)
            .fetch_optional(&mut *tx)
            .await?
        {
            if !(info.email_verified && existing_user.email_verified) {
                tx.rollback().await?;
                return Err(DbError::UnverifiedEmailConflict);
            }

            sqlx::query(
                r#"
                INSERT INTO user_identities (id, user_id, provider, provider_subject, email, email_verified)
                VALUES ($1, $2, $3, $4, $5, $6)
                "#,
            )
            .bind(Uuid::new_v4())
            .bind(existing_user.id)
            .bind(info.provider)
            .bind(&info.subject)
            .bind(email)
            .bind(info.email_verified)
            .execute(&mut *tx)
            .await?;

            let updated_display = if existing_user.display_name.is_empty() {
                info.display_name.as_deref().unwrap_or("")
            } else {
                existing_user.display_name.as_str()
            };
            let updated_avatar = if existing_user.avatar_url.is_empty() {
                info.avatar_url.as_deref().unwrap_or("")
            } else {
                existing_user.avatar_url.as_str()
            };

            let user = sqlx::query_as::<_, UserRow>(
                r#"
                UPDATE users
                SET display_name = $2, avatar_url = $3, updated_at = NOW()
                WHERE id = $1
                RETURNING id, email, email_verified, password_hash, display_name, avatar_url, created_at
                "#,
            )
            .bind(existing_user.id)
            .bind(updated_display)
            .bind(updated_avatar)
            .fetch_one(&mut *tx)
            .await?;

            tx.commit().await?;
            return Ok((user, true));
        }

        let user_id = Uuid::new_v4();
        let display_name = info
            .display_name
            .as_deref()
            .filter(|s| !s.trim().is_empty())
            .or_else(|| {
                normalized_email
                    .as_deref()
                    .and_then(|e| e.split('@').next())
            })
            .unwrap_or("Kopuz User");
        let avatar_url = info.avatar_url.as_deref().unwrap_or("");

        let user = sqlx::query_as::<_, UserRow>(
            r#"
            INSERT INTO users (id, email, email_verified, display_name, avatar_url)
            VALUES ($1, $2, $3, $4, $5)
            RETURNING id, email, email_verified, password_hash, display_name, avatar_url, created_at
            "#,
        )
        .bind(user_id)
        .bind(normalized_email.as_deref())
        .bind(info.email_verified)
        .bind(display_name)
        .bind(avatar_url)
        .fetch_one(&mut *tx)
        .await?;

        sqlx::query(
            r#"
            INSERT INTO user_identities (id, user_id, provider, provider_subject, email, email_verified)
            VALUES ($1, $2, $3, $4, $5, $6)
            "#,
        )
        .bind(Uuid::new_v4())
        .bind(user_id)
        .bind(info.provider)
        .bind(&info.subject)
        .bind(normalized_email.as_deref())
        .bind(info.email_verified)
        .execute(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok((user, false))
    }

    pub async fn insert_passkey(
        &self,
        user_id: Uuid,
        credential_id: &[u8],
        name: &str,
        passkey_json: &serde_json::Value,
    ) -> Result<PasskeyRow, DbError> {
        let row = sqlx::query_as::<_, PasskeyRow>(
            r#"
            INSERT INTO passkeys (id, user_id, credential_id, name, passkey_json)
            VALUES ($1, $2, $3, $4, $5)
            RETURNING id, user_id, credential_id, name, passkey_json, created_at, last_used_at
            "#,
        )
        .bind(Uuid::new_v4())
        .bind(user_id)
        .bind(credential_id)
        .bind(name)
        .bind(passkey_json)
        .fetch_one(&self.pool)
        .await?;
        Ok(row)
    }

    pub async fn list_passkeys_for_user(&self, user_id: Uuid) -> Result<Vec<PasskeyRow>, DbError> {
        let rows = sqlx::query_as::<_, PasskeyRow>(
            r#"
            SELECT id, user_id, credential_id, name, passkey_json, created_at, last_used_at
            FROM passkeys
            WHERE user_id = $1
            ORDER BY created_at DESC
            "#,
        )
        .bind(user_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

    pub async fn find_passkey_by_credential_id(
        &self,
        credential_id: &[u8],
    ) -> Result<Option<PasskeyRow>, DbError> {
        let row = sqlx::query_as::<_, PasskeyRow>(
            r#"
            SELECT id, user_id, credential_id, name, passkey_json, created_at, last_used_at
            FROM passkeys
            WHERE credential_id = $1
            "#,
        )
        .bind(credential_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    pub async fn update_passkey_used(
        &self,
        passkey_id: Uuid,
        passkey_json: &serde_json::Value,
    ) -> Result<(), DbError> {
        sqlx::query(
            r#"
            UPDATE passkeys
            SET passkey_json = $2, last_used_at = NOW()
            WHERE id = $1
            "#,
        )
        .bind(passkey_id)
        .bind(passkey_json)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn delete_passkey(&self, user_id: Uuid, passkey_id: Uuid) -> Result<bool, DbError> {
        let result = sqlx::query("DELETE FROM passkeys WHERE id = $1 AND user_id = $2")
            .bind(passkey_id)
            .bind(user_id)
            .execute(&self.pool)
            .await?;
        Ok(result.rows_affected() > 0)
    }

    pub async fn upsert_device(
        &self,
        user_id: Uuid,
        device_id: &str,
        name: &str,
        platform: &str,
        public_key: &[u8],
    ) -> Result<DeviceRow, DbError> {
        let row = sqlx::query_as::<_, DeviceRow>(
            r#"
            INSERT INTO devices (id, user_id, name, platform, public_key, last_seen_at, revoked_at)
            VALUES ($1, $2, $3, $4, $5, NOW(), NULL)
            ON CONFLICT (user_id, id) DO UPDATE
            SET name = CASE WHEN EXCLUDED.name <> '' THEN EXCLUDED.name ELSE devices.name END,
                platform = CASE WHEN EXCLUDED.platform <> '' THEN EXCLUDED.platform ELSE devices.platform END,
                public_key = CASE WHEN OCTET_LENGTH(EXCLUDED.public_key) > 0 THEN EXCLUDED.public_key ELSE devices.public_key END,
                last_seen_at = NOW(),
                revoked_at = NULL
            RETURNING id, user_id, name, platform, public_key, created_at, last_seen_at
            "#,
        )
        .bind(device_id)
        .bind(user_id)
        .bind(name)
        .bind(platform)
        .bind(public_key)
        .fetch_one(&self.pool)
        .await?;
        Ok(row)
    }

    pub async fn list_devices(&self, user_id: Uuid) -> Result<Vec<DeviceRow>, DbError> {
        let rows = sqlx::query_as::<_, DeviceRow>(
            r#"
            SELECT id, user_id, name, platform, public_key, created_at, last_seen_at
            FROM devices
            WHERE user_id = $1 AND revoked_at IS NULL
            ORDER BY last_seen_at DESC
            "#,
        )
        .bind(user_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

    pub async fn revoke_device(&self, user_id: Uuid, device_id: &str) -> Result<(), DbError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("UPDATE devices SET revoked_at = NOW() WHERE user_id = $1 AND id = $2")
            .bind(user_id)
            .bind(device_id)
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "UPDATE refresh_tokens SET revoked_at = NOW() WHERE user_id = $1 AND device_id = $2 AND revoked_at IS NULL",
        )
        .bind(user_id)
        .bind(device_id)
        .execute(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn insert_refresh_token(
        &self,
        user_id: Uuid,
        device_id: &str,
        token_hash: &str,
        expires_at: DateTime<Utc>,
    ) -> Result<(), DbError> {
        sqlx::query(
            r#"
            INSERT INTO refresh_tokens (id, user_id, device_id, token_hash, expires_at)
            VALUES ($1, $2, $3, $4, $5)
            "#,
        )
        .bind(Uuid::new_v4())
        .bind(user_id)
        .bind(device_id)
        .bind(token_hash)
        .bind(expires_at)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Atomically consume a valid refresh token (for single-use rotation).
    pub async fn consume_refresh_token(
        &self,
        token_hash: &str,
    ) -> Result<Option<RefreshTokenRow>, DbError> {
        let row = sqlx::query_as::<_, RefreshTokenRow>(
            r#"
            UPDATE refresh_tokens
            SET revoked_at = NOW()
            WHERE token_hash = $1 AND revoked_at IS NULL AND expires_at > NOW()
            RETURNING id, user_id, device_id, expires_at, revoked_at
            "#,
        )
        .bind(token_hash)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    pub async fn revoke_refresh_token(&self, token_hash: &str) -> Result<(), DbError> {
        sqlx::query(
            "UPDATE refresh_tokens SET revoked_at = NOW() WHERE token_hash = $1 AND revoked_at IS NULL",
        )
        .bind(token_hash)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn push_sync_ops(
        &self,
        user_id: Uuid,
        device_id: &str,
        ops: &[NewSyncOp],
    ) -> Result<(Vec<SyncOpRow>, u32, i64), DbError> {
        let mut tx = self.pool.begin().await?;
        // `server_seq` comes from one global sequence, so two pushes for the
        // same user could commit out of order and briefly show a reader seq 11
        // without seq 10. A reader that moves its cursor past 11 would never
        // see 10. Holding a per-user lock until commit keeps each user's
        // visible log a gapless prefix.
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0))")
            .bind(user_id)
            .execute(&mut *tx)
            .await?;
        let mut inserted = Vec::with_capacity(ops.len());
        let mut deduplicated = 0u32;

        for op in ops {
            let row = sqlx::query_as::<_, SyncOpRow>(
                r#"
                INSERT INTO sync_ops (user_id, device_id, client_seq, hlc_ms, namespace, ciphertext, nonce, key_version)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8)
                ON CONFLICT (user_id, device_id, client_seq) DO NOTHING
                RETURNING server_seq, user_id, device_id, client_seq, hlc_ms, namespace, ciphertext, nonce, key_version, received_at
                "#,
            )
            .bind(user_id)
            .bind(device_id)
            .bind(op.client_seq)
            .bind(op.hlc_ms)
            .bind(&op.namespace)
            .bind(&op.ciphertext)
            .bind(&op.nonce)
            .bind(op.key_version)
            .fetch_optional(&mut *tx)
            .await?;

            match row {
                Some(r) => inserted.push(r),
                None => deduplicated += 1,
            }
        }

        let highest: i64 = sqlx::query_scalar(HIGHEST_SEQ_SQL)
            .bind(user_id)
            .fetch_one(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok((inserted, deduplicated, highest))
    }

    pub async fn pull_sync_ops(
        &self,
        user_id: Uuid,
        since_server_seq: i64,
        namespace: Option<&str>,
        limit: i64,
    ) -> Result<(Vec<SyncOpRow>, i64, bool), DbError> {
        let fetch_limit = limit.clamp(1, 1000) + 1;
        // Read the rows and `latest` from one snapshot: clients jump their
        // cursor to `latest` when `has_more` is false, so an op committed
        // between two separate reads would be skipped.
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await?;
        let ns_filter = namespace.filter(|s| !s.is_empty());
        let pruned_through: Option<i64> = sqlx::query_scalar(
            r#"
            SELECT MAX(pruned_through)
            FROM sync_prune_marks
            WHERE user_id = $1 AND ($2::text IS NULL OR namespace = $2)
            "#,
        )
        .bind(user_id)
        .bind(ns_filter)
        .fetch_one(&mut *tx)
        .await?;
        if let Some(pruned_through) = pruned_through.filter(|&p| since_server_seq < p) {
            tx.rollback().await?;
            return Err(DbError::CursorPruned {
                since: since_server_seq,
                pruned_through,
            });
        }
        let mut rows = if let Some(ns) = ns_filter {
            sqlx::query_as::<_, SyncOpRow>(
                r#"
                SELECT server_seq, user_id, device_id, client_seq, hlc_ms, namespace, ciphertext, nonce, key_version, received_at
                FROM sync_ops
                WHERE user_id = $1 AND server_seq > $2 AND namespace = $3
                ORDER BY server_seq ASC
                LIMIT $4
                "#,
            )
            .bind(user_id)
            .bind(since_server_seq)
            .bind(ns)
            .bind(fetch_limit)
            .fetch_all(&mut *tx)
            .await?
        } else {
            sqlx::query_as::<_, SyncOpRow>(
                r#"
                SELECT server_seq, user_id, device_id, client_seq, hlc_ms, namespace, ciphertext, nonce, key_version, received_at
                FROM sync_ops
                WHERE user_id = $1 AND server_seq > $2
                ORDER BY server_seq ASC
                LIMIT $3
                "#,
            )
            .bind(user_id)
            .bind(since_server_seq)
            .bind(fetch_limit)
            .fetch_all(&mut *tx)
            .await?
        };

        let has_more = rows.len() as i64 == fetch_limit;
        if has_more {
            rows.pop();
        }
        let latest: i64 = sqlx::query_scalar(HIGHEST_SEQ_SQL)
            .bind(user_id)
            .fetch_one(&mut *tx)
            .await?;
        tx.commit().await?;

        Ok((rows, latest, has_more))
    }

    pub async fn put_snapshot(
        &self,
        snap: &NewSyncSnapshot<'_>,
    ) -> Result<SyncSnapshotRow, DbError> {
        self.put_snapshot_conditional(snap, None).await
    }

    /// Store a snapshot. When `expected_updated_at_unix_ms` is `Some`, the
    /// write only applies if the existing snapshot's `updated_at`, truncated
    /// to milliseconds, matches it; a missing snapshot or a mismatch returns
    /// `DbError::SnapshotConflict`. The check and write share a transaction
    /// and lock the existing row so concurrent conditional writers serialize.
    pub async fn put_snapshot_conditional(
        &self,
        snap: &NewSyncSnapshot<'_>,
        expected_updated_at_unix_ms: Option<u64>,
    ) -> Result<SyncSnapshotRow, DbError> {
        let Some(expected_updated_at_unix_ms) = expected_updated_at_unix_ms else {
            let row = sqlx::query_as::<_, SyncSnapshotRow>(
                r#"
                INSERT INTO sync_snapshots (user_id, kind, device_id, through_server_seq, ciphertext, nonce, key_version, namespaces, updated_at)
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NOW())
                ON CONFLICT (user_id, kind) DO UPDATE
                SET device_id = EXCLUDED.device_id,
                    through_server_seq = EXCLUDED.through_server_seq,
                    ciphertext = EXCLUDED.ciphertext,
                    nonce = EXCLUDED.nonce,
                    key_version = EXCLUDED.key_version,
                    namespaces = EXCLUDED.namespaces,
                    updated_at = GREATEST(NOW(), sync_snapshots.updated_at + INTERVAL '1 millisecond')
                RETURNING user_id, kind, device_id, through_server_seq, ciphertext, nonce, key_version, updated_at, namespaces
                "#,
            )
            .bind(snap.user_id)
            .bind(snap.kind)
            .bind(snap.device_id)
            .bind(snap.through_server_seq)
            .bind(snap.ciphertext)
            .bind(snap.nonce)
            .bind(snap.key_version)
            .bind(&snap.namespaces)
            .fetch_one(&self.pool)
            .await?;
            return Ok(row);
        };

        let mut tx = self.pool.begin().await?;
        let current: Option<DateTime<Utc>> = sqlx::query_scalar(
            r#"
            SELECT updated_at
            FROM sync_snapshots
            WHERE user_id = $1 AND kind = $2
            FOR UPDATE
            "#,
        )
        .bind(snap.user_id)
        .bind(snap.kind)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(current) = current else {
            tx.rollback().await?;
            return Err(DbError::SnapshotConflict);
        };
        if current.timestamp_millis().max(0) as u64 != expected_updated_at_unix_ms {
            tx.rollback().await?;
            return Err(DbError::SnapshotConflict);
        }

        // Advance by at least one millisecond so the value returned to the
        // client always differs from the expected timestamp, even if both
        // writes land in the same millisecond.
        let row = sqlx::query_as::<_, SyncSnapshotRow>(
            r#"
            UPDATE sync_snapshots
            SET device_id = $3,
                through_server_seq = $4,
                ciphertext = $5,
                nonce = $6,
                key_version = $7,
                namespaces = $8,
                updated_at = GREATEST(NOW(), updated_at + INTERVAL '1 millisecond')
            WHERE user_id = $1 AND kind = $2
            RETURNING user_id, kind, device_id, through_server_seq, ciphertext, nonce, key_version, updated_at, namespaces
            "#,
        )
        .bind(snap.user_id)
        .bind(snap.kind)
        .bind(snap.device_id)
        .bind(snap.through_server_seq)
        .bind(snap.ciphertext)
        .bind(snap.nonce)
        .bind(snap.key_version)
        .bind(&snap.namespaces)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    pub async fn get_snapshot(
        &self,
        user_id: Uuid,
        kind: &str,
    ) -> Result<Option<SyncSnapshotRow>, DbError> {
        let row = sqlx::query_as::<_, SyncSnapshotRow>(
            r#"
            SELECT user_id, kind, device_id, through_server_seq, ciphertext, nonce, key_version, updated_at, namespaces
            FROM sync_snapshots
            WHERE user_id = $1 AND kind = $2
            "#,
        )
        .bind(user_id)
        .bind(kind)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    /// Delete ops covered by the named snapshot. The snapshot must exist, have
    /// a positive `through_server_seq`, and declare the namespaces being pruned
    /// (an empty requested namespace list means all namespaces it declares).
    /// The request may not claim coverage past the snapshot's own
    /// `through_server_seq`. Runs under the same per-user advisory lock as
    /// `push_sync_ops` so pruning cannot race with a push committing.
    pub async fn prune_sync_ops(
        &self,
        user_id: Uuid,
        snapshot_kind: &str,
        namespaces: &[String],
        through_server_seq: i64,
    ) -> Result<PruneSyncOpsResult, DbError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0))")
            .bind(user_id)
            .execute(&mut *tx)
            .await?;

        let snapshot: Option<(i64, Vec<String>)> = sqlx::query_as(
            r#"
            SELECT through_server_seq, namespaces
            FROM sync_snapshots
            WHERE user_id = $1 AND kind = $2
            FOR SHARE
            "#,
        )
        .bind(user_id)
        .bind(snapshot_kind)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((snapshot_through, snapshot_namespaces)) = snapshot else {
            tx.rollback().await?;
            return Err(DbError::SnapshotNotFound);
        };
        if snapshot_through <= 0 {
            tx.rollback().await?;
            return Err(DbError::SnapshotInvalidThrough);
        }
        if snapshot_namespaces.is_empty() {
            tx.rollback().await?;
            return Err(DbError::SnapshotNoNamespaces);
        }
        let through = if through_server_seq == 0 {
            snapshot_through
        } else {
            through_server_seq
        };
        if through < 0 || through > snapshot_through {
            tx.rollback().await?;
            return Err(DbError::SnapshotThroughExceeded);
        }
        let covered: Vec<String> = if namespaces.is_empty() {
            snapshot_namespaces
        } else {
            for namespace in namespaces {
                if !snapshot_namespaces.iter().any(|n| n == namespace) {
                    tx.rollback().await?;
                    return Err(DbError::SnapshotNamespaceNotCovered(namespace.clone()));
                }
            }
            namespaces.to_vec()
        };

        // Record, per namespace, the highest seq actually deleted: a cursor
        // below it would silently skip those ops, so pulls reject it.
        let (deleted_count, deleted_bytes): (i64, i64) = sqlx::query_as(
            r#"
            WITH deleted AS (
                DELETE FROM sync_ops
                WHERE user_id = $1 AND server_seq <= $2 AND namespace = ANY($3)
                RETURNING namespace, server_seq, octet_length(ciphertext) AS ciphertext_bytes
            ),
            marks AS (
                INSERT INTO sync_prune_marks (user_id, namespace, pruned_through)
                SELECT $1, namespace, MAX(server_seq) FROM deleted GROUP BY namespace
                ON CONFLICT (user_id, namespace) DO UPDATE
                SET pruned_through = GREATEST(sync_prune_marks.pruned_through, EXCLUDED.pruned_through)
            )
            SELECT COUNT(*)::bigint, COALESCE(SUM(ciphertext_bytes), 0)::bigint
            FROM deleted
            "#,
        )
        .bind(user_id)
        .bind(through)
        .bind(&covered)
        .fetch_one(&mut *tx)
        .await?;

        let remaining_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*)::bigint FROM sync_ops WHERE user_id = $1")
                .bind(user_id)
                .fetch_one(&mut *tx)
                .await?;
        let highest: i64 = sqlx::query_scalar(HIGHEST_SEQ_SQL)
            .bind(user_id)
            .fetch_one(&mut *tx)
            .await?;
        tx.commit().await?;

        Ok(PruneSyncOpsResult {
            deleted_count: deleted_count.max(0) as u64,
            deleted_bytes: deleted_bytes.max(0) as u64,
            remaining_count: remaining_count.max(0) as u64,
            highest_server_seq: highest.max(0) as u64,
        })
    }

    pub async fn sync_stats(&self, user_id: Uuid) -> Result<SyncStats, DbError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await?;
        let (op_count, total_bytes, oldest, newest): (i64, i64, Option<i64>, Option<i64>) =
            sqlx::query_as(
                r#"
                SELECT COUNT(*)::bigint,
                       COALESCE(SUM(octet_length(ciphertext)), 0)::bigint,
                       MIN(server_seq),
                       MAX(server_seq)
                FROM sync_ops
                WHERE user_id = $1
                "#,
            )
            .bind(user_id)
            .fetch_one(&mut *tx)
            .await?;
        let snapshot_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*)::bigint FROM sync_snapshots WHERE user_id = $1")
                .bind(user_id)
                .fetch_one(&mut *tx)
                .await?;
        let namespace_rows: Vec<(String, i64, i64)> = sqlx::query_as(
            r#"
            SELECT namespace,
                   COUNT(*)::bigint,
                   COALESCE(SUM(octet_length(ciphertext)), 0)::bigint
            FROM sync_ops
            WHERE user_id = $1
            GROUP BY namespace
            ORDER BY namespace ASC
            "#,
        )
        .bind(user_id)
        .fetch_all(&mut *tx)
        .await?;
        tx.commit().await?;

        Ok(SyncStats {
            op_count: op_count.max(0) as u64,
            total_ciphertext_bytes: total_bytes.max(0) as u64,
            oldest_server_seq: oldest.unwrap_or(0).max(0) as u64,
            newest_server_seq: newest.unwrap_or(0).max(0) as u64,
            snapshot_count: snapshot_count.max(0) as u64,
            namespaces: namespace_rows
                .into_iter()
                .map(
                    |(namespace, op_count, ciphertext_bytes)| NamespaceSyncStats {
                        namespace,
                        op_count: op_count.max(0) as u64,
                        ciphertext_bytes: ciphertext_bytes.max(0) as u64,
                    },
                )
                .collect(),
        })
    }

    pub async fn create_jam_room(
        &self,
        host_user_id: Uuid,
        invite_code: &str,
        name: &str,
        policy: i16,
        state: &StoredJamState,
    ) -> Result<JamRoomRow, DbError> {
        let id = Uuid::new_v4();
        let state_json = serde_json::to_value(state).unwrap_or_default();
        let row = sqlx::query_as::<_, JamRoomRow>(
            r#"
            INSERT INTO jam_rooms (id, invite_code, name, host_user_id, policy, state_json)
            VALUES ($1, $2, $3, $4, $5, $6)
            RETURNING id, invite_code, name, host_user_id, policy, state_json, created_at
            "#,
        )
        .bind(id)
        .bind(invite_code)
        .bind(name)
        .bind(host_user_id)
        .bind(policy)
        .bind(state_json)
        .fetch_one(&self.pool)
        .await?;
        Ok(row)
    }

    pub async fn get_jam_room_by_id(&self, room_id: Uuid) -> Result<Option<JamRoomRow>, DbError> {
        let row = sqlx::query_as::<_, JamRoomRow>(
            r#"
            SELECT id, invite_code, name, host_user_id, policy, state_json, created_at
            FROM jam_rooms
            WHERE id = $1
            "#,
        )
        .bind(room_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    pub async fn get_jam_room_by_code(
        &self,
        invite_code: &str,
    ) -> Result<Option<JamRoomRow>, DbError> {
        let row = sqlx::query_as::<_, JamRoomRow>(
            r#"
            SELECT id, invite_code, name, host_user_id, policy, state_json, created_at
            FROM jam_rooms
            WHERE UPPER(invite_code) = UPPER($1)
            "#,
        )
        .bind(invite_code.trim())
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    pub async fn update_jam_room_state(
        &self,
        room_id: Uuid,
        state: &StoredJamState,
    ) -> Result<(), DbError> {
        let state_json = serde_json::to_value(state).unwrap_or_default();
        sqlx::query("UPDATE jam_rooms SET state_json = $2, updated_at = NOW() WHERE id = $1")
            .bind(room_id)
            .bind(state_json)
            .execute(&self.pool)
            .await?;
        Ok(())
    }
}

pub fn normalize_email(raw: &str) -> String {
    raw.trim().to_ascii_lowercase()
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;

    #[test]
    fn normalizes_emails_consistently() {
        assert_eq!(normalize_email("  Alice@Example.COM "), "alice@example.com");
    }

    /// Connects to `KOPUZER_TEST_DATABASE_URL`; tests that need PostgreSQL
    /// skip when it is unset.
    pub(crate) async fn test_db() -> Option<Database> {
        let url = std::env::var("KOPUZER_TEST_DATABASE_URL").ok()?;
        let db = Database::connect(&url)
            .await
            .expect("connect test database");
        db.migrate().await.expect("migrate test database");
        Some(db)
    }

    pub(crate) async fn test_user(db: &Database) -> Uuid {
        db.create_user_with_password(&format!("{}@test.invalid", Uuid::new_v4()), "x", "")
            .await
            .expect("create test user")
            .id
    }

    fn op(client_seq: i64) -> NewSyncOp {
        NewSyncOp {
            client_seq,
            hlc_ms: client_seq,
            namespace: "favorites".into(),
            ciphertext: vec![1],
            nonce: vec![2],
            key_version: 1,
        }
    }

    fn op_with(namespace: &str, client_seq: i64, ciphertext_len: usize) -> NewSyncOp {
        NewSyncOp {
            client_seq,
            hlc_ms: client_seq,
            namespace: namespace.into(),
            ciphertext: vec![7; ciphertext_len],
            nonce: vec![2],
            key_version: 1,
        }
    }

    #[tokio::test]
    async fn a_reader_following_the_cursor_sees_every_concurrent_push() {
        let Some(db) = test_db().await else { return };
        let user = test_user(&db).await;
        let writers: Vec<_> = (0..8)
            .map(|device| {
                let db = db.clone();
                tokio::spawn(async move {
                    for seq in 0..40 {
                        db.push_sync_ops(user, &format!("device-{device}"), &[op(seq)])
                            .await
                            .unwrap();
                    }
                })
            })
            .collect();

        let mut cursor = 0;
        let mut seen = std::collections::HashSet::new();
        let mut follow = async |cursor: &mut i64| loop {
            let (rows, latest, has_more) = db.pull_sync_ops(user, *cursor, None, 7).await.unwrap();
            for row in &rows {
                seen.insert(row.server_seq);
                *cursor = (*cursor).max(row.server_seq);
            }
            if !has_more {
                *cursor = (*cursor).max(latest);
                return;
            }
        };
        while !writers.iter().all(|w| w.is_finished()) {
            follow(&mut cursor).await;
        }
        for writer in writers {
            writer.await.unwrap();
        }
        follow(&mut cursor).await;
        assert_eq!(seen.len(), 8 * 40);
    }

    fn snapshot<'a>(
        user_id: Uuid,
        device_id: &'a str,
        kind: &'a str,
        payload: &'a [u8],
    ) -> NewSyncSnapshot<'a> {
        NewSyncSnapshot {
            user_id,
            device_id,
            kind,
            through_server_seq: 1,
            ciphertext: payload,
            nonce: &[2],
            key_version: 1,
            namespaces: Vec::new(),
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn snapshot_covering<'a>(
        user_id: Uuid,
        device_id: &'a str,
        kind: &'a str,
        payload: &'a [u8],
        through_server_seq: i64,
        namespaces: &[&str],
    ) -> NewSyncSnapshot<'a> {
        NewSyncSnapshot {
            user_id,
            device_id,
            kind,
            through_server_seq,
            ciphertext: payload,
            nonce: &[2],
            key_version: 1,
            namespaces: namespaces.iter().map(|ns| (*ns).to_string()).collect(),
        }
    }

    #[tokio::test]
    async fn conditional_snapshot_write_with_matching_timestamp_succeeds() {
        let Some(db) = test_db().await else { return };
        let user = test_user(&db).await;
        let first = db
            .put_snapshot(&snapshot(user, "phone", "profile", &[1]))
            .await
            .unwrap();
        let expected = first.updated_at.timestamp_millis() as u64;

        let second = db
            .put_snapshot_conditional(&snapshot(user, "desktop", "profile", &[9]), Some(expected))
            .await
            .unwrap();

        assert_eq!(second.ciphertext, vec![9]);
        assert_eq!(second.device_id, "desktop");
        assert!(second.updated_at.timestamp_millis() as u64 > expected);
    }

    #[tokio::test]
    async fn conditional_snapshot_write_with_stale_timestamp_conflicts() {
        let Some(db) = test_db().await else { return };
        let user = test_user(&db).await;
        let first = db
            .put_snapshot(&snapshot(user, "phone", "profile", &[1]))
            .await
            .unwrap();
        let stale = first.updated_at.timestamp_millis() as u64 - 1;

        let result = db
            .put_snapshot_conditional(&snapshot(user, "desktop", "profile", &[9]), Some(stale))
            .await;

        assert!(matches!(result, Err(DbError::SnapshotConflict)));
        let stored = db.get_snapshot(user, "profile").await.unwrap().unwrap();
        assert_eq!(stored.ciphertext, vec![1]);
    }

    #[tokio::test]
    async fn conditional_snapshot_write_without_existing_snapshot_conflicts() {
        let Some(db) = test_db().await else { return };
        let user = test_user(&db).await;

        let result = db
            .put_snapshot_conditional(&snapshot(user, "phone", "profile", &[1]), Some(0))
            .await;

        assert!(matches!(result, Err(DbError::SnapshotConflict)));
        assert!(db.get_snapshot(user, "profile").await.unwrap().is_none());
    }

    #[tokio::test]
    async fn unconditional_snapshot_write_still_overwrites() {
        let Some(db) = test_db().await else { return };
        let user = test_user(&db).await;
        db.put_snapshot(&snapshot(user, "phone", "profile", &[1]))
            .await
            .unwrap();

        let second = db
            .put_snapshot(&snapshot(user, "desktop", "profile", &[9]))
            .await
            .unwrap();

        assert_eq!(second.ciphertext, vec![9]);
        let stored = db.get_snapshot(user, "profile").await.unwrap().unwrap();
        assert_eq!(stored.ciphertext, vec![9]);
    }

    #[tokio::test]
    async fn unconditional_write_invalidates_a_held_timestamp() {
        let Some(db) = test_db().await else { return };
        let user = test_user(&db).await;
        let first = db
            .put_snapshot(&snapshot(user, "phone", "profile", &[1]))
            .await
            .unwrap();
        let held = first.updated_at.timestamp_millis() as u64;

        // Back-to-back overwrites can land in the same millisecond; each must
        // still move the timestamp so a client holding `held` is rejected.
        for payload in [[2u8], [3u8], [4u8]] {
            let next = db
                .put_snapshot(&snapshot(user, "desktop", "profile", &payload))
                .await
                .unwrap();
            assert!(next.updated_at.timestamp_millis() as u64 > held);
        }

        let stale = db
            .put_snapshot_conditional(&snapshot(user, "phone", "profile", &[9]), Some(held))
            .await;
        assert!(matches!(stale, Err(DbError::SnapshotConflict)));
        let stored = db.get_snapshot(user, "profile").await.unwrap().unwrap();
        assert_eq!(stored.ciphertext, vec![4]);
    }

    #[tokio::test]
    async fn concurrent_conditional_snapshot_writers_have_one_winner() {
        let Some(db) = test_db().await else { return };
        let user = test_user(&db).await;
        let first = db
            .put_snapshot(&snapshot(user, "phone", "profile", &[1]))
            .await
            .unwrap();
        let expected = first.updated_at.timestamp_millis() as u64;

        let spawn_writer = |device: &'static str, payload: &'static [u8]| {
            let db = db.clone();
            tokio::spawn(async move {
                db.put_snapshot_conditional(
                    &snapshot(user, device, "profile", payload),
                    Some(expected),
                )
                .await
            })
        };
        let (left, right) =
            tokio::join!(spawn_writer("phone", &[7]), spawn_writer("desktop", &[8]));
        let results = [left.unwrap(), right.unwrap()];

        let winners = results.iter().filter(|r| r.is_ok()).count();
        let conflicts = results
            .iter()
            .filter(|r| matches!(r, Err(DbError::SnapshotConflict)))
            .count();
        assert_eq!(winners, 1);
        assert_eq!(conflicts, 1);
    }

    #[tokio::test]
    async fn snapshot_namespaces_persist_through_conditional_writes() {
        let Some(db) = test_db().await else { return };
        let user = test_user(&db).await;

        let first = db
            .put_snapshot(&snapshot_covering(
                user,
                "phone",
                "compact",
                &[1],
                5,
                &["favorites", "listens"],
            ))
            .await
            .unwrap();
        assert_eq!(first.namespaces, vec!["favorites", "listens"]);
        assert_eq!(first.through_server_seq, 5);
        let stored = db.get_snapshot(user, "compact").await.unwrap().unwrap();
        assert_eq!(stored.namespaces, vec!["favorites", "listens"]);

        let expected = first.updated_at.timestamp_millis() as u64;
        let updated = db
            .put_snapshot_conditional(
                &snapshot_covering(user, "desktop", "compact", &[9], 7, &["favorites"]),
                Some(expected),
            )
            .await
            .unwrap();
        assert_eq!(updated.namespaces, vec!["favorites"]);
        assert_eq!(updated.through_server_seq, 7);
        let stored = db.get_snapshot(user, "compact").await.unwrap().unwrap();
        assert_eq!(stored.namespaces, vec!["favorites"]);
    }

    #[tokio::test]
    async fn prune_deletes_only_covered_namespaces_at_or_below_through() {
        let Some(db) = test_db().await else { return };
        let user = test_user(&db).await;
        let batch = vec![
            op_with("favorites", 1, 10),
            op_with("listens", 2, 20),
            op_with("play_counts", 3, 30),
            op_with("favorites", 4, 40),
            op_with("listens", 5, 50),
            op_with("play_counts", 6, 60),
            op_with("favorites", 7, 70),
            op_with("listens", 8, 80),
        ];
        let (rows, _, _) = db.push_sync_ops(user, "phone", &batch).await.unwrap();
        let seq = |client_seq: i64| {
            rows.iter()
                .find(|row| row.client_seq == client_seq)
                .unwrap()
                .server_seq
        };
        db.put_snapshot(&snapshot_covering(
            user,
            "phone",
            "compact",
            &[1],
            seq(5),
            &["favorites", "listens"],
        ))
        .await
        .unwrap();

        let favorites_only = db
            .prune_sync_ops(user, "compact", &["favorites".to_string()], 0)
            .await
            .unwrap();
        assert_eq!(favorites_only.deleted_count, 2);
        assert_eq!(favorites_only.deleted_bytes, 50);
        assert_eq!(favorites_only.remaining_count, 6);
        assert_eq!(favorites_only.highest_server_seq, seq(8) as u64);

        let rest = db.prune_sync_ops(user, "compact", &[], 0).await.unwrap();
        assert_eq!(rest.deleted_count, 2);
        assert_eq!(rest.deleted_bytes, 70);
        assert_eq!(rest.remaining_count, 4);
        assert_eq!(rest.highest_server_seq, seq(8) as u64);

        // Pulling from 0 is now rejected (ops below the marks are gone), so
        // read what survived straight from the table.
        let kept: Vec<(i64, String)> = sqlx::query_as(
            "SELECT client_seq, namespace FROM sync_ops WHERE user_id = $1 ORDER BY server_seq",
        )
        .bind(user)
        .fetch_all(&db.pool)
        .await
        .unwrap();
        assert!(matches!(
            db.pull_sync_ops(user, 0, None, 100).await,
            Err(DbError::CursorPruned { .. })
        ));
        assert_eq!(
            kept,
            vec![
                (3, "play_counts".to_string()),
                (6, "play_counts".to_string()),
                (7, "favorites".to_string()),
                (8, "listens".to_string()),
            ]
        );
    }

    #[tokio::test]
    async fn prune_respects_requested_through_and_reports_empty_log() {
        let Some(db) = test_db().await else { return };
        let user = test_user(&db).await;
        let batch = vec![
            op_with("favorites", 1, 10),
            op_with("favorites", 2, 20),
            op_with("favorites", 3, 30),
        ];
        let (rows, _, _) = db.push_sync_ops(user, "phone", &batch).await.unwrap();
        let seq = |client_seq: i64| {
            rows.iter()
                .find(|row| row.client_seq == client_seq)
                .unwrap()
                .server_seq
        };
        db.put_snapshot(&snapshot_covering(
            user,
            "phone",
            "compact",
            &[1],
            seq(3),
            &["favorites"],
        ))
        .await
        .unwrap();

        let pruned = db
            .prune_sync_ops(user, "compact", &["favorites".to_string()], seq(2))
            .await
            .unwrap();
        assert_eq!(pruned.deleted_count, 2);
        assert_eq!(pruned.deleted_bytes, 30);
        assert_eq!(pruned.remaining_count, 1);
        assert_eq!(pruned.highest_server_seq, seq(3) as u64);

        let all = db.prune_sync_ops(user, "compact", &[], 0).await.unwrap();
        assert_eq!(all.deleted_count, 1);
        assert_eq!(all.deleted_bytes, 30);
        assert_eq!(all.remaining_count, 0);
        // The log is empty, but the cursor high-water mark must not regress.
        assert_eq!(all.highest_server_seq, seq(3) as u64);
        let (rows, latest, has_more) = db.pull_sync_ops(user, seq(3), None, 10).await.unwrap();
        assert!(rows.is_empty() && !has_more);
        assert_eq!(latest, seq(3));
    }

    #[tokio::test]
    async fn pulls_behind_a_pruned_range_are_rejected() {
        let Some(db) = test_db().await else { return };
        let user = test_user(&db).await;
        let batch = vec![
            op_with("favorites", 1, 10),
            op_with("listens", 2, 10),
            op_with("favorites", 3, 10),
            op_with("listens", 4, 10),
        ];
        let (rows, _, _) = db.push_sync_ops(user, "phone", &batch).await.unwrap();
        let seq = |client_seq: i64| {
            rows.iter()
                .find(|row| row.client_seq == client_seq)
                .unwrap()
                .server_seq
        };
        db.put_snapshot(&snapshot_covering(
            user,
            "phone",
            "compact",
            &[1],
            seq(4),
            &["favorites"],
        ))
        .await
        .unwrap();
        db.prune_sync_ops(user, "compact", &[], 0).await.unwrap();

        // The highest pruned favorites op is seq(3): any cursor below it
        // would miss ops, whether it pulls everything or only favorites.
        for ns in [None, Some("favorites")] {
            let err = db.pull_sync_ops(user, seq(2), ns, 10).await.unwrap_err();
            assert!(matches!(
                err,
                DbError::CursorPruned { since, pruned_through }
                    if since == seq(2) && pruned_through == seq(3)
            ));
        }
        // listens was not pruned, so a listens-only pull from 0 is fine.
        let (listens, _, _) = db
            .pull_sync_ops(user, 0, Some("listens"), 10)
            .await
            .unwrap();
        assert_eq!(listens.len(), 2);
        // A cursor at the mark resumes normally.
        let (rest, latest, _) = db.pull_sync_ops(user, seq(3), None, 10).await.unwrap();
        assert_eq!(
            rest.iter().map(|r| r.client_seq).collect::<Vec<_>>(),
            vec![4]
        );
        assert_eq!(latest, seq(4));
    }

    #[tokio::test]
    async fn prune_rejects_invalid_snapshot_state() {
        let Some(db) = test_db().await else { return };
        let user = test_user(&db).await;

        let missing = db
            .prune_sync_ops(user, "compact", &[], 0)
            .await
            .unwrap_err();
        assert!(matches!(missing, DbError::SnapshotNotFound));

        db.put_snapshot(&snapshot_covering(user, "phone", "empty", &[1], 5, &[]))
            .await
            .unwrap();
        let empty = db.prune_sync_ops(user, "empty", &[], 0).await.unwrap_err();
        assert!(matches!(empty, DbError::SnapshotNoNamespaces));

        db.put_snapshot(&snapshot_covering(
            user,
            "phone",
            "zero",
            &[1],
            0,
            &["favorites"],
        ))
        .await
        .unwrap();
        let zero = db.prune_sync_ops(user, "zero", &[], 0).await.unwrap_err();
        assert!(matches!(zero, DbError::SnapshotInvalidThrough));

        db.put_snapshot(&snapshot_covering(
            user,
            "phone",
            "covered",
            &[1],
            5,
            &["favorites"],
        ))
        .await
        .unwrap();
        let uncovered = db
            .prune_sync_ops(user, "covered", &["listens".to_string()], 0)
            .await
            .unwrap_err();
        assert!(matches!(
            uncovered,
            DbError::SnapshotNamespaceNotCovered(namespace) if namespace == "listens"
        ));
        let beyond = db
            .prune_sync_ops(user, "covered", &["favorites".to_string()], 6)
            .await
            .unwrap_err();
        assert!(matches!(beyond, DbError::SnapshotThroughExceeded));
    }

    #[tokio::test]
    async fn sync_stats_reports_counts_bytes_sequences_and_namespaces() {
        let Some(db) = test_db().await else { return };
        let user = test_user(&db).await;

        let empty = db.sync_stats(user).await.unwrap();
        assert_eq!(empty.op_count, 0);
        assert_eq!(empty.total_ciphertext_bytes, 0);
        assert_eq!(empty.oldest_server_seq, 0);
        assert_eq!(empty.newest_server_seq, 0);
        assert_eq!(empty.snapshot_count, 0);
        assert!(empty.namespaces.is_empty());

        let batch = vec![
            op_with("favorites", 1, 10),
            op_with("listens", 2, 25),
            op_with("favorites", 3, 15),
        ];
        let (rows, _, _) = db.push_sync_ops(user, "phone", &batch).await.unwrap();
        let oldest = rows.first().unwrap().server_seq;
        let newest = rows.last().unwrap().server_seq;
        db.put_snapshot(&snapshot_covering(
            user,
            "phone",
            "compact",
            &[1],
            newest,
            &["favorites"],
        ))
        .await
        .unwrap();

        let stats = db.sync_stats(user).await.unwrap();
        assert_eq!(stats.op_count, 3);
        assert_eq!(stats.total_ciphertext_bytes, 50);
        assert_eq!(stats.oldest_server_seq, oldest as u64);
        assert_eq!(stats.newest_server_seq, newest as u64);
        assert_eq!(stats.snapshot_count, 1);
        assert_eq!(
            stats.namespaces,
            vec![
                NamespaceSyncStats {
                    namespace: "favorites".into(),
                    op_count: 2,
                    ciphertext_bytes: 25,
                },
                NamespaceSyncStats {
                    namespace: "listens".into(),
                    op_count: 1,
                    ciphertext_bytes: 25,
                },
            ]
        );
    }
}
