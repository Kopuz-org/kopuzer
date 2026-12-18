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
    #[error("backup limit of {0} per user reached")]
    BackupQuotaExceeded(i64),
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
}

#[derive(Debug, Clone, FromRow)]
pub struct BackupMetaRow {
    pub id: Uuid,
    pub device_id: String,
    pub label: String,
    pub schema_version: i32,
    pub size_bytes: i64,
    pub key_version: i32,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, FromRow)]
pub struct BackupRow {
    pub id: Uuid,
    pub user_id: Uuid,
    pub device_id: String,
    pub label: String,
    pub schema_version: i32,
    pub ciphertext: Vec<u8>,
    pub nonce: Vec<u8>,
    pub key_version: i32,
    pub size_bytes: i64,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct NewBackup<'a> {
    pub user_id: Uuid,
    pub device_id: &'a str,
    pub label: &'a str,
    pub schema_version: i32,
    pub ciphertext: &'a [u8],
    pub nonce: &'a [u8],
    pub key_version: i32,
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

        let highest: Option<i64> =
            sqlx::query_scalar("SELECT MAX(server_seq) FROM sync_ops WHERE user_id = $1")
                .bind(user_id)
                .fetch_one(&mut *tx)
                .await?;
        tx.commit().await?;
        Ok((inserted, deduplicated, highest.unwrap_or(0)))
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
        let mut rows = if let Some(ns) = namespace.filter(|s| !s.is_empty()) {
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
        let latest: Option<i64> =
            sqlx::query_scalar("SELECT MAX(server_seq) FROM sync_ops WHERE user_id = $1")
                .bind(user_id)
                .fetch_one(&mut *tx)
                .await?;
        tx.commit().await?;

        Ok((rows, latest.unwrap_or(0), has_more))
    }

    pub async fn put_snapshot(
        &self,
        snap: &NewSyncSnapshot<'_>,
    ) -> Result<SyncSnapshotRow, DbError> {
        let row = sqlx::query_as::<_, SyncSnapshotRow>(
            r#"
            INSERT INTO sync_snapshots (user_id, kind, device_id, through_server_seq, ciphertext, nonce, key_version, updated_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, NOW())
            ON CONFLICT (user_id, kind) DO UPDATE
            SET device_id = EXCLUDED.device_id,
                through_server_seq = EXCLUDED.through_server_seq,
                ciphertext = EXCLUDED.ciphertext,
                nonce = EXCLUDED.nonce,
                key_version = EXCLUDED.key_version,
                updated_at = NOW()
            RETURNING user_id, kind, device_id, through_server_seq, ciphertext, nonce, key_version, updated_at
            "#,
        )
        .bind(snap.user_id)
        .bind(snap.kind)
        .bind(snap.device_id)
        .bind(snap.through_server_seq)
        .bind(snap.ciphertext)
        .bind(snap.nonce)
        .bind(snap.key_version)
        .fetch_one(&self.pool)
        .await?;
        Ok(row)
    }

    pub async fn get_snapshot(
        &self,
        user_id: Uuid,
        kind: &str,
    ) -> Result<Option<SyncSnapshotRow>, DbError> {
        let row = sqlx::query_as::<_, SyncSnapshotRow>(
            r#"
            SELECT user_id, kind, device_id, through_server_seq, ciphertext, nonce, key_version, updated_at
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

    /// Store an encrypted backup and trim older backups for the same device so
    /// only the newest `max_per_device` remain. If the user would then hold
    /// more than `max_per_user` backups across all devices, nothing is stored
    /// and `BackupQuotaExceeded` is returned. Runs in one transaction.
    pub async fn upload_backup(
        &self,
        backup: &NewBackup<'_>,
        max_per_device: i64,
        max_per_user: i64,
    ) -> Result<BackupMetaRow, DbError> {
        let max_per_device = max_per_device.max(1);
        let max_per_user = max_per_user.max(1);
        let mut tx = self.pool.begin().await?;
        // Serialize uploads per user so concurrent uploads cannot both observe
        // the same row counts and skip trimming or the per-user limit.
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended('backup:' || $1::text, 0))")
            .bind(backup.user_id)
            .execute(&mut *tx)
            .await?;

        let size_bytes = i64::try_from(backup.ciphertext.len()).unwrap_or(i64::MAX);
        let row = sqlx::query_as::<_, BackupMetaRow>(
            r#"
            INSERT INTO encrypted_backups (id, user_id, device_id, label, schema_version, ciphertext, nonce, key_version, size_bytes)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9)
            RETURNING id, device_id, label, schema_version, size_bytes, key_version, created_at
            "#,
        )
        .bind(Uuid::new_v4())
        .bind(backup.user_id)
        .bind(backup.device_id)
        .bind(backup.label)
        .bind(backup.schema_version)
        .bind(backup.ciphertext)
        .bind(backup.nonce)
        .bind(backup.key_version)
        .bind(size_bytes)
        .fetch_one(&mut *tx)
        .await?;

        sqlx::query(
            r#"
            DELETE FROM encrypted_backups
            WHERE id IN (
                SELECT id
                FROM encrypted_backups
                WHERE user_id = $1 AND device_id = $2
                ORDER BY created_at DESC, id DESC
                OFFSET $3
            )
            "#,
        )
        .bind(backup.user_id)
        .bind(backup.device_id)
        .bind(max_per_device)
        .execute(&mut *tx)
        .await?;

        let total: i64 =
            sqlx::query_scalar("SELECT COUNT(*)::bigint FROM encrypted_backups WHERE user_id = $1")
                .bind(backup.user_id)
                .fetch_one(&mut *tx)
                .await?;
        if total > max_per_user {
            tx.rollback().await?;
            return Err(DbError::BackupQuotaExceeded(max_per_user));
        }

        tx.commit().await?;
        Ok(row)
    }

    pub async fn list_backups(
        &self,
        user_id: Uuid,
        device_id: Option<&str>,
    ) -> Result<Vec<BackupMetaRow>, DbError> {
        let rows = if let Some(device_id) = device_id.filter(|s| !s.trim().is_empty()) {
            sqlx::query_as::<_, BackupMetaRow>(
                r#"
                SELECT id, device_id, label, schema_version, size_bytes, key_version, created_at
                FROM encrypted_backups
                WHERE user_id = $1 AND device_id = $2
                ORDER BY created_at DESC, id DESC
                "#,
            )
            .bind(user_id)
            .bind(device_id)
            .fetch_all(&self.pool)
            .await?
        } else {
            sqlx::query_as::<_, BackupMetaRow>(
                r#"
                SELECT id, device_id, label, schema_version, size_bytes, key_version, created_at
                FROM encrypted_backups
                WHERE user_id = $1
                ORDER BY created_at DESC, id DESC
                "#,
            )
            .bind(user_id)
            .fetch_all(&self.pool)
            .await?
        };
        Ok(rows)
    }

    pub async fn get_backup(
        &self,
        user_id: Uuid,
        backup_id: Uuid,
    ) -> Result<Option<BackupRow>, DbError> {
        let row = sqlx::query_as::<_, BackupRow>(
            r#"
            SELECT id, user_id, device_id, label, schema_version, ciphertext, nonce, key_version, size_bytes, created_at
            FROM encrypted_backups
            WHERE id = $1 AND user_id = $2
            "#,
        )
        .bind(backup_id)
        .bind(user_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    pub async fn delete_backup(&self, user_id: Uuid, backup_id: Uuid) -> Result<bool, DbError> {
        let result = sqlx::query("DELETE FROM encrypted_backups WHERE id = $1 AND user_id = $2")
            .bind(backup_id)
            .bind(user_id)
            .execute(&self.pool)
            .await?;
        Ok(result.rows_affected() > 0)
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
}
