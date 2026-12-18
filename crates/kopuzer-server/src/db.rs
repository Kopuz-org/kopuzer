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
    #[error("{0}")]
    NotFoundMessage(String),
    #[error("{0}")]
    InvalidArgument(String),
    #[error("{0}")]
    Conflict(String),
    #[error("{0}")]
    Precondition(String),
    #[error("{0}")]
    PermissionDenied(String),
    #[error("{0}")]
    QuotaExceeded(String),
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
pub struct JamRoomRow {
    pub id: Uuid,
    pub invite_code: String,
    pub name: String,
    pub host_user_id: Uuid,
    pub policy: i16,
    pub is_public: bool,
    pub state_json: serde_json::Value,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, FromRow)]
pub struct PublicJamRoomRow {
    pub id: Uuid,
    pub invite_code: String,
    pub name: String,
    pub host_user_id: Uuid,
    pub host_display_name: String,
    pub policy: i16,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, Copy, Default, FromRow)]
pub struct PrivacySettingsRow {
    pub discoverable: bool,
    pub share_now_playing: bool,
    pub allow_friend_requests: bool,
}

#[derive(Debug, Clone, FromRow)]
pub struct ProfileSearchRow {
    pub id: Uuid,
    pub display_name: String,
    pub avatar_url: String,
    pub relationship: String,
}

#[derive(Debug, Clone, FromRow)]
pub struct FriendshipRow {
    pub user_low: Uuid,
    pub user_high: Uuid,
    pub requested_by: Uuid,
    pub status: String,
    pub created_at: DateTime<Utc>,
    pub responded_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Clone, FromRow)]
pub struct FriendshipViewRow {
    pub other_user_id: Uuid,
    pub display_name: String,
    pub avatar_url: String,
    pub status: String,
    pub requested_by: Uuid,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct NewNowPlaying {
    pub source: String,
    pub track_key: String,
    pub title: String,
    pub artist: String,
    pub album: String,
    pub position_ms: i64,
    pub playing: bool,
}

#[derive(Debug, Clone, FromRow)]
pub struct NowPlayingRow {
    pub user_id: Uuid,
    pub source: String,
    pub track_key: String,
    pub title: String,
    pub artist: String,
    pub album: String,
    pub position_ms: i64,
    pub playing: bool,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct NewPlaylistShare<'a> {
    pub token: &'a str,
    pub owner_user_id: Uuid,
    pub title: &'a str,
    pub ciphertext: &'a [u8],
    pub nonce: &'a [u8],
    pub key_version: i32,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, Clone, FromRow)]
pub struct PlaylistShareRow {
    pub token: String,
    pub owner_user_id: Uuid,
    pub title: String,
    pub ciphertext: Vec<u8>,
    pub nonce: Vec<u8>,
    pub key_version: i32,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
    pub revoked_at: Option<DateTime<Utc>>,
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

    #[cfg(test)]
    pub(crate) fn test_pool(&self) -> &PgPool {
        &self.pool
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

    pub async fn create_jam_room(
        &self,
        host_user_id: Uuid,
        invite_code: &str,
        name: &str,
        policy: i16,
        is_public: bool,
        state: &StoredJamState,
    ) -> Result<JamRoomRow, DbError> {
        let id = Uuid::new_v4();
        let state_json = serde_json::to_value(state).unwrap_or_default();
        let row = sqlx::query_as::<_, JamRoomRow>(
            r#"
            INSERT INTO jam_rooms (id, invite_code, name, host_user_id, policy, is_public, state_json)
            VALUES ($1, $2, $3, $4, $5, $6, $7)
            RETURNING id, invite_code, name, host_user_id, policy, is_public, state_json, created_at
            "#,
        )
        .bind(id)
        .bind(invite_code)
        .bind(name)
        .bind(host_user_id)
        .bind(policy)
        .bind(is_public)
        .bind(state_json)
        .fetch_one(&self.pool)
        .await?;
        Ok(row)
    }

    pub async fn get_jam_room_by_id(&self, room_id: Uuid) -> Result<Option<JamRoomRow>, DbError> {
        let row = sqlx::query_as::<_, JamRoomRow>(
            r#"
            SELECT id, invite_code, name, host_user_id, policy, is_public, state_json, created_at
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
            SELECT id, invite_code, name, host_user_id, policy, is_public, state_json, created_at
            FROM jam_rooms
            WHERE UPPER(invite_code) = UPPER($1)
            "#,
        )
        .bind(invite_code.trim())
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    pub async fn list_public_jam_rooms(
        &self,
        limit: i64,
    ) -> Result<Vec<PublicJamRoomRow>, DbError> {
        let rows = sqlx::query_as::<_, PublicJamRoomRow>(
            r#"
            SELECT j.id, j.invite_code, j.name, j.host_user_id,
                   u.display_name AS host_display_name, j.policy, j.created_at
            FROM jam_rooms j
            JOIN users u ON u.id = j.host_user_id
            WHERE j.is_public = TRUE
            ORDER BY j.created_at DESC, j.id DESC
            LIMIT $1
            "#,
        )
        .bind(limit.clamp(1, 500))
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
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

    pub async fn get_privacy_settings(&self, user_id: Uuid) -> Result<PrivacySettingsRow, DbError> {
        let row = sqlx::query_as::<_, PrivacySettingsRow>(
            r#"
            SELECT discoverable, share_now_playing, allow_friend_requests
            FROM social_privacy_settings
            WHERE user_id = $1
            "#,
        )
        .bind(user_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row.unwrap_or_default())
    }

    pub async fn update_privacy_settings(
        &self,
        user_id: Uuid,
        settings: &PrivacySettingsRow,
    ) -> Result<PrivacySettingsRow, DbError> {
        let row = sqlx::query_as::<_, PrivacySettingsRow>(
            r#"
            INSERT INTO social_privacy_settings
                (user_id, discoverable, share_now_playing, allow_friend_requests, updated_at)
            VALUES ($1, $2, $3, $4, NOW())
            ON CONFLICT (user_id) DO UPDATE
            SET discoverable = EXCLUDED.discoverable,
                share_now_playing = EXCLUDED.share_now_playing,
                allow_friend_requests = EXCLUDED.allow_friend_requests,
                updated_at = NOW()
            RETURNING discoverable, share_now_playing, allow_friend_requests
            "#,
        )
        .bind(user_id)
        .bind(settings.discoverable)
        .bind(settings.share_now_playing)
        .bind(settings.allow_friend_requests)
        .fetch_one(&self.pool)
        .await?;
        Ok(row)
    }

    pub async fn search_discoverable_profiles(
        &self,
        caller_id: Uuid,
        query: &str,
    ) -> Result<Vec<ProfileSearchRow>, DbError> {
        let trimmed = query.trim();
        if trimmed.is_empty() {
            return Ok(Vec::new());
        }
        let pattern = format!("%{}%", escape_like(trimmed));
        let email = looks_like_email(trimmed).then_some(trimmed);
        let rows = sqlx::query_as::<_, ProfileSearchRow>(
            r#"
            SELECT u.id, u.display_name, u.avatar_url,
                   CASE
                       WHEN f.status = 'accepted' THEN 'friend'
                       WHEN f.status = 'pending' AND f.requested_by = $1 THEN 'outgoing_request'
                       WHEN f.status = 'pending' THEN 'incoming_request'
                       ELSE 'none'
                   END AS relationship
            FROM users u
            JOIN social_privacy_settings p
              ON p.user_id = u.id AND p.discoverable = TRUE
            LEFT JOIN friendships f
              ON (f.user_low = $1 AND f.user_high = u.id)
              OR (f.user_high = $1 AND f.user_low = u.id)
            WHERE u.id <> $1
              AND (
                  u.display_name ILIKE $2 ESCAPE '\'
                  OR ($3::text IS NOT NULL AND LOWER(u.email) = LOWER($3))
              )
            ORDER BY u.display_name ASC, u.id ASC
            LIMIT 20
            "#,
        )
        .bind(caller_id)
        .bind(&pattern)
        .bind(email)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

    pub async fn send_friend_request(
        &self,
        caller_id: Uuid,
        target_id: Uuid,
    ) -> Result<FriendshipRow, DbError> {
        if caller_id == target_id {
            return Err(DbError::InvalidArgument(
                "cannot send a friend request to yourself".into(),
            ));
        }
        let mut tx = self.pool.begin().await?;
        let target: Option<(bool, bool)> = sqlx::query_as(
            r#"
            SELECT COALESCE(p.discoverable, FALSE), COALESCE(p.allow_friend_requests, FALSE)
            FROM users u
            LEFT JOIN social_privacy_settings p ON p.user_id = u.id
            WHERE u.id = $1
            "#,
        )
        .bind(target_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some((discoverable, allow_friend_requests)) = target else {
            return Err(DbError::NotFoundMessage("user not found".into()));
        };
        if !discoverable || !allow_friend_requests {
            return Err(DbError::Precondition(
                "target does not accept friend requests".into(),
            ));
        }

        let (low, high) = ordered_pair(caller_id, target_id);
        let existing = sqlx::query_as::<_, FriendshipRow>(
            r#"
            SELECT user_low, user_high, requested_by, status, created_at, responded_at
            FROM friendships
            WHERE user_low = $1 AND user_high = $2
            "#,
        )
        .bind(low)
        .bind(high)
        .fetch_optional(&mut *tx)
        .await?;
        if let Some(row) = existing {
            return match row.status.as_str() {
                "accepted" => Err(DbError::Conflict("already friends".into())),
                _ if row.requested_by == caller_id => {
                    Err(DbError::Conflict("friend request already pending".into()))
                }
                _ => Err(DbError::Conflict(
                    "incoming friend request pending; respond to it instead".into(),
                )),
            };
        }

        let inserted = sqlx::query_as::<_, FriendshipRow>(
            r#"
            INSERT INTO friendships (user_low, user_high, requested_by, status)
            VALUES ($1, $2, $3, 'pending')
            ON CONFLICT (user_low, user_high) DO NOTHING
            RETURNING user_low, user_high, requested_by, status, created_at, responded_at
            "#,
        )
        .bind(low)
        .bind(high)
        .bind(caller_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(row) = inserted else {
            return Err(DbError::Conflict("friend request already exists".into()));
        };
        tx.commit().await?;
        Ok(row)
    }

    pub async fn respond_friend_request(
        &self,
        caller_id: Uuid,
        requester_id: Uuid,
        accept: bool,
    ) -> Result<(FriendshipRow, bool), DbError> {
        if caller_id == requester_id {
            return Err(DbError::InvalidArgument(
                "cannot respond to your own friend request".into(),
            ));
        }
        let (low, high) = ordered_pair(caller_id, requester_id);
        let mut tx = self.pool.begin().await?;
        let existing = sqlx::query_as::<_, FriendshipRow>(
            r#"
            SELECT user_low, user_high, requested_by, status, created_at, responded_at
            FROM friendships
            WHERE user_low = $1 AND user_high = $2
              AND status = 'pending' AND requested_by = $3
            FOR UPDATE
            "#,
        )
        .bind(low)
        .bind(high)
        .bind(requester_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or_else(|| {
            DbError::NotFoundMessage("no pending friend request from that user".into())
        })?;

        let row = if accept {
            sqlx::query_as::<_, FriendshipRow>(
                r#"
                UPDATE friendships
                SET status = 'accepted', responded_at = NOW()
                WHERE user_low = $1 AND user_high = $2
                RETURNING user_low, user_high, requested_by, status, created_at, responded_at
                "#,
            )
            .bind(low)
            .bind(high)
            .fetch_one(&mut *tx)
            .await?
        } else {
            sqlx::query(
                "DELETE FROM friendships WHERE user_low = $1 AND user_high = $2 AND status = 'pending'",
            )
            .bind(low)
            .bind(high)
            .execute(&mut *tx)
            .await?;
            existing
        };
        tx.commit().await?;
        Ok((row, accept))
    }

    pub async fn remove_friend(&self, caller_id: Uuid, friend_id: Uuid) -> Result<bool, DbError> {
        if caller_id == friend_id {
            return Ok(false);
        }
        let (low, high) = ordered_pair(caller_id, friend_id);
        let result = sqlx::query(
            "DELETE FROM friendships WHERE user_low = $1 AND user_high = $2 AND status = 'accepted'",
        )
        .bind(low)
        .bind(high)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() > 0)
    }

    pub async fn list_friends(&self, caller_id: Uuid) -> Result<Vec<FriendshipViewRow>, DbError> {
        let rows = sqlx::query_as::<_, FriendshipViewRow>(
            r#"
            SELECT
                CASE WHEN f.user_low = $1 THEN f.user_high ELSE f.user_low END AS other_user_id,
                u.display_name,
                u.avatar_url,
                f.status,
                f.requested_by,
                f.created_at
            FROM friendships f
            JOIN users u
              ON u.id = CASE WHEN f.user_low = $1 THEN f.user_high ELSE f.user_low END
            WHERE f.status = 'accepted' AND (f.user_low = $1 OR f.user_high = $1)
            ORDER BY u.display_name ASC, f.created_at ASC
            "#,
        )
        .bind(caller_id)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

    pub async fn list_friend_requests(
        &self,
        caller_id: Uuid,
    ) -> Result<(Vec<FriendshipViewRow>, Vec<FriendshipViewRow>), DbError> {
        let incoming = sqlx::query_as::<_, FriendshipViewRow>(
            r#"
            SELECT
                CASE WHEN f.user_low = $1 THEN f.user_high ELSE f.user_low END AS other_user_id,
                u.display_name,
                u.avatar_url,
                f.status,
                f.requested_by,
                f.created_at
            FROM friendships f
            JOIN users u
              ON u.id = CASE WHEN f.user_low = $1 THEN f.user_high ELSE f.user_low END
            WHERE f.status = 'pending' AND f.requested_by <> $1
              AND (f.user_low = $1 OR f.user_high = $1)
            ORDER BY f.created_at DESC
            "#,
        )
        .bind(caller_id)
        .fetch_all(&self.pool)
        .await?;
        let outgoing = sqlx::query_as::<_, FriendshipViewRow>(
            r#"
            SELECT
                CASE WHEN f.user_low = $1 THEN f.user_high ELSE f.user_low END AS other_user_id,
                u.display_name,
                u.avatar_url,
                f.status,
                f.requested_by,
                f.created_at
            FROM friendships f
            JOIN users u
              ON u.id = CASE WHEN f.user_low = $1 THEN f.user_high ELSE f.user_low END
            WHERE f.status = 'pending' AND f.requested_by = $1
              AND (f.user_low = $1 OR f.user_high = $1)
            ORDER BY f.created_at DESC
            "#,
        )
        .bind(caller_id)
        .fetch_all(&self.pool)
        .await?;
        Ok((incoming, outgoing))
    }

    pub async fn is_accepted_friend(&self, a: Uuid, b: Uuid) -> Result<bool, DbError> {
        if a == b {
            return Ok(false);
        }
        let (low, high) = ordered_pair(a, b);
        let exists = sqlx::query_scalar::<_, bool>(
            r#"
            SELECT EXISTS(
                SELECT 1 FROM friendships
                WHERE user_low = $1 AND user_high = $2 AND status = 'accepted'
            )
            "#,
        )
        .bind(low)
        .bind(high)
        .fetch_one(&self.pool)
        .await?;
        Ok(exists)
    }

    pub async fn set_now_playing(
        &self,
        user_id: Uuid,
        item: &NewNowPlaying,
    ) -> Result<(), DbError> {
        let settings = self.get_privacy_settings(user_id).await?;
        if !settings.share_now_playing {
            return Err(DbError::Precondition(
                "enable share_now_playing before updating now playing".into(),
            ));
        }
        sqlx::query(
            r#"
            INSERT INTO social_now_playing
                (user_id, source, track_key, title, artist, album, position_ms, playing, updated_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NOW())
            ON CONFLICT (user_id) DO UPDATE
            SET source = EXCLUDED.source,
                track_key = EXCLUDED.track_key,
                title = EXCLUDED.title,
                artist = EXCLUDED.artist,
                album = EXCLUDED.album,
                position_ms = EXCLUDED.position_ms,
                playing = EXCLUDED.playing,
                updated_at = NOW()
            "#,
        )
        .bind(user_id)
        .bind(&item.source)
        .bind(&item.track_key)
        .bind(&item.title)
        .bind(&item.artist)
        .bind(&item.album)
        .bind(item.position_ms)
        .bind(item.playing)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn clear_now_playing(&self, user_id: Uuid) -> Result<(), DbError> {
        sqlx::query("DELETE FROM social_now_playing WHERE user_id = $1")
            .bind(user_id)
            .execute(&self.pool)
            .await?;
        Ok(())
    }

    pub async fn get_now_playing_for_viewer(
        &self,
        viewer_id: Uuid,
        target_id: Uuid,
        ttl_secs: u64,
    ) -> Result<Option<NowPlayingRow>, DbError> {
        let target_exists =
            sqlx::query_scalar::<_, bool>("SELECT EXISTS(SELECT 1 FROM users WHERE id = $1)")
                .bind(target_id)
                .fetch_one(&self.pool)
                .await?;
        if !target_exists {
            return Err(DbError::NotFoundMessage("user not found".into()));
        }
        if viewer_id != target_id && !self.is_accepted_friend(viewer_id, target_id).await? {
            return Err(DbError::PermissionDenied(
                "can only view now playing for yourself or accepted friends".into(),
            ));
        }
        let settings = self.get_privacy_settings(target_id).await?;
        if !settings.share_now_playing {
            return Ok(None);
        }
        let ttl = i64::try_from(ttl_secs).unwrap_or(i64::MAX);
        let row = sqlx::query_as::<_, NowPlayingRow>(
            r#"
            SELECT user_id, source, track_key, title, artist, album, position_ms, playing, updated_at
            FROM social_now_playing
            WHERE user_id = $1
              AND updated_at > NOW() - ($2::bigint * INTERVAL '1 second')
            "#,
        )
        .bind(target_id)
        .bind(ttl)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    /// Store a share unless the owner already has `max_active` unrevoked,
    /// unexpired shares. The count and insert are one statement; concurrent
    /// creates can overshoot by a few, which is fine for an abuse cap.
    pub async fn create_playlist_share(
        &self,
        share: &NewPlaylistShare<'_>,
        max_active: i64,
    ) -> Result<PlaylistShareRow, DbError> {
        let row = sqlx::query_as::<_, PlaylistShareRow>(
            r#"
            INSERT INTO playlist_shares
                (token, owner_user_id, title, ciphertext, nonce, key_version, expires_at)
            SELECT $1, $2, $3, $4, $5, $6, $7
            WHERE (
                SELECT COUNT(*) FROM playlist_shares
                WHERE owner_user_id = $2 AND revoked_at IS NULL AND expires_at > NOW()
            ) < $8
            RETURNING token, owner_user_id, title, ciphertext, nonce, key_version, created_at, expires_at, revoked_at
            "#,
        )
        .bind(share.token)
        .bind(share.owner_user_id)
        .bind(share.title)
        .bind(share.ciphertext)
        .bind(share.nonce)
        .bind(share.key_version)
        .bind(share.expires_at)
        .bind(max_active)
        .fetch_optional(&self.pool)
        .await?;
        row.ok_or_else(|| {
            DbError::QuotaExceeded(format!(
                "at most {max_active} active playlist shares per user; revoke one first"
            ))
        })
    }

    pub async fn get_active_playlist_share(
        &self,
        token: &str,
    ) -> Result<Option<PlaylistShareRow>, DbError> {
        let row = sqlx::query_as::<_, PlaylistShareRow>(
            r#"
            SELECT token, owner_user_id, title, ciphertext, nonce, key_version, created_at, expires_at, revoked_at
            FROM playlist_shares
            WHERE token = $1 AND revoked_at IS NULL AND expires_at > NOW()
            "#,
        )
        .bind(token)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    pub async fn revoke_playlist_share(
        &self,
        token: &str,
        owner_user_id: Uuid,
    ) -> Result<bool, DbError> {
        let result = sqlx::query(
            "UPDATE playlist_shares SET revoked_at = NOW() WHERE token = $1 AND owner_user_id = $2 AND revoked_at IS NULL",
        )
        .bind(token)
        .bind(owner_user_id)
        .execute(&self.pool)
        .await?;
        Ok(result.rows_affected() > 0)
    }
}

pub fn normalize_email(raw: &str) -> String {
    raw.trim().to_ascii_lowercase()
}

pub fn looks_like_email(query: &str) -> bool {
    let trimmed = query.trim();
    if trimmed.contains(char::is_whitespace) {
        return false;
    }
    match trimmed.split_once('@') {
        Some((local, domain)) => !local.is_empty() && !domain.is_empty() && !domain.contains('@'),
        None => false,
    }
}

pub fn escape_like(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        if matches!(ch, '\\' | '%' | '_') {
            out.push('\\');
        }
        out.push(ch);
    }
    out
}

fn ordered_pair(a: Uuid, b: Uuid) -> (Uuid, Uuid) {
    if a < b { (a, b) } else { (b, a) }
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
