//! PostgreSQL persistence layer for `kopuzer`.

use std::future::Future;
use std::pin::Pin;

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgPoolOptions;
use sqlx::{FromRow, PgPool, Postgres, Transaction};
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
pub struct LockerTrackRow {
    pub id: Uuid,
    pub user_id: Uuid,
    pub blob_hash: String,
    pub object_key: String,
    pub filename: String,
    pub title: String,
    pub artist: String,
    pub album: String,
    pub content_type: String,
    pub size_bytes: i64,
    pub sha256: String,
    pub track_number: i32,
    pub explicit: bool,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct NewLockerTrack<'a> {
    pub blob_hash: &'a str,
    pub object_key: &'a str,
    pub filename: &'a str,
    pub title: &'a str,
    pub artist: &'a str,
    pub album: &'a str,
    pub content_type: &'a str,
    pub size_bytes: i64,
    pub track_number: i32,
    pub explicit: bool,
}

#[derive(Debug, Clone, FromRow)]
pub struct TranscodeCacheRow {
    pub blob_hash: String,
    pub quality: i16,
    pub object_key: String,
    pub size_bytes: i64,
    pub content_type: String,
    pub created_at: DateTime<Utc>,
    pub last_accessed_at: DateTime<Utc>,
}

#[derive(Debug, Error)]
pub enum LockerCommitError {
    #[error("quota exceeded")]
    QuotaExceeded { used_bytes: u64, quota_bytes: u64 },
    #[error("blob storage error: {0}")]
    Storage(String),
    #[error("database error: {0}")]
    Sqlx(#[from] sqlx::Error),
}

pub const FAMILY_ROLE_OWNER: i16 = 1;
pub const FAMILY_ROLE_ADULT: i16 = 2;
pub const FAMILY_ROLE_CHILD: i16 = 3;
/// Unused, unexpired invites a family may hold at once.
pub const MAX_PENDING_FAMILY_INVITES: i64 = 50;

#[derive(Debug, Clone, FromRow)]
pub struct FamilyRow {
    pub id: Uuid,
    pub name: String,
    pub owner_user_id: Uuid,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, FromRow)]
pub struct FamilyMemberRow {
    pub family_id: Uuid,
    pub user_id: Uuid,
    pub role: i16,
    pub profile_name: String,
    pub avatar_url: String,
    pub share_locker: bool,
    pub joined_at: DateTime<Utc>,
    pub display_name: String,
    pub account_avatar_url: String,
}

#[derive(Debug, Clone, FromRow)]
pub struct FamilyMembershipRow {
    pub family_id: Uuid,
    pub role: i16,
}

#[derive(Debug, Clone, FromRow)]
pub struct FamilyInviteRow {
    pub code: String,
    pub family_id: Uuid,
    pub created_by: Uuid,
    pub role: i16,
    pub expires_at: DateTime<Utc>,
    pub used_at: Option<DateTime<Utc>>,
    pub created_at: DateTime<Utc>,
}

#[derive(Debug, Clone, FromRow)]
pub struct ParentalControlsRow {
    pub family_id: Uuid,
    pub user_id: Uuid,
    pub allow_explicit: bool,
    pub max_track_duration_ms: i64,
    pub allowed_start_minute_utc: i32,
    pub allowed_end_minute_utc: i32,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone, FromRow)]
pub struct FamilyTrackRow {
    pub id: Uuid,
    pub owner_user_id: Uuid,
    pub blob_hash: String,
    pub object_key: String,
    pub filename: String,
    pub title: String,
    pub artist: String,
    pub album: String,
    pub content_type: String,
    pub size_bytes: i64,
    pub sha256: String,
    pub track_number: i32,
    pub explicit: bool,
    pub created_at: DateTime<Utc>,
    pub owner_profile_name: String,
    pub owner_display_name: String,
}

#[derive(Debug, Clone, FromRow)]
pub struct FamilyTrackAccessRow {
    pub id: Uuid,
    pub owner_user_id: Uuid,
    pub explicit: bool,
    pub caller_role: i16,
    pub caller_family_id: Uuid,
    pub owner_share_locker: bool,
}

pub struct FamilyMemberUpdate<'a> {
    pub caller_user_id: Uuid,
    pub target_user_id: Uuid,
    pub profile_name: &'a str,
    pub avatar_url: &'a str,
    pub update_profile: bool,
    pub share_locker: bool,
    pub update_sharing: bool,
    pub role: Option<i16>,
    pub update_role: bool,
}

#[derive(Debug, Error)]
pub enum FamilyDbError {
    #[error("not in a family")]
    NotInFamily,
    #[error("already in a family")]
    AlreadyInFamily,
    #[error("family not found")]
    FamilyNotFound,
    #[error("member not found")]
    MemberNotFound,
    #[error("permission denied: {0}")]
    PermissionDenied(&'static str),
    #[error("invite not found")]
    InviteNotFound,
    #[error("invite expired")]
    InviteExpired,
    #[error("invite already used")]
    InviteUsed,
    #[error("family is full")]
    FamilyFull,
    #[error("owner must transfer ownership or remove members before leaving")]
    OwnerCannotLeave,
    #[error("use LeaveFamily to remove yourself")]
    RemoveSelf,
    #[error("invalid role")]
    InvalidRole,
    #[error("too many pending invites")]
    TooManyInvites,
    #[error("database error: {0}")]
    Sqlx(#[from] sqlx::Error),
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

#[derive(Debug, Clone, FromRow)]
pub struct ScrobbleSettingsRow {
    pub user_id: Uuid,
    pub enabled: bool,
    pub lastfm_enabled: bool,
    pub listenbrainz_enabled: bool,
    pub lastfm_username: String,
    pub lastfm_session_key: String,
    pub listenbrainz_username: String,
    pub listenbrainz_token: String,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct NewScrobbleSettings {
    pub user_id: Uuid,
    pub enabled: bool,
    pub lastfm_enabled: bool,
    pub listenbrainz_enabled: bool,
    pub lastfm_username: String,
    pub lastfm_session_key: String,
    pub listenbrainz_username: String,
    pub listenbrainz_token: String,
}

#[derive(Debug, Clone)]
pub struct NewScrobbleRecord {
    pub artist: String,
    pub track: String,
    pub album: String,
    pub album_artist: String,
    pub played_at_unix_ms: i64,
    pub duration_ms: i64,
    pub musicbrainz_recording_id: String,
    pub isrc: String,
    pub client_id: String,
}

#[derive(Debug, Clone, FromRow)]
pub struct ScrobbleQueueRow {
    pub id: Uuid,
    pub user_id: Uuid,
    pub service: String,
    pub client_id: String,
    pub artist: String,
    pub track: String,
    pub album: String,
    pub album_artist: String,
    pub played_at_unix_ms: i64,
    pub duration_ms: i64,
    pub musicbrainz_recording_id: String,
    pub isrc: String,
    pub status: String,
    pub attempts: i32,
    pub last_error: String,
    pub next_attempt_at: DateTime<Utc>,
    pub created_at: DateTime<Utc>,
    pub sent_at: Option<DateTime<Utc>>,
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
                INSERT INTO sync_snapshots (user_id, kind, device_id, through_server_seq, ciphertext, nonce, key_version, updated_at)
                VALUES ($1, $2, $3, $4, $5, $6, $7, NOW())
                ON CONFLICT (user_id, kind) DO UPDATE
                SET device_id = EXCLUDED.device_id,
                    through_server_seq = EXCLUDED.through_server_seq,
                    ciphertext = EXCLUDED.ciphertext,
                    nonce = EXCLUDED.nonce,
                    key_version = EXCLUDED.key_version,
                    updated_at = GREATEST(NOW(), sync_snapshots.updated_at + INTERVAL '1 millisecond')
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
                updated_at = GREATEST(NOW(), updated_at + INTERVAL '1 millisecond')
            WHERE user_id = $1 AND kind = $2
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

    /// Commits a locker upload under a per-user advisory lock: checks quota
    /// against the user's distinct referenced blobs, reuses an existing blob
    /// row for the hash, and otherwise calls `upload_blob` while holding the
    /// transaction so the stored object and its reference appear together.
    pub async fn create_locker_track(
        &self,
        user_id: Uuid,
        new_track: &NewLockerTrack<'_>,
        quota_bytes: u64,
        upload_blob: impl FnOnce(String) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send>>,
    ) -> Result<LockerTrackRow, LockerCommitError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0))")
            .bind(format!("locker:{user_id}"))
            .execute(&mut *tx)
            .await?;

        let existing_blob: Option<String> =
            sqlx::query_scalar("SELECT hash FROM locker_blobs WHERE hash = $1 FOR UPDATE")
                .bind(new_track.blob_hash)
                .fetch_optional(&mut *tx)
                .await?;

        let already_referenced: bool = sqlx::query_scalar(
            "SELECT EXISTS(SELECT 1 FROM locker_tracks WHERE user_id = $1 AND blob_hash = $2)",
        )
        .bind(user_id)
        .bind(new_track.blob_hash)
        .fetch_one(&mut *tx)
        .await?;

        let used_bytes: i64 = sqlx::query_scalar(
            r#"
            SELECT COALESCE(SUM(size_bytes), 0)::BIGINT
            FROM locker_blobs
            WHERE hash IN (SELECT blob_hash FROM locker_tracks WHERE user_id = $1)
            "#,
        )
        .bind(user_id)
        .fetch_one(&mut *tx)
        .await?;
        let used_bytes = used_bytes.max(0) as u64;
        let additional = if already_referenced {
            0
        } else {
            new_track.size_bytes.max(0) as u64
        };
        if used_bytes.saturating_add(additional) > quota_bytes {
            tx.rollback().await?;
            return Err(LockerCommitError::QuotaExceeded {
                used_bytes,
                quota_bytes,
            });
        }

        if existing_blob.is_some() {
            sqlx::query("UPDATE locker_blobs SET ref_count = ref_count + 1 WHERE hash = $1")
                .bind(new_track.blob_hash)
                .execute(&mut *tx)
                .await?;
        } else {
            upload_blob(new_track.object_key.to_string())
                .await
                .map_err(LockerCommitError::Storage)?;
            sqlx::query(
                r#"
                INSERT INTO locker_blobs (hash, object_key, size_bytes, ref_count)
                VALUES ($1, $2, $3, 1)
                ON CONFLICT (hash) DO UPDATE
                SET ref_count = locker_blobs.ref_count + 1
                "#,
            )
            .bind(new_track.blob_hash)
            .bind(new_track.object_key)
            .bind(new_track.size_bytes)
            .execute(&mut *tx)
            .await?;
        }

        let row = sqlx::query_as::<_, LockerTrackRow>(
            r#"
            WITH inserted AS (
                INSERT INTO locker_tracks (
                    id, user_id, blob_hash, filename, title, artist, album,
                    content_type, size_bytes, sha256, track_number, explicit
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $3, $10, $11)
                RETURNING id, user_id, blob_hash, filename, title, artist, album,
                          content_type, size_bytes, sha256, track_number, explicit, created_at
            )
            SELECT inserted.id, inserted.user_id, inserted.blob_hash, b.object_key,
                   inserted.filename, inserted.title, inserted.artist, inserted.album,
                   inserted.content_type, inserted.size_bytes, inserted.sha256,
                   inserted.track_number, inserted.explicit, inserted.created_at
            FROM inserted
            JOIN locker_blobs b ON b.hash = inserted.blob_hash
            "#,
        )
        .bind(Uuid::new_v4())
        .bind(user_id)
        .bind(new_track.blob_hash)
        .bind(new_track.filename)
        .bind(new_track.title)
        .bind(new_track.artist)
        .bind(new_track.album)
        .bind(new_track.content_type)
        .bind(new_track.size_bytes)
        .bind(new_track.track_number)
        .bind(new_track.explicit)
        .fetch_one(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok(row)
    }

    pub async fn list_locker_tracks(
        &self,
        user_id: Uuid,
        limit: i64,
        cursor: Option<(DateTime<Utc>, Uuid)>,
    ) -> Result<Vec<LockerTrackRow>, DbError> {
        let rows = if let Some((created_at, id)) = cursor {
            sqlx::query_as::<_, LockerTrackRow>(
                r#"
                SELECT t.id, t.user_id, t.blob_hash, b.object_key, t.filename, t.title,
                       t.artist, t.album, t.content_type, t.size_bytes, t.sha256,
                       t.track_number, t.explicit, t.created_at
                FROM locker_tracks t
                JOIN locker_blobs b ON b.hash = t.blob_hash
                WHERE t.user_id = $1 AND (t.created_at, t.id) < ($2, $3)
                ORDER BY t.created_at DESC, t.id DESC
                LIMIT $4
                "#,
            )
            .bind(user_id)
            .bind(created_at)
            .bind(id)
            .bind(limit)
            .fetch_all(&self.pool)
            .await?
        } else {
            sqlx::query_as::<_, LockerTrackRow>(
                r#"
                SELECT t.id, t.user_id, t.blob_hash, b.object_key, t.filename, t.title,
                       t.artist, t.album, t.content_type, t.size_bytes, t.sha256,
                       t.track_number, t.explicit, t.created_at
                FROM locker_tracks t
                JOIN locker_blobs b ON b.hash = t.blob_hash
                WHERE t.user_id = $1
                ORDER BY t.created_at DESC, t.id DESC
                LIMIT $2
                "#,
            )
            .bind(user_id)
            .bind(limit)
            .fetch_all(&self.pool)
            .await?
        };
        Ok(rows)
    }

    pub async fn get_locker_track(
        &self,
        user_id: Uuid,
        track_id: Uuid,
    ) -> Result<Option<LockerTrackRow>, DbError> {
        let row = sqlx::query_as::<_, LockerTrackRow>(
            r#"
            SELECT t.id, t.user_id, t.blob_hash, b.object_key, t.filename, t.title,
                   t.artist, t.album, t.content_type, t.size_bytes, t.sha256,
                   t.track_number, t.explicit, t.created_at
            FROM locker_tracks t
            JOIN locker_blobs b ON b.hash = t.blob_hash
            WHERE t.user_id = $1 AND t.id = $2
            "#,
        )
        .bind(user_id)
        .bind(track_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    /// Delete one of the user's tracks. When it was the last reference to its
    /// blob, `delete_blob` removes the stored object *before* the transaction
    /// commits, while the blob row is still locked: a concurrent upload of the
    /// same content blocks on that row and, once it sees the row gone, writes
    /// the object again. Deleting after commit could remove that fresh object
    /// and leave the new track pointing at nothing. A failed object delete is
    /// logged and only leaks storage. Returns whether a track was deleted, the
    /// object key that was removed, if any, and the keys of the blob's transcode
    /// cache entries, which the caller removes after commit (a missing cache
    /// file is regenerated on the next request).
    pub async fn delete_locker_track(
        &self,
        user_id: Uuid,
        track_id: Uuid,
        delete_blob: impl FnOnce(String) -> Pin<Box<dyn Future<Output = Result<(), String>> + Send>>,
    ) -> Result<(bool, Option<String>, Vec<String>), DbError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0))")
            .bind(format!("locker:{user_id}"))
            .execute(&mut *tx)
            .await?;

        let blob_hash: Option<String> = sqlx::query_scalar(
            "DELETE FROM locker_tracks WHERE id = $1 AND user_id = $2 RETURNING blob_hash",
        )
        .bind(track_id)
        .bind(user_id)
        .fetch_optional(&mut *tx)
        .await?;
        let Some(blob_hash) = blob_hash else {
            tx.rollback().await?;
            return Ok((false, None, Vec::new()));
        };

        let blob: Option<(String, i64)> = sqlx::query_as(
            "UPDATE locker_blobs SET ref_count = ref_count - 1 WHERE hash = $1 RETURNING object_key, ref_count",
        )
        .bind(&blob_hash)
        .fetch_optional(&mut *tx)
        .await?;

        let mut orphan_key = None;
        let mut orphan_transcodes = Vec::new();
        if let Some((object_key, ref_count)) = blob
            && ref_count <= 0
        {
            orphan_transcodes = sqlx::query_scalar(
                "DELETE FROM transcode_cache WHERE blob_hash = $1 RETURNING object_key",
            )
            .bind(&blob_hash)
            .fetch_all(&mut *tx)
            .await?;
            sqlx::query("DELETE FROM locker_blobs WHERE hash = $1")
                .bind(&blob_hash)
                .execute(&mut *tx)
                .await?;
            if let Err(error) = delete_blob(object_key.clone()).await {
                tracing::warn!(%error, key = %object_key, "failed to delete orphaned locker blob");
            }
            orphan_key = Some(object_key);
        }

        tx.commit().await?;
        Ok((true, orphan_key, orphan_transcodes))
    }

    /// Begins a transaction holding a transaction scoped advisory lock
    /// identified by `lock_key`. The lock is released on commit or rollback,
    /// which serializes work that shares the same key.
    pub async fn begin_advisory_xact_lock(
        &self,
        lock_key: &str,
    ) -> Result<Transaction<'static, Postgres>, DbError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SELECT pg_advisory_xact_lock(hashtextextended($1::text, 0))")
            .bind(lock_key)
            .execute(&mut *tx)
            .await?;
        Ok(tx)
    }

    pub async fn transcode_cache_get_tx(
        tx: &mut Transaction<'_, Postgres>,
        blob_hash: &str,
        quality: i16,
    ) -> Result<Option<TranscodeCacheRow>, sqlx::Error> {
        sqlx::query_as::<_, TranscodeCacheRow>(
            r#"
            SELECT blob_hash, quality, object_key, size_bytes, content_type,
                   created_at, last_accessed_at
            FROM transcode_cache
            WHERE blob_hash = $1 AND quality = $2
            "#,
        )
        .bind(blob_hash)
        .bind(quality)
        .fetch_optional(&mut **tx)
        .await
    }

    pub async fn transcode_cache_get(
        &self,
        blob_hash: &str,
        quality: i16,
    ) -> Result<Option<TranscodeCacheRow>, DbError> {
        let row = sqlx::query_as::<_, TranscodeCacheRow>(
            r#"
            SELECT blob_hash, quality, object_key, size_bytes, content_type,
                   created_at, last_accessed_at
            FROM transcode_cache
            WHERE blob_hash = $1 AND quality = $2
            "#,
        )
        .bind(blob_hash)
        .bind(quality)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    pub async fn transcode_cache_touch(
        &self,
        blob_hash: &str,
        quality: i16,
    ) -> Result<(), DbError> {
        sqlx::query(
            "UPDATE transcode_cache SET last_accessed_at = clock_timestamp() WHERE blob_hash = $1 AND quality = $2",
        )
        .bind(blob_hash)
        .bind(quality)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn get_scrobble_settings(
        &self,
        user_id: Uuid,
    ) -> Result<Option<ScrobbleSettingsRow>, DbError> {
        let row = sqlx::query_as::<_, ScrobbleSettingsRow>(
            r#"
            SELECT user_id, enabled, lastfm_enabled, listenbrainz_enabled,
                   lastfm_username, lastfm_session_key, listenbrainz_username,
                   listenbrainz_token, updated_at
            FROM scrobble_settings
            WHERE user_id = $1
            "#,
        )
        .bind(user_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    pub async fn upsert_scrobble_settings(
        &self,
        settings: &NewScrobbleSettings,
    ) -> Result<ScrobbleSettingsRow, DbError> {
        let row = sqlx::query_as::<_, ScrobbleSettingsRow>(
            r#"
            INSERT INTO scrobble_settings (
                user_id, enabled, lastfm_enabled, listenbrainz_enabled,
                lastfm_username, lastfm_session_key, listenbrainz_username,
                listenbrainz_token, updated_at
            )
            VALUES ($1, $2, $3, $4, $5, $6, $7, $8, NOW())
            ON CONFLICT (user_id) DO UPDATE
            SET enabled = EXCLUDED.enabled,
                lastfm_enabled = EXCLUDED.lastfm_enabled,
                listenbrainz_enabled = EXCLUDED.listenbrainz_enabled,
                lastfm_username = EXCLUDED.lastfm_username,
                lastfm_session_key = EXCLUDED.lastfm_session_key,
                listenbrainz_username = EXCLUDED.listenbrainz_username,
                listenbrainz_token = EXCLUDED.listenbrainz_token,
                updated_at = NOW()
            RETURNING user_id, enabled, lastfm_enabled, listenbrainz_enabled,
                      lastfm_username, lastfm_session_key, listenbrainz_username,
                      listenbrainz_token, updated_at
            "#,
        )
        .bind(settings.user_id)
        .bind(settings.enabled)
        .bind(settings.lastfm_enabled)
        .bind(settings.listenbrainz_enabled)
        .bind(&settings.lastfm_username)
        .bind(&settings.lastfm_session_key)
        .bind(&settings.listenbrainz_username)
        .bind(&settings.listenbrainz_token)
        .fetch_one(&self.pool)
        .await?;
        Ok(row)
    }

    /// Queue each record for each enabled service in one transaction. Rows
    /// with a non-empty `client_id` deduplicate per `(user_id, service,
    /// client_id)`; rows without one are always inserted.
    pub async fn enqueue_scrobbles(
        &self,
        user_id: Uuid,
        services: &[&str],
        records: &[NewScrobbleRecord],
    ) -> Result<(u32, u32), DbError> {
        let mut tx = self.pool.begin().await?;
        let mut queued = 0u32;
        let mut deduplicated = 0u32;

        for service in services {
            for record in records {
                let inserted = sqlx::query_scalar::<_, Uuid>(
                    r#"
                    INSERT INTO scrobble_queue (
                        id, user_id, service, client_id, artist, track, album,
                        album_artist, played_at_unix_ms, duration_ms,
                        musicbrainz_recording_id, isrc, status, attempts,
                        last_error, next_attempt_at, created_at
                    )
                    VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11, $12,
                            'pending', 0, '', NOW(), NOW())
                    ON CONFLICT (user_id, service, client_id) WHERE client_id <> ''
                    DO NOTHING
                    RETURNING id
                    "#,
                )
                .bind(Uuid::new_v4())
                .bind(user_id)
                .bind(*service)
                .bind(&record.client_id)
                .bind(&record.artist)
                .bind(&record.track)
                .bind(&record.album)
                .bind(&record.album_artist)
                .bind(record.played_at_unix_ms)
                .bind(record.duration_ms)
                .bind(&record.musicbrainz_recording_id)
                .bind(&record.isrc)
                .fetch_optional(&mut *tx)
                .await?;

                match inserted {
                    Some(_) => queued += 1,
                    None => deduplicated += 1,
                }
            }
        }

        tx.commit().await?;
        Ok((queued, deduplicated))
    }

    pub async fn list_scrobble_queue(
        &self,
        user_id: Uuid,
        status: &str,
        limit: i64,
    ) -> Result<Vec<ScrobbleQueueRow>, DbError> {
        let rows = sqlx::query_as::<_, ScrobbleQueueRow>(
            r#"
            SELECT id, user_id, service, client_id, artist, track, album,
                   album_artist, played_at_unix_ms, duration_ms,
                   musicbrainz_recording_id, isrc, status, attempts, last_error,
                   next_attempt_at, created_at, sent_at
            FROM scrobble_queue
            WHERE user_id = $1 AND ($2 = '' OR status = $2)
            ORDER BY created_at DESC, id DESC
            LIMIT $3
            "#,
        )
        .bind(user_id)
        .bind(status)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

    /// Atomically claim due pending rows and increment their attempt counter.
    /// Claim up to `limit` due rows. Claiming pushes `next_attempt_at` out by a
    /// lease so the rows stop being due while they are delivered: otherwise
    /// another replica, or the next worker tick, could claim and send the same
    /// scrobble again. `mark_scrobble_*` settles each row; if the worker dies
    /// first, the row becomes due again when the lease ends.
    pub async fn claim_due_scrobbles(&self, limit: i64) -> Result<Vec<ScrobbleQueueRow>, DbError> {
        let rows = sqlx::query_as::<_, ScrobbleQueueRow>(
            r#"
            WITH due AS (
                SELECT id
                FROM scrobble_queue
                WHERE status = 'pending' AND next_attempt_at <= NOW()
                ORDER BY next_attempt_at ASC, created_at ASC
                LIMIT $1
                FOR UPDATE SKIP LOCKED
            )
            UPDATE scrobble_queue AS queue
            SET attempts = queue.attempts + 1,
                next_attempt_at = NOW() + INTERVAL '15 minutes'
            FROM due
            WHERE queue.id = due.id
            RETURNING queue.id, queue.user_id, queue.service, queue.client_id,
                      queue.artist, queue.track, queue.album, queue.album_artist,
                      queue.played_at_unix_ms, queue.duration_ms,
                      queue.musicbrainz_recording_id, queue.isrc, queue.status,
                      queue.attempts, queue.last_error, queue.next_attempt_at,
                      queue.created_at, queue.sent_at
            "#,
        )
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

    pub async fn mark_scrobble_sent(&self, id: Uuid) -> Result<(), DbError> {
        sqlx::query(
            r#"
            UPDATE scrobble_queue
            SET status = 'sent', sent_at = NOW(), last_error = ''
            WHERE id = $1
            "#,
        )
        .bind(id)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    pub async fn transcode_cache_touch_tx(
        tx: &mut Transaction<'_, Postgres>,
        blob_hash: &str,
        quality: i16,
    ) -> Result<(), sqlx::Error> {
        sqlx::query(
            "UPDATE transcode_cache SET last_accessed_at = clock_timestamp() WHERE blob_hash = $1 AND quality = $2",
        )
        .bind(blob_hash)
        .bind(quality)
        .execute(&mut **tx)
        .await?;
        Ok(())
    }

    pub async fn mark_scrobble_retry(
        &self,
        id: Uuid,
        next_attempt_at: DateTime<Utc>,
        last_error: &str,
    ) -> Result<(), DbError> {
        sqlx::query(
            r#"
            UPDATE scrobble_queue
            SET status = 'pending', next_attempt_at = $2, last_error = $3
            WHERE id = $1
            "#,
        )
        .bind(id)
        .bind(next_attempt_at)
        .bind(last_error)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    #[allow(clippy::too_many_arguments)]
    pub async fn transcode_cache_upsert_tx(
        tx: &mut Transaction<'_, Postgres>,
        blob_hash: &str,
        quality: i16,
        object_key: &str,
        size_bytes: i64,
        content_type: &str,
    ) -> Result<TranscodeCacheRow, sqlx::Error> {
        let row = sqlx::query_as::<_, TranscodeCacheRow>(
            r#"
            INSERT INTO transcode_cache (
                blob_hash, quality, object_key, size_bytes, content_type,
                created_at, last_accessed_at
            )
            VALUES ($1, $2, $3, $4, $5, NOW(), clock_timestamp())
            ON CONFLICT (blob_hash, quality) DO UPDATE
            SET object_key = EXCLUDED.object_key,
                size_bytes = EXCLUDED.size_bytes,
                content_type = EXCLUDED.content_type,
                last_accessed_at = clock_timestamp()
            RETURNING blob_hash, quality, object_key, size_bytes, content_type,
                      created_at, last_accessed_at
            "#,
        )
        .bind(blob_hash)
        .bind(quality)
        .bind(object_key)
        .bind(size_bytes)
        .bind(content_type)
        .fetch_one(&mut **tx)
        .await?;
        Ok(row)
    }

    /// Evicts least recently accessed transcode cache rows until the total
    /// cached size no longer exceeds `max_bytes`. The row identified by
    /// `keep_hash` and `keep_quality` is never evicted, so a single result
    /// larger than the cap is still servable. Returns the deleted object keys
    /// so the caller can remove their files after commit.
    pub async fn transcode_cache_evict_tx(
        tx: &mut Transaction<'_, Postgres>,
        max_bytes: u64,
        keep_hash: &str,
        keep_quality: i16,
    ) -> Result<Vec<String>, sqlx::Error> {
        let total: i64 =
            sqlx::query_scalar("SELECT COALESCE(SUM(size_bytes), 0)::BIGINT FROM transcode_cache")
                .fetch_one(&mut **tx)
                .await?;
        let mut remaining = total.max(0) as u64;
        if remaining <= max_bytes {
            return Ok(Vec::new());
        }
        let candidates: Vec<(String, i16, String, i64)> = sqlx::query_as(
            r#"
            SELECT blob_hash, quality, object_key, size_bytes
            FROM transcode_cache
            WHERE NOT (blob_hash = $1 AND quality = $2)
            ORDER BY last_accessed_at ASC, blob_hash ASC, quality ASC
            "#,
        )
        .bind(keep_hash)
        .bind(keep_quality)
        .fetch_all(&mut **tx)
        .await?;
        let mut evicted = Vec::new();
        for (blob_hash, quality, object_key, size_bytes) in candidates {
            if remaining <= max_bytes {
                break;
            }
            sqlx::query("DELETE FROM transcode_cache WHERE blob_hash = $1 AND quality = $2")
                .bind(&blob_hash)
                .bind(quality)
                .execute(&mut **tx)
                .await?;
            remaining = remaining.saturating_sub(size_bytes.max(0) as u64);
            evicted.push(object_key);
        }
        Ok(evicted)
    }

    pub async fn locker_usage(&self, user_id: Uuid) -> Result<(u64, u64), DbError> {
        let used_bytes: i64 = sqlx::query_scalar(
            r#"
            SELECT COALESCE(SUM(size_bytes), 0)::BIGINT
            FROM locker_blobs
            WHERE hash IN (SELECT DISTINCT blob_hash FROM locker_tracks WHERE user_id = $1)
            "#,
        )
        .bind(user_id)
        .fetch_one(&self.pool)
        .await?;
        let track_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM locker_tracks WHERE user_id = $1")
                .bind(user_id)
                .fetch_one(&self.pool)
                .await?;
        Ok((used_bytes.max(0) as u64, track_count.max(0) as u64))
    }

    pub async fn get_family_membership(
        &self,
        user_id: Uuid,
    ) -> Result<Option<FamilyMembershipRow>, FamilyDbError> {
        let row = sqlx::query_as::<_, FamilyMembershipRow>(
            "SELECT family_id, role FROM family_members WHERE user_id = $1",
        )
        .bind(user_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    pub async fn create_family(
        &self,
        user_id: Uuid,
        name: &str,
    ) -> Result<FamilyRow, FamilyDbError> {
        let mut tx = self.pool.begin().await?;
        let existing: Option<Uuid> =
            sqlx::query_scalar("SELECT family_id FROM family_members WHERE user_id = $1")
                .bind(user_id)
                .fetch_optional(&mut *tx)
                .await?;
        if existing.is_some() {
            return Err(FamilyDbError::AlreadyInFamily);
        }
        let family_id = Uuid::new_v4();
        let row = sqlx::query_as::<_, FamilyRow>(
            r#"
            INSERT INTO families (id, name, owner_user_id)
            VALUES ($1, $2, $3)
            RETURNING id, name, owner_user_id, created_at
            "#,
        )
        .bind(family_id)
        .bind(name)
        .bind(user_id)
        .fetch_one(&mut *tx)
        .await;

        let row = match row {
            Ok(row) => row,
            Err(sqlx::Error::Database(db_err)) if db_err.code().as_deref() == Some("23505") => {
                return Err(FamilyDbError::AlreadyInFamily);
            }
            Err(error) => return Err(FamilyDbError::Sqlx(error)),
        };

        let inserted = sqlx::query(
            r#"
            INSERT INTO family_members (family_id, user_id, role)
            VALUES ($1, $2, $3)
            "#,
        )
        .bind(family_id)
        .bind(user_id)
        .bind(FAMILY_ROLE_OWNER)
        .execute(&mut *tx)
        .await;

        if let Err(error) = inserted {
            if let sqlx::Error::Database(db_err) = &error
                && db_err.code().as_deref() == Some("23505")
            {
                return Err(FamilyDbError::AlreadyInFamily);
            }
            return Err(FamilyDbError::Sqlx(error));
        }
        tx.commit().await?;
        Ok(row)
    }

    pub async fn get_family_for_user(
        &self,
        user_id: Uuid,
    ) -> Result<Option<(FamilyRow, Vec<FamilyMemberRow>)>, FamilyDbError> {
        let family = sqlx::query_as::<_, FamilyRow>(
            r#"
            SELECT f.id, f.name, f.owner_user_id, f.created_at
            FROM families f
            JOIN family_members m ON m.family_id = f.id
            WHERE m.user_id = $1
            "#,
        )
        .bind(user_id)
        .fetch_optional(&self.pool)
        .await?;
        let Some(family) = family else {
            return Ok(None);
        };
        let members = sqlx::query_as::<_, FamilyMemberRow>(
            r#"
            SELECT fm.family_id, fm.user_id, fm.role, fm.profile_name, fm.avatar_url,
                   fm.share_locker, fm.joined_at, u.display_name,
                   u.avatar_url AS account_avatar_url
            FROM family_members fm
            JOIN users u ON u.id = fm.user_id
            WHERE fm.family_id = $1
            ORDER BY fm.joined_at ASC, fm.user_id ASC
            "#,
        )
        .bind(family.id)
        .fetch_all(&self.pool)
        .await?;
        Ok(Some((family, members)))
    }

    pub async fn rename_family(
        &self,
        user_id: Uuid,
        name: &str,
    ) -> Result<FamilyRow, FamilyDbError> {
        let mut tx = self.pool.begin().await?;
        let membership = sqlx::query_as::<_, FamilyMembershipRow>(
            "SELECT family_id, role FROM family_members WHERE user_id = $1 FOR UPDATE",
        )
        .bind(user_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(FamilyDbError::NotInFamily)?;
        if membership.role != FAMILY_ROLE_OWNER && membership.role != FAMILY_ROLE_ADULT {
            return Err(FamilyDbError::PermissionDenied(
                "only the owner or an adult can rename the family",
            ));
        }
        let row = sqlx::query_as::<_, FamilyRow>(
            r#"
            UPDATE families
            SET name = $2, updated_at = NOW()
            WHERE id = $1
            RETURNING id, name, owner_user_id, created_at
            "#,
        )
        .bind(membership.family_id)
        .bind(name)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    pub async fn delete_family(&self, user_id: Uuid) -> Result<(), FamilyDbError> {
        let mut tx = self.pool.begin().await?;
        let membership = sqlx::query_as::<_, FamilyMembershipRow>(
            "SELECT family_id, role FROM family_members WHERE user_id = $1 FOR UPDATE",
        )
        .bind(user_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(FamilyDbError::NotInFamily)?;
        let owner_user_id: Option<Uuid> =
            sqlx::query_scalar("SELECT owner_user_id FROM families WHERE id = $1 FOR UPDATE")
                .bind(membership.family_id)
                .fetch_optional(&mut *tx)
                .await?;
        if membership.role != FAMILY_ROLE_OWNER || owner_user_id != Some(user_id) {
            return Err(FamilyDbError::PermissionDenied(
                "only the family owner can delete the family",
            ));
        }
        sqlx::query("DELETE FROM families WHERE id = $1")
            .bind(membership.family_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    /// Creates an invite with a caller-supplied code. Returns `Ok(None)` when
    /// the random code collided so the caller can retry with a fresh one.
    pub async fn create_family_invite(
        &self,
        user_id: Uuid,
        code: &str,
        role: i16,
        expires_at: DateTime<Utc>,
    ) -> Result<Option<FamilyInviteRow>, FamilyDbError> {
        let mut tx = self.pool.begin().await?;
        let membership = sqlx::query_as::<_, FamilyMembershipRow>(
            "SELECT family_id, role FROM family_members WHERE user_id = $1",
        )
        .bind(user_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(FamilyDbError::NotInFamily)?;
        if membership.role != FAMILY_ROLE_OWNER && membership.role != FAMILY_ROLE_ADULT {
            return Err(FamilyDbError::PermissionDenied(
                "only the owner or an adult can create invites",
            ));
        }
        // Serialize invite creation per family so the pending cap holds, and
        // drop rows that can never be redeemed before counting.
        sqlx::query("SELECT 1 FROM families WHERE id = $1 FOR UPDATE")
            .bind(membership.family_id)
            .execute(&mut *tx)
            .await?;
        sqlx::query(
            "DELETE FROM family_invites WHERE family_id = $1 AND used_at IS NULL AND expires_at <= NOW()",
        )
        .bind(membership.family_id)
        .execute(&mut *tx)
        .await?;
        let pending: i64 = sqlx::query_scalar(
            "SELECT COUNT(*) FROM family_invites WHERE family_id = $1 AND used_at IS NULL",
        )
        .bind(membership.family_id)
        .fetch_one(&mut *tx)
        .await?;
        if pending >= MAX_PENDING_FAMILY_INVITES {
            return Err(FamilyDbError::TooManyInvites);
        }
        let row = sqlx::query_as::<_, FamilyInviteRow>(
            r#"
            INSERT INTO family_invites (code, family_id, created_by, role, expires_at)
            VALUES ($1, $2, $3, $4, $5)
            ON CONFLICT (code) DO NOTHING
            RETURNING code, family_id, created_by, role, expires_at, used_at, created_at
            "#,
        )
        .bind(code)
        .bind(membership.family_id)
        .bind(user_id)
        .bind(role)
        .bind(expires_at)
        .fetch_optional(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    pub async fn join_family(
        &self,
        user_id: Uuid,
        code: &str,
        profile_name: &str,
        max_members: u32,
    ) -> Result<FamilyRow, FamilyDbError> {
        let mut tx = self.pool.begin().await?;
        let invite = sqlx::query_as::<_, FamilyInviteRow>(
            r#"
            SELECT code, family_id, created_by, role, expires_at, used_at, created_at
            FROM family_invites
            WHERE code = $1
            FOR UPDATE
            "#,
        )
        .bind(code)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(FamilyDbError::InviteNotFound)?;
        if invite.used_at.is_some() {
            return Err(FamilyDbError::InviteUsed);
        }
        if invite.expires_at <= Utc::now() {
            return Err(FamilyDbError::InviteExpired);
        }
        // An invite carries its creator's authority: once they leave, are
        // removed or become a child, their pending invites stop working.
        let creator_can_invite: bool = sqlx::query_scalar(
            r#"
            SELECT EXISTS(
                SELECT 1 FROM family_members
                WHERE family_id = $1 AND user_id = $2 AND role IN ($3, $4)
            )
            "#,
        )
        .bind(invite.family_id)
        .bind(invite.created_by)
        .bind(FAMILY_ROLE_OWNER)
        .bind(FAMILY_ROLE_ADULT)
        .fetch_one(&mut *tx)
        .await?;
        if !creator_can_invite {
            return Err(FamilyDbError::InviteNotFound);
        }

        let already_in: bool =
            sqlx::query_scalar("SELECT EXISTS(SELECT 1 FROM family_members WHERE user_id = $1)")
                .bind(user_id)
                .fetch_one(&mut *tx)
                .await?;
        if already_in {
            return Err(FamilyDbError::AlreadyInFamily);
        }

        let family = sqlx::query_as::<_, FamilyRow>(
            r#"
            SELECT id, name, owner_user_id, created_at
            FROM families
            WHERE id = $1
            FOR UPDATE
            "#,
        )
        .bind(invite.family_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(FamilyDbError::FamilyNotFound)?;

        let member_count: i64 =
            sqlx::query_scalar("SELECT COUNT(*) FROM family_members WHERE family_id = $1")
                .bind(family.id)
                .fetch_one(&mut *tx)
                .await?;
        if member_count >= i64::from(max_members) {
            return Err(FamilyDbError::FamilyFull);
        }

        let role = if invite.role == FAMILY_ROLE_OWNER {
            FAMILY_ROLE_ADULT
        } else {
            invite.role
        };
        sqlx::query(
            r#"
            INSERT INTO family_members (family_id, user_id, role, profile_name)
            VALUES ($1, $2, $3, $4)
            "#,
        )
        .bind(family.id)
        .bind(user_id)
        .bind(role)
        .bind(profile_name)
        .execute(&mut *tx)
        .await?;

        sqlx::query("UPDATE family_invites SET used_at = NOW() WHERE code = $1")
            .bind(&invite.code)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(family)
    }

    pub async fn leave_family(&self, user_id: Uuid) -> Result<(), FamilyDbError> {
        let mut tx = self.pool.begin().await?;
        let membership = sqlx::query_as::<_, FamilyMembershipRow>(
            "SELECT family_id, role FROM family_members WHERE user_id = $1 FOR UPDATE",
        )
        .bind(user_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(FamilyDbError::NotInFamily)?;
        let owner_user_id: Option<Uuid> =
            sqlx::query_scalar("SELECT owner_user_id FROM families WHERE id = $1 FOR UPDATE")
                .bind(membership.family_id)
                .fetch_optional(&mut *tx)
                .await?;

        if membership.role == FAMILY_ROLE_OWNER || owner_user_id == Some(user_id) {
            let member_count: i64 =
                sqlx::query_scalar("SELECT COUNT(*) FROM family_members WHERE family_id = $1")
                    .bind(membership.family_id)
                    .fetch_one(&mut *tx)
                    .await?;
            if member_count > 1 {
                return Err(FamilyDbError::OwnerCannotLeave);
            }
            sqlx::query("DELETE FROM families WHERE id = $1")
                .bind(membership.family_id)
                .execute(&mut *tx)
                .await?;
        } else {
            sqlx::query("DELETE FROM family_members WHERE family_id = $1 AND user_id = $2")
                .bind(membership.family_id)
                .bind(user_id)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(())
    }

    pub async fn remove_family_member(
        &self,
        caller_user_id: Uuid,
        target_user_id: Uuid,
    ) -> Result<(), FamilyDbError> {
        let mut tx = self.pool.begin().await?;
        let caller = sqlx::query_as::<_, FamilyMembershipRow>(
            "SELECT family_id, role FROM family_members WHERE user_id = $1 FOR UPDATE",
        )
        .bind(caller_user_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(FamilyDbError::NotInFamily)?;
        if caller_user_id == target_user_id {
            return Err(FamilyDbError::RemoveSelf);
        }
        let target = sqlx::query_as::<_, FamilyMembershipRow>(
            r#"
            SELECT family_id, role
            FROM family_members
            WHERE family_id = $1 AND user_id = $2
            FOR UPDATE
            "#,
        )
        .bind(caller.family_id)
        .bind(target_user_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(FamilyDbError::MemberNotFound)?;
        if target.role == FAMILY_ROLE_OWNER {
            return Err(FamilyDbError::PermissionDenied(
                "the family owner cannot be removed",
            ));
        }
        if caller.role == FAMILY_ROLE_CHILD {
            return Err(FamilyDbError::PermissionDenied(
                "only the owner or an adult can remove members",
            ));
        }
        sqlx::query("DELETE FROM family_members WHERE family_id = $1 AND user_id = $2")
            .bind(caller.family_id)
            .bind(target_user_id)
            .execute(&mut *tx)
            .await?;
        tx.commit().await?;
        Ok(())
    }

    pub async fn update_family_member(
        &self,
        update: &FamilyMemberUpdate<'_>,
    ) -> Result<FamilyMemberRow, FamilyDbError> {
        let mut tx = self.pool.begin().await?;
        let caller = sqlx::query_as::<_, FamilyMembershipRow>(
            "SELECT family_id, role FROM family_members WHERE user_id = $1 FOR UPDATE",
        )
        .bind(update.caller_user_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(FamilyDbError::NotInFamily)?;
        let target = sqlx::query_as::<_, FamilyMembershipRow>(
            r#"
            SELECT family_id, role
            FROM family_members
            WHERE family_id = $1 AND user_id = $2
            FOR UPDATE
            "#,
        )
        .bind(caller.family_id)
        .bind(update.target_user_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(FamilyDbError::MemberNotFound)?;

        let is_self = update.caller_user_id == update.target_user_id;
        if update.update_profile && !is_self && caller.role != FAMILY_ROLE_OWNER {
            return Err(FamilyDbError::PermissionDenied(
                "only the owner can update another member's profile",
            ));
        }
        if update.update_sharing && !is_self && caller.role != FAMILY_ROLE_OWNER {
            return Err(FamilyDbError::PermissionDenied(
                "only the owner can update another member's locker sharing",
            ));
        }
        if update.update_role {
            if caller.role != FAMILY_ROLE_OWNER {
                return Err(FamilyDbError::PermissionDenied(
                    "only the owner can change member roles",
                ));
            }
            let new_role = update.role.ok_or(FamilyDbError::InvalidRole)?;
            match new_role {
                FAMILY_ROLE_OWNER => {
                    if is_self || target.role != FAMILY_ROLE_ADULT {
                        return Err(FamilyDbError::PermissionDenied(
                            "ownership can only be transferred to another adult member",
                        ));
                    }
                    sqlx::query(
                        "UPDATE families SET owner_user_id = $2, updated_at = NOW() WHERE id = $1",
                    )
                    .bind(caller.family_id)
                    .bind(update.target_user_id)
                    .execute(&mut *tx)
                    .await?;
                    sqlx::query(
                        "UPDATE family_members SET role = $3 WHERE family_id = $1 AND user_id = $2",
                    )
                    .bind(caller.family_id)
                    .bind(update.target_user_id)
                    .bind(FAMILY_ROLE_OWNER)
                    .execute(&mut *tx)
                    .await?;
                    sqlx::query(
                        "UPDATE family_members SET role = $3 WHERE family_id = $1 AND user_id = $2",
                    )
                    .bind(caller.family_id)
                    .bind(update.caller_user_id)
                    .bind(FAMILY_ROLE_ADULT)
                    .execute(&mut *tx)
                    .await?;
                }
                FAMILY_ROLE_ADULT | FAMILY_ROLE_CHILD => {
                    if target.role == FAMILY_ROLE_OWNER {
                        return Err(FamilyDbError::PermissionDenied(
                            "transfer ownership before changing the owner's role",
                        ));
                    }
                    sqlx::query(
                        "UPDATE family_members SET role = $3 WHERE family_id = $1 AND user_id = $2",
                    )
                    .bind(caller.family_id)
                    .bind(update.target_user_id)
                    .bind(new_role)
                    .execute(&mut *tx)
                    .await?;
                    if new_role != FAMILY_ROLE_CHILD {
                        // Controls only apply to children; a promoted member
                        // must not keep (or later regain) stale restrictions.
                        sqlx::query(
                            "DELETE FROM family_parental_controls WHERE family_id = $1 AND user_id = $2",
                        )
                        .bind(caller.family_id)
                        .bind(update.target_user_id)
                        .execute(&mut *tx)
                        .await?;
                    }
                }
                _ => return Err(FamilyDbError::InvalidRole),
            }
        }
        if update.update_profile {
            sqlx::query(
                r#"
                UPDATE family_members
                SET profile_name = $3, avatar_url = $4
                WHERE family_id = $1 AND user_id = $2
                "#,
            )
            .bind(caller.family_id)
            .bind(update.target_user_id)
            .bind(update.profile_name)
            .bind(update.avatar_url)
            .execute(&mut *tx)
            .await?;
        }
        if update.update_sharing {
            sqlx::query(
                "UPDATE family_members SET share_locker = $3 WHERE family_id = $1 AND user_id = $2",
            )
            .bind(caller.family_id)
            .bind(update.target_user_id)
            .bind(update.share_locker)
            .execute(&mut *tx)
            .await?;
        }

        let row = sqlx::query_as::<_, FamilyMemberRow>(
            r#"
            SELECT fm.family_id, fm.user_id, fm.role, fm.profile_name, fm.avatar_url,
                   fm.share_locker, fm.joined_at, u.display_name,
                   u.avatar_url AS account_avatar_url
            FROM family_members fm
            JOIN users u ON u.id = fm.user_id
            WHERE fm.family_id = $1 AND fm.user_id = $2
            "#,
        )
        .bind(caller.family_id)
        .bind(update.target_user_id)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    pub async fn set_parental_controls(
        &self,
        caller_user_id: Uuid,
        target_user_id: Uuid,
        allow_explicit: bool,
        max_track_duration_ms: i64,
        allowed_start_minute_utc: i32,
        allowed_end_minute_utc: i32,
    ) -> Result<ParentalControlsRow, FamilyDbError> {
        let mut tx = self.pool.begin().await?;
        let caller = sqlx::query_as::<_, FamilyMembershipRow>(
            "SELECT family_id, role FROM family_members WHERE user_id = $1 FOR UPDATE",
        )
        .bind(caller_user_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(FamilyDbError::NotInFamily)?;
        if caller.role != FAMILY_ROLE_OWNER && caller.role != FAMILY_ROLE_ADULT {
            return Err(FamilyDbError::PermissionDenied(
                "only the owner or an adult can set parental controls",
            ));
        }
        let target = sqlx::query_as::<_, FamilyMembershipRow>(
            r#"
            SELECT family_id, role
            FROM family_members
            WHERE family_id = $1 AND user_id = $2
            "#,
        )
        .bind(caller.family_id)
        .bind(target_user_id)
        .fetch_optional(&mut *tx)
        .await?
        .ok_or(FamilyDbError::MemberNotFound)?;
        if target.role != FAMILY_ROLE_CHILD {
            return Err(FamilyDbError::PermissionDenied(
                "parental controls can only be set for child members",
            ));
        }
        let row = sqlx::query_as::<_, ParentalControlsRow>(
            r#"
            INSERT INTO family_parental_controls (
                family_id, user_id, allow_explicit, max_track_duration_ms,
                allowed_start_minute_utc, allowed_end_minute_utc
            )
            VALUES ($1, $2, $3, $4, $5, $6)
            ON CONFLICT (family_id, user_id) DO UPDATE
            SET allow_explicit = EXCLUDED.allow_explicit,
                max_track_duration_ms = EXCLUDED.max_track_duration_ms,
                allowed_start_minute_utc = EXCLUDED.allowed_start_minute_utc,
                allowed_end_minute_utc = EXCLUDED.allowed_end_minute_utc,
                updated_at = NOW()
            RETURNING family_id, user_id, allow_explicit, max_track_duration_ms,
                      allowed_start_minute_utc, allowed_end_minute_utc, updated_at
            "#,
        )
        .bind(caller.family_id)
        .bind(target_user_id)
        .bind(allow_explicit)
        .bind(max_track_duration_ms)
        .bind(allowed_start_minute_utc)
        .bind(allowed_end_minute_utc)
        .fetch_one(&mut *tx)
        .await?;
        tx.commit().await?;
        Ok(row)
    }

    pub async fn get_parental_controls(
        &self,
        family_id: Uuid,
        user_id: Uuid,
    ) -> Result<Option<ParentalControlsRow>, FamilyDbError> {
        let row = sqlx::query_as::<_, ParentalControlsRow>(
            r#"
            SELECT family_id, user_id, allow_explicit, max_track_duration_ms,
                   allowed_start_minute_utc, allowed_end_minute_utc, updated_at
            FROM family_parental_controls
            WHERE family_id = $1 AND user_id = $2
            "#,
        )
        .bind(family_id)
        .bind(user_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    pub async fn get_family_member_row(
        &self,
        family_id: Uuid,
        user_id: Uuid,
    ) -> Result<Option<FamilyMemberRow>, FamilyDbError> {
        let row = sqlx::query_as::<_, FamilyMemberRow>(
            r#"
            SELECT fm.family_id, fm.user_id, fm.role, fm.profile_name, fm.avatar_url,
                   fm.share_locker, fm.joined_at, u.display_name,
                   u.avatar_url AS account_avatar_url
            FROM family_members fm
            JOIN users u ON u.id = fm.user_id
            WHERE fm.family_id = $1 AND fm.user_id = $2
            "#,
        )
        .bind(family_id)
        .bind(user_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    pub async fn list_family_locker_tracks(
        &self,
        family_id: Uuid,
        exclude_explicit: bool,
        limit: i64,
        cursor: Option<(DateTime<Utc>, Uuid)>,
    ) -> Result<Vec<FamilyTrackRow>, FamilyDbError> {
        let (cursor_at, cursor_id) = match cursor {
            Some((created_at, id)) => (Some(created_at), Some(id)),
            None => (None, None),
        };
        let rows = sqlx::query_as::<_, FamilyTrackRow>(
            r#"
            SELECT t.id, t.user_id AS owner_user_id, t.blob_hash, b.object_key,
                   t.filename, t.title, t.artist, t.album, t.content_type,
                   t.size_bytes, t.sha256, t.track_number, t.explicit, t.created_at,
                   m.profile_name AS owner_profile_name, u.display_name AS owner_display_name
            FROM locker_tracks t
            JOIN locker_blobs b ON b.hash = t.blob_hash
            JOIN family_members m
              ON m.user_id = t.user_id AND m.family_id = $1 AND m.share_locker = TRUE
            JOIN users u ON u.id = t.user_id
            WHERE ($2::BOOL = FALSE OR NOT t.explicit)
              AND ($3::TIMESTAMPTZ IS NULL OR (t.created_at, t.id) < ($3, $4))
            ORDER BY t.created_at DESC, t.id DESC
            LIMIT $5
            "#,
        )
        .bind(family_id)
        .bind(exclude_explicit)
        .bind(cursor_at)
        .bind(cursor_id)
        .bind(limit)
        .fetch_all(&self.pool)
        .await?;
        Ok(rows)
    }

    pub async fn get_family_track_access(
        &self,
        caller_user_id: Uuid,
        track_id: Uuid,
    ) -> Result<Option<FamilyTrackAccessRow>, FamilyDbError> {
        let row = sqlx::query_as::<_, FamilyTrackAccessRow>(
            r#"
            SELECT t.id, t.user_id AS owner_user_id, t.explicit,
                   cm.role AS caller_role, cm.family_id AS caller_family_id,
                   om.share_locker AS owner_share_locker
            FROM locker_tracks t
            JOIN family_members cm ON cm.user_id = $1
            JOIN family_members om ON om.user_id = t.user_id AND om.family_id = cm.family_id
            WHERE t.id = $2
            "#,
        )
        .bind(caller_user_id)
        .bind(track_id)
        .fetch_optional(&self.pool)
        .await?;
        Ok(row)
    }

    pub async fn mark_scrobble_failed(&self, id: Uuid, last_error: &str) -> Result<(), DbError> {
        sqlx::query(
            r#"
            UPDATE scrobble_queue
            SET status = 'failed', last_error = $2
            WHERE id = $1
            "#,
        )
        .bind(id)
        .bind(last_error)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Requeue failed rows owned by `user_id`. An empty `ids` slice requeues
    /// every failed row for that user.
    pub async fn retry_failed_scrobbles(
        &self,
        user_id: Uuid,
        ids: &[Uuid],
    ) -> Result<u64, DbError> {
        let result = if ids.is_empty() {
            sqlx::query(
                r#"
                UPDATE scrobble_queue
                SET status = 'pending', attempts = 0, next_attempt_at = NOW(), last_error = ''
                WHERE user_id = $1 AND status = 'failed'
                "#,
            )
            .bind(user_id)
            .execute(&self.pool)
            .await?
        } else {
            sqlx::query(
                r#"
                UPDATE scrobble_queue
                SET status = 'pending', attempts = 0, next_attempt_at = NOW(), last_error = ''
                WHERE user_id = $1 AND status = 'failed' AND id = ANY($2)
                "#,
            )
            .bind(user_id)
            .bind(ids.to_vec())
            .execute(&self.pool)
            .await?
        };
        Ok(result.rows_affected())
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
    async fn playlists_folders_and_queue_handoff_round_trip() {
        let Some(db) = test_db().await else { return };
        let user = test_user(&db).await;

        let (desktop, _, _) = db
            .push_sync_ops(
                user,
                "desktop-1",
                &[
                    NewSyncOp {
                        client_seq: 1,
                        hlc_ms: 1_760_000_000_100,
                        namespace: "playlists".into(),
                        ciphertext: b"playlist-create".to_vec(),
                        nonce: vec![1; 12],
                        key_version: 1,
                    },
                    NewSyncOp {
                        client_seq: 2,
                        hlc_ms: 1_760_000_000_200,
                        namespace: "playlists".into(),
                        ciphertext: b"playlist-entry-put".to_vec(),
                        nonce: vec![2; 12],
                        key_version: 1,
                    },
                ],
            )
            .await
            .unwrap();
        assert_eq!(desktop.len(), 2);

        let (phone, _, _) = db
            .push_sync_ops(
                user,
                "phone-1",
                &[
                    NewSyncOp {
                        client_seq: 1,
                        hlc_ms: 1_760_000_000_300,
                        namespace: "playlist_folders".into(),
                        ciphertext: b"folder-create".to_vec(),
                        nonce: vec![3; 12],
                        key_version: 1,
                    },
                    NewSyncOp {
                        client_seq: 2,
                        hlc_ms: 1_760_000_000_400,
                        namespace: "playlist_folders".into(),
                        ciphertext: b"folder-playlist-set".to_vec(),
                        nonce: vec![4; 12],
                        key_version: 1,
                    },
                ],
            )
            .await
            .unwrap();
        assert_eq!(phone.len(), 2);

        let (all, latest, has_more) = db.pull_sync_ops(user, 0, None, 100).await.unwrap();
        assert!(!has_more);
        assert_eq!(
            all.iter()
                .map(|row| (
                    row.namespace.as_str(),
                    row.device_id.as_str(),
                    row.client_seq
                ))
                .collect::<Vec<_>>(),
            vec![
                ("playlists", "desktop-1", 1),
                ("playlists", "desktop-1", 2),
                ("playlist_folders", "phone-1", 1),
                ("playlist_folders", "phone-1", 2),
            ]
        );
        assert!(all.windows(2).all(|w| w[0].server_seq < w[1].server_seq));
        assert_eq!(latest, all[3].server_seq);
        assert_eq!(all[0].ciphertext, b"playlist-create");
        assert_eq!(all[1].nonce, vec![2; 12]);
        assert_eq!(all[2].hlc_ms, 1_760_000_000_300);
        assert_eq!(all[3].key_version, 1);

        let (playlists, _, _) = db
            .pull_sync_ops(user, 0, Some("playlists"), 100)
            .await
            .unwrap();
        assert_eq!(playlists.len(), 2);
        assert_eq!(playlists[0].ciphertext, b"playlist-create");
        assert_eq!(playlists[1].ciphertext, b"playlist-entry-put");

        let (folders, _, _) = db
            .pull_sync_ops(user, desktop[1].server_seq, Some("playlist_folders"), 100)
            .await
            .unwrap();
        assert_eq!(folders.len(), 2);
        assert_eq!(folders[0].ciphertext, b"folder-create");
        assert_eq!(folders[1].ciphertext, b"folder-playlist-set");

        let kind = "queue-handoff-v1:desktop-1";
        assert!(kind.len() <= 64);
        let ciphertext = br#"{"v":1,"device_id":"desktop-1","playing":true,"position_ms":42000}"#;
        let nonce = vec![9; 12];
        let stored = db
            .put_snapshot(&NewSyncSnapshot {
                user_id: user,
                device_id: "desktop-1",
                kind,
                through_server_seq: latest,
                ciphertext,
                nonce: &nonce,
                key_version: 1,
            })
            .await
            .unwrap();
        assert_eq!(stored.kind, kind);
        assert_eq!(stored.device_id, "desktop-1");
        assert_eq!(stored.through_server_seq, latest);
        assert_eq!(stored.ciphertext, ciphertext);

        let loaded = db.get_snapshot(user, kind).await.unwrap().unwrap();
        assert_eq!(loaded.kind, kind);
        assert_eq!(loaded.device_id, "desktop-1");
        assert_eq!(loaded.through_server_seq, latest);
        assert_eq!(loaded.ciphertext, ciphertext);
        assert_eq!(loaded.nonce, nonce);
        assert_eq!(loaded.key_version, 1);

        let updated_ciphertext =
            br#"{"v":1,"device_id":"desktop-1","playing":false,"position_ms":43000}"#;
        let updated = db
            .put_snapshot(&NewSyncSnapshot {
                user_id: user,
                device_id: "desktop-1",
                kind,
                through_server_seq: latest + 1,
                ciphertext: updated_ciphertext,
                nonce: &[8; 12],
                key_version: 1,
            })
            .await
            .unwrap();
        assert_eq!(updated.through_server_seq, latest + 1);
        let reloaded = db.get_snapshot(user, kind).await.unwrap().unwrap();
        assert_eq!(reloaded.ciphertext, updated_ciphertext);

        let shared = db
            .put_snapshot(&NewSyncSnapshot {
                user_id: user,
                device_id: "desktop-1",
                kind: "queue-handoff-v1",
                through_server_seq: latest,
                ciphertext,
                nonce: &nonce,
                key_version: 1,
            })
            .await
            .unwrap();
        assert_eq!(shared.kind, "queue-handoff-v1");
        assert!(
            db.get_snapshot(user, "queue-handoff-v1:phone-1")
                .await
                .unwrap()
                .is_none()
        );
        let loaded_shared = db
            .get_snapshot(user, "queue-handoff-v1")
            .await
            .unwrap()
            .unwrap();
        assert_eq!(loaded_shared.ciphertext, ciphertext);
        let loaded_device = db.get_snapshot(user, kind).await.unwrap().unwrap();
        assert_eq!(loaded_device.ciphertext, updated_ciphertext);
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
}
