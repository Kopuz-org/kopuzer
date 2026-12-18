//! PostgreSQL persistence layer for `kopuzer`.

use std::future::Future;
use std::pin::Pin;

use anyhow::{Context, Result};
use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use sqlx::postgres::PgPoolOptions;
use sqlx::{FromRow, PgPool, Postgres, QueryBuilder, Transaction};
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
    #[error("at most {0} active recap shares per user; delete one first")]
    RecapShareLimit(i64),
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
    #[error("backup limit of {0} per user reached")]
    BackupQuotaExceeded(i64),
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
pub struct MetadataCacheRow {
    pub cache_key: String,
    pub kind: String,
    pub payload: Vec<u8>,
    pub content_type: String,
    pub provider: String,
    pub source_url: String,
    pub found: bool,
    pub fetched_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct NewMetadataCache<'a> {
    pub cache_key: &'a str,
    pub kind: &'a str,
    pub payload: &'a [u8],
    pub content_type: &'a str,
    pub provider: &'a str,
    pub source_url: &'a str,
    pub found: bool,
    pub expires_at: DateTime<Utc>,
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
#[derive(Debug, Clone, FromRow)]
pub struct LibraryTrackRow {
    pub id: Uuid,
    pub relative_path: String,
    pub title: String,
    pub artist: String,
    pub album: String,
    pub track_number: i32,
    pub duration_ms: i64,
    pub size_bytes: i64,
    pub content_type: String,
    pub explicit: bool,
    pub mtime_unix_ms: i64,
    pub available: bool,
    pub scanned_at: DateTime<Utc>,
    pub updated_at: DateTime<Utc>,
}

#[derive(Debug, Clone)]
pub struct ScannedLibraryTrack {
    pub relative_path: String,
    pub title: String,
    pub artist: String,
    pub album: String,
    pub track_number: i32,
    pub duration_ms: i64,
    pub size_bytes: i64,
    pub content_type: String,
    pub explicit: bool,
    pub mtime_unix_ms: i64,
}

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LibraryScanSummary {
    pub added: u32,
    pub updated: u32,
    pub removed: u32,
    pub total: u32,
}

#[derive(Debug, Clone, Default, FromRow)]
pub struct LibraryStatsRow {
    pub track_count: i64,
    pub total_bytes: i64,
    pub last_scanned_at: Option<DateTime<Utc>>,
}

const LIBRARY_COLUMNS: &str = "id, relative_path, title, artist, album, track_number, duration_ms, size_bytes, content_type, explicit, mtime_unix_ms, available, scanned_at, updated_at";
const LIBRARY_SCAN_BATCH: usize = 500;

pub(crate) fn escape_like_pattern(raw: &str) -> String {
    let mut escaped = String::with_capacity(raw.len() + 2);
    escaped.push('%');
    for ch in raw.chars() {
        match ch {
            '\\' | '%' | '_' => {
                escaped.push('\\');
                escaped.push(ch);
            }
            other => escaped.push(other),
        }
    }
    escaped.push('%');
    escaped
}

#[derive(Debug, Clone)]
pub struct NewListenEvent {
    pub source: String,
    pub track_key: String,
    pub title: String,
    pub artist: String,
    pub album: String,
    pub duration_ms: i64,
    pub played_at: DateTime<Utc>,
    pub recording_id: String,
    pub isrc: String,
    pub client_id: String,
}

#[derive(Debug, Clone, Default, FromRow)]
pub struct RecapTotals {
    pub total_plays: i64,
    pub total_ms: i64,
    pub unique_artists: i64,
    pub unique_tracks: i64,
}

#[derive(Debug, Clone, FromRow)]
pub struct TopItemRow {
    pub key: String,
    pub title: String,
    pub artist: String,
    pub album: String,
    pub plays: i64,
    pub total_ms: i64,
}

#[derive(Debug, Clone, FromRow)]
pub struct RecapShareRow {
    pub token: String,
    pub user_id: Uuid,
    pub period: String,
    pub anchor: String,
    pub utc_offset_minutes: i32,
    pub snapshot: serde_json::Value,
    pub created_at: DateTime<Utc>,
    pub expires_at: DateTime<Utc>,
}

pub struct NewRecapShare<'a> {
    pub user_id: Uuid,
    pub token: &'a str,
    pub period: &'a str,
    pub anchor: &'a str,
    pub utc_offset_minutes: i32,
    pub snapshot: &'a serde_json::Value,
    pub expires_at: DateTime<Utc>,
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

    #[cfg(test)]
    pub(crate) fn pool(&self) -> &PgPool {
        &self.pool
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

    /// Returns a fresh (unexpired) metadata cache row and opportunistically
    /// removes an expired row for the same key.
    pub async fn get_metadata_cache(
        &self,
        cache_key: &str,
    ) -> Result<Option<MetadataCacheRow>, DbError> {
        let row = sqlx::query_as::<_, MetadataCacheRow>(
            r#"
            SELECT cache_key, kind, payload, content_type, provider, source_url, found, fetched_at, expires_at
            FROM metadata_cache
            WHERE cache_key = $1 AND expires_at > NOW()
            "#,
        )
        .bind(cache_key)
        .fetch_optional(&self.pool)
        .await?;

        if row.is_none() {
            let _ = sqlx::query(
                "DELETE FROM metadata_cache WHERE cache_key = $1 AND expires_at <= NOW()",
            )
            .bind(cache_key)
            .execute(&self.pool)
            .await;
        }
        Ok(row)
    }

    /// Delete every expired cache row. Reads only drop an expired row for the
    /// key they ask for, so keys nobody asks for again would otherwise stay.
    pub async fn purge_expired_metadata_cache(&self) -> Result<u64, DbError> {
        let result = sqlx::query("DELETE FROM metadata_cache WHERE expires_at <= NOW()")
            .execute(&self.pool)
            .await?;
        Ok(result.rows_affected())
    }

    pub async fn put_metadata_cache(&self, entry: &NewMetadataCache<'_>) -> Result<(), DbError> {
        sqlx::query(
            r#"
            INSERT INTO metadata_cache
                (cache_key, kind, payload, content_type, provider, source_url, found, fetched_at, expires_at)
            VALUES ($1, $2, $3, $4, $5, $6, $7, NOW(), $8)
            ON CONFLICT (cache_key) DO UPDATE
            SET kind = EXCLUDED.kind,
                payload = EXCLUDED.payload,
                content_type = EXCLUDED.content_type,
                provider = EXCLUDED.provider,
                source_url = EXCLUDED.source_url,
                found = EXCLUDED.found,
                fetched_at = NOW(),
                expires_at = EXCLUDED.expires_at
            "#,
        )
        .bind(entry.cache_key)
        .bind(entry.kind)
        .bind(entry.payload)
        .bind(entry.content_type)
        .bind(entry.provider)
        .bind(entry.source_url)
        .bind(entry.found)
        .bind(entry.expires_at)
        .execute(&self.pool)
        .await?;
        Ok(())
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

    pub async fn get_listening_stats_enabled(&self, user_id: Uuid) -> Result<bool, DbError> {
        let enabled: Option<bool> =
            sqlx::query_scalar("SELECT enabled FROM listening_stats_settings WHERE user_id = $1")
                .bind(user_id)
                .fetch_optional(&self.pool)
                .await?;
        Ok(enabled.unwrap_or(false))
    }

    /// Updates the opt-in flag. Disabling with `purge_existing` deletes the
    /// user's raw listen events and recap shares in the same transaction.
    pub async fn set_listening_stats_enabled(
        &self,
        user_id: Uuid,
        enabled: bool,
        purge_existing: bool,
    ) -> Result<bool, DbError> {
        let mut tx = self.pool.begin().await?;
        sqlx::query(
            r#"
            INSERT INTO listening_stats_settings (user_id, enabled, updated_at)
            VALUES ($1, $2, NOW())
            ON CONFLICT (user_id) DO UPDATE
            SET enabled = EXCLUDED.enabled,
                updated_at = NOW()
            "#,
        )
        .bind(user_id)
        .bind(enabled)
        .execute(&mut *tx)
        .await?;

        if !enabled && purge_existing {
            sqlx::query("DELETE FROM listen_events WHERE user_id = $1")
                .bind(user_id)
                .execute(&mut *tx)
                .await?;
            sqlx::query("DELETE FROM recap_shares WHERE user_id = $1")
                .bind(user_id)
                .execute(&mut *tx)
                .await?;
        }
        tx.commit().await?;
        Ok(enabled)
    }

    pub async fn record_listen_events(
        &self,
        user_id: Uuid,
        listens: &[NewListenEvent],
    ) -> Result<(u32, u32), DbError> {
        let mut tx = self.pool.begin().await?;
        let mut accepted = 0u32;
        let mut deduplicated = 0u32;
        for listen in listens {
            let inserted: Option<i64> = sqlx::query_scalar(
                r#"
                INSERT INTO listen_events (
                    user_id, source, track_key, title, artist, album, duration_ms,
                    played_at, recording_id, isrc, client_id
                )
                VALUES ($1, $2, $3, $4, $5, $6, $7, $8, $9, $10, $11)
                ON CONFLICT (user_id, client_id) WHERE client_id <> '' DO NOTHING
                RETURNING id
                "#,
            )
            .bind(user_id)
            .bind(&listen.source)
            .bind(&listen.track_key)
            .bind(&listen.title)
            .bind(&listen.artist)
            .bind(&listen.album)
            .bind(listen.duration_ms)
            .bind(listen.played_at)
            .bind(&listen.recording_id)
            .bind(&listen.isrc)
            .bind(&listen.client_id)
            .fetch_optional(&mut *tx)
            .await?;
            match inserted {
                Some(_) => accepted += 1,
                None => deduplicated += 1,
            }
        }
        tx.commit().await?;
        Ok((accepted, deduplicated))
    }

    pub async fn recap_aggregates(
        &self,
        user_id: Uuid,
        start: DateTime<Utc>,
        end: DateTime<Utc>,
    ) -> Result<
        (
            RecapTotals,
            Vec<TopItemRow>,
            Vec<TopItemRow>,
            Vec<TopItemRow>,
        ),
        DbError,
    > {
        let mut tx = self.pool.begin().await?;
        sqlx::query("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
            .execute(&mut *tx)
            .await?;

        let totals = sqlx::query_as::<_, RecapTotals>(
            r#"
            SELECT COUNT(*)::BIGINT AS total_plays,
                   COALESCE(SUM(duration_ms), 0)::BIGINT AS total_ms,
                   COUNT(DISTINCT LOWER(BTRIM(artist)))::BIGINT AS unique_artists,
                   COUNT(DISTINCT (source, track_key))::BIGINT AS unique_tracks
            FROM listen_events
            WHERE user_id = $1 AND played_at >= $2 AND played_at < $3
            "#,
        )
        .bind(user_id)
        .bind(start)
        .bind(end)
        .fetch_one(&mut *tx)
        .await?;

        let top_artists = sqlx::query_as::<_, TopItemRow>(
            r#"
            SELECT LOWER(BTRIM(artist)) AS key,
                   MAX(artist) AS title,
                   MAX(artist) AS artist,
                   ''::TEXT AS album,
                   COUNT(*)::BIGINT AS plays,
                   COALESCE(SUM(duration_ms), 0)::BIGINT AS total_ms
            FROM listen_events
            WHERE user_id = $1 AND played_at >= $2 AND played_at < $3
            GROUP BY LOWER(BTRIM(artist))
            ORDER BY plays DESC, total_ms DESC, key ASC
            LIMIT 5
            "#,
        )
        .bind(user_id)
        .bind(start)
        .bind(end)
        .fetch_all(&mut *tx)
        .await?;

        let top_tracks = sqlx::query_as::<_, TopItemRow>(
            r#"
            SELECT track_key AS key,
                   MAX(title) AS title,
                   MAX(artist) AS artist,
                   MAX(album) AS album,
                   COUNT(*)::BIGINT AS plays,
                   COALESCE(SUM(duration_ms), 0)::BIGINT AS total_ms
            FROM listen_events
            WHERE user_id = $1 AND played_at >= $2 AND played_at < $3
            GROUP BY source, track_key
            ORDER BY plays DESC, total_ms DESC, key ASC, source ASC
            LIMIT 10
            "#,
        )
        .bind(user_id)
        .bind(start)
        .bind(end)
        .fetch_all(&mut *tx)
        .await?;

        let top_albums = sqlx::query_as::<_, TopItemRow>(
            r#"
            SELECT LOWER(BTRIM(album)) AS key,
                   MAX(album) AS title,
                   MAX(artist) AS artist,
                   MAX(album) AS album,
                   COUNT(*)::BIGINT AS plays,
                   COALESCE(SUM(duration_ms), 0)::BIGINT AS total_ms
            FROM listen_events
            WHERE user_id = $1 AND played_at >= $2 AND played_at < $3 AND BTRIM(album) <> ''
            GROUP BY LOWER(BTRIM(album))
            ORDER BY plays DESC, total_ms DESC, key ASC
            LIMIT 5
            "#,
        )
        .bind(user_id)
        .bind(start)
        .bind(end)
        .fetch_all(&mut *tx)
        .await?;

        tx.commit().await?;
        Ok((totals, top_artists, top_tracks, top_albums))
    }

    /// Store a recap share unless the user already has `max_active` unexpired
    /// ones. The user's expired shares are deleted in the same statement.
    pub async fn create_recap_share(
        &self,
        share: &NewRecapShare<'_>,
        max_active: i64,
    ) -> Result<RecapShareRow, DbError> {
        let row = sqlx::query_as::<_, RecapShareRow>(
            r#"
            WITH purged AS (
                DELETE FROM recap_shares WHERE user_id = $2 AND expires_at <= NOW()
            )
            INSERT INTO recap_shares (
                token, user_id, period, anchor, utc_offset_minutes, snapshot, expires_at
            )
            SELECT $1, $2, $3, $4, $5, $6, $7
            WHERE (
                SELECT COUNT(*) FROM recap_shares WHERE user_id = $2 AND expires_at > NOW()
            ) < $8
            RETURNING token, user_id, period, anchor, utc_offset_minutes, snapshot, created_at, expires_at
            "#,
        )
        .bind(share.token)
        .bind(share.user_id)
        .bind(share.period)
        .bind(share.anchor)
        .bind(share.utc_offset_minutes)
        .bind(share.snapshot)
        .bind(share.expires_at)
        .bind(max_active)
        .fetch_optional(&self.pool)
        .await?;
        row.ok_or(DbError::RecapShareLimit(max_active))
    }

    pub async fn get_active_recap_share(
        &self,
        token: &str,
    ) -> Result<Option<RecapShareRow>, DbError> {
        let row = sqlx::query_as::<_, RecapShareRow>(
            r#"
            SELECT token, user_id, period, anchor, utc_offset_minutes, snapshot, created_at, expires_at
            FROM recap_shares
            WHERE token = $1 AND expires_at > NOW()
            "#,
        )
        .bind(token)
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

    pub async fn delete_recap_share(&self, user_id: Uuid, token: &str) -> Result<bool, DbError> {
        let result = sqlx::query("DELETE FROM recap_shares WHERE token = $1 AND user_id = $2")
            .bind(token)
            .bind(user_id)
            .execute(&self.pool)
            .await?;
        Ok(result.rows_affected() > 0)
    }

    pub async fn apply_library_scan(
        &self,
        tracks: &[ScannedLibraryTrack],
    ) -> Result<LibraryScanSummary, DbError> {
        let mut tx = self.pool.begin().await?;
        let select_existing = format!("SELECT {LIBRARY_COLUMNS} FROM library_tracks FOR UPDATE");
        let existing_rows = sqlx::query_as::<_, LibraryTrackRow>(&select_existing)
            .fetch_all(&mut *tx)
            .await?;
        let existing: std::collections::HashMap<String, LibraryTrackRow> = existing_rows
            .into_iter()
            .map(|row| (row.relative_path.clone(), row))
            .collect();

        let now = Utc::now();
        let mut seen = std::collections::HashSet::with_capacity(tracks.len());
        let mut inserts: Vec<(Uuid, &ScannedLibraryTrack)> = Vec::new();
        let mut updates: Vec<&ScannedLibraryTrack> = Vec::new();
        let mut unchanged: Vec<String> = Vec::new();

        for track in tracks {
            if !seen.insert(track.relative_path.clone()) {
                continue;
            }
            match existing.get(&track.relative_path) {
                None => inserts.push((Uuid::new_v4(), track)),
                Some(row) => {
                    let changed = row.title != track.title
                        || row.artist != track.artist
                        || row.album != track.album
                        || row.track_number != track.track_number
                        || row.duration_ms != track.duration_ms
                        || row.size_bytes != track.size_bytes
                        || row.content_type != track.content_type
                        || row.explicit != track.explicit
                        || row.mtime_unix_ms != track.mtime_unix_ms
                        || !row.available;
                    if changed {
                        updates.push(track);
                    } else {
                        unchanged.push(track.relative_path.clone());
                    }
                }
            }
        }

        // Missing files are marked unavailable rather than deleted, so a file
        // that comes back at the same path keeps its track id and client
        // references to it stay valid.
        let mut removed_paths: Vec<String> = existing
            .values()
            .filter(|row| row.available && !seen.contains(&row.relative_path))
            .map(|row| row.relative_path.clone())
            .collect();
        removed_paths.sort();
        if !removed_paths.is_empty() {
            sqlx::query(
                "UPDATE library_tracks SET available = FALSE, updated_at = NOW() WHERE relative_path = ANY($1)",
            )
                .bind(&removed_paths)
                .execute(&mut *tx)
                .await?;
        }

        for chunk in inserts.chunks(LIBRARY_SCAN_BATCH) {
            let mut builder = QueryBuilder::new(
                "INSERT INTO library_tracks (id, relative_path, title, artist, album, track_number, duration_ms, size_bytes, content_type, explicit, mtime_unix_ms, available, scanned_at, updated_at) ",
            );
            builder.push_values(chunk, |mut row, (id, track)| {
                row.push_bind(*id)
                    .push_bind(&track.relative_path)
                    .push_bind(&track.title)
                    .push_bind(&track.artist)
                    .push_bind(&track.album)
                    .push_bind(track.track_number)
                    .push_bind(track.duration_ms)
                    .push_bind(track.size_bytes)
                    .push_bind(&track.content_type)
                    .push_bind(track.explicit)
                    .push_bind(track.mtime_unix_ms)
                    .push_bind(true)
                    .push_bind(now)
                    .push_bind(now);
            });
            builder.build().execute(&mut *tx).await?;
        }

        for chunk in updates.chunks(LIBRARY_SCAN_BATCH) {
            let mut builder = QueryBuilder::new(
                "INSERT INTO library_tracks (id, relative_path, title, artist, album, track_number, duration_ms, size_bytes, content_type, explicit, mtime_unix_ms, available, scanned_at, updated_at) ",
            );
            builder.push_values(chunk, |mut row, track| {
                let id = existing
                    .get(&track.relative_path)
                    .map(|row| row.id)
                    .unwrap_or_else(Uuid::new_v4);
                row.push_bind(id)
                    .push_bind(&track.relative_path)
                    .push_bind(&track.title)
                    .push_bind(&track.artist)
                    .push_bind(&track.album)
                    .push_bind(track.track_number)
                    .push_bind(track.duration_ms)
                    .push_bind(track.size_bytes)
                    .push_bind(&track.content_type)
                    .push_bind(track.explicit)
                    .push_bind(track.mtime_unix_ms)
                    .push_bind(true)
                    .push_bind(now)
                    .push_bind(now);
            });
            builder.push(
                " ON CONFLICT (relative_path) DO UPDATE SET title = EXCLUDED.title, artist = EXCLUDED.artist, album = EXCLUDED.album, track_number = EXCLUDED.track_number, duration_ms = EXCLUDED.duration_ms, size_bytes = EXCLUDED.size_bytes, content_type = EXCLUDED.content_type, explicit = EXCLUDED.explicit, mtime_unix_ms = EXCLUDED.mtime_unix_ms, available = TRUE, scanned_at = EXCLUDED.scanned_at, updated_at = EXCLUDED.updated_at",
            );
            builder.build().execute(&mut *tx).await?;
        }

        for chunk in unchanged.chunks(LIBRARY_SCAN_BATCH) {
            sqlx::query(
                "UPDATE library_tracks SET scanned_at = NOW(), available = TRUE WHERE relative_path = ANY($1)",
            )
            .bind(chunk)
            .execute(&mut *tx)
            .await?;
        }

        tx.commit().await?;
        Ok(LibraryScanSummary {
            added: inserts.len() as u32,
            updated: updates.len() as u32,
            removed: removed_paths.len() as u32,
            total: seen.len() as u32,
        })
    }

    pub async fn list_library_tracks(
        &self,
        limit: i64,
        offset: i64,
        query: Option<&str>,
    ) -> Result<(Vec<LibraryTrackRow>, bool), DbError> {
        let fetch_limit = limit.clamp(1, 500) + 1;
        let mut rows = if let Some(needle) = query
            .map(str::trim)
            .filter(|value| !value.is_empty())
            .map(escape_like_pattern)
        {
            let sql = format!(
                "SELECT {LIBRARY_COLUMNS} FROM library_tracks \
                 WHERE available = TRUE AND (title ILIKE $1 ESCAPE '\\' OR artist ILIKE $1 ESCAPE '\\' OR album ILIKE $1 ESCAPE '\\' OR relative_path ILIKE $1 ESCAPE '\\') \
                 ORDER BY LOWER(title) ASC, LOWER(artist) ASC, relative_path ASC, id ASC \
                 LIMIT $2 OFFSET $3"
            );
            sqlx::query_as::<_, LibraryTrackRow>(&sql)
                .bind(&needle)
                .bind(fetch_limit)
                .bind(offset.max(0))
                .fetch_all(&self.pool)
                .await?
        } else {
            let sql = format!(
                "SELECT {LIBRARY_COLUMNS} FROM library_tracks \
                 WHERE available = TRUE \
                 ORDER BY LOWER(title) ASC, LOWER(artist) ASC, relative_path ASC, id ASC \
                 LIMIT $1 OFFSET $2"
            );
            sqlx::query_as::<_, LibraryTrackRow>(&sql)
                .bind(fetch_limit)
                .bind(offset.max(0))
                .fetch_all(&self.pool)
                .await?
        };

        let has_more = rows.len() as i64 == fetch_limit;
        if has_more {
            rows.pop();
        }
        Ok((rows, has_more))
    }

    pub async fn get_library_track(&self, id: Uuid) -> Result<Option<LibraryTrackRow>, DbError> {
        let sql = format!("SELECT {LIBRARY_COLUMNS} FROM library_tracks WHERE id = $1");
        let row = sqlx::query_as::<_, LibraryTrackRow>(&sql)
            .bind(id)
            .fetch_optional(&self.pool)
            .await?;
        Ok(row)
    }

    pub async fn library_stats(&self) -> Result<LibraryStatsRow, DbError> {
        let row = sqlx::query_as::<_, LibraryStatsRow>(
            "SELECT COUNT(*)::BIGINT AS track_count, COALESCE(SUM(size_bytes), 0)::BIGINT AS total_bytes, MAX(scanned_at) AS last_scanned_at \
             FROM library_tracks WHERE available = TRUE",
        )
        .fetch_one(&self.pool)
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

    #[cfg(test)]
    pub(crate) async fn clear_library_tracks(&self) -> Result<(), sqlx::Error> {
        sqlx::query("DELETE FROM library_tracks")
            .execute(&self.pool)
            .await?;
        Ok(())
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
impl Database {
    /// A pool that never opens a connection until a query runs, for tests
    /// that only exercise Redis-backed services.
    pub(crate) fn test_lazy() -> Self {
        let options: sqlx::postgres::PgConnectOptions =
            "postgres://kopuzer:kopuzer@127.0.0.1:5432/kopuzer"
                .parse()
                .expect("valid dummy database URL");
        let pool = PgPoolOptions::new()
            .max_connections(1)
            .connect_lazy_with(options);
        Self { pool }
    }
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
                namespaces: Vec::new(),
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
                namespaces: Vec::new(),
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
                namespaces: Vec::new(),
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
