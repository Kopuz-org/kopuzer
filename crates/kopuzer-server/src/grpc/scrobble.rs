use chrono::Utc;
use kopuzer_proto::v1::scrobble_service_server::ScrobbleService;
use kopuzer_proto::v1::{
    GetScrobbleSettingsRequest, ListScrobbleQueueRequest, ListScrobbleQueueResponse,
    RetryScrobblesRequest, RetryScrobblesResponse, ScrobbleQueueItem, ScrobbleRecord,
    ScrobbleSettings, SubmitScrobblesRequest, SubmitScrobblesResponse,
    UpdateScrobbleSettingsRequest,
};
use tonic::{Request, Response, Status};
use uuid::Uuid;

use crate::db::{
    Database, NewScrobbleRecord, NewScrobbleSettings, ScrobbleQueueRow, ScrobbleSettingsRow,
};
use crate::grpc::AppState;

pub const MAX_BATCH_SIZE: usize = 500;
pub const MAX_ARTIST_LEN: usize = 1024;
pub const MAX_TRACK_LEN: usize = 1024;
pub const MAX_ALBUM_LEN: usize = 1024;
pub const MAX_ALBUM_ARTIST_LEN: usize = 1024;
pub const MAX_CLIENT_ID_LEN: usize = 255;
pub const MAX_MBID_LEN: usize = 128;
pub const MAX_ISRC_LEN: usize = 64;
pub const MAX_USERNAME_LEN: usize = 255;
pub const MAX_SECRET_LEN: usize = 512;
pub const MAX_FUTURE_SKEW_MS: i64 = 10 * 60 * 1000;
pub const DEFAULT_QUEUE_LIMIT: i64 = 100;
pub const MAX_QUEUE_LIMIT: u32 = 500;

fn internal(error: impl std::fmt::Display) -> Status {
    Status::internal(error.to_string())
}

fn trim_capped(field: &str, raw: &str, max: usize) -> Result<String, Status> {
    let trimmed = raw.trim();
    if trimmed.len() > max {
        return Err(Status::invalid_argument(format!(
            "{field} must be at most {max} bytes"
        )));
    }
    Ok(trimmed.to_string())
}

fn settings_to_proto(row: &ScrobbleSettingsRow) -> ScrobbleSettings {
    ScrobbleSettings {
        enabled: row.enabled,
        lastfm_enabled: row.lastfm_enabled,
        listenbrainz_enabled: row.listenbrainz_enabled,
        lastfm_username: row.lastfm_username.clone(),
        has_lastfm_session_key: !row.lastfm_session_key.trim().is_empty(),
        has_listenbrainz_token: !row.listenbrainz_token.trim().is_empty(),
        listenbrainz_username: row.listenbrainz_username.clone(),
    }
}

fn default_settings() -> ScrobbleSettings {
    ScrobbleSettings {
        enabled: false,
        lastfm_enabled: false,
        listenbrainz_enabled: false,
        lastfm_username: String::new(),
        has_lastfm_session_key: false,
        has_listenbrainz_token: false,
        listenbrainz_username: String::new(),
    }
}

fn resolve_settings_update(
    user_id: Uuid,
    existing: Option<&ScrobbleSettingsRow>,
    req: UpdateScrobbleSettingsRequest,
) -> Result<NewScrobbleSettings, Status> {
    let lastfm_username = trim_capped("lastfm_username", &req.lastfm_username, MAX_USERNAME_LEN)?;
    let listenbrainz_username = trim_capped(
        "listenbrainz_username",
        &req.listenbrainz_username,
        MAX_USERNAME_LEN,
    )?;
    let incoming_lastfm_key = trim_capped(
        "lastfm_session_key",
        &req.lastfm_session_key,
        MAX_SECRET_LEN,
    )?;
    let incoming_listenbrainz_token = trim_capped(
        "listenbrainz_token",
        &req.listenbrainz_token,
        MAX_SECRET_LEN,
    )?;

    let lastfm_session_key = if req.clear_lastfm_session_key {
        String::new()
    } else if !incoming_lastfm_key.is_empty() {
        incoming_lastfm_key
    } else {
        existing
            .map(|row| row.lastfm_session_key.clone())
            .unwrap_or_default()
    };
    let listenbrainz_token = if req.clear_listenbrainz_token {
        String::new()
    } else if !incoming_listenbrainz_token.is_empty() {
        incoming_listenbrainz_token
    } else {
        existing
            .map(|row| row.listenbrainz_token.clone())
            .unwrap_or_default()
    };

    if req.lastfm_enabled && lastfm_session_key.trim().is_empty() {
        return Err(Status::invalid_argument(
            "lastfm_session_key is required when lastfm is enabled",
        ));
    }
    if req.lastfm_enabled && lastfm_username.is_empty() {
        return Err(Status::invalid_argument(
            "lastfm_username is required when lastfm is enabled",
        ));
    }
    if req.listenbrainz_enabled && listenbrainz_token.trim().is_empty() {
        return Err(Status::invalid_argument(
            "listenbrainz_token is required when listenbrainz is enabled",
        ));
    }
    let has_lastfm = req.lastfm_enabled && !lastfm_session_key.trim().is_empty();
    let has_listenbrainz = req.listenbrainz_enabled && !listenbrainz_token.trim().is_empty();
    if req.enabled && !has_lastfm && !has_listenbrainz {
        return Err(Status::invalid_argument(
            "enabling scrobble relay requires at least one enabled service with a stored credential",
        ));
    }

    Ok(NewScrobbleSettings {
        user_id,
        enabled: req.enabled,
        lastfm_enabled: req.lastfm_enabled,
        listenbrainz_enabled: req.listenbrainz_enabled,
        lastfm_username,
        lastfm_session_key,
        listenbrainz_username,
        listenbrainz_token,
    })
}

pub async fn get_settings(db: &Database, user_id: Uuid) -> Result<ScrobbleSettings, Status> {
    let row = db.get_scrobble_settings(user_id).await.map_err(internal)?;
    Ok(match row {
        Some(row) => settings_to_proto(&row),
        None => default_settings(),
    })
}

pub async fn update_settings(
    db: &Database,
    user_id: Uuid,
    req: UpdateScrobbleSettingsRequest,
) -> Result<ScrobbleSettings, Status> {
    let existing = db.get_scrobble_settings(user_id).await.map_err(internal)?;
    let resolved = resolve_settings_update(user_id, existing.as_ref(), req)?;
    let row = db
        .upsert_scrobble_settings(&resolved)
        .await
        .map_err(internal)?;
    Ok(settings_to_proto(&row))
}

fn validate_record(
    index: usize,
    record: &ScrobbleRecord,
    now_ms: i64,
) -> Result<NewScrobbleRecord, Status> {
    let artist = trim_capped(
        &format!("scrobble {index} artist"),
        &record.artist,
        MAX_ARTIST_LEN,
    )?;
    if artist.is_empty() {
        return Err(Status::invalid_argument(format!(
            "scrobble {index} artist must not be empty"
        )));
    }
    let track = trim_capped(
        &format!("scrobble {index} track"),
        &record.track,
        MAX_TRACK_LEN,
    )?;
    if track.is_empty() {
        return Err(Status::invalid_argument(format!(
            "scrobble {index} track must not be empty"
        )));
    }
    let album = trim_capped(
        &format!("scrobble {index} album"),
        &record.album,
        MAX_ALBUM_LEN,
    )?;
    let album_artist = trim_capped(
        &format!("scrobble {index} album_artist"),
        &record.album_artist,
        MAX_ALBUM_ARTIST_LEN,
    )?;
    let musicbrainz_recording_id = trim_capped(
        &format!("scrobble {index} musicbrainz_recording_id"),
        &record.musicbrainz_recording_id,
        MAX_MBID_LEN,
    )?;
    let isrc = trim_capped(
        &format!("scrobble {index} isrc"),
        &record.isrc,
        MAX_ISRC_LEN,
    )?;
    let client_id = trim_capped(
        &format!("scrobble {index} client_id"),
        &record.client_id,
        MAX_CLIENT_ID_LEN,
    )?;

    if record.played_at_unix_ms <= 0 {
        return Err(Status::invalid_argument(format!(
            "scrobble {index} played_at_unix_ms must be positive"
        )));
    }
    if record.played_at_unix_ms > now_ms.saturating_add(MAX_FUTURE_SKEW_MS) {
        return Err(Status::invalid_argument(format!(
            "scrobble {index} played_at_unix_ms is too far in the future"
        )));
    }
    if record.duration_ms == 0 {
        return Err(Status::invalid_argument(format!(
            "scrobble {index} duration_ms must be greater than zero"
        )));
    }
    let duration_ms = i64::try_from(record.duration_ms).map_err(|_| {
        Status::invalid_argument(format!("scrobble {index} duration_ms is too large"))
    })?;

    Ok(NewScrobbleRecord {
        artist,
        track,
        album,
        album_artist,
        played_at_unix_ms: record.played_at_unix_ms,
        duration_ms,
        musicbrainz_recording_id,
        isrc,
        client_id,
    })
}

fn validate_batch(
    records: &[ScrobbleRecord],
    now_ms: i64,
) -> Result<Vec<NewScrobbleRecord>, Status> {
    if records.len() > MAX_BATCH_SIZE {
        return Err(Status::invalid_argument(format!(
            "at most {MAX_BATCH_SIZE} scrobbles can be submitted per request"
        )));
    }
    records
        .iter()
        .enumerate()
        .map(|(index, record)| validate_record(index, record, now_ms))
        .collect()
}

pub async fn submit_scrobbles(
    db: &Database,
    user_id: Uuid,
    req: SubmitScrobblesRequest,
) -> Result<SubmitScrobblesResponse, Status> {
    let settings = db.get_scrobble_settings(user_id).await.map_err(internal)?;
    let settings = match settings {
        Some(settings) if settings.enabled => settings,
        _ => {
            return Err(Status::failed_precondition("scrobble relay is not enabled"));
        }
    };

    let mut services = Vec::new();
    if settings.lastfm_enabled && !settings.lastfm_session_key.trim().is_empty() {
        services.push("lastfm");
    }
    if settings.listenbrainz_enabled && !settings.listenbrainz_token.trim().is_empty() {
        services.push("listenbrainz");
    }
    if services.is_empty() {
        return Err(Status::failed_precondition(
            "no scrobble service is enabled for this account",
        ));
    }

    let now_ms = Utc::now().timestamp_millis();
    let records = validate_batch(&req.scrobbles, now_ms)?;
    let (queued, deduplicated) = db
        .enqueue_scrobbles(user_id, &services, &records)
        .await
        .map_err(internal)?;

    Ok(SubmitScrobblesResponse {
        queued_count: queued,
        deduplicated_count: deduplicated,
    })
}

fn queue_row_to_proto(row: ScrobbleQueueRow) -> ScrobbleQueueItem {
    ScrobbleQueueItem {
        id: row.id.to_string(),
        scrobble: Some(ScrobbleRecord {
            artist: row.artist,
            track: row.track,
            album: row.album,
            album_artist: row.album_artist,
            played_at_unix_ms: row.played_at_unix_ms,
            duration_ms: row.duration_ms.max(0) as u64,
            musicbrainz_recording_id: row.musicbrainz_recording_id,
            isrc: row.isrc,
            client_id: row.client_id,
        }),
        service: row.service,
        status: row.status,
        attempts: row.attempts.max(0) as u32,
        last_error: row.last_error,
        next_attempt_at_unix_ms: row.next_attempt_at.timestamp_millis(),
        created_at_unix_ms: row.created_at.timestamp_millis(),
        sent_at_unix_ms: row
            .sent_at
            .map(|sent_at| sent_at.timestamp_millis())
            .unwrap_or(0),
    }
}

pub async fn list_scrobble_queue(
    db: &Database,
    user_id: Uuid,
    req: ListScrobbleQueueRequest,
) -> Result<ListScrobbleQueueResponse, Status> {
    let status = req.status.trim();
    if !status.is_empty() && !matches!(status, "pending" | "sent" | "failed") {
        return Err(Status::invalid_argument(
            "status must be one of pending, sent, or failed",
        ));
    }
    let limit = if req.limit == 0 {
        DEFAULT_QUEUE_LIMIT
    } else {
        i64::from(req.limit.min(MAX_QUEUE_LIMIT))
    };
    let rows = db
        .list_scrobble_queue(user_id, status, limit)
        .await
        .map_err(internal)?;
    Ok(ListScrobbleQueueResponse {
        items: rows.into_iter().map(queue_row_to_proto).collect(),
    })
}

pub async fn retry_scrobbles(
    db: &Database,
    user_id: Uuid,
    req: RetryScrobblesRequest,
) -> Result<RetryScrobblesResponse, Status> {
    let mut ids = Vec::with_capacity(req.ids.len());
    for raw in req.ids {
        let raw = raw.trim();
        let id = Uuid::parse_str(raw)
            .map_err(|_| Status::invalid_argument(format!("invalid scrobble queue id: {raw}")))?;
        ids.push(id);
    }
    let requeued = db
        .retry_failed_scrobbles(user_id, &ids)
        .await
        .map_err(internal)?;
    Ok(RetryScrobblesResponse {
        requeued_count: requeued as u32,
    })
}

#[derive(Clone)]
pub struct ScrobbleGrpc {
    state: AppState,
}

impl ScrobbleGrpc {
    pub fn new(state: AppState) -> Self {
        Self { state }
    }
}

#[tonic::async_trait]
impl ScrobbleService for ScrobbleGrpc {
    #[tracing::instrument(skip(self, request))]
    async fn get_settings(
        &self,
        request: Request<GetScrobbleSettingsRequest>,
    ) -> Result<Response<ScrobbleSettings>, Status> {
        let auth = self.state.authenticate(&request)?;
        let settings = get_settings(&self.state.db, auth.user_id).await?;
        Ok(Response::new(settings))
    }

    #[tracing::instrument(skip(self, request))]
    async fn update_settings(
        &self,
        request: Request<UpdateScrobbleSettingsRequest>,
    ) -> Result<Response<ScrobbleSettings>, Status> {
        let auth = self.state.authenticate(&request)?;
        let settings = update_settings(&self.state.db, auth.user_id, request.into_inner()).await?;
        Ok(Response::new(settings))
    }

    #[tracing::instrument(skip(self, request))]
    async fn submit_scrobbles(
        &self,
        request: Request<SubmitScrobblesRequest>,
    ) -> Result<Response<SubmitScrobblesResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        let response = submit_scrobbles(&self.state.db, auth.user_id, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    #[tracing::instrument(skip(self, request))]
    async fn list_scrobble_queue(
        &self,
        request: Request<ListScrobbleQueueRequest>,
    ) -> Result<Response<ListScrobbleQueueResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        let response =
            list_scrobble_queue(&self.state.db, auth.user_id, request.into_inner()).await?;
        Ok(Response::new(response))
    }

    #[tracing::instrument(skip(self, request))]
    async fn retry_scrobbles(
        &self,
        request: Request<RetryScrobblesRequest>,
    ) -> Result<Response<RetryScrobblesResponse>, Status> {
        let auth = self.state.authenticate(&request)?;
        let response = retry_scrobbles(&self.state.db, auth.user_id, request.into_inner()).await?;
        Ok(Response::new(response))
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::Utc;

    fn record(artist: &str, track: &str) -> ScrobbleRecord {
        ScrobbleRecord {
            artist: artist.to_string(),
            track: track.to_string(),
            album: String::new(),
            album_artist: String::new(),
            played_at_unix_ms: Utc::now().timestamp_millis() - 1_000,
            duration_ms: 180_000,
            musicbrainz_recording_id: String::new(),
            isrc: String::new(),
            client_id: "client-1".to_string(),
        }
    }

    fn update_req() -> UpdateScrobbleSettingsRequest {
        UpdateScrobbleSettingsRequest {
            enabled: true,
            lastfm_enabled: true,
            listenbrainz_enabled: false,
            lastfm_session_key: "session-key".to_string(),
            clear_lastfm_session_key: false,
            listenbrainz_token: String::new(),
            clear_listenbrainz_token: false,
            lastfm_username: "alice".to_string(),
            listenbrainz_username: String::new(),
        }
    }

    #[test]
    fn enabling_requires_a_configured_service_and_fields() {
        let user = Uuid::new_v4();
        let mut req = update_req();
        req.lastfm_session_key.clear();
        assert_eq!(
            resolve_settings_update(user, None, req).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );

        let mut req = update_req();
        req.lastfm_username = "   ".to_string();
        assert_eq!(
            resolve_settings_update(user, None, req).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );

        let req = UpdateScrobbleSettingsRequest {
            enabled: true,
            lastfm_enabled: false,
            listenbrainz_enabled: false,
            ..Default::default()
        };
        assert_eq!(
            resolve_settings_update(user, None, req).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }

    #[test]
    fn empty_secret_preserves_existing_value_and_clear_flag_wins() {
        let user = Uuid::new_v4();
        let existing = ScrobbleSettingsRow {
            user_id: user,
            enabled: true,
            lastfm_enabled: true,
            listenbrainz_enabled: false,
            lastfm_username: "alice".to_string(),
            lastfm_session_key: "stored-key".to_string(),
            listenbrainz_username: String::new(),
            listenbrainz_token: String::new(),
            updated_at: Utc::now(),
        };
        let resolved = resolve_settings_update(
            user,
            Some(&existing),
            UpdateScrobbleSettingsRequest {
                enabled: true,
                lastfm_enabled: true,
                listenbrainz_enabled: false,
                lastfm_session_key: "  ".to_string(),
                clear_lastfm_session_key: false,
                lastfm_username: "alice".to_string(),
                ..Default::default()
            },
        )
        .unwrap();
        assert_eq!(resolved.lastfm_session_key, "stored-key");

        let mut cleared = update_req();
        cleared.clear_lastfm_session_key = true;
        assert_eq!(
            resolve_settings_update(user, Some(&existing), cleared.clone())
                .unwrap_err()
                .code(),
            tonic::Code::InvalidArgument
        );

        cleared.lastfm_enabled = false;
        cleared.enabled = false;
        let resolved = resolve_settings_update(user, Some(&existing), cleared).unwrap();
        assert!(resolved.lastfm_session_key.is_empty());
    }

    #[test]
    fn settings_proto_masks_secrets() {
        let user = Uuid::new_v4();
        let row = ScrobbleSettingsRow {
            user_id: user,
            enabled: true,
            lastfm_enabled: true,
            listenbrainz_enabled: true,
            lastfm_username: "alice".to_string(),
            lastfm_session_key: "secret-key".to_string(),
            listenbrainz_username: "bob".to_string(),
            listenbrainz_token: "secret-token".to_string(),
            updated_at: Utc::now(),
        };
        let proto = settings_to_proto(&row);
        assert!(proto.has_lastfm_session_key);
        assert!(proto.has_listenbrainz_token);
        assert_eq!(proto.lastfm_username, "alice");
        assert_eq!(proto.listenbrainz_username, "bob");
    }

    #[test]
    fn record_validation_checks_required_fields_and_bounds() {
        let now = 1_800_000_000_000i64;

        assert!(validate_record(0, &record("Artist", "Track"), now).is_ok());

        let mut missing_artist = record(" ", "Track");
        missing_artist.played_at_unix_ms = now - 1_000;
        assert!(validate_record(0, &missing_artist, now).is_err());

        let mut zero_duration = record("Artist", "Track");
        zero_duration.played_at_unix_ms = now - 1_000;
        zero_duration.duration_ms = 0;
        assert!(validate_record(0, &zero_duration, now).is_err());

        let mut future = record("Artist", "Track");
        future.played_at_unix_ms = now + MAX_FUTURE_SKEW_MS + 1;
        assert!(validate_record(0, &future, now).is_err());

        let mut within_skew = record("Artist", "Track");
        within_skew.played_at_unix_ms = now + MAX_FUTURE_SKEW_MS;
        assert!(validate_record(0, &within_skew, now).is_ok());

        let mut too_long = record("Artist", "Track");
        too_long.played_at_unix_ms = now - 1_000;
        too_long.artist = "a".repeat(MAX_ARTIST_LEN + 1);
        assert!(validate_record(0, &too_long, now).is_err());

        let batch = vec![record("Artist", "Track"); MAX_BATCH_SIZE + 1];
        assert!(validate_batch(&batch, now).is_err());
    }
}
