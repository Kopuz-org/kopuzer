//! Versioned JSON/HTTP interface for hosting music from the per-user locker.
//!
//! This API is a thin HTTP facade over [`crate::locker::Locker`]. It complements
//! the gRPC `LockerService` and lets browser-based clients such as the Kopuz
//! web player upload, list, manage, and range-stream locker tracks.

use std::collections::HashMap;

use axum::body::{Body, Bytes};
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use futures_util::StreamExt;
use kopuzer_proto::v1::{LockerTrack, StreamQuality, StreamTrackRequest, UploadTrackMeta};
use serde::{Deserialize, Serialize};
use tonic::{Code, Status};

use crate::auth::{AuthenticatedUser, verify_access_token};
use crate::grpc::AppState;
use crate::locker::TrackChunkStream;
use base64::Engine;
use hmac::{Hmac, Mac};
use sha2::Sha256;
use uuid::Uuid;

/// OpenAPI 3.0.3 description served by `GET /api/v1/hosted/openapi.yaml`.
pub const HOSTED_OPENAPI_YAML: &str = include_str!("../../../docs/openapi/hosted.yaml");

/// JSON representation of a locker track. Field names use snake_case to match
/// the protobuf contract and the rest of the API.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostedTrack {
    pub id: String,
    pub filename: String,
    pub title: String,
    pub artist: String,
    pub album: String,
    pub content_type: String,
    pub size_bytes: u64,
    pub sha256: String,
    pub track_number: u32,
    pub explicit: bool,
    pub created_at_unix_ms: i64,
}

impl From<&LockerTrack> for HostedTrack {
    fn from(track: &LockerTrack) -> Self {
        Self {
            id: track.id.clone(),
            filename: track.filename.clone(),
            title: track.title.clone(),
            artist: track.artist.clone(),
            album: track.album.clone(),
            content_type: track.content_type.clone(),
            size_bytes: track.size_bytes,
            sha256: track.sha256.clone(),
            track_number: track.track_number,
            explicit: track.explicit,
            created_at_unix_ms: track.created_at_unix_ms,
        }
    }
}

impl From<LockerTrack> for HostedTrack {
    fn from(track: LockerTrack) -> Self {
        Self::from(&track)
    }
}

/// JSON response for `GET /api/v1/hosted/tracks`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostedTrackList {
    pub tracks: Vec<HostedTrack>,
    pub next_page_token: String,
}

/// JSON response for `GET /api/v1/hosted/usage`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostedUsage {
    pub used_bytes: u64,
    pub quota_bytes: u64,
    pub track_count: u64,
}

/// JSON error envelope returned by every hosted API error response.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostedErrorEnvelope {
    pub error: HostedErrorBody,
}

/// Inner error object of [`HostedErrorEnvelope`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HostedErrorBody {
    pub code: String,
    pub message: String,
}

#[derive(Debug)]
struct ApiError {
    status: StatusCode,
    code: &'static str,
    message: String,
}

impl ApiError {
    fn new(status: StatusCode, code: &'static str, message: impl Into<String>) -> Self {
        Self {
            status,
            code,
            message: message.into(),
        }
    }

    fn invalid_argument(message: impl Into<String>) -> Self {
        Self::new(StatusCode::BAD_REQUEST, "invalid_argument", message)
    }

    fn unauthenticated(message: impl Into<String>) -> Self {
        Self::new(StatusCode::UNAUTHORIZED, "unauthenticated", message)
    }

    fn internal() -> Self {
        Self::new(
            StatusCode::INTERNAL_SERVER_ERROR,
            "internal",
            "internal server error",
        )
    }
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let body = HostedErrorEnvelope {
            error: HostedErrorBody {
                code: self.code.to_string(),
                message: self.message,
            },
        };
        let mut response = (self.status, Json(body)).into_response();
        if self.status == StatusCode::UNAUTHORIZED {
            response
                .headers_mut()
                .insert(header::WWW_AUTHENTICATE, HeaderValue::from_static("Bearer"));
        }
        response
    }
}

impl From<Status> for ApiError {
    fn from(status: Status) -> Self {
        map_status(status)
    }
}

fn map_status(status: Status) -> ApiError {
    let code = status.code();
    let (http_status, api_code, message) = match code {
        Code::InvalidArgument => (
            StatusCode::BAD_REQUEST,
            "invalid_argument",
            status.message().to_string(),
        ),
        Code::Unauthenticated => (
            StatusCode::UNAUTHORIZED,
            "unauthenticated",
            status.message().to_string(),
        ),
        Code::PermissionDenied => (
            StatusCode::FORBIDDEN,
            "permission_denied",
            status.message().to_string(),
        ),
        Code::NotFound => (
            StatusCode::NOT_FOUND,
            "not_found",
            status.message().to_string(),
        ),
        Code::FailedPrecondition => (
            StatusCode::PRECONDITION_FAILED,
            "failed_precondition",
            status.message().to_string(),
        ),
        Code::OutOfRange => (
            StatusCode::RANGE_NOT_SATISFIABLE,
            "out_of_range",
            status.message().to_string(),
        ),
        Code::ResourceExhausted => (
            StatusCode::TOO_MANY_REQUESTS,
            "resource_exhausted",
            status.message().to_string(),
        ),
        Code::Unimplemented => (
            StatusCode::NOT_IMPLEMENTED,
            "unimplemented",
            status.message().to_string(),
        ),
        Code::Unavailable => (
            StatusCode::SERVICE_UNAVAILABLE,
            "unavailable",
            status.message().to_string(),
        ),
        Code::Aborted => (
            StatusCode::CONFLICT,
            "aborted",
            status.message().to_string(),
        ),
        _ => {
            tracing::error!(
                code = ?code,
                detail = %status.message(),
                "hosted music API internal error"
            );
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
                "internal server error".to_string(),
            )
        }
    };
    ApiError::new(http_status, api_code, message)
}

/// Routes for the hosted music HTTP API. Merged into the main Axum router.
pub fn router() -> Router<AppState> {
    Router::new()
        .route("/api/v1/hosted", get(api_metadata))
        .route("/api/v1/hosted/openapi.yaml", get(openapi_yaml))
        .route(
            "/api/v1/hosted/tracks",
            get(list_tracks)
                .post(upload_track)
                .layer(DefaultBodyLimit::disable()),
        )
        .route(
            "/api/v1/hosted/tracks/{id}",
            get(get_track).delete(delete_track),
        )
        .route(
            "/api/v1/hosted/tracks/{id}/stream",
            get(stream_track_get).head(stream_track_head),
        )
        .route(
            "/api/v1/hosted/tracks/{id}/stream-url",
            post(create_stream_url),
        )
        .route("/api/v1/hosted/usage", get(get_usage))
}

async fn api_metadata() -> Json<serde_json::Value> {
    Json(serde_json::json!({
        "name": "kopuzer-hosted-music",
        "version": env!("CARGO_PKG_VERSION"),
        "api_version": "v1",
        "description": "Versioned JSON/HTTP interface for the Kopuzer music locker.",
        "authentication": {
            "required": false,
            "notes": "This metadata document and the OpenAPI document are public and require no authentication. Track and usage endpoints require an Authorization: Bearer <access_token> header. Media players that cannot set headers stream through a signed, expiring URL from POST /api/v1/hosted/tracks/{id}/stream-url; access tokens are never accepted in the query string.",
            "schemes": [
                "bearer_header",
                "signed_stream_url"
            ]
        },
        "capabilities": [
            "upload",
            "list",
            "get",
            "delete",
            "range_streaming",
            "usage"
        ],
        "endpoints": [
            { "method": "GET", "path": "/api/v1/hosted", "auth": false, "description": "API metadata" },
            { "method": "GET", "path": "/api/v1/hosted/openapi.yaml", "auth": false, "description": "OpenAPI 3.0.3 document" },
            { "method": "POST", "path": "/api/v1/hosted/tracks", "auth": true, "description": "Upload a track as the raw request body" },
            { "method": "GET", "path": "/api/v1/hosted/tracks", "auth": true, "description": "List tracks with keyset pagination" },
            { "method": "GET", "path": "/api/v1/hosted/tracks/{id}", "auth": true, "description": "Fetch track metadata" },
            { "method": "DELETE", "path": "/api/v1/hosted/tracks/{id}", "auth": true, "description": "Delete a track" },
            { "method": "GET", "path": "/api/v1/hosted/tracks/{id}/stream", "auth": true, "auth_signed_url": true, "description": "Stream a track, optionally with a single HTTP Range header" },
            { "method": "HEAD", "path": "/api/v1/hosted/tracks/{id}/stream", "auth": true, "auth_signed_url": true, "description": "Stream headers without a body" },
            { "method": "POST", "path": "/api/v1/hosted/tracks/{id}/stream-url", "auth": true, "description": "Mint a signed, expiring stream URL for players that cannot set headers" },
            { "method": "GET", "path": "/api/v1/hosted/usage", "auth": true, "description": "Locker quota and usage" }
        ],
        "openapi": "/api/v1/hosted/openapi.yaml"
    }))
}

async fn openapi_yaml() -> Response {
    (
        [(header::CONTENT_TYPE, "application/yaml; charset=utf-8")],
        HOSTED_OPENAPI_YAML,
    )
        .into_response()
}

async fn upload_track(
    State(state): State<AppState>,
    headers: HeaderMap,
    body: Body,
) -> Result<Response, ApiError> {
    let user = authenticate_bearer(&state, &headers)?;
    let meta = upload_meta_from_headers(&headers)?;
    let chunks = body.into_data_stream().map(|item| match item {
        Ok(bytes) => Ok(bytes.to_vec()),
        Err(error) => Err(body_stream_error(error)),
    });
    let track = state
        .locker
        .upload_track(user.user_id, meta, chunks)
        .await?;
    let location = format!("/api/v1/hosted/tracks/{}", track.id);
    let mut response = (StatusCode::CREATED, Json(HostedTrack::from(track))).into_response();
    response.headers_mut().insert(
        header::LOCATION,
        HeaderValue::from_str(&location).map_err(|_| ApiError::internal())?,
    );
    Ok(response)
}

fn body_stream_error(error: axum::Error) -> Status {
    let message = error.to_string().to_ascii_lowercase();
    if message.contains("cancel") || message.contains("reset") || message.contains("broken pipe") {
        Status::cancelled("request body upload was cancelled")
    } else {
        Status::invalid_argument("failed to read request body")
    }
}

fn optional_header(headers: &HeaderMap, name: &str) -> Result<String, ApiError> {
    match headers.get(name) {
        None => Ok(String::new()),
        Some(value) => value
            .to_str()
            .map(|raw| raw.trim().to_string())
            .map_err(|_| ApiError::invalid_argument(format!("invalid {name} header"))),
    }
}

fn upload_meta_from_headers(headers: &HeaderMap) -> Result<UploadTrackMeta, ApiError> {
    let filename = optional_header(headers, "x-track-filename")?;
    let filename = if filename.is_empty() {
        "upload".to_string()
    } else {
        filename
    };
    let title = optional_header(headers, "x-track-title")?;
    let artist = optional_header(headers, "x-track-artist")?;
    let album = optional_header(headers, "x-track-album")?;
    let number_raw = optional_header(headers, "x-track-number")?;
    let track_number = if number_raw.is_empty() {
        0
    } else {
        number_raw
            .parse::<u32>()
            .map_err(|_| ApiError::invalid_argument("X-Track-Number must be a valid uint32"))?
    };
    let explicit_raw = optional_header(headers, "x-track-explicit")?;
    let explicit = match explicit_raw.to_ascii_lowercase().as_str() {
        "" | "false" | "0" | "no" | "off" => false,
        "true" | "1" | "yes" | "on" => true,
        _ => {
            return Err(ApiError::invalid_argument(
                "X-Track-Explicit must be true or false",
            ));
        }
    };
    let content_type = optional_header(headers, header::CONTENT_TYPE.as_str())?;
    let sha256 = optional_header(headers, "x-track-sha256")?;
    let size_bytes = headers
        .get(header::CONTENT_LENGTH)
        .and_then(|value| value.to_str().ok())
        .and_then(|raw| raw.trim().parse::<u64>().ok())
        .unwrap_or(0);

    Ok(UploadTrackMeta {
        filename,
        title,
        artist,
        album,
        content_type,
        size_bytes,
        track_number,
        explicit,
        sha256,
    })
}

async fn list_tracks(
    State(state): State<AppState>,
    headers: HeaderMap,
    Query(params): Query<HashMap<String, String>>,
) -> Result<Json<HostedTrackList>, ApiError> {
    let user = authenticate_bearer(&state, &headers)?;
    let limit = match params
        .get("limit")
        .map(|raw| raw.trim())
        .filter(|raw| !raw.is_empty())
    {
        Some(raw) => raw
            .parse::<u32>()
            .map_err(|_| ApiError::invalid_argument("limit must be a non-negative integer"))?,
        None => 0,
    };
    let page_token = params.get("page_token").cloned().unwrap_or_default();
    let page = state
        .locker
        .list_tracks(user.user_id, limit, &page_token)
        .await?;
    Ok(Json(HostedTrackList {
        tracks: page.tracks.iter().map(HostedTrack::from).collect(),
        next_page_token: page.next_page_token,
    }))
}

async fn get_track(
    State(state): State<AppState>,
    Path(track_id): Path<String>,
    headers: HeaderMap,
) -> Result<Json<HostedTrack>, ApiError> {
    let user = authenticate_bearer(&state, &headers)?;
    let track = state.locker.get_track(user.user_id, &track_id).await?;
    Ok(Json(HostedTrack::from(track)))
}

async fn delete_track(
    State(state): State<AppState>,
    Path(track_id): Path<String>,
    headers: HeaderMap,
) -> Result<Response, ApiError> {
    let user = authenticate_bearer(&state, &headers)?;
    state.locker.delete_track(user.user_id, &track_id).await?;
    Ok(StatusCode::NO_CONTENT.into_response())
}

async fn get_usage(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<HostedUsage>, ApiError> {
    let user = authenticate_bearer(&state, &headers)?;
    let usage = state.locker.get_usage(user.user_id).await?;
    Ok(Json(HostedUsage {
        used_bytes: usage.used_bytes,
        quota_bytes: usage.quota_bytes,
        track_count: usage.track_count,
    }))
}

async fn stream_track_get(
    State(state): State<AppState>,
    Path(track_id): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    stream_track_response(&state, &track_id, &params, &headers, false).await
}

async fn stream_track_head(
    State(state): State<AppState>,
    Path(track_id): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Response {
    stream_track_response(&state, &track_id, &params, &headers, true).await
}

async fn stream_track_response(
    state: &AppState,
    track_id: &str,
    params: &HashMap<String, String>,
    headers: &HeaderMap,
    head: bool,
) -> Response {
    match build_stream_response(state, track_id, params, headers, head).await {
        Ok(response) => response,
        Err(error) => {
            let mut response = error.into_response();
            if head {
                *response.body_mut() = Body::empty();
            }
            response
        }
    }
}

async fn build_stream_response(
    state: &AppState,
    track_id: &str,
    params: &HashMap<String, String>,
    headers: &HeaderMap,
    head: bool,
) -> Result<Response, ApiError> {
    let user_id = authenticate_stream(state, headers, params, track_id)?;
    let track = state.locker.get_track(user_id, track_id).await?;
    let total_size = track.size_bytes;

    let range_headers: Vec<&HeaderValue> = headers.get_all(header::RANGE).iter().collect();
    if range_headers.len() > 1 {
        return Ok(range_not_satisfiable_response(total_size, head));
    }

    let requested_range = match range_headers.first() {
        Some(value) => {
            let raw = match value.to_str() {
                Ok(raw) => raw,
                Err(_) => return Ok(range_not_satisfiable_response(total_size, head)),
            };
            let parsed = match parse_range_header(raw) {
                Some(range) => range,
                None => return Ok(range_not_satisfiable_response(total_size, head)),
            };
            match resolve_range(parsed, total_size) {
                Some(range) => Some(range),
                None => return Ok(range_not_satisfiable_response(total_size, head)),
            }
        }
        None => None,
    };

    let (status, offset, length, content_range) = match requested_range {
        Some((start, end)) => (
            StatusCode::PARTIAL_CONTENT,
            start,
            end - start + 1,
            Some(format!("bytes {start}-{end}/{total_size}")),
        ),
        None => (StatusCode::OK, 0, total_size, None),
    };

    if head {
        let mut response = Response::new(Body::empty());
        *response.status_mut() = status;
        set_stream_headers(
            &mut response,
            &track.content_type,
            length,
            content_range.as_deref(),
        );
        return Ok(response);
    }

    let chunks = state
        .locker
        .stream_track(
            user_id,
            StreamTrackRequest {
                track_id: track.id.clone(),
                offset,
                length,
                quality: StreamQuality::Original as i32,
            },
        )
        .await?;
    let body = body_from_track_chunks(chunks);
    let mut response = Response::new(body);
    *response.status_mut() = status;
    set_stream_headers(
        &mut response,
        &track.content_type,
        length,
        content_range.as_deref(),
    );
    Ok(response)
}

fn body_from_track_chunks(chunks: TrackChunkStream) -> Body {
    let stream = chunks.map(|item| {
        item.map(|chunk| Bytes::from(chunk.data))
            .map_err(|status| Box::new(status) as Box<dyn std::error::Error + Send + Sync>)
    });
    Body::from_stream(stream)
}

fn set_stream_headers(
    response: &mut Response,
    content_type: &str,
    content_length: u64,
    content_range: Option<&str>,
) {
    let headers = response.headers_mut();
    headers.insert(
        header::CONTENT_TYPE,
        HeaderValue::from_str(content_type)
            .unwrap_or_else(|_| HeaderValue::from_static("application/octet-stream")),
    );
    headers.insert(header::ACCEPT_RANGES, HeaderValue::from_static("bytes"));
    headers.insert(header::CONTENT_LENGTH, HeaderValue::from(content_length));
    if let Some(content_range) = content_range
        && let Ok(value) = HeaderValue::from_str(content_range)
    {
        headers.insert(header::CONTENT_RANGE, value);
    }
}

fn range_not_satisfiable_response(size: u64, head: bool) -> Response {
    let mut response = ApiError::new(
        StatusCode::RANGE_NOT_SATISFIABLE,
        "out_of_range",
        "requested range is not satisfiable",
    )
    .into_response();
    if let Ok(value) = HeaderValue::from_str(&format!("bytes */{size}")) {
        response.headers_mut().insert(header::CONTENT_RANGE, value);
    }
    if head {
        *response.body_mut() = Body::empty();
    }
    response
}

/// Parsed single byte range from an HTTP `Range` header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum ByteRange {
    /// `bytes=start-end`
    FromTo(u64, u64),
    /// `bytes=start-`
    From(u64),
    /// `bytes=-suffix`
    Suffix(u64),
}

/// Parse a single `Range: bytes=...` header. Multi-range headers are rejected
/// and return `None` so the caller can respond with `416`.
fn parse_range_header(value: &str) -> Option<ByteRange> {
    let value = value.trim();
    let (unit, spec) = value.split_once('=')?;
    if !unit.trim().eq_ignore_ascii_case("bytes") {
        return None;
    }
    let spec = spec.trim();
    if spec.is_empty() || spec.contains(',') {
        return None;
    }
    let (start_raw, end_raw) = spec.split_once('-')?;
    let start_raw = start_raw.trim();
    let end_raw = end_raw.trim();
    if start_raw.is_empty() && end_raw.is_empty() {
        return None;
    }
    if start_raw.is_empty() {
        let suffix = parse_u64_digits(end_raw)?;
        if suffix == 0 {
            return None;
        }
        return Some(ByteRange::Suffix(suffix));
    }
    let start = parse_u64_digits(start_raw)?;
    if end_raw.is_empty() {
        return Some(ByteRange::From(start));
    }
    let end = parse_u64_digits(end_raw)?;
    if start > end {
        return None;
    }
    Some(ByteRange::FromTo(start, end))
}

fn parse_u64_digits(raw: &str) -> Option<u64> {
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    raw.parse::<u64>().ok()
}

/// Resolve a parsed byte range against a track size, returning an inclusive
/// `(start, end)` pair or `None` when the range is unsatisfiable.
fn resolve_range(range: ByteRange, size: u64) -> Option<(u64, u64)> {
    if size == 0 {
        return None;
    }
    match range {
        ByteRange::FromTo(start, end) => {
            if start >= size {
                return None;
            }
            let end = end.min(size - 1);
            (start <= end).then_some((start, end))
        }
        ByteRange::From(start) => (start < size).then_some((start, size - 1)),
        ByteRange::Suffix(suffix) => {
            if suffix == 0 {
                return None;
            }
            let len = suffix.min(size);
            Some((size - len, size - 1))
        }
    }
}

/// Default and maximum lifetime of a signed stream URL.
const STREAM_URL_DEFAULT_TTL_SECS: u64 = 3600;
const STREAM_URL_MAX_TTL_SECS: u64 = 6 * 3600;

/// HMAC-SHA256 over the user, track and expiry, keyed with the JWT secret
/// under a distinct label, so a signature cannot be reused for another
/// track, another user, or as an access token.
fn stream_signature(secret: &str, user_id: Uuid, track_id: Uuid, expires_unix: u64) -> String {
    let mut mac =
        Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC accepts keys of any length");
    mac.update(
        format!("kopuzer-hosted-stream:v1\n{user_id}\n{track_id}\n{expires_unix}").as_bytes(),
    );
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(mac.finalize().into_bytes())
}

fn verify_stream_signature(
    secret: &str,
    user_id: Uuid,
    track_id: Uuid,
    expires_unix: u64,
    signature: &str,
) -> bool {
    let Ok(signature) = base64::engine::general_purpose::URL_SAFE_NO_PAD.decode(signature) else {
        return false;
    };
    let mut mac =
        Hmac::<Sha256>::new_from_slice(secret.as_bytes()).expect("HMAC accepts keys of any length");
    mac.update(
        format!("kopuzer-hosted-stream:v1\n{user_id}\n{track_id}\n{expires_unix}").as_bytes(),
    );
    mac.verify_slice(&signature).is_ok()
}

fn now_unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// The stream endpoint takes a bearer header, or for media players that
/// cannot set headers, a signed URL from `POST .../stream-url` (`uid`, `exp`,
/// `sig`). A full access token is never accepted in the query string: URLs
/// end up in browser history and proxy logs, and a leaked one would grant
/// the whole API instead of one track for a bounded time.
fn authenticate_stream(
    state: &AppState,
    headers: &HeaderMap,
    params: &HashMap<String, String>,
    track_id: &str,
) -> Result<Uuid, ApiError> {
    if headers.contains_key(header::AUTHORIZATION) || !params.contains_key("sig") {
        return authenticate_bearer(state, headers).map(|user| user.user_id);
    }
    let invalid = || ApiError::unauthenticated("invalid or expired stream signature");
    let user_id = params
        .get("uid")
        .and_then(|raw| Uuid::parse_str(raw).ok())
        .ok_or_else(invalid)?;
    let track_uuid = Uuid::parse_str(track_id.trim()).map_err(|_| invalid())?;
    let expires_unix = params
        .get("exp")
        .and_then(|raw| raw.parse::<u64>().ok())
        .ok_or_else(invalid)?;
    let now = now_unix_secs();
    if expires_unix <= now || expires_unix > now + STREAM_URL_MAX_TTL_SECS {
        return Err(invalid());
    }
    let signature = params.get("sig").map(String::as_str).unwrap_or_default();
    if !verify_stream_signature(
        &state.config.jwt.secret,
        user_id,
        track_uuid,
        expires_unix,
        signature,
    ) {
        return Err(invalid());
    }
    Ok(user_id)
}

#[derive(Serialize)]
struct StreamUrl {
    url: String,
    expires_at_unix_ms: i64,
}

/// Mint a signed, expiring stream URL for one of the caller's tracks.
/// `?ttl_secs=` picks the lifetime (default 1 hour, at most 6 hours).
async fn create_stream_url(
    State(state): State<AppState>,
    Path(track_id): Path<String>,
    Query(params): Query<HashMap<String, String>>,
    headers: HeaderMap,
) -> Result<Json<StreamUrl>, ApiError> {
    let user = authenticate_bearer(&state, &headers)?;
    let track = state.locker.get_track(user.user_id, &track_id).await?;
    let track_uuid = Uuid::parse_str(&track.id).map_err(|_| ApiError::internal())?;
    let ttl = match params.get("ttl_secs") {
        None => STREAM_URL_DEFAULT_TTL_SECS,
        Some(raw) => raw
            .trim()
            .parse::<u64>()
            .ok()
            .filter(|ttl| (1..=STREAM_URL_MAX_TTL_SECS).contains(ttl))
            .ok_or_else(|| {
                ApiError::invalid_argument(format!(
                    "ttl_secs must be between 1 and {STREAM_URL_MAX_TTL_SECS}"
                ))
            })?,
    };
    let expires_unix = now_unix_secs() + ttl;
    let sig = stream_signature(
        &state.config.jwt.secret,
        user.user_id,
        track_uuid,
        expires_unix,
    );
    Ok(Json(StreamUrl {
        url: format!(
            "/api/v1/hosted/tracks/{track_uuid}/stream?uid={}&exp={expires_unix}&sig={sig}",
            user.user_id
        ),
        expires_at_unix_ms: i64::try_from(expires_unix.saturating_mul(1000)).unwrap_or(i64::MAX),
    }))
}

fn authenticate_bearer(
    state: &AppState,
    headers: &HeaderMap,
) -> Result<AuthenticatedUser, ApiError> {
    let token = extract_token(headers)?;
    verify_access_token(&state.config.jwt, token)
        .map_err(|_| ApiError::unauthenticated("invalid or expired access token"))
}

fn extract_token(headers: &HeaderMap) -> Result<&str, ApiError> {
    if let Some(value) = headers.get(header::AUTHORIZATION) {
        let raw = value
            .to_str()
            .map_err(|_| ApiError::unauthenticated("invalid authorization header"))?;
        let (scheme, token) = raw.trim().split_once(' ').ok_or_else(|| {
            ApiError::unauthenticated("authorization header must use Bearer token")
        })?;
        if !scheme.eq_ignore_ascii_case("bearer") {
            return Err(ApiError::unauthenticated(
                "authorization header must use Bearer token",
            ));
        }
        let token = token.trim();
        if token.is_empty() {
            return Err(ApiError::unauthenticated("missing bearer token"));
        }
        return Ok(token);
    }
    Err(ApiError::unauthenticated("missing access token"))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::auth::mint_access_token;
    use crate::config::JwtConfig;
    use std::time::Duration;
    use uuid::Uuid;

    fn header_map(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut headers = HeaderMap::new();
        for (name, value) in pairs {
            headers.insert(
                axum::http::HeaderName::from_bytes(name.as_bytes()).unwrap(),
                HeaderValue::from_str(value).unwrap(),
            );
        }
        headers
    }

    #[test]
    fn parses_single_byte_range_forms() {
        assert_eq!(
            parse_range_header("bytes=0-9"),
            Some(ByteRange::FromTo(0, 9))
        );
        assert_eq!(parse_range_header("bytes=5-"), Some(ByteRange::From(5)));
        assert_eq!(parse_range_header("bytes=-10"), Some(ByteRange::Suffix(10)));
        assert_eq!(
            parse_range_header("BYTES=0-0"),
            Some(ByteRange::FromTo(0, 0))
        );
        assert_eq!(
            parse_range_header(" bytes=3-3 "),
            Some(ByteRange::FromTo(3, 3))
        );
        assert_eq!(
            parse_range_header("bytes=0-18446744073709551615"),
            Some(ByteRange::FromTo(0, u64::MAX))
        );
    }

    #[test]
    fn rejects_malformed_and_multiple_ranges() {
        assert_eq!(parse_range_header("bytes=0-1,4-5"), None);
        assert_eq!(parse_range_header("items=0-1"), None);
        assert_eq!(parse_range_header("bytes=abc"), None);
        assert_eq!(parse_range_header("bytes=5-3"), None);
        assert_eq!(parse_range_header("bytes=-"), None);
        assert_eq!(parse_range_header("bytes=-0"), None);
        assert_eq!(parse_range_header("bytes=1-2-3"), None);
        assert_eq!(parse_range_header("bytes=+1-2"), None);
        assert_eq!(parse_range_header("bytes="), None);
        assert_eq!(parse_range_header("0-1"), None);
        assert_eq!(parse_range_header("bytes=18446744073709551616-"), None);
    }

    #[test]
    fn resolves_ranges_against_size() {
        assert_eq!(resolve_range(ByteRange::FromTo(0, 9), 100), Some((0, 9)));
        assert_eq!(
            resolve_range(ByteRange::FromTo(0, 1000), 100),
            Some((0, 99))
        );
        assert_eq!(
            resolve_range(ByteRange::FromTo(99, 200), 100),
            Some((99, 99))
        );
        assert_eq!(resolve_range(ByteRange::FromTo(100, 200), 100), None);
        assert_eq!(resolve_range(ByteRange::From(0), 100), Some((0, 99)));
        assert_eq!(resolve_range(ByteRange::From(50), 100), Some((50, 99)));
        assert_eq!(resolve_range(ByteRange::From(100), 100), None);
        assert_eq!(resolve_range(ByteRange::Suffix(10), 100), Some((90, 99)));
        assert_eq!(resolve_range(ByteRange::Suffix(500), 100), Some((0, 99)));
        assert_eq!(resolve_range(ByteRange::Suffix(0), 100), None);
        assert_eq!(resolve_range(ByteRange::FromTo(0, 0), 0), None);
        assert_eq!(resolve_range(ByteRange::From(0), 0), None);
        assert_eq!(resolve_range(ByteRange::Suffix(1), 0), None);
    }

    #[test]
    fn maps_grpc_status_codes_to_http_and_envelope_codes() {
        let cases = [
            (
                Code::InvalidArgument,
                StatusCode::BAD_REQUEST,
                "invalid_argument",
            ),
            (
                Code::Unauthenticated,
                StatusCode::UNAUTHORIZED,
                "unauthenticated",
            ),
            (
                Code::PermissionDenied,
                StatusCode::FORBIDDEN,
                "permission_denied",
            ),
            (Code::NotFound, StatusCode::NOT_FOUND, "not_found"),
            (
                Code::FailedPrecondition,
                StatusCode::PRECONDITION_FAILED,
                "failed_precondition",
            ),
            (
                Code::OutOfRange,
                StatusCode::RANGE_NOT_SATISFIABLE,
                "out_of_range",
            ),
            (
                Code::ResourceExhausted,
                StatusCode::TOO_MANY_REQUESTS,
                "resource_exhausted",
            ),
            (
                Code::Unimplemented,
                StatusCode::NOT_IMPLEMENTED,
                "unimplemented",
            ),
            (
                Code::Unavailable,
                StatusCode::SERVICE_UNAVAILABLE,
                "unavailable",
            ),
            (Code::Aborted, StatusCode::CONFLICT, "aborted"),
            (
                Code::Internal,
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
            ),
            (Code::Unknown, StatusCode::INTERNAL_SERVER_ERROR, "internal"),
            (
                Code::DataLoss,
                StatusCode::INTERNAL_SERVER_ERROR,
                "internal",
            ),
        ];
        for (grpc_code, expected_status, expected_code) in cases {
            let status = Status::new(grpc_code, "detail message");
            let error = map_status(status);
            assert_eq!(error.status, expected_status, "grpc code {grpc_code:?}");
            assert_eq!(error.code, expected_code, "grpc code {grpc_code:?}");
        }
        let internal = map_status(Status::internal("secret sql error"));
        assert_eq!(internal.status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(internal.code, "internal");
        assert_eq!(internal.message, "internal server error");
        assert!(!internal.message.contains("secret"));
    }

    #[test]
    fn serializes_tracks_usage_and_error_envelopes_in_snake_case() {
        let track = LockerTrack {
            id: "track-1".to_string(),
            filename: "song.flac".to_string(),
            title: "Song".to_string(),
            artist: "Artist".to_string(),
            album: "Album".to_string(),
            content_type: "audio/flac".to_string(),
            size_bytes: 42,
            sha256: "abc".to_string(),
            track_number: 2,
            explicit: true,
            created_at_unix_ms: 1_700_000_000_000,
        };
        let hosted = HostedTrack::from(track);
        let value = serde_json::to_value(&hosted).unwrap();
        assert_eq!(value["id"], "track-1");
        assert_eq!(value["content_type"], "audio/flac");
        assert_eq!(value["size_bytes"], 42);
        assert_eq!(value["track_number"], 2);
        assert_eq!(value["created_at_unix_ms"], 1_700_000_000_000i64);
        assert_eq!(value["explicit"], true);
        assert!(value.get("contentType").is_none());

        let list = HostedTrackList {
            tracks: vec![hosted],
            next_page_token: "next".to_string(),
        };
        let value = serde_json::to_value(&list).unwrap();
        assert_eq!(value["next_page_token"], "next");
        assert_eq!(value["tracks"][0]["filename"], "song.flac");

        let usage = HostedUsage {
            used_bytes: 10,
            quota_bytes: 20,
            track_count: 1,
        };
        let value = serde_json::to_value(&usage).unwrap();
        assert_eq!(value["used_bytes"], 10);
        assert_eq!(value["quota_bytes"], 20);
        assert_eq!(value["track_count"], 1);

        let envelope = HostedErrorEnvelope {
            error: HostedErrorBody {
                code: "not_found".to_string(),
                message: "track not found".to_string(),
            },
        };
        let value = serde_json::to_value(&envelope).unwrap();
        assert_eq!(value["error"]["code"], "not_found");
        assert_eq!(value["error"]["message"], "track not found");
    }

    #[test]
    fn extracts_only_bearer_header_tokens() {
        let headers = header_map(&[("authorization", "Bearer header-token")]);
        assert_eq!(extract_token(&headers).unwrap(), "header-token");
        let lowercase = header_map(&[("authorization", "bearer lower-token")]);
        assert_eq!(extract_token(&lowercase).unwrap(), "lower-token");

        let err = extract_token(&HeaderMap::new()).unwrap_err();
        assert_eq!(err.status, StatusCode::UNAUTHORIZED);
        assert_eq!(err.code, "unauthenticated");
        for bad in ["Basic abc", "Bearer ", "BearerWithoutSpace"] {
            let headers = header_map(&[("authorization", bad)]);
            assert_eq!(
                extract_token(&headers).unwrap_err().status,
                StatusCode::UNAUTHORIZED,
                "{bad}"
            );
        }
    }

    #[test]
    fn stream_signatures_bind_user_track_and_expiry() {
        let secret = "0123456789abcdef0123456789abcdef";
        let (user, track, exp) = (Uuid::new_v4(), Uuid::new_v4(), 1_900_000_000);
        let sig = stream_signature(secret, user, track, exp);
        assert!(verify_stream_signature(secret, user, track, exp, &sig));
        assert!(!verify_stream_signature(
            secret,
            Uuid::new_v4(),
            track,
            exp,
            &sig
        ));
        assert!(!verify_stream_signature(
            secret,
            user,
            Uuid::new_v4(),
            exp,
            &sig
        ));
        assert!(!verify_stream_signature(secret, user, track, exp + 1, &sig));
        assert!(!verify_stream_signature(
            "another-secret-another-secret!!",
            user,
            track,
            exp,
            &sig
        ));
        assert!(!verify_stream_signature(
            secret,
            user,
            track,
            exp,
            "not base64!"
        ));
    }

    #[test]
    fn verifies_extracted_token_with_jwt_config() {
        let jwt = JwtConfig {
            secret: "0123456789abcdef0123456789abcdef".into(),
            issuer: "kopuzer-hosted-test".into(),
            access_ttl: Duration::from_secs(300),
            refresh_ttl: Duration::from_secs(3600),
        };
        let user_id = Uuid::new_v4();
        let (token, _) = mint_access_token(&jwt, user_id, "device-1").unwrap();
        let headers = header_map(&[("authorization", &format!("Bearer {token}"))]);
        let extracted = extract_token(&headers).unwrap();
        let auth = verify_access_token(&jwt, extracted).unwrap();
        assert_eq!(auth.user_id, user_id);
        assert!(verify_access_token(&jwt, "not-a-jwt").is_err());
    }

    #[test]
    fn parses_upload_metadata_headers_and_defaults() {
        let headers = header_map(&[
            ("x-track-filename", "My Song.flac"),
            ("x-track-title", "My Song"),
            ("x-track-artist", "Artist"),
            ("x-track-album", "Album"),
            ("x-track-number", "4"),
            ("x-track-explicit", "true"),
            ("content-type", "audio/flac; charset=binary"),
            ("x-track-sha256", "AB"),
            ("content-length", "123"),
        ]);
        let meta = upload_meta_from_headers(&headers).unwrap();
        assert_eq!(meta.filename, "My Song.flac");
        assert_eq!(meta.title, "My Song");
        assert_eq!(meta.artist, "Artist");
        assert_eq!(meta.album, "Album");
        assert_eq!(meta.track_number, 4);
        assert!(meta.explicit);
        assert_eq!(meta.content_type, "audio/flac; charset=binary");
        assert_eq!(meta.sha256, "AB");
        assert_eq!(meta.size_bytes, 123);

        let defaults = upload_meta_from_headers(&HeaderMap::new()).unwrap();
        assert_eq!(defaults.filename, "upload");
        assert_eq!(defaults.track_number, 0);
        assert!(!defaults.explicit);
        assert_eq!(defaults.size_bytes, 0);

        let bad_number = header_map(&[("x-track-number", "-1")]);
        assert_eq!(
            upload_meta_from_headers(&bad_number).unwrap_err().code,
            "invalid_argument"
        );
        let bad_explicit = header_map(&[("x-track-explicit", "maybe")]);
        assert_eq!(
            upload_meta_from_headers(&bad_explicit).unwrap_err().status,
            StatusCode::BAD_REQUEST
        );
    }
}
