//! Per-user music locker: upload validation, content-addressed dedup, quota
//! accounting, pagination, and range streaming over a pluggable blob store.

pub mod storage;

use std::pin::Pin;
use std::sync::Arc;

use anyhow::Result;
use base64::Engine;
use chrono::{DateTime, Utc};
use futures_util::StreamExt;
use futures_util::stream::{self, Stream};
use kopuzer_proto::v1::{
    ListTracksResponse, LockerTrack, LockerUsage, StreamQuality, StreamTrackRequest, TrackChunk,
    UploadTrackMeta,
};
use sha2::{Digest, Sha256};
use tokio::io::AsyncWriteExt;
use tonic::Status;
use uuid::Uuid;

use crate::config::LockerConfig;
use crate::db::{Database, LockerCommitError, LockerTrackRow, NewLockerTrack};
use crate::locker::storage::{BlobStore, BlobStream, StorageError, object_key_for_hash};
use crate::telemetry::Metrics;

const DEFAULT_LIST_LIMIT: u32 = 100;
const MAX_LIST_LIMIT: u32 = 500;
const STREAM_CHUNK_SIZE: usize = 64 * 1024;
const MAX_FILENAME_LEN: usize = 255;
const MAX_TITLE_LEN: usize = 200;
const MAX_ARTIST_LEN: usize = 200;
const MAX_ALBUM_LEN: usize = 200;
const MAX_CONTENT_TYPE_LEN: usize = 100;

pub type TrackChunkStream = Pin<Box<dyn Stream<Item = Result<TrackChunk, Status>> + Send>>;

#[derive(Clone)]
pub struct Locker {
    db: Database,
    storage: BlobStore,
    config: Arc<LockerConfig>,
    metrics: Arc<Metrics>,
}

#[derive(Debug, Clone)]
struct ValidatedMeta {
    filename: String,
    title: String,
    artist: String,
    album: String,
    content_type: String,
    expected_size: u64,
    expected_sha256: Option<String>,
    track_number: i32,
    explicit: bool,
}

impl Locker {
    pub fn new(db: Database, config: &LockerConfig, metrics: Arc<Metrics>) -> Result<Self> {
        let storage = BlobStore::from_config(config)?;
        Ok(Self {
            db,
            storage,
            config: Arc::new(config.clone()),
            metrics,
        })
    }

    pub fn quota_bytes(&self) -> u64 {
        self.config.quota_bytes
    }

    pub fn max_track_bytes(&self) -> u64 {
        self.config.max_track_bytes
    }

    pub async fn upload_track<S>(
        &self,
        user_id: Uuid,
        meta: UploadTrackMeta,
        chunks: S,
    ) -> Result<LockerTrack, Status>
    where
        S: Stream<Item = Result<Vec<u8>, Status>> + Send,
    {
        let validated = validate_upload_meta(&meta, self.config.max_track_bytes)?;
        tokio::fs::create_dir_all(&self.config.tmp_dir)
            .await
            .map_err(|e| Status::internal(format!("failed to create locker tmp dir: {e}")))?;
        let tmp_path = self.config.tmp_dir.join(format!("{}.part", Uuid::new_v4()));

        let received = self.receive_to_temp(&tmp_path, chunks).await;
        let (total_bytes, hash) = match received {
            Ok(received) => received,
            Err(error) => {
                let _ = tokio::fs::remove_file(&tmp_path).await;
                return Err(error);
            }
        };

        let check = (|| {
            if total_bytes == 0 {
                return Err(Status::invalid_argument("track is empty"));
            }
            if validated.expected_size != 0 && validated.expected_size != total_bytes {
                return Err(Status::invalid_argument(format!(
                    "size_bytes mismatch: declared {} but received {total_bytes}",
                    validated.expected_size
                )));
            }
            if let Some(expected) = &validated.expected_sha256
                && expected != &hash
            {
                return Err(Status::invalid_argument(format!(
                    "sha256 mismatch: declared {expected} but computed {hash}"
                )));
            }
            Ok(())
        })();
        if let Err(error) = check {
            let _ = tokio::fs::remove_file(&tmp_path).await;
            return Err(error);
        }

        let object_key = object_key_for_hash(&hash);
        let new_track = NewLockerTrack {
            blob_hash: &hash,
            object_key: &object_key,
            filename: &validated.filename,
            title: &validated.title,
            artist: &validated.artist,
            album: &validated.album,
            content_type: &validated.content_type,
            size_bytes: total_bytes.min(i64::MAX as u64) as i64,
            track_number: validated.track_number,
            explicit: validated.explicit,
        };

        let storage = self.storage.clone();
        let upload_path = tmp_path.clone();
        let payload_hash = hash.clone();
        let result = self
            .db
            .create_locker_track(user_id, &new_track, self.config.quota_bytes, move |key| {
                let storage = storage.clone();
                let upload_path = upload_path.clone();
                let payload_hash = payload_hash.clone();
                Box::pin(async move {
                    storage
                        .put_file(&key, &upload_path, &payload_hash)
                        .await
                        .map_err(|e| e.to_string())
                })
            })
            .await;
        let _ = tokio::fs::remove_file(&tmp_path).await;

        match result {
            Ok(row) => {
                self.metrics.locker_uploads_total.inc();
                self.metrics.locker_bytes_uploaded_total.inc_by(total_bytes);
                Ok(track_to_proto(row))
            }
            Err(LockerCommitError::QuotaExceeded {
                used_bytes,
                quota_bytes,
            }) => Err(Status::resource_exhausted(format!(
                "music locker quota exceeded: {used_bytes} of {quota_bytes} bytes used"
            ))),
            Err(LockerCommitError::Storage(error)) => {
                tracing::error!(%error, "music locker blob upload failed");
                Err(Status::internal(format!("blob storage error: {error}")))
            }
            Err(LockerCommitError::Sqlx(error)) => Err(Status::internal(error.to_string())),
        }
    }

    async fn receive_to_temp<S>(
        &self,
        tmp_path: &std::path::Path,
        chunks: S,
    ) -> Result<(u64, String), Status>
    where
        S: Stream<Item = Result<Vec<u8>, Status>> + Send,
    {
        let mut file = tokio::fs::File::create(tmp_path)
            .await
            .map_err(|e| Status::internal(format!("failed to create temp file: {e}")))?;
        let mut hasher = Sha256::new();
        let mut total = 0u64;
        tokio::pin!(chunks);
        while let Some(chunk) = chunks.next().await {
            let chunk = chunk?;
            let new_total = total
                .checked_add(chunk.len() as u64)
                .ok_or_else(|| Status::invalid_argument("track is too large"))?;
            if new_total > self.config.max_track_bytes {
                return Err(Status::resource_exhausted(format!(
                    "track exceeds maximum size of {} bytes",
                    self.config.max_track_bytes
                )));
            }
            hasher.update(&chunk);
            file.write_all(&chunk)
                .await
                .map_err(|e| Status::internal(format!("failed to write temp file: {e}")))?;
            total = new_total;
        }
        file.flush()
            .await
            .map_err(|e| Status::internal(format!("failed to flush temp file: {e}")))?;
        Ok((total, hex::encode(hasher.finalize())))
    }

    pub async fn list_tracks(
        &self,
        user_id: Uuid,
        limit: u32,
        page_token: &str,
    ) -> Result<ListTracksResponse, Status> {
        let limit = if limit == 0 {
            DEFAULT_LIST_LIMIT
        } else {
            limit.min(MAX_LIST_LIMIT)
        };
        let cursor = if page_token.trim().is_empty() {
            None
        } else {
            Some(decode_page_token(page_token)?)
        };
        let fetch = i64::from(limit) + 1;
        let mut rows = self
            .db
            .list_locker_tracks(user_id, fetch, cursor)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        let has_more = rows.len() as i64 > i64::from(limit);
        if has_more {
            rows.truncate(limit as usize);
        }
        let next_page_token = if has_more {
            rows.last()
                .map(|row| encode_page_token(row.created_at, row.id))
                .unwrap_or_default()
        } else {
            String::new()
        };
        Ok(ListTracksResponse {
            tracks: rows.into_iter().map(track_to_proto).collect(),
            next_page_token,
        })
    }

    pub async fn get_track(&self, user_id: Uuid, track_id: &str) -> Result<LockerTrack, Status> {
        let id = parse_track_id(track_id)?;
        let row = self
            .db
            .get_locker_track(user_id, id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?
            .ok_or_else(|| Status::not_found("track not found"))?;
        Ok(track_to_proto(row))
    }

    pub async fn delete_track(&self, user_id: Uuid, track_id: &str) -> Result<(), Status> {
        let id = parse_track_id(track_id)?;
        let storage = self.storage.clone();
        let (found, _) = self
            .db
            .delete_locker_track(user_id, id, move |key| {
                Box::pin(async move { storage.delete(&key).await.map_err(|e| e.to_string()) })
            })
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        if !found {
            return Err(Status::not_found("track not found"));
        }
        Ok(())
    }

    pub async fn stream_track(
        &self,
        user_id: Uuid,
        req: StreamTrackRequest,
    ) -> Result<TrackChunkStream, Status> {
        self.stream_track_for_owner(user_id, req).await
    }

    /// Streams a track as if `owner_user_id` were requesting it. Callers such
    /// as the family service validate cross-user sharing before calling this.
    pub async fn stream_track_for_owner(
        &self,
        owner_user_id: Uuid,
        req: StreamTrackRequest,
    ) -> Result<TrackChunkStream, Status> {
        match StreamQuality::try_from(req.quality) {
            Ok(StreamQuality::Unspecified | StreamQuality::Original) => {}
            Ok(_) => {
                return Err(Status::unimplemented(
                    "transcoding is not available yet; request STREAM_QUALITY_ORIGINAL",
                ));
            }
            Err(_) => return Err(Status::invalid_argument("unknown stream quality")),
        }

        let id = parse_track_id(&req.track_id)?;
        let row = self
            .db
            .get_locker_track(owner_user_id, id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?
            .ok_or_else(|| Status::not_found("track not found"))?;
        let total_size = row.size_bytes.max(0) as u64;
        if req.offset > total_size {
            return Err(Status::out_of_range(format!(
                "offset {} is past track size {total_size}",
                req.offset
            )));
        }
        let available = total_size - req.offset;
        let want = if req.length == 0 {
            available
        } else {
            req.length.min(available)
        };
        if want == 0 {
            return Ok(Box::pin(stream::empty()));
        }

        let inner = self
            .storage
            .get_stream(&row.object_key, req.offset, want)
            .await
            .map_err(storage_status)?;
        Ok(chunk_track_stream(
            inner,
            req.offset,
            total_size,
            row.content_type,
        ))
    }

    pub async fn get_usage(&self, user_id: Uuid) -> Result<LockerUsage, Status> {
        let (used_bytes, track_count) = self
            .db
            .locker_usage(user_id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        Ok(LockerUsage {
            used_bytes,
            quota_bytes: self.config.quota_bytes,
            track_count,
        })
    }
}

fn parse_track_id(raw: &str) -> Result<Uuid, Status> {
    Uuid::parse_str(raw.trim()).map_err(|_| Status::invalid_argument("invalid track_id"))
}

fn storage_status(error: StorageError) -> Status {
    match error {
        StorageError::NotFound => Status::not_found("stored track object is missing"),
        StorageError::InvalidKey(message) => Status::internal(message),
        StorageError::Io(error) => Status::internal(format!("blob storage io error: {error}")),
        StorageError::Http(error) => Status::internal(format!("blob storage http error: {error}")),
        StorageError::Unexpected(error) => Status::internal(format!("blob storage error: {error}")),
    }
}

pub(crate) fn track_to_proto(row: LockerTrackRow) -> LockerTrack {
    LockerTrack {
        id: row.id.to_string(),
        filename: row.filename,
        title: row.title,
        artist: row.artist,
        album: row.album,
        content_type: row.content_type,
        size_bytes: row.size_bytes.max(0) as u64,
        sha256: row.sha256,
        track_number: row.track_number.max(0) as u32,
        explicit: row.explicit,
        created_at_unix_ms: row.created_at.timestamp_millis(),
    }
}

fn chunk_track_stream(
    inner: BlobStream,
    offset: u64,
    total_size: u64,
    content_type: String,
) -> TrackChunkStream {
    struct State {
        inner: BlobStream,
        buffer: Vec<u8>,
        next_offset: u64,
        total_size: u64,
        content_type: String,
        done: bool,
    }

    let state = State {
        inner,
        buffer: Vec::new(),
        next_offset: offset,
        total_size,
        content_type,
        done: false,
    };
    let stream = stream::unfold(state, |mut state| async move {
        loop {
            if state.buffer.len() >= STREAM_CHUNK_SIZE {
                let rest = state.buffer.split_off(STREAM_CHUNK_SIZE);
                let data = std::mem::replace(&mut state.buffer, rest);
                let chunk = make_chunk(
                    data,
                    &state.content_type,
                    state.total_size,
                    &mut state.next_offset,
                );
                return Some((Ok(chunk), state));
            }
            if state.done {
                if state.buffer.is_empty() {
                    return None;
                }
                let data = std::mem::take(&mut state.buffer);
                let chunk = make_chunk(
                    data,
                    &state.content_type,
                    state.total_size,
                    &mut state.next_offset,
                );
                return Some((Ok(chunk), state));
            }
            match state.inner.next().await {
                Some(Ok(bytes)) => state.buffer.extend_from_slice(&bytes),
                Some(Err(error)) => {
                    state.done = true;
                    state.buffer.clear();
                    return Some((Err(storage_status(error)), state));
                }
                None => state.done = true,
            }
        }
    });
    Box::pin(stream)
}

fn make_chunk(
    data: Vec<u8>,
    content_type: &str,
    total_size: u64,
    next_offset: &mut u64,
) -> TrackChunk {
    let offset = *next_offset;
    *next_offset += data.len() as u64;
    TrackChunk {
        data,
        content_type: content_type.to_string(),
        offset,
        total_size,
        transcoded: false,
    }
}

pub fn infer_content_type(filename: &str) -> Option<&'static str> {
    let (_, ext) = filename.rsplit_once('.')?;
    match ext.trim().to_ascii_lowercase().as_str() {
        "flac" => Some("audio/flac"),
        "mp3" => Some("audio/mpeg"),
        "m4a" | "mp4" => Some("audio/mp4"),
        "ogg" => Some("audio/ogg"),
        "opus" => Some("audio/opus"),
        "wav" => Some("audio/wav"),
        "aac" => Some("audio/aac"),
        _ => None,
    }
}

fn resolve_content_type(provided: &str, filename: &str) -> Result<String, Status> {
    let raw = provided.trim();
    if raw.is_empty() {
        return infer_content_type(filename)
            .map(str::to_string)
            .ok_or_else(|| {
                Status::invalid_argument(
                    "content_type is required when it cannot be inferred from the filename",
                )
            });
    }
    let base = raw
        .split(';')
        .next()
        .unwrap_or(raw)
        .trim()
        .to_ascii_lowercase();
    if base.len() > MAX_CONTENT_TYPE_LEN {
        return Err(Status::invalid_argument(format!(
            "content_type exceeds {MAX_CONTENT_TYPE_LEN} bytes"
        )));
    }
    let Some(subtype) = base.strip_prefix("audio/") else {
        return Err(Status::invalid_argument(
            "content_type must be an audio/* media type",
        ));
    };
    if subtype.is_empty()
        || !subtype
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'+' | b'.' | b'-' | b'_'))
    {
        return Err(Status::invalid_argument(
            "content_type is not a valid audio media type",
        ));
    }
    Ok(base)
}

fn check_text(label: &str, value: &str, max: usize, required: bool) -> Result<(), Status> {
    if value.chars().any(char::is_control) {
        return Err(Status::invalid_argument(format!(
            "{label} must not contain control characters"
        )));
    }
    if required && value.is_empty() {
        return Err(Status::invalid_argument(format!(
            "{label} must not be empty"
        )));
    }
    if value.len() > max {
        return Err(Status::invalid_argument(format!(
            "{label} exceeds {max} bytes"
        )));
    }
    Ok(())
}

fn validate_sha256(raw: &str) -> Result<Option<String>, Status> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.len() != 64 || !trimmed.bytes().all(|b| b.is_ascii_hexdigit()) {
        return Err(Status::invalid_argument(
            "sha256 must be a 64-character hex digest",
        ));
    }
    Ok(Some(trimmed.to_ascii_lowercase()))
}

fn validate_upload_meta(
    meta: &UploadTrackMeta,
    max_track_bytes: u64,
) -> Result<ValidatedMeta, Status> {
    let filename = meta.filename.trim().to_string();
    check_text("filename", &filename, MAX_FILENAME_LEN, true)?;

    let title = match meta.title.trim() {
        "" => {
            let stem = filename
                .rsplit_once('.')
                .map(|(stem, _)| stem)
                .filter(|stem| !stem.is_empty())
                .unwrap_or(&filename);
            stem.to_string()
        }
        title => title.to_string(),
    };
    check_text("title", &title, MAX_TITLE_LEN, true)?;

    let artist = meta.artist.trim().to_string();
    check_text("artist", &artist, MAX_ARTIST_LEN, false)?;
    let album = meta.album.trim().to_string();
    check_text("album", &album, MAX_ALBUM_LEN, false)?;

    let content_type = resolve_content_type(&meta.content_type, &filename)?;
    let expected_sha256 = validate_sha256(&meta.sha256)?;
    if meta.size_bytes > max_track_bytes {
        return Err(Status::resource_exhausted(format!(
            "track exceeds maximum size of {max_track_bytes} bytes"
        )));
    }
    let track_number = i32::try_from(meta.track_number)
        .map_err(|_| Status::invalid_argument("track_number is out of range"))?;

    Ok(ValidatedMeta {
        filename,
        title,
        artist,
        album,
        content_type,
        expected_size: meta.size_bytes,
        expected_sha256,
        track_number,
        explicit: meta.explicit,
    })
}

pub(crate) fn encode_page_token(created_at: DateTime<Utc>, id: Uuid) -> String {
    let raw = format!("{}:{}", created_at.timestamp_micros(), id);
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(raw)
}

pub(crate) fn decode_page_token(token: &str) -> Result<(DateTime<Utc>, Uuid), Status> {
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(token.trim())
        .map_err(|_| Status::invalid_argument("invalid page_token"))?;
    let text =
        String::from_utf8(bytes).map_err(|_| Status::invalid_argument("invalid page_token"))?;
    let (micros, id) = text
        .split_once(':')
        .ok_or_else(|| Status::invalid_argument("invalid page_token"))?;
    let micros: i64 = micros
        .parse()
        .map_err(|_| Status::invalid_argument("invalid page_token"))?;
    let created_at = DateTime::<Utc>::from_timestamp_micros(micros)
        .ok_or_else(|| Status::invalid_argument("invalid page_token"))?;
    let id = Uuid::parse_str(id).map_err(|_| Status::invalid_argument("invalid page_token"))?;
    Ok((created_at, id))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn infers_audio_types_from_extensions() {
        assert_eq!(infer_content_type("song.flac"), Some("audio/flac"));
        assert_eq!(infer_content_type("SONG.MP3"), Some("audio/mpeg"));
        assert_eq!(infer_content_type("track.m4a"), Some("audio/mp4"));
        assert_eq!(infer_content_type("track.mp4"), Some("audio/mp4"));
        assert_eq!(infer_content_type("track.ogg"), Some("audio/ogg"));
        assert_eq!(infer_content_type("track.opus"), Some("audio/opus"));
        assert_eq!(infer_content_type("track.wav"), Some("audio/wav"));
        assert_eq!(infer_content_type("track.aac"), Some("audio/aac"));
        assert_eq!(infer_content_type("cover.jpg"), None);
        assert_eq!(infer_content_type("noextension"), None);
    }

    #[test]
    fn content_type_validation_accepts_audio_only() {
        assert_eq!(
            resolve_content_type("audio/flac; charset=binary", "x.bin").unwrap(),
            "audio/flac"
        );
        assert_eq!(resolve_content_type("", "x.mp3").unwrap(), "audio/mpeg");
        assert!(resolve_content_type("video/mp4", "x.mp4").is_err());
        assert!(resolve_content_type("", "x.txt").is_err());
        assert!(resolve_content_type("audio/", "x.bin").is_err());
    }

    fn meta(filename: &str, title: &str, content_type: &str) -> UploadTrackMeta {
        UploadTrackMeta {
            filename: filename.into(),
            title: title.into(),
            content_type: content_type.into(),
            ..Default::default()
        }
    }

    #[test]
    fn upload_meta_validation_defaults_title_and_checks_limits() {
        let ok = validate_upload_meta(&meta("My Song.flac", "", ""), 1024).unwrap();
        assert_eq!(ok.title, "My Song");
        assert_eq!(ok.content_type, "audio/flac");

        assert!(validate_upload_meta(&meta("", "", "audio/flac"), 1024).is_err());
        assert!(validate_upload_meta(&meta("a.mp3", "", "audio/mpeg"), 1024).is_ok());
        let long_title = "x".repeat(MAX_TITLE_LEN + 1);
        assert!(validate_upload_meta(&meta("a.mp3", &long_title, "audio/mpeg"), 1024).is_err());
        let long_name = format!("{}.mp3", "x".repeat(MAX_FILENAME_LEN));
        assert!(validate_upload_meta(&meta(&long_name, "t", "audio/mpeg"), 1024).is_err());

        let mut bad_hash = meta("a.mp3", "t", "audio/mpeg");
        bad_hash.sha256 = "abc".into();
        assert!(validate_upload_meta(&bad_hash, 1024).is_err());
        let mut good_hash = meta("a.mp3", "t", "audio/mpeg");
        good_hash.sha256 = "AB".repeat(32);
        assert_eq!(
            validate_upload_meta(&good_hash, 1024)
                .unwrap()
                .expected_sha256
                .unwrap(),
            "ab".repeat(32)
        );
        let mut too_big = meta("a.mp3", "t", "audio/mpeg");
        too_big.size_bytes = 2048;
        assert_eq!(
            validate_upload_meta(&too_big, 1024).unwrap_err().code(),
            tonic::Code::ResourceExhausted
        );
    }

    #[test]
    fn page_tokens_roundtrip_and_reject_garbage() {
        let created_at = DateTime::<Utc>::from_timestamp_micros(1_700_000_000_123_456).unwrap();
        let id = Uuid::new_v4();
        let token = encode_page_token(created_at, id);
        let (decoded_at, decoded_id) = decode_page_token(&token).unwrap();
        assert_eq!(decoded_at, created_at);
        assert_eq!(decoded_id, id);
        assert!(decode_page_token("not-base64!").is_err());
        assert!(
            decode_page_token(&base64::engine::general_purpose::URL_SAFE_NO_PAD.encode("1:"))
                .is_err()
        );
        assert!(
            decode_page_token(&base64::engine::general_purpose::URL_SAFE_NO_PAD.encode("abc:x"))
                .is_err()
        );
    }
}
