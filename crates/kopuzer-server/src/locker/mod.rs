//! Per-user music locker: upload validation, content-addressed dedup, quota
//! accounting, pagination, and range streaming over a pluggable blob store.

pub mod storage;

use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::pin::Pin;
use std::process::Stdio;
use std::sync::Arc;

use anyhow::{Context, Result};
use base64::Engine;
use chrono::{DateTime, Utc};
use futures_util::StreamExt;
use futures_util::stream::{self, Stream};
use kopuzer_proto::v1::{
    ListTracksResponse, LockerTrack, LockerUsage, StreamQuality, StreamTrackRequest, TrackChunk,
    UploadTrackMeta,
};
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncSeekExt, AsyncWriteExt};
use tokio::process::Command;
use tonic::Status;
use uuid::Uuid;

use crate::config::{LockerConfig, TranscodeConfig};
use crate::db::{Database, LockerCommitError, LockerTrackRow, NewLockerTrack};
use crate::locker::storage::{
    BlobStore, BlobStream, StorageError, object_key_for_hash, validate_object_key,
};
use crate::telemetry::Metrics;

const DEFAULT_LIST_LIMIT: u32 = 100;
const MAX_LIST_LIMIT: u32 = 500;
const STREAM_CHUNK_SIZE: usize = 64 * 1024;
const MAX_FILENAME_LEN: usize = 255;
const MAX_TITLE_LEN: usize = 200;
const MAX_ARTIST_LEN: usize = 200;
const MAX_ALBUM_LEN: usize = 200;
const MAX_CONTENT_TYPE_LEN: usize = 100;
const MAX_FFMPEG_STDERR_CHARS: usize = 1000;

pub type TrackChunkStream = Pin<Box<dyn Stream<Item = Result<TrackChunk, Status>> + Send>>;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct TranscodeTarget {
    pub quality: StreamQuality,
    pub quality_code: i16,
    pub codec: &'static str,
    pub bitrate_kbps: u32,
    pub container: &'static str,
    pub extension: &'static str,
    pub content_type: &'static str,
}

impl TranscodeTarget {
    pub fn for_quality(quality: StreamQuality) -> Option<Self> {
        let (quality_code, codec, bitrate_kbps, container, extension, content_type) = match quality
        {
            StreamQuality::Opus64 => (2, "libopus", 64, "ogg", "ogg", "audio/ogg"),
            StreamQuality::Opus96 => (3, "libopus", 96, "ogg", "ogg", "audio/ogg"),
            StreamQuality::Opus128 => (4, "libopus", 128, "ogg", "ogg", "audio/ogg"),
            StreamQuality::Aac128 => (5, "aac", 128, "adts", "aac", "audio/aac"),
            StreamQuality::Aac192 => (6, "aac", 192, "adts", "aac", "audio/aac"),
            StreamQuality::Unspecified | StreamQuality::Original => return None,
        };
        Some(Self {
            quality,
            quality_code,
            codec,
            bitrate_kbps,
            container,
            extension,
            content_type,
        })
    }
}

#[derive(Clone)]
pub struct Locker {
    db: Database,
    storage: BlobStore,
    config: Arc<LockerConfig>,
    transcode: TranscodeConfig,
    /// Bounds concurrent ffmpeg jobs (`TRANSCODE_MAX_CONCURRENT`).
    transcode_slots: Arc<tokio::sync::Semaphore>,
    metrics: Arc<Metrics>,
}

struct TempPathGuard {
    path: Option<PathBuf>,
}

impl TempPathGuard {
    fn new(path: PathBuf) -> Self {
        Self { path: Some(path) }
    }

    fn disarm(&mut self) {
        self.path = None;
    }
}

impl Drop for TempPathGuard {
    fn drop(&mut self) {
        if let Some(path) = self.path.take() {
            let _ = std::fs::remove_file(path);
        }
    }
}

struct CachedTranscode {
    file: tokio::fs::File,
    size_bytes: u64,
    content_type: String,
    evicted_keys: Vec<String>,
}

struct TranscodeError(Status);

impl From<sqlx::Error> for TranscodeError {
    fn from(error: sqlx::Error) -> Self {
        Self(Status::internal(format!(
            "transcode cache database error: {error}"
        )))
    }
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
        if config.transcode.enabled {
            std::fs::create_dir_all(&config.transcode.cache_dir).with_context(|| {
                format!(
                    "failed to create transcode cache dir {:?}",
                    config.transcode.cache_dir
                )
            })?;
        }
        Ok(Self {
            db,
            storage,
            config: Arc::new(config.clone()),
            transcode: config.transcode.clone(),
            transcode_slots: Arc::new(tokio::sync::Semaphore::new(
                config.transcode.max_concurrent.max(1),
            )),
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
        let (found, _, orphaned_transcodes) = self
            .db
            .delete_locker_track(user_id, id, move |key| {
                Box::pin(async move { storage.delete(&key).await.map_err(|e| e.to_string()) })
            })
            .await
            .map_err(|e| Status::internal(e.to_string()))?;
        if !found {
            return Err(Status::not_found("track not found"));
        }
        for key in orphaned_transcodes {
            remove_cache_object(&self.transcode.cache_dir, &key).await;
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
        let quality = StreamQuality::try_from(req.quality)
            .map_err(|_| Status::invalid_argument("unknown stream quality"))?;
        let target = match quality {
            StreamQuality::Unspecified | StreamQuality::Original => None,
            other => Some(
                TranscodeTarget::for_quality(other)
                    .ok_or_else(|| Status::invalid_argument("unknown stream quality"))?,
            ),
        };
        if target.is_some() && !self.transcode.enabled {
            return Err(Status::failed_precondition("transcoding is disabled"));
        }

        let id = parse_track_id(&req.track_id)?;
        let row = self
            .db
            .get_locker_track(owner_user_id, id)
            .await
            .map_err(|e| Status::internal(e.to_string()))?
            .ok_or_else(|| Status::not_found("track not found"))?;
        let source_size = row.size_bytes.max(0) as u64;

        let Some(target) = target else {
            let (offset, want) = range_window(source_size, req.offset, req.length)?;
            if want == 0 {
                return Ok(Box::pin(stream::empty()));
            }
            let inner = self
                .storage
                .get_stream(&row.object_key, offset, want)
                .await
                .map_err(storage_status)?;
            return Ok(chunk_track_stream(
                inner,
                offset,
                source_size,
                row.content_type,
                false,
            ));
        };

        let cached = self.ensure_transcoded(&row, source_size, target).await?;
        let total_size = cached.size_bytes;
        let content_type = cached.content_type.clone();
        let (offset, want) = range_window(total_size, req.offset, req.length)?;
        if want == 0 {
            return Ok(Box::pin(stream::empty()));
        }
        let inner = file_range_stream(cached.file, offset, want).await?;
        Ok(chunk_track_stream(
            inner,
            offset,
            total_size,
            content_type,
            true,
        ))
    }

    /// A cache hit read without the per-transcode lock, or `None` on a miss.
    async fn cached_transcode(
        &self,
        blob_hash: &str,
        target: TranscodeTarget,
        cache_path: &Path,
    ) -> Result<Option<CachedTranscode>, Status> {
        let Some(existing) = self
            .db
            .transcode_cache_get(blob_hash, target.quality_code)
            .await
            .map_err(|error| Status::internal(error.to_string()))?
        else {
            return Ok(None);
        };
        if existing.content_type != target.content_type {
            return Ok(None);
        }
        let Ok(file) = tokio::fs::File::open(cache_path).await else {
            return Ok(None);
        };
        let Ok(metadata) = file.metadata().await else {
            return Ok(None);
        };
        if metadata.len() != existing.size_bytes.max(0) as u64 {
            return Ok(None);
        }
        self.db
            .transcode_cache_touch(blob_hash, target.quality_code)
            .await
            .map_err(|error| Status::internal(error.to_string()))?;
        self.metrics.transcode_cache_hits_total.inc();
        Ok(Some(CachedTranscode {
            file,
            size_bytes: metadata.len(),
            content_type: target.content_type.to_string(),
            evicted_keys: Vec::new(),
        }))
    }

    async fn ensure_transcoded(
        &self,
        row: &LockerTrackRow,
        source_size: u64,
        target: TranscodeTarget,
    ) -> Result<CachedTranscode, Status> {
        let cache_object_key =
            transcode_object_key(&row.blob_hash, target).map_err(Status::internal)?;
        let cache_path = transcode_cache_path(&self.transcode.cache_dir, &cache_object_key)
            .map_err(storage_status)?;
        let lock_key = format!("transcode:{}:{}", row.blob_hash, target.quality_code);
        let storage = self.storage.clone();
        let metrics = self.metrics.clone();
        let config = self.transcode.clone();
        let blob_hash = row.blob_hash.clone();
        let source_key = row.object_key.clone();

        // Serve a finished transcode without queueing: only misses wait for a
        // slot, and a miss holds a DB connection while ffmpeg runs, so the
        // slot count also bounds pool use.
        if let Some(hit) = self
            .cached_transcode(&blob_hash, target, &cache_path)
            .await?
        {
            return Ok(hit);
        }
        let _slot = self
            .transcode_slots
            .acquire()
            .await
            .map_err(|_| Status::unavailable("transcoding is shutting down"))?;

        let mut tx = self
            .db
            .begin_advisory_xact_lock(&lock_key)
            .await
            .map_err(|error| Status::internal(error.to_string()))?;
        let outcome: Result<CachedTranscode, TranscodeError> = async {
            if let Some(existing) =
                Database::transcode_cache_get_tx(&mut tx, &blob_hash, target.quality_code).await?
                && existing.content_type == target.content_type
                && let Ok(file) = tokio::fs::File::open(&cache_path).await
                && let Ok(metadata) = file.metadata().await
                && metadata.len() == existing.size_bytes.max(0) as u64
            {
                Database::transcode_cache_touch_tx(&mut tx, &blob_hash, target.quality_code)
                    .await?;
                metrics.transcode_cache_hits_total.inc();
                return Ok(CachedTranscode {
                    file,
                    size_bytes: metadata.len(),
                    content_type: target.content_type.to_string(),
                    evicted_keys: Vec::new(),
                });
            }

            metrics.transcode_cache_misses_total.inc();
            let parent = cache_path.parent().ok_or_else(|| {
                TranscodeError(Status::internal(
                    "transcode cache path has no parent directory",
                ))
            })?;
            tokio::fs::create_dir_all(parent).await.map_err(|error| {
                metrics.transcode_errors_total.inc();
                TranscodeError(Status::internal(format!(
                    "failed to create transcode cache directory: {error}"
                )))
            })?;

            let input_path = config
                .cache_dir
                .join(format!(".input-{}.tmp", Uuid::new_v4()));
            let _input_guard = TempPathGuard::new(input_path.clone());
            let mut source_stream = storage
                .get_stream(&source_key, 0, source_size)
                .await
                .map_err(|error| {
                    metrics.transcode_errors_total.inc();
                    TranscodeError(storage_status(error))
                })?;
            let mut input_file = tokio::fs::File::create(&input_path)
                .await
                .map_err(|error| {
                    metrics.transcode_errors_total.inc();
                    TranscodeError(Status::internal(format!(
                        "failed to create transcode input temp file: {error}"
                    )))
                })?;
            while let Some(chunk) = source_stream.next().await {
                let chunk = chunk.map_err(|error| {
                    metrics.transcode_errors_total.inc();
                    TranscodeError(storage_status(error))
                })?;
                input_file.write_all(&chunk).await.map_err(|error| {
                    metrics.transcode_errors_total.inc();
                    TranscodeError(Status::internal(format!(
                        "failed to write transcode input temp file: {error}"
                    )))
                })?;
            }
            input_file.flush().await.map_err(|error| {
                metrics.transcode_errors_total.inc();
                TranscodeError(Status::internal(format!(
                    "failed to flush transcode input temp file: {error}"
                )))
            })?;
            drop(input_file);

            let output_path = parent.join(format!(
                ".{}.{}.tmp",
                format_args!("{}.{}", target.quality_code, target.extension),
                Uuid::new_v4()
            ));
            let mut output_guard = TempPathGuard::new(output_path.clone());
            let args = ffmpeg_args(target, &input_path, &output_path);
            let mut command = Command::new(&config.ffmpeg_path);
            command
                .args(&args)
                .stdin(Stdio::null())
                .stdout(Stdio::null())
                .stderr(Stdio::piped())
                .kill_on_drop(true);
            let output = match tokio::time::timeout(config.timeout, command.output()).await {
                Err(_) => {
                    metrics.transcode_errors_total.inc();
                    return Err(TranscodeError(Status::internal(format!(
                        "ffmpeg timed out after {} seconds",
                        config.timeout.as_secs()
                    ))));
                }
                Ok(Err(error)) => {
                    metrics.transcode_errors_total.inc();
                    return Err(TranscodeError(Status::failed_precondition(format!(
                        "failed to spawn ffmpeg '{}': {error}",
                        config.ffmpeg_path
                    ))));
                }
                Ok(Ok(output)) if !output.status.success() => {
                    metrics.transcode_errors_total.inc();
                    let stderr = stderr_snippet(&String::from_utf8_lossy(&output.stderr));
                    return Err(TranscodeError(Status::internal(format!(
                        "ffmpeg exited with {}: {stderr}",
                        output.status
                    ))));
                }
                Ok(Ok(output)) => output,
            };
            let _ = output;
            let out_metadata = tokio::fs::metadata(&output_path).await.map_err(|error| {
                metrics.transcode_errors_total.inc();
                TranscodeError(Status::internal(format!(
                    "ffmpeg did not produce an output file: {error}"
                )))
            })?;
            if out_metadata.len() == 0 {
                metrics.transcode_errors_total.inc();
                return Err(TranscodeError(Status::internal(
                    "ffmpeg produced an empty transcode output",
                )));
            }
            tokio::fs::rename(&output_path, &cache_path)
                .await
                .map_err(|error| {
                    metrics.transcode_errors_total.inc();
                    TranscodeError(Status::internal(format!(
                        "failed to store transcode cache file: {error}"
                    )))
                })?;
            output_guard.disarm();
            let size_bytes = out_metadata.len();
            let file = tokio::fs::File::open(&cache_path).await.map_err(|error| {
                metrics.transcode_errors_total.inc();
                TranscodeError(Status::internal(format!(
                    "failed to open transcode cache file: {error}"
                )))
            })?;
            Database::transcode_cache_upsert_tx(
                &mut tx,
                &blob_hash,
                target.quality_code,
                &cache_object_key,
                size_bytes.min(i64::MAX as u64) as i64,
                target.content_type,
            )
            .await?;
            let evicted_keys = Database::transcode_cache_evict_tx(
                &mut tx,
                config.cache_max_bytes,
                &blob_hash,
                target.quality_code,
            )
            .await?;
            Ok(CachedTranscode {
                file,
                size_bytes,
                content_type: target.content_type.to_string(),
                evicted_keys,
            })
        }
        .await;

        let result = match outcome {
            Ok(cached) => {
                tx.commit().await.map_err(|error| {
                    metrics.transcode_errors_total.inc();
                    Status::internal(format!("failed to commit transcode cache: {error}"))
                })?;
                cached
            }
            Err(error) => {
                let _ = tx.rollback().await;
                return Err(error.0);
            }
        };
        for key in &result.evicted_keys {
            remove_cache_object(&self.transcode.cache_dir, key).await;
        }
        Ok(result)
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
    transcoded: bool,
) -> TrackChunkStream {
    struct State {
        inner: BlobStream,
        buffer: Vec<u8>,
        next_offset: u64,
        total_size: u64,
        content_type: String,
        transcoded: bool,
        done: bool,
    }

    let state = State {
        inner,
        buffer: Vec::new(),
        next_offset: offset,
        total_size,
        content_type,
        transcoded,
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
                    state.transcoded,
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
                    state.transcoded,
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
    transcoded: bool,
    next_offset: &mut u64,
) -> TrackChunk {
    let offset = *next_offset;
    *next_offset += data.len() as u64;
    TrackChunk {
        data,
        content_type: content_type.to_string(),
        offset,
        total_size,
        transcoded,
    }
}

fn range_window(total_size: u64, offset: u64, length: u64) -> Result<(u64, u64), Status> {
    if offset > total_size {
        return Err(Status::out_of_range(format!(
            "offset {offset} is past track size {total_size}"
        )));
    }
    let available = total_size - offset;
    let want = if length == 0 {
        available
    } else {
        length.min(available)
    };
    Ok((offset, want))
}

async fn file_range_stream(
    mut file: tokio::fs::File,
    offset: u64,
    length: u64,
) -> Result<BlobStream, Status> {
    file.seek(std::io::SeekFrom::Start(offset))
        .await
        .map_err(|error| Status::internal(format!("failed to seek cached transcode: {error}")))?;
    let stream = stream::unfold((file, length), |(mut file, remaining)| async move {
        if remaining == 0 {
            return None;
        }
        let to_read = remaining.min(STREAM_CHUNK_SIZE as u64) as usize;
        let mut buf = vec![0u8; to_read];
        match file.read(&mut buf).await {
            Ok(0) => None,
            Ok(n) => {
                buf.truncate(n);
                Some((Ok(buf), (file, remaining - n as u64)))
            }
            Err(error) => Some((Err(StorageError::Io(error)), (file, 0))),
        }
    });
    Ok(Box::pin(stream))
}

fn ffmpeg_args(target: TranscodeTarget, input: &Path, output: &Path) -> Vec<OsString> {
    vec![
        "-hide_banner".into(),
        "-loglevel".into(),
        "error".into(),
        "-nostdin".into(),
        "-y".into(),
        "-i".into(),
        input.as_os_str().to_os_string(),
        "-vn".into(),
        "-map".into(),
        "0:a:0".into(),
        "-c:a".into(),
        target.codec.into(),
        "-b:a".into(),
        format!("{}k", target.bitrate_kbps).into(),
        "-f".into(),
        target.container.into(),
        output.as_os_str().to_os_string(),
    ]
}

fn stderr_snippet(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return "no stderr output".to_string();
    }
    let snippet: String = trimmed.chars().take(MAX_FFMPEG_STDERR_CHARS).collect();
    if trimmed.chars().count() > MAX_FFMPEG_STDERR_CHARS {
        format!("{snippet}...")
    } else {
        snippet
    }
}

pub fn transcode_object_key(blob_hash: &str, target: TranscodeTarget) -> Result<String, String> {
    if blob_hash.is_empty()
        || blob_hash.len() > 128
        || !blob_hash.bytes().all(|b| b.is_ascii_alphanumeric())
    {
        return Err(format!(
            "invalid blob hash for transcode cache: '{blob_hash}'"
        ));
    }
    let key = format!(
        "transcodes/{blob_hash}/{}.{}",
        target.quality_code, target.extension
    );
    validate_object_key(&key).map_err(|error| error.to_string())?;
    Ok(key)
}

pub fn transcode_cache_path(cache_root: &Path, object_key: &str) -> Result<PathBuf, StorageError> {
    validate_object_key(object_key)?;
    Ok(cache_root.join(object_key))
}

async fn remove_cache_object(cache_root: &Path, object_key: &str) {
    let path = match transcode_cache_path(cache_root, object_key) {
        Ok(path) => path,
        Err(error) => {
            tracing::warn!(%error, %object_key, "invalid transcode cache object key");
            return;
        }
    };
    match tokio::fs::remove_file(&path).await {
        Ok(()) => {
            if let Some(parent) = path.parent() {
                let _ = tokio::fs::remove_dir(parent).await;
            }
        }
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => {
            tracing::warn!(%error, %object_key, "failed to delete transcode cache file")
        }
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
    fn quality_mapping_covers_opus_and_aac_targets() {
        let opus64 = TranscodeTarget::for_quality(StreamQuality::Opus64).unwrap();
        assert_eq!(opus64.codec, "libopus");
        assert_eq!(opus64.bitrate_kbps, 64);
        assert_eq!(opus64.container, "ogg");
        assert_eq!(opus64.extension, "ogg");
        assert_eq!(opus64.content_type, "audio/ogg");
        assert_eq!(opus64.quality_code, 2);

        let opus96 = TranscodeTarget::for_quality(StreamQuality::Opus96).unwrap();
        assert_eq!(opus96.bitrate_kbps, 96);
        assert_eq!(opus96.content_type, "audio/ogg");

        let opus128 = TranscodeTarget::for_quality(StreamQuality::Opus128).unwrap();
        assert_eq!(opus128.bitrate_kbps, 128);
        assert_eq!(opus128.codec, "libopus");
        assert_eq!(opus128.container, "ogg");

        let aac128 = TranscodeTarget::for_quality(StreamQuality::Aac128).unwrap();
        assert_eq!(aac128.codec, "aac");
        assert_eq!(aac128.bitrate_kbps, 128);
        assert_eq!(aac128.container, "adts");
        assert_eq!(aac128.extension, "aac");
        assert_eq!(aac128.content_type, "audio/aac");

        let aac192 = TranscodeTarget::for_quality(StreamQuality::Aac192).unwrap();
        assert_eq!(aac192.bitrate_kbps, 192);
        assert_eq!(aac192.content_type, "audio/aac");

        assert!(TranscodeTarget::for_quality(StreamQuality::Unspecified).is_none());
        assert!(TranscodeTarget::for_quality(StreamQuality::Original).is_none());
    }

    #[test]
    fn ffmpeg_args_match_the_expected_opus_and_aac_commands() {
        let opus = TranscodeTarget::for_quality(StreamQuality::Opus64).unwrap();
        let args: Vec<String> = ffmpeg_args(opus, Path::new("/in.wav"), Path::new("/out.ogg"))
            .into_iter()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect();
        let joined = args.join(" ");
        assert!(joined.contains("-vn -map 0:a:0 -c:a libopus -b:a 64k -f ogg"));
        assert!(joined.contains("-i /in.wav"));
        assert!(joined.ends_with("/out.ogg"));

        let aac = TranscodeTarget::for_quality(StreamQuality::Aac192).unwrap();
        let args: Vec<String> = ffmpeg_args(aac, Path::new("/in.flac"), Path::new("/out.aac"))
            .into_iter()
            .map(|arg| arg.to_string_lossy().into_owned())
            .collect();
        let joined = args.join(" ");
        assert!(joined.contains("-vn -map 0:a:0 -c:a aac -b:a 192k -f adts"));
        assert!(joined.contains("-i /in.flac"));
        assert!(joined.ends_with("/out.aac"));
    }

    #[test]
    fn transcode_cache_keys_and_paths_are_safe() {
        let target = TranscodeTarget::for_quality(StreamQuality::Opus64).unwrap();
        let hash = "ab".repeat(32);
        let key = transcode_object_key(&hash, target).unwrap();
        assert_eq!(key, format!("transcodes/{hash}/2.ogg"));
        let root = Path::new("/var/cache/kopuzer");
        assert_eq!(
            transcode_cache_path(root, &key).unwrap(),
            root.join(format!("transcodes/{hash}/2.ogg"))
        );

        assert!(transcode_object_key("", target).is_err());
        assert!(transcode_object_key("../escape", target).is_err());
        assert!(transcode_object_key("a/b", target).is_err());
        assert!(transcode_object_key(&"a".repeat(129), target).is_err());

        assert!(transcode_cache_path(root, "/etc/passwd").is_err());
        assert!(transcode_cache_path(root, "transcodes/../escape").is_err());
        assert!(transcode_cache_path(root, "transcodes/ab/file name").is_err());
        assert!(transcode_cache_path(root, &key).is_ok());
    }

    #[test]
    fn range_window_matches_stream_range_semantics() {
        assert_eq!(range_window(100, 0, 0).unwrap(), (0, 100));
        assert_eq!(range_window(100, 10, 20).unwrap(), (10, 20));
        assert_eq!(range_window(100, 90, 50).unwrap(), (90, 10));
        assert_eq!(range_window(100, 100, 0).unwrap(), (100, 0));
        assert_eq!(
            range_window(100, 101, 0).unwrap_err().code(),
            tonic::Code::OutOfRange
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
