//! Shared metadata cache gRPC service.
//!
//! Fetches public catalog data from LRCLIB (lyrics), Cover Art Archive (front
//! cover images), and MusicBrainz (recording metadata) and caches the results
//! in PostgreSQL so all authenticated users share one copy. Cache misses are
//! fetched on demand; transient upstream failures are never cached, while
//! upstream 404s are stored as short-lived negative entries.

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Duration as ChronoDuration, Utc};
use kopuzer_proto::v1::metadata_service_server::MetadataService;
use kopuzer_proto::v1::{
    CoverArtResponse, GetCoverArtRequest, GetLyricsRequest, GetTrackMetadataRequest, LyricLine,
    LyricsResponse, TrackMetadata,
};
use prost::Message;
use reqwest::StatusCode;
use reqwest::header::CONTENT_TYPE;
use reqwest::redirect::Policy;
use serde::Deserialize;
use sha2::{Digest, Sha256};
use tonic::{Request, Response, Status};
use url::Url;

use crate::db::{MetadataCacheRow, NewMetadataCache};
use crate::grpc::AppState;

const MAX_TEXT_LEN: usize = 512;
const MAX_ID_LEN: usize = 128;
const MAX_ISRC_LEN: usize = 32;
const MAX_JSON_BYTES: usize = 2 * 1024 * 1024;
const MAX_COVER_BYTES: usize = 10 * 1024 * 1024;
const DEFAULT_COVER_SIZE: &str = "500";
const ALLOWED_COVER_SIZES: [&str; 3] = ["250", "500", "1200"];
const MUSICBRAINZ_MIN_INTERVAL: Duration = Duration::from_secs(1);

#[derive(Clone)]
pub struct MetadataGrpc {
    state: AppState,
    http: reqwest::Client,
    musicbrainz_gate: Arc<tokio::sync::Mutex<Option<tokio::time::Instant>>>,
}

impl MetadataGrpc {
    pub fn new(state: AppState) -> Result<Self, reqwest::Error> {
        let cfg = &state.config.metadata;
        let http = reqwest::Client::builder()
            .user_agent(cfg.user_agent.clone())
            .timeout(cfg.http_timeout)
            .redirect(Policy::limited(10))
            .build()?;
        Ok(Self {
            state,
            http,
            musicbrainz_gate: Arc::new(tokio::sync::Mutex::new(None)),
        })
    }

    fn ensure_enabled(&self) -> Result<(), Status> {
        if self.state.config.metadata.enabled {
            Ok(())
        } else {
            Err(Status::failed_precondition("metadata cache is disabled"))
        }
    }

    async fn cache_get(&self, key: &str) -> Result<Option<MetadataCacheRow>, Status> {
        self.state
            .db
            .get_metadata_cache(key)
            .await
            .map_err(|error| Status::internal(format!("metadata cache lookup failed: {error}")))
    }

    async fn cache_store<T: Message>(
        &self,
        key: &str,
        kind: &str,
        value: &T,
        content_type: &str,
        provider: &str,
        source_url: &str,
    ) {
        let payload = value.encode_to_vec();
        self.cache_put(
            key,
            kind,
            &payload,
            content_type,
            provider,
            source_url,
            true,
            self.state.config.metadata.positive_ttl,
        )
        .await;
    }

    async fn cache_store_not_found(&self, key: &str, kind: &str, provider: &str) {
        self.cache_put(
            key,
            kind,
            &[],
            "",
            provider,
            "",
            false,
            self.state.config.metadata.negative_ttl,
        )
        .await;
    }

    #[allow(clippy::too_many_arguments)]
    async fn cache_put(
        &self,
        key: &str,
        kind: &str,
        payload: &[u8],
        content_type: &str,
        provider: &str,
        source_url: &str,
        found: bool,
        ttl: Duration,
    ) {
        let entry = NewMetadataCache {
            cache_key: key,
            kind,
            payload,
            content_type,
            provider,
            source_url,
            found,
            expires_at: expiry_from(ttl),
        };
        if let Err(error) = self.state.db.put_metadata_cache(&entry).await {
            tracing::warn!(%error, key, kind, "failed to write metadata cache entry");
        }
    }

    async fn lyrics_lookup(&self, query: &LyricsQuery) -> Result<LyricsResponse, Status> {
        let cache_key = lyrics_cache_key(query);
        if let Some(row) = self.cache_get(&cache_key).await? {
            if !row.found {
                return Ok(LyricsResponse {
                    found: false,
                    provider: row.provider,
                    source_url: row.source_url,
                    from_cache: true,
                    ..Default::default()
                });
            }
            match LyricsResponse::decode(row.payload.as_slice()) {
                Ok(mut response) => {
                    response.found = true;
                    response.from_cache = true;
                    return Ok(response);
                }
                Err(error) => {
                    tracing::warn!(%error, key = %cache_key, "discarding undecodable lyrics cache entry");
                }
            }
        }

        let (title, artist, album, duration_ms) =
            if query.title.is_empty() || query.artist.is_empty() {
                let metadata = self
                    .track_metadata_lookup(&MetadataQuery {
                        recording_id: query.recording_id.clone(),
                        isrc: String::new(),
                        title: query.title.clone(),
                        artist: query.artist.clone(),
                    })
                    .await?;
                if !metadata.found {
                    self.cache_store_not_found(&cache_key, "lyrics", "musicbrainz")
                        .await;
                    return Ok(LyricsResponse {
                        found: false,
                        provider: "musicbrainz".into(),
                        from_cache: false,
                        ..Default::default()
                    });
                }
                (
                    metadata.title,
                    metadata.artist,
                    metadata.album,
                    metadata.duration_ms,
                )
            } else {
                (
                    query.title.clone(),
                    query.artist.clone(),
                    query.album.clone(),
                    query.duration_ms,
                )
            };

        match self
            .fetch_lyrics(&title, &artist, &album, duration_ms)
            .await?
        {
            Some(response) => {
                self.cache_store(
                    &cache_key,
                    "lyrics",
                    &response,
                    "",
                    &response.provider,
                    &response.source_url,
                )
                .await;
                Ok(response)
            }
            None => {
                self.cache_store_not_found(&cache_key, "lyrics", "lrclib")
                    .await;
                Ok(LyricsResponse {
                    found: false,
                    provider: "lrclib".into(),
                    from_cache: false,
                    ..Default::default()
                })
            }
        }
    }

    async fn fetch_lyrics(
        &self,
        title: &str,
        artist: &str,
        album: &str,
        duration_ms: u64,
    ) -> Result<Option<LyricsResponse>, Status> {
        let base = self
            .state
            .config
            .metadata
            .lrclib_base_url
            .trim_end_matches('/');
        let mut url = Url::parse(&format!("{base}/api/get"))
            .map_err(|error| upstream_internal("lrclib", error))?;
        {
            let mut pairs = url.query_pairs_mut();
            pairs.append_pair("track_name", title);
            pairs.append_pair("artist_name", artist);
            pairs.append_pair("album_name", album);
            pairs.append_pair("duration", &(duration_ms / 1000).to_string());
        }

        let response = self
            .http
            .get(url)
            .send()
            .await
            .map_err(|error| upstream_unavailable("lrclib", error))?;
        let source_url = response.url().to_string();
        let status = response.status();
        if status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            return Err(upstream_unavailable("lrclib", format!("HTTP {status}")));
        }
        let body = read_body_limited(response, MAX_JSON_BYTES)
            .await
            .map_err(|error| error.into_status("lrclib", MAX_JSON_BYTES))?;
        let parsed: LrclibResponse =
            serde_json::from_slice(&body).map_err(|error| upstream_internal("lrclib", error))?;

        let lines = parsed
            .synced_lyrics
            .as_deref()
            .map(parse_lrc)
            .unwrap_or_default();
        let synced = !lines.is_empty();
        let mut plain = parsed.plain_lyrics.unwrap_or_default();
        if plain.trim().is_empty() && synced {
            plain = lines
                .iter()
                .map(|line| line.text.as_str())
                .collect::<Vec<_>>()
                .join("\n");
        }
        if plain.trim().is_empty() && !synced {
            return Ok(None);
        }

        Ok(Some(LyricsResponse {
            found: true,
            synced,
            plain_lyrics: plain,
            lines,
            provider: "lrclib".into(),
            source_url,
            from_cache: false,
        }))
    }

    async fn cover_lookup(&self, query: &CoverQuery) -> Result<CoverArtResponse, Status> {
        let cache_key = cover_cache_key(query);
        if let Some(row) = self.cache_get(&cache_key).await? {
            if !row.found {
                return Ok(CoverArtResponse {
                    found: false,
                    source_url: row.source_url,
                    from_cache: true,
                    ..Default::default()
                });
            }
            match CoverArtResponse::decode(row.payload.as_slice()) {
                Ok(mut response) => {
                    response.found = true;
                    response.from_cache = true;
                    return Ok(response);
                }
                Err(error) => {
                    tracing::warn!(%error, key = %cache_key, "discarding undecodable cover cache entry");
                }
            }
        }

        let release_ids = if !query.release_id.is_empty() {
            vec![query.release_id.clone()]
        } else {
            let metadata = self
                .track_metadata_lookup(&MetadataQuery {
                    recording_id: query.recording_id.clone(),
                    isrc: String::new(),
                    title: query.title.clone(),
                    artist: query.artist.clone(),
                })
                .await?;
            if !metadata.found || metadata.release_ids.is_empty() {
                self.cache_store_not_found(&cache_key, "cover", "musicbrainz")
                    .await;
                return Ok(CoverArtResponse {
                    found: false,
                    from_cache: false,
                    ..Default::default()
                });
            }
            metadata.release_ids
        };

        for release_id in release_ids {
            if let Some(response) = self.fetch_cover(&release_id, query.size).await? {
                self.cache_store(
                    &cache_key,
                    "cover",
                    &response,
                    &response.content_type,
                    "coverartarchive",
                    &response.source_url,
                )
                .await;
                return Ok(response);
            }
        }

        self.cache_store_not_found(&cache_key, "cover", "coverartarchive")
            .await;
        Ok(CoverArtResponse {
            found: false,
            from_cache: false,
            ..Default::default()
        })
    }

    async fn fetch_cover(
        &self,
        release_id: &str,
        size: &str,
    ) -> Result<Option<CoverArtResponse>, Status> {
        let base = self
            .state
            .config
            .metadata
            .coverart_base_url
            .trim_end_matches('/');
        let mut url = Url::parse(&format!("{base}/release"))
            .map_err(|error| upstream_internal("coverartarchive", error))?;
        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|_| upstream_internal("coverartarchive", "invalid base URL"))?;
            segments.push(&normalize_id(release_id));
            segments.push(&format!("front-{size}"));
        }

        let response = self
            .http
            .get(url)
            .send()
            .await
            .map_err(|error| upstream_unavailable("coverartarchive", error))?;
        let source_url = response.url().to_string();
        let status = response.status();
        if status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            return Err(upstream_unavailable(
                "coverartarchive",
                format!("HTTP {status}"),
            ));
        }
        let raw_content_type = response
            .headers()
            .get(CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .trim()
            .to_string();
        let content_type = raw_content_type
            .split(';')
            .next()
            .unwrap_or("")
            .trim()
            .to_ascii_lowercase();
        if !content_type.starts_with("image/") {
            return Err(upstream_internal(
                "coverartarchive",
                format!("unexpected content type '{raw_content_type}'"),
            ));
        }
        let image = read_body_limited(response, MAX_COVER_BYTES)
            .await
            .map_err(|error| error.into_status("coverartarchive", MAX_COVER_BYTES))?;
        if image.is_empty() {
            return Err(upstream_internal("coverartarchive", "empty image response"));
        }

        Ok(Some(CoverArtResponse {
            found: true,
            image,
            content_type,
            source_url,
            from_cache: false,
        }))
    }

    async fn track_metadata_lookup(&self, query: &MetadataQuery) -> Result<TrackMetadata, Status> {
        let cache_key = metadata_cache_key(query);
        if let Some(row) = self.cache_get(&cache_key).await? {
            if !row.found {
                return Ok(TrackMetadata {
                    found: false,
                    from_cache: true,
                    ..Default::default()
                });
            }
            match TrackMetadata::decode(row.payload.as_slice()) {
                Ok(mut metadata) => {
                    metadata.found = true;
                    metadata.from_cache = true;
                    return Ok(metadata);
                }
                Err(error) => {
                    tracing::warn!(%error, key = %cache_key, "discarding undecodable metadata cache entry");
                }
            }
        }

        let fallback_isrc = (!query.isrc.is_empty()).then_some(query.isrc.as_str());
        let fetched = if !query.recording_id.is_empty() {
            self.fetch_musicbrainz_recording(&query.recording_id, fallback_isrc)
                .await?
        } else {
            self.search_musicbrainz_recording(
                &query.title,
                &query.artist,
                &query.isrc,
                fallback_isrc,
            )
            .await?
        };

        match fetched {
            Some(fetched) => {
                let metadata = recording_to_proto(fetched.metadata);
                self.cache_store(
                    &cache_key,
                    "metadata",
                    &metadata,
                    "",
                    "musicbrainz",
                    &fetched.source_url,
                )
                .await;
                Ok(metadata)
            }
            None => {
                self.cache_store_not_found(&cache_key, "metadata", "musicbrainz")
                    .await;
                Ok(TrackMetadata {
                    found: false,
                    from_cache: false,
                    ..Default::default()
                })
            }
        }
    }

    async fn fetch_musicbrainz_recording(
        &self,
        recording_id: &str,
        fallback_isrc: Option<&str>,
    ) -> Result<Option<RecordingFetch>, Status> {
        let base = self
            .state
            .config
            .metadata
            .musicbrainz_base_url
            .trim_end_matches('/');
        let mut url = Url::parse(&format!("{base}/ws/2/recording"))
            .map_err(|error| upstream_internal("musicbrainz", error))?;
        {
            let mut segments = url
                .path_segments_mut()
                .map_err(|_| upstream_internal("musicbrainz", "invalid base URL"))?;
            segments.push(&normalize_id(recording_id));
        }
        url.query_pairs_mut()
            .append_pair("fmt", "json")
            .append_pair("inc", "releases+artist-credits");

        let response = self.musicbrainz_get(url).await?;
        let source_url = response.url().to_string();
        let status = response.status();
        if status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            return Err(upstream_unavailable(
                "musicbrainz",
                format!("HTTP {status}"),
            ));
        }
        let body = read_body_limited(response, MAX_JSON_BYTES)
            .await
            .map_err(|error| error.into_status("musicbrainz", MAX_JSON_BYTES))?;
        let metadata = parse_mb_lookup(&body, &normalize_id(recording_id), fallback_isrc)?;
        Ok(Some(RecordingFetch {
            metadata,
            source_url,
        }))
    }

    async fn search_musicbrainz_recording(
        &self,
        title: &str,
        artist: &str,
        isrc: &str,
        fallback_isrc: Option<&str>,
    ) -> Result<Option<RecordingFetch>, Status> {
        let query = musicbrainz_search_query(title, artist, isrc);
        let base = self
            .state
            .config
            .metadata
            .musicbrainz_base_url
            .trim_end_matches('/');
        let mut url = Url::parse(&format!("{base}/ws/2/recording"))
            .map_err(|error| upstream_internal("musicbrainz", error))?;
        url.query_pairs_mut()
            .append_pair("query", &query)
            .append_pair("fmt", "json")
            .append_pair("limit", "1");

        let response = self.musicbrainz_get(url).await?;
        let source_url = response.url().to_string();
        let status = response.status();
        if status == StatusCode::NOT_FOUND {
            return Ok(None);
        }
        if !status.is_success() {
            return Err(upstream_unavailable(
                "musicbrainz",
                format!("HTTP {status}"),
            ));
        }
        let body = read_body_limited(response, MAX_JSON_BYTES)
            .await
            .map_err(|error| error.into_status("musicbrainz", MAX_JSON_BYTES))?;
        let metadata = parse_mb_search(&body, fallback_isrc)?;
        Ok(metadata.map(|metadata| RecordingFetch {
            metadata,
            source_url,
        }))
    }

    async fn musicbrainz_get(&self, url: Url) -> Result<reqwest::Response, Status> {
        let mut gate = self.musicbrainz_gate.lock().await;
        if let Some(last) = *gate {
            let elapsed = last.elapsed();
            if elapsed < MUSICBRAINZ_MIN_INTERVAL {
                tokio::time::sleep(MUSICBRAINZ_MIN_INTERVAL - elapsed).await;
            }
        }
        let result = self.http.get(url).send().await;
        *gate = Some(tokio::time::Instant::now());
        result.map_err(|error| upstream_unavailable("musicbrainz", error))
    }
}

#[tonic::async_trait]
impl MetadataService for MetadataGrpc {
    #[tracing::instrument(skip(self, request))]
    async fn get_lyrics(
        &self,
        request: Request<GetLyricsRequest>,
    ) -> Result<Response<LyricsResponse>, Status> {
        self.state.authenticate(&request)?;
        self.ensure_enabled()?;
        let query = validate_lyrics(&request.into_inner())?;
        let response = self.lyrics_lookup(&query).await?;
        Ok(Response::new(response))
    }

    #[tracing::instrument(skip(self, request))]
    async fn get_cover_art(
        &self,
        request: Request<GetCoverArtRequest>,
    ) -> Result<Response<CoverArtResponse>, Status> {
        self.state.authenticate(&request)?;
        self.ensure_enabled()?;
        let query = validate_cover(&request.into_inner())?;
        let response = self.cover_lookup(&query).await?;
        Ok(Response::new(response))
    }

    #[tracing::instrument(skip(self, request))]
    async fn get_track_metadata(
        &self,
        request: Request<GetTrackMetadataRequest>,
    ) -> Result<Response<TrackMetadata>, Status> {
        self.state.authenticate(&request)?;
        self.ensure_enabled()?;
        let query = validate_metadata(&request.into_inner())?;
        let metadata = self.track_metadata_lookup(&query).await?;
        Ok(Response::new(metadata))
    }
}

#[derive(Debug)]
struct LyricsQuery {
    title: String,
    artist: String,
    album: String,
    duration_ms: u64,
    recording_id: String,
}

#[derive(Debug)]
struct CoverQuery {
    release_id: String,
    recording_id: String,
    title: String,
    artist: String,
    size: &'static str,
}

#[derive(Debug)]
struct MetadataQuery {
    recording_id: String,
    isrc: String,
    title: String,
    artist: String,
}

fn clean_optional(what: &str, raw: &str, max: usize) -> Result<String, Status> {
    let trimmed = raw.trim();
    if trimmed.len() > max {
        return Err(Status::invalid_argument(format!(
            "{what} exceeds {max} bytes"
        )));
    }
    Ok(trimmed.to_string())
}

fn validate_lyrics(req: &GetLyricsRequest) -> Result<LyricsQuery, Status> {
    let title = clean_optional("title", &req.title, MAX_TEXT_LEN)?;
    let artist = clean_optional("artist", &req.artist, MAX_TEXT_LEN)?;
    let album = clean_optional("album", &req.album, MAX_TEXT_LEN)?;
    let recording_id = clean_optional("recording_id", &req.recording_id, MAX_ID_LEN)?;
    if (title.is_empty() || artist.is_empty()) && recording_id.is_empty() {
        return Err(Status::invalid_argument(
            "title and artist, or recording_id, are required",
        ));
    }
    Ok(LyricsQuery {
        title,
        artist,
        album,
        duration_ms: req.duration_ms,
        recording_id,
    })
}

fn parse_cover_size(raw: &str) -> Result<&'static str, Status> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(DEFAULT_COVER_SIZE);
    }
    ALLOWED_COVER_SIZES
        .iter()
        .copied()
        .find(|size| *size == trimmed)
        .ok_or_else(|| Status::invalid_argument("size must be one of 250, 500, or 1200"))
}

fn validate_cover(req: &GetCoverArtRequest) -> Result<CoverQuery, Status> {
    let release_id = clean_optional("release_id", &req.release_id, MAX_ID_LEN)?;
    let recording_id = clean_optional("recording_id", &req.recording_id, MAX_ID_LEN)?;
    let title = clean_optional("title", &req.title, MAX_TEXT_LEN)?;
    let artist = clean_optional("artist", &req.artist, MAX_TEXT_LEN)?;
    let size = parse_cover_size(&req.size)?;
    if release_id.is_empty() && recording_id.is_empty() && title.is_empty() && artist.is_empty() {
        return Err(Status::invalid_argument(
            "release_id, recording_id, title or artist is required",
        ));
    }
    Ok(CoverQuery {
        release_id,
        recording_id,
        title,
        artist,
        size,
    })
}

fn validate_metadata(req: &GetTrackMetadataRequest) -> Result<MetadataQuery, Status> {
    let recording_id = clean_optional("recording_id", &req.recording_id, MAX_ID_LEN)?;
    let isrc = clean_optional("isrc", &req.isrc, MAX_ISRC_LEN)?;
    let title = clean_optional("title", &req.title, MAX_TEXT_LEN)?;
    let artist = clean_optional("artist", &req.artist, MAX_TEXT_LEN)?;
    if recording_id.is_empty() && isrc.is_empty() && title.is_empty() && artist.is_empty() {
        return Err(Status::invalid_argument(
            "recording_id, isrc, title or artist is required",
        ));
    }
    Ok(MetadataQuery {
        recording_id,
        isrc,
        title,
        artist,
    })
}

fn normalize_text(raw: &str) -> String {
    raw.split_whitespace()
        .collect::<Vec<_>>()
        .join(" ")
        .to_lowercase()
}

fn normalize_id(raw: &str) -> String {
    raw.trim().to_ascii_lowercase()
}

fn normalize_isrc(raw: &str) -> String {
    raw.trim().to_ascii_uppercase()
}

fn hash_parts(parts: &[String]) -> String {
    let mut hasher = Sha256::new();
    for part in parts {
        hasher.update((part.len() as u64).to_le_bytes());
        hasher.update(part.as_bytes());
    }
    hex::encode(hasher.finalize())
}

fn lyrics_cache_key(query: &LyricsQuery) -> String {
    let parts = [
        normalize_text(&query.title),
        normalize_text(&query.artist),
        normalize_text(&query.album),
        query.duration_ms.to_string(),
        normalize_id(&query.recording_id),
    ];
    format!("lyrics:{}", hash_parts(&parts))
}

fn cover_cache_key(query: &CoverQuery) -> String {
    if !query.release_id.is_empty() {
        return format!("cover:{}:{}", normalize_id(&query.release_id), query.size);
    }
    if !query.recording_id.is_empty() {
        return format!(
            "cover:recording:{}:{}",
            normalize_id(&query.recording_id),
            query.size
        );
    }
    let hash = hash_parts(&[normalize_text(&query.title), normalize_text(&query.artist)]);
    format!("cover:search:{hash}:{}", query.size)
}

fn metadata_cache_key(query: &MetadataQuery) -> String {
    if !query.recording_id.is_empty() {
        return format!("meta:{}", normalize_id(&query.recording_id));
    }
    if !query.isrc.is_empty() {
        return format!("meta:isrc:{}", normalize_isrc(&query.isrc));
    }
    let hash = hash_parts(&[normalize_text(&query.title), normalize_text(&query.artist)]);
    format!("meta:search:{hash}")
}

fn expiry_from(ttl: Duration) -> DateTime<Utc> {
    let secs = ttl.as_secs().min(i64::MAX as u64 / 1000) as i64;
    Utc::now() + ChronoDuration::seconds(secs)
}

fn upstream_unavailable(provider: &str, error: impl std::fmt::Display) -> Status {
    Status::unavailable(format!("{provider} upstream error: {error}"))
}

fn upstream_internal(provider: &str, error: impl std::fmt::Display) -> Status {
    Status::internal(format!("{provider} upstream response error: {error}"))
}

enum BodyError {
    Network(String),
    TooLarge,
}

impl BodyError {
    fn into_status(self, provider: &str, max: usize) -> Status {
        match self {
            BodyError::Network(error) => upstream_unavailable(provider, error),
            BodyError::TooLarge => {
                upstream_internal(provider, format!("response body exceeds {max} bytes"))
            }
        }
    }
}

async fn read_body_limited(
    mut response: reqwest::Response,
    max: usize,
) -> Result<Vec<u8>, BodyError> {
    if let Some(length) = response.content_length()
        && length > max as u64
    {
        return Err(BodyError::TooLarge);
    }
    let mut body = Vec::new();
    while let Some(chunk) = response
        .chunk()
        .await
        .map_err(|error| BodyError::Network(error.to_string()))?
    {
        if body.len() + chunk.len() > max {
            return Err(BodyError::TooLarge);
        }
        body.extend_from_slice(&chunk);
    }
    Ok(body)
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct LrclibResponse {
    #[serde(default)]
    plain_lyrics: Option<String>,
    #[serde(default)]
    synced_lyrics: Option<String>,
}

fn parse_lrc(synced: &str) -> Vec<LyricLine> {
    let mut lines = Vec::new();
    for raw_line in synced.lines() {
        let line = raw_line.trim_start_matches('\u{feff}').trim();
        if line.is_empty() {
            continue;
        }
        let mut rest = line;
        let mut timestamps = Vec::new();
        while let Some(after_open) = rest.strip_prefix('[') {
            let Some(close) = after_open.find(']') else {
                break;
            };
            let tag = &after_open[..close];
            match parse_lrc_timestamp(tag) {
                Some(timestamp_ms) => {
                    timestamps.push(timestamp_ms);
                    rest = after_open[close + 1..].trim_start();
                }
                None => {
                    // Metadata tags (ar, ti, al, offset, ...) carry no lyric text.
                    rest = after_open[close + 1..].trim_start();
                }
            }
        }
        if timestamps.is_empty() {
            continue;
        }
        let text = rest.trim().to_string();
        for timestamp_ms in timestamps {
            lines.push(LyricLine {
                timestamp_ms,
                text: text.clone(),
            });
        }
    }
    lines.sort_by_key(|line| line.timestamp_ms);
    lines
}

fn parse_lrc_timestamp(tag: &str) -> Option<i64> {
    let tag = tag.trim();
    if tag.is_empty() {
        return None;
    }
    let (main, fraction) = match tag.split_once('.') {
        Some((main, fraction)) => (main, Some(fraction)),
        None => (tag, None),
    };
    let parts: Vec<&str> = main.split(':').collect();
    let (minutes, seconds, millis) = match (parts.as_slice(), fraction) {
        ([minutes, seconds], fraction) => {
            let minutes: i64 = minutes.parse().ok()?;
            let seconds: i64 = seconds.parse().ok()?;
            let millis = match fraction {
                Some(fraction) => parse_fraction_ms(fraction)?,
                None => 0,
            };
            (minutes, seconds, millis)
        }
        ([minutes, seconds, fraction], None) => {
            let minutes: i64 = minutes.parse().ok()?;
            let seconds: i64 = seconds.parse().ok()?;
            let millis = parse_fraction_ms(fraction)?;
            (minutes, seconds, millis)
        }
        ([hours, minutes, seconds], fraction) => {
            let hours: i64 = hours.parse().ok()?;
            let minutes: i64 = minutes.parse().ok()?;
            let seconds: i64 = seconds.parse().ok()?;
            let millis = match fraction {
                Some(fraction) => parse_fraction_ms(fraction)?,
                None => 0,
            };
            (hours * 60 + minutes, seconds, millis)
        }
        _ => return None,
    };
    if minutes < 0 || !(0..60).contains(&seconds) {
        return None;
    }
    Some(((minutes * 60 + seconds) * 1000) + millis)
}

fn parse_fraction_ms(fraction: &str) -> Option<i64> {
    if fraction.is_empty() || !fraction.chars().all(|ch| ch.is_ascii_digit()) {
        return None;
    }
    let digits = fraction.as_bytes();
    let value = match digits.len() {
        1 => i64::from(digits[0] - b'0') * 100,
        2 => (i64::from(digits[0] - b'0') * 10 + i64::from(digits[1] - b'0')) * 10,
        _ => {
            (digits[0] - b'0') as i64 * 100
                + (digits[1] - b'0') as i64 * 10
                + (digits[2] - b'0') as i64
        }
    };
    Some(value)
}

#[derive(Debug, Clone, Deserialize)]
struct MbRecording {
    #[serde(default)]
    id: String,
    #[serde(default)]
    title: String,
    #[serde(default)]
    length: Option<u64>,
    #[serde(rename = "artist-credit", default)]
    artist_credit: Vec<MbArtistCredit>,
    #[serde(default)]
    releases: Vec<MbRelease>,
    #[serde(default)]
    isrcs: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct MbArtistCredit {
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    joinphrase: Option<String>,
    #[serde(default)]
    artist: Option<MbArtist>,
}

#[derive(Debug, Clone, Deserialize)]
struct MbArtist {
    #[serde(default)]
    name: Option<String>,
}

#[derive(Debug, Clone, Deserialize)]
struct MbRelease {
    #[serde(default)]
    id: String,
    #[serde(default)]
    title: String,
    #[serde(rename = "artist-credit", default)]
    artist_credit: Vec<MbArtistCredit>,
}

#[derive(Debug, Deserialize)]
struct MbRecordingSearch {
    #[serde(default)]
    recordings: Vec<MbRecording>,
}

#[derive(Debug, Clone)]
struct RecordingMetadata {
    recording_id: String,
    title: String,
    artist: String,
    album: String,
    album_artist: String,
    release_ids: Vec<String>,
    duration_ms: u64,
    isrc: String,
}

struct RecordingFetch {
    metadata: RecordingMetadata,
    source_url: String,
}

fn artist_credit(credits: &[MbArtistCredit]) -> String {
    let mut joined = String::new();
    for credit in credits {
        if let Some(name) = credit.name.as_deref().or_else(|| {
            credit
                .artist
                .as_ref()
                .and_then(|artist| artist.name.as_deref())
        }) {
            joined.push_str(name);
        }
        if let Some(joinphrase) = credit.joinphrase.as_deref() {
            joined.push_str(joinphrase);
        }
    }
    joined.trim().to_string()
}

fn recording_to_metadata(
    recording: MbRecording,
    requested_id: String,
    fallback_isrc: Option<&str>,
) -> Result<RecordingMetadata, Status> {
    let title = recording.title.trim().to_string();
    if title.is_empty() {
        return Err(upstream_internal(
            "musicbrainz",
            "recording is missing a title",
        ));
    }
    let recording_id = {
        let trimmed = normalize_id(&recording.id);
        if trimmed.is_empty() {
            requested_id
        } else {
            trimmed
        }
    };
    if recording_id.is_empty() {
        return Err(upstream_internal(
            "musicbrainz",
            "recording is missing an id",
        ));
    }

    let artist = artist_credit(&recording.artist_credit);
    let mut release_ids = Vec::new();
    let mut album = String::new();
    let mut album_artist = String::new();
    for release in &recording.releases {
        let id = release.id.trim().to_string();
        if !id.is_empty() {
            release_ids.push(id);
        }
        if album.is_empty() {
            album = release.title.trim().to_string();
        }
        if album_artist.is_empty() {
            album_artist = artist_credit(&release.artist_credit);
        }
    }
    let isrc = recording
        .isrcs
        .iter()
        .map(|value| value.trim())
        .find(|value| !value.is_empty())
        .map(normalize_isrc)
        .or_else(|| fallback_isrc.map(normalize_isrc))
        .unwrap_or_default();

    Ok(RecordingMetadata {
        recording_id,
        title,
        artist,
        album,
        album_artist,
        release_ids,
        duration_ms: recording.length.unwrap_or(0),
        isrc,
    })
}

fn parse_mb_lookup(
    body: &[u8],
    requested_id: &str,
    fallback_isrc: Option<&str>,
) -> Result<RecordingMetadata, Status> {
    let recording: MbRecording =
        serde_json::from_slice(body).map_err(|error| upstream_internal("musicbrainz", error))?;
    recording_to_metadata(recording, requested_id.to_string(), fallback_isrc)
}

fn parse_mb_search(
    body: &[u8],
    fallback_isrc: Option<&str>,
) -> Result<Option<RecordingMetadata>, Status> {
    let parsed: MbRecordingSearch =
        serde_json::from_slice(body).map_err(|error| upstream_internal("musicbrainz", error))?;
    match parsed.recordings.into_iter().next() {
        Some(recording) => recording_to_metadata(recording, String::new(), fallback_isrc).map(Some),
        None => Ok(None),
    }
}

fn musicbrainz_search_query(title: &str, artist: &str, isrc: &str) -> String {
    if !isrc.is_empty() {
        return format!("isrc:{}", normalize_isrc(isrc));
    }
    let escaped_title = escape_lucene(title.trim());
    let escaped_artist = escape_lucene(artist.trim());
    match (escaped_title.is_empty(), escaped_artist.is_empty()) {
        (false, false) => format!("recording:\"{escaped_title}\" AND artist:\"{escaped_artist}\""),
        (false, true) => format!("recording:\"{escaped_title}\""),
        (true, false) => format!("artist:\"{escaped_artist}\""),
        (true, true) => String::new(),
    }
}

fn escape_lucene(value: &str) -> String {
    value.replace('\\', "\\\\").replace('"', "\\\"")
}

fn recording_to_proto(metadata: RecordingMetadata) -> TrackMetadata {
    TrackMetadata {
        found: true,
        recording_id: metadata.recording_id,
        title: metadata.title,
        artist: metadata.artist,
        album: metadata.album,
        album_artist: metadata.album_artist,
        release_ids: metadata.release_ids,
        duration_ms: metadata.duration_ms,
        isrc: metadata.isrc,
        from_cache: false,
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn lyrics_query(
        title: &str,
        artist: &str,
        album: &str,
        duration_ms: u64,
        recording_id: &str,
    ) -> LyricsQuery {
        LyricsQuery {
            title: title.into(),
            artist: artist.into(),
            album: album.into(),
            duration_ms,
            recording_id: recording_id.into(),
        }
    }

    fn metadata_query(recording_id: &str, isrc: &str, title: &str, artist: &str) -> MetadataQuery {
        MetadataQuery {
            recording_id: recording_id.into(),
            isrc: isrc.into(),
            title: title.into(),
            artist: artist.into(),
        }
    }

    fn cover_query(
        release_id: &str,
        recording_id: &str,
        title: &str,
        artist: &str,
        size: &'static str,
    ) -> CoverQuery {
        CoverQuery {
            release_id: release_id.into(),
            recording_id: recording_id.into(),
            title: title.into(),
            artist: artist.into(),
            size,
        }
    }

    #[test]
    fn cache_keys_normalize_text_and_ids() {
        let base = lyrics_query(
            "  Hello   World ",
            "The Artist",
            "Some Album",
            210_000,
            "ABCD-1234",
        );
        let same = lyrics_query(
            "hello world",
            " the   artist ",
            "SOME album",
            210_000,
            "abcd-1234",
        );
        assert_eq!(lyrics_cache_key(&base), lyrics_cache_key(&same));
        assert!(lyrics_cache_key(&base).starts_with("lyrics:"));

        let different_duration = lyrics_query(
            "hello world",
            "the artist",
            "some album",
            211_000,
            "abcd-1234",
        );
        assert_ne!(
            lyrics_cache_key(&base),
            lyrics_cache_key(&different_duration)
        );
        let different_recording =
            lyrics_query("hello world", "the artist", "some album", 210_000, "other");
        assert_ne!(
            lyrics_cache_key(&base),
            lyrics_cache_key(&different_recording)
        );

        assert_eq!(
            cover_cache_key(&cover_query(" Rel-1 ", "rec-1", "", "", "500")),
            "cover:rel-1:500"
        );
        assert_eq!(
            cover_cache_key(&cover_query("", " Rec-1 ", "Title", "Artist", "1200")),
            "cover:recording:rec-1:1200"
        );
        assert!(
            cover_cache_key(&cover_query("", "", "Title", "Artist", "250"))
                .starts_with("cover:search:")
        );

        assert_eq!(
            metadata_cache_key(&metadata_query(" MBID-1 ", "", "", "")),
            "meta:mbid-1"
        );
        assert_eq!(
            metadata_cache_key(&metadata_query("", " us-abc-12345 ", "", "")),
            "meta:isrc:US-ABC-12345"
        );
        let search_a = metadata_cache_key(&metadata_query("", "", "Song  Name", "Artist"));
        let search_b = metadata_cache_key(&metadata_query("", "", " song name ", "artist"));
        assert_eq!(search_a, search_b);
        assert!(search_a.starts_with("meta:search:"));
    }

    #[test]
    fn parses_lrc_timestamps_into_sorted_lines() {
        let synced = "[ar:Artist]\n[ti:Title]\n[00:12.34] Hello\n[00:10.00][00:20.500] Chorus\n[01:02] Last\n";
        let lines = parse_lrc(synced);
        assert_eq!(lines.len(), 4);
        assert_eq!(lines[0].timestamp_ms, 10_000);
        assert_eq!(lines[0].text, "Chorus");
        assert_eq!(lines[1].timestamp_ms, 12_340);
        assert_eq!(lines[1].text, "Hello");
        assert_eq!(lines[2].timestamp_ms, 20_500);
        assert_eq!(lines[2].text, "Chorus");
        assert_eq!(lines[3].timestamp_ms, 62_000);
        assert_eq!(lines[3].text, "Last");

        assert!(parse_lrc("no timestamps here").is_empty());
    }

    #[test]
    fn parses_musicbrainz_lookup_and_search_json() {
        let lookup = br#"{
            "id": "REC-MBID",
            "title": "Song Title",
            "length": 215000,
            "artist-credit": [
                {"name": "First Artist", "joinphrase": " & ", "artist": {"name": "First Artist"}},
                {"name": "Second Artist", "artist": {"name": "Second Artist"}}
            ],
            "releases": [
                {"id": "RELEASE-1", "title": "Album One", "artist-credit": [{"name": "Album Artist"}]},
                {"id": "RELEASE-2", "title": "Album Two"}
            ],
            "isrcs": ["USABC1234567"]
        }"#;
        let parsed = parse_mb_lookup(lookup, "", None).expect("parse lookup");
        assert_eq!(parsed.recording_id, "rec-mbid");
        assert_eq!(parsed.title, "Song Title");
        assert_eq!(parsed.artist, "First Artist & Second Artist");
        assert_eq!(parsed.album, "Album One");
        assert_eq!(parsed.album_artist, "Album Artist");
        assert_eq!(parsed.release_ids, vec!["RELEASE-1", "RELEASE-2"]);
        assert_eq!(parsed.duration_ms, 215_000);
        assert_eq!(parsed.isrc, "USABC1234567");

        let search = br#"{"recordings": [{
            "id": "SEARCH-MBID",
            "title": "Found",
            "length": 1000,
            "artist-credit": [{"artist": {"name": "Solo"}}],
            "releases": []
        }]}"#;
        let parsed = parse_mb_search(search, Some("gb-xyz-00001"))
            .expect("parse search")
            .expect("recording");
        assert_eq!(parsed.recording_id, "search-mbid");
        assert_eq!(parsed.artist, "Solo");
        assert_eq!(parsed.isrc, "GB-XYZ-00001");
        assert!(parsed.release_ids.is_empty());

        assert!(
            parse_mb_search(br#"{"recordings": []}"#, None)
                .expect("empty")
                .is_none()
        );
    }

    #[test]
    fn cover_sizes_are_validated() {
        assert_eq!(parse_cover_size("").expect("default"), "500");
        assert_eq!(parse_cover_size(" 250 ").expect("250"), "250");
        assert_eq!(parse_cover_size("500").expect("500"), "500");
        assert_eq!(parse_cover_size("1200").expect("1200"), "1200");
        let error = parse_cover_size("600").expect_err("invalid size");
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }

    #[test]
    fn request_validation_checks_keys_and_lengths() {
        let empty_lyrics = GetLyricsRequest::default();
        assert_eq!(
            validate_lyrics(&empty_lyrics).expect_err("empty").code(),
            tonic::Code::InvalidArgument
        );
        let missing_artist = GetLyricsRequest {
            title: "Song".into(),
            artist: " ".into(),
            ..Default::default()
        };
        assert_eq!(
            validate_lyrics(&missing_artist).expect_err("artist").code(),
            tonic::Code::InvalidArgument
        );
        let recording_only = GetLyricsRequest {
            recording_id: "mbid-1".into(),
            ..Default::default()
        };
        assert!(validate_lyrics(&recording_only).is_ok());
        let too_long = GetLyricsRequest {
            title: "x".repeat(MAX_TEXT_LEN + 1),
            artist: "Artist".into(),
            ..Default::default()
        };
        assert_eq!(
            validate_lyrics(&too_long).expect_err("length").code(),
            tonic::Code::InvalidArgument
        );

        assert_eq!(
            validate_cover(&GetCoverArtRequest::default())
                .expect_err("empty cover")
                .code(),
            tonic::Code::InvalidArgument
        );
        assert!(
            validate_cover(&GetCoverArtRequest {
                release_id: "rel-1".into(),
                ..Default::default()
            })
            .is_ok()
        );
        let oversized_id = GetCoverArtRequest {
            release_id: "r".repeat(MAX_ID_LEN + 1),
            ..Default::default()
        };
        assert_eq!(
            validate_cover(&oversized_id).expect_err("id length").code(),
            tonic::Code::InvalidArgument
        );
        let bad_size = GetCoverArtRequest {
            release_id: "rel-1".into(),
            size: "999".into(),
            ..Default::default()
        };
        assert_eq!(
            validate_cover(&bad_size).expect_err("size").code(),
            tonic::Code::InvalidArgument
        );

        assert_eq!(
            validate_metadata(&GetTrackMetadataRequest::default())
                .expect_err("empty metadata")
                .code(),
            tonic::Code::InvalidArgument
        );
        assert!(
            validate_metadata(&GetTrackMetadataRequest {
                isrc: "US-ABC-12345".into(),
                ..Default::default()
            })
            .is_ok()
        );
        let long_isrc = GetTrackMetadataRequest {
            isrc: "x".repeat(MAX_ISRC_LEN + 1),
            ..Default::default()
        };
        assert_eq!(
            validate_metadata(&long_isrc)
                .expect_err("isrc length")
                .code(),
            tonic::Code::InvalidArgument
        );
    }

    use std::collections::HashMap;
    use std::sync::Mutex as StdMutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::Router;
    use axum::extract::{Path, Query, State};
    use axum::http::StatusCode;
    use axum::response::{IntoResponse, Response as AxumResponse};
    use axum::routing::get;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use uuid::Uuid;

    use crate::auth::mint_access_token;
    use crate::config::{
        BackupConfig, Config, FamilyConfig, JwtConfig, MetadataConfig, OAuthConfig, PairingConfig,
        PasskeyConfig, RateLimitConfig, ScrobbleConfig, SelfHostConfig, SocialConfig, StatsConfig,
        TelemetryConfig,
    };
    use crate::db::Database;
    use crate::db::tests::test_db;
    use crate::redis_store::RedisStore;
    use crate::self_host::SelfHostLibrary;
    use crate::telemetry::Metrics;

    #[derive(Clone)]
    enum MockReply {
        Json(String),
        Image(Vec<u8>, &'static str),
        Status(u16),
    }

    impl MockReply {
        fn into_response(self) -> AxumResponse {
            match self {
                MockReply::Json(body) => (
                    StatusCode::OK,
                    [(axum::http::header::CONTENT_TYPE, "application/json")],
                    body,
                )
                    .into_response(),
                MockReply::Image(bytes, content_type) => (
                    StatusCode::OK,
                    [(axum::http::header::CONTENT_TYPE, content_type)],
                    bytes,
                )
                    .into_response(),
                MockReply::Status(code) => StatusCode::from_u16(code)
                    .unwrap_or(StatusCode::INTERNAL_SERVER_ERROR)
                    .into_response(),
            }
        }
    }

    struct MockState {
        lyrics_calls: AtomicUsize,
        cover_calls: AtomicUsize,
        mb_calls: AtomicUsize,
        lyrics: StdMutex<MockReply>,
        cover: StdMutex<MockReply>,
        recording: StdMutex<MockReply>,
        search: StdMutex<MockReply>,
    }

    impl MockState {
        fn new(
            lyrics: MockReply,
            recording: MockReply,
            search: MockReply,
            cover: MockReply,
        ) -> Self {
            Self {
                lyrics_calls: AtomicUsize::new(0),
                cover_calls: AtomicUsize::new(0),
                mb_calls: AtomicUsize::new(0),
                lyrics: StdMutex::new(lyrics),
                cover: StdMutex::new(cover),
                recording: StdMutex::new(recording),
                search: StdMutex::new(search),
            }
        }

        fn set_lyrics(&self, reply: MockReply) {
            *self.lyrics.lock().expect("mock lyrics lock") = reply;
        }

        fn set_cover(&self, reply: MockReply) {
            *self.cover.lock().expect("mock cover lock") = reply;
        }
    }

    async fn mock_lyrics(
        State(state): State<Arc<MockState>>,
        Query(params): Query<HashMap<String, String>>,
    ) -> AxumResponse {
        state.lyrics_calls.fetch_add(1, Ordering::SeqCst);
        let has_all_keys = ["track_name", "artist_name", "album_name", "duration"]
            .iter()
            .all(|key| params.contains_key(*key));
        if !has_all_keys
            || params
                .get("track_name")
                .is_none_or(|value| value.is_empty())
            || params
                .get("artist_name")
                .is_none_or(|value| value.is_empty())
        {
            return (StatusCode::BAD_REQUEST, "missing query parameters").into_response();
        }
        let reply = state.lyrics.lock().expect("mock lyrics lock").clone();
        reply.into_response()
    }

    async fn mock_cover(
        State(state): State<Arc<MockState>>,
        Path((release_id, file)): Path<(String, String)>,
    ) -> AxumResponse {
        state.cover_calls.fetch_add(1, Ordering::SeqCst);
        if release_id.is_empty() || !file.starts_with("front-") {
            return StatusCode::NOT_FOUND.into_response();
        }
        let reply = state.cover.lock().expect("mock cover lock").clone();
        reply.into_response()
    }

    async fn mock_recording_lookup(
        State(state): State<Arc<MockState>>,
        Path(_recording_id): Path<String>,
    ) -> AxumResponse {
        state.mb_calls.fetch_add(1, Ordering::SeqCst);
        let reply = state.recording.lock().expect("mock recording lock").clone();
        reply.into_response()
    }

    async fn mock_recording_search(State(state): State<Arc<MockState>>) -> AxumResponse {
        state.mb_calls.fetch_add(1, Ordering::SeqCst);
        let reply = state.search.lock().expect("mock search lock").clone();
        reply.into_response()
    }

    async fn spawn_mock_upstream(state: Arc<MockState>) -> String {
        let app = Router::new()
            .route("/api/get", get(mock_lyrics))
            .route("/release/{release_id}/{file}", get(mock_cover))
            .route("/ws/2/recording/{recording_id}", get(mock_recording_lookup))
            .route("/ws/2/recording", get(mock_recording_search))
            .with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock upstream");
        let addr = listener.local_addr().expect("mock upstream address");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        format!("http://{addr}")
    }

    fn find_crlf(buf: &[u8], from: usize) -> Option<usize> {
        buf[from..]
            .windows(2)
            .position(|window| window == b"\r\n")
            .map(|position| from + position)
    }

    fn parse_resp_commands(buf: &[u8]) -> Option<(usize, usize)> {
        let mut offset = 0;
        let mut count = 0;
        loop {
            if offset >= buf.len() {
                return (count > 0).then_some((offset, count));
            }
            if buf[offset] != b'*' {
                return None;
            }
            let header_end = find_crlf(buf, offset)?;
            let arg_count: usize = std::str::from_utf8(&buf[offset + 1..header_end])
                .ok()?
                .parse()
                .ok()?;
            let mut position = header_end + 2;
            for _ in 0..arg_count {
                if position >= buf.len() || buf[position] != b'$' {
                    return None;
                }
                let length_end = find_crlf(buf, position)?;
                let length: usize = std::str::from_utf8(&buf[position + 1..length_end])
                    .ok()?
                    .parse()
                    .ok()?;
                position = length_end + 2 + length;
                if position + 2 > buf.len() {
                    return None;
                }
                position += 2;
            }
            offset = position;
            count += 1;
        }
    }

    async fn spawn_fake_redis() -> String {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind fake redis");
        let addr = listener.local_addr().expect("fake redis address");
        tokio::spawn(async move {
            while let Ok((mut socket, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut pending = Vec::new();
                    let mut chunk = [0u8; 1024];
                    loop {
                        let read = match socket.read(&mut chunk).await {
                            Ok(0) | Err(_) => break,
                            Ok(read) => read,
                        };
                        pending.extend_from_slice(&chunk[..read]);
                        while let Some((consumed, count)) = parse_resp_commands(&pending) {
                            pending.drain(..consumed);
                            for _ in 0..count {
                                if socket.write_all(b"+OK\r\n").await.is_err() {
                                    return;
                                }
                            }
                        }
                    }
                });
            }
        });
        format!("redis://{addr}")
    }

    async fn test_grpc(
        db: Database,
        upstream: &str,
        positive_ttl: Duration,
        negative_ttl: Duration,
        enabled: bool,
    ) -> MetadataGrpc {
        let redis_url = spawn_fake_redis().await;
        let config = Config {
            grpc_addr: "127.0.0.1:0".parse().expect("grpc addr"),
            http_addr: "127.0.0.1:0".parse().expect("http addr"),
            database_url: String::new(),
            redis_url,
            trust_proxy_headers: false,
            jwt: JwtConfig {
                secret: "0123456789abcdef0123456789abcdef".into(),
                issuer: "kopuzer-test".into(),
                access_ttl: Duration::from_secs(300),
                refresh_ttl: Duration::from_secs(3600),
            },
            rate_limit: RateLimitConfig {
                max_login_attempts: 3,
                cooldown_secs: 3600,
            },
            oauth: OAuthConfig::default(),
            passkey: PasskeyConfig {
                enabled: false,
                rp_id: "localhost".into(),
                rp_origin: "http://localhost".into(),
                rp_name: "Kopuz".into(),
            },
            locker: crate::config::LockerConfig::for_test(),
            family: FamilyConfig::default(),
            stats: StatsConfig {
                recap_share_ttl_secs: 3600,
            },
            social: SocialConfig {
                now_playing_ttl_secs: 600,
                playlist_share_ttl_secs: 90 * 24 * 60 * 60,
            },
            pairing: PairingConfig {
                ttl: Duration::from_secs(120),
            },
            backup: BackupConfig {
                max_bytes: 64 * 1024 * 1024,
                max_per_device: 5,
                max_per_user: 20,
            },
            telemetry: TelemetryConfig {
                otel_enabled: false,
                otlp_endpoint: String::new(),
                service_name: "kopuzer-test".into(),
                prometheus_metrics_enabled: false,
                json_logs: false,
            },
            metadata: MetadataConfig {
                enabled,
                lrclib_base_url: upstream.to_string(),
                coverart_base_url: upstream.to_string(),
                musicbrainz_base_url: upstream.to_string(),
                user_agent: "kopuzer-test/0.1".into(),
                http_timeout: Duration::from_secs(5),
                positive_ttl,
                negative_ttl,
            },
            self_host: SelfHostConfig::default(),
            web_player_enabled: true,
            web_player_allowed_origins: vec!["*".into()],
            web_player_dir: std::path::PathBuf::new(),
            scrobble: ScrobbleConfig::default(),
        };
        let redis = RedisStore::connect(&config.redis_url, config.rate_limit.clone())
            .await
            .expect("connect fake redis");
        let oauth = crate::auth::oauth::OAuthVerifier::new(config.oauth.clone())
            .expect("build oauth verifier");
        let passkeys = crate::auth::passkey::PasskeyService::new(&config.passkey)
            .expect("build passkey service");
        let metrics = Arc::new(Metrics::new().expect("build metrics"));
        let library = Arc::new(
            SelfHostLibrary::from_config(&config.self_host).expect("test self-host library"),
        );
        let locker = crate::locker::Locker::new(db.clone(), &config.locker, Arc::clone(&metrics))
            .expect("locker service");
        let family =
            crate::family::FamilyService::new(db.clone(), locker.clone(), config.family.clone());
        let state = AppState {
            config: Arc::new(config),
            db,
            redis,
            oauth,
            passkeys,
            locker,
            family,
            metrics,
            library,
        };
        MetadataGrpc::new(state).expect("build metadata grpc")
    }

    fn authed<T>(grpc: &MetadataGrpc, message: T) -> Request<T> {
        let (token, _) = mint_access_token(&grpc.state.config.jwt, Uuid::new_v4(), "test-device")
            .expect("mint access token");
        let mut request = Request::new(message);
        request.metadata_mut().insert(
            "authorization",
            tonic::metadata::MetadataValue::try_from(format!("Bearer {token}"))
                .expect("auth header"),
        );
        request
    }

    #[tokio::test]
    async fn lyrics_are_fetched_once_and_served_from_cache() {
        let Some(db) = test_db().await else { return };
        let suffix = Uuid::new_v4().to_string();
        let title = format!("Song {suffix}");
        let artist = format!("Artist {suffix}");
        let mock = Arc::new(MockState::new(
            MockReply::Json(
                r#"{"plainLyrics":"Plain words","syncedLyrics":"[00:01.25] First line\n[00:03.50] Second line"}"#
                    .into(),
            ),
            MockReply::Status(404),
            MockReply::Json(r#"{"recordings":[]}"#.into()),
            MockReply::Status(404),
        ));
        let upstream = spawn_mock_upstream(mock.clone()).await;
        let grpc = test_grpc(
            db,
            &upstream,
            Duration::from_secs(3600),
            Duration::from_secs(600),
            true,
        )
        .await;

        let request = GetLyricsRequest {
            title: title.clone(),
            artist: artist.clone(),
            album: "Album".into(),
            duration_ms: 125_000,
            recording_id: String::new(),
        };
        let first = grpc
            .get_lyrics(authed(&grpc, request))
            .await
            .expect("first lyric lookup")
            .into_inner();
        assert!(first.found);
        assert!(first.synced);
        assert!(!first.from_cache);
        assert_eq!(first.plain_lyrics, "Plain words");
        assert_eq!(first.lines.len(), 2);
        assert_eq!(first.lines[0].timestamp_ms, 1_250);
        assert_eq!(first.lines[0].text, "First line");
        assert_eq!(first.lines[1].timestamp_ms, 3_500);
        assert_eq!(first.lines[1].text, "Second line");
        assert_eq!(first.provider, "lrclib");
        assert!(!first.source_url.is_empty());
        assert_eq!(mock.lyrics_calls.load(Ordering::SeqCst), 1);

        let second = grpc
            .get_lyrics(authed(
                &grpc,
                GetLyricsRequest {
                    title: format!("  {} ", title.to_uppercase()),
                    artist: artist.to_uppercase(),
                    album: "ALBUM".into(),
                    duration_ms: 125_000,
                    recording_id: String::new(),
                },
            ))
            .await
            .expect("cached lyric lookup")
            .into_inner();
        assert!(second.found);
        assert!(second.from_cache);
        assert_eq!(second.lines, first.lines);
        assert_eq!(mock.lyrics_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn expired_cache_entries_are_refreshed() {
        let Some(db) = test_db().await else { return };
        let suffix = Uuid::new_v4().to_string();
        let request = GetLyricsRequest {
            title: format!("Expiring {suffix}"),
            artist: format!("Artist {suffix}"),
            album: String::new(),
            duration_ms: 90_000,
            recording_id: String::new(),
        };
        let mock = Arc::new(MockState::new(
            MockReply::Json(r#"{"plainLyrics":"old lyrics"}"#.into()),
            MockReply::Status(404),
            MockReply::Json(r#"{"recordings":[]}"#.into()),
            MockReply::Status(404),
        ));
        let upstream = spawn_mock_upstream(mock.clone()).await;
        let grpc = test_grpc(
            db,
            &upstream,
            Duration::from_secs(3600),
            Duration::from_secs(600),
            true,
        )
        .await;

        let first = grpc
            .get_lyrics(authed(&grpc, request.clone()))
            .await
            .expect("first lookup")
            .into_inner();
        assert_eq!(first.plain_lyrics, "old lyrics");
        assert!(!first.from_cache);
        assert_eq!(mock.lyrics_calls.load(Ordering::SeqCst), 1);

        let query = validate_lyrics(&request).expect("validate request");
        let key = lyrics_cache_key(&query);
        sqlx::query(
            "UPDATE metadata_cache SET expires_at = NOW() - INTERVAL '1 minute' WHERE cache_key = $1",
        )
        .bind(&key)
        .execute(grpc.state.db.pool())
        .await
        .expect("expire cache entry");

        mock.set_lyrics(MockReply::Json(r#"{"plainLyrics":"new lyrics"}"#.into()));
        let second = grpc
            .get_lyrics(authed(&grpc, request))
            .await
            .expect("refreshed lookup")
            .into_inner();
        assert_eq!(second.plain_lyrics, "new lyrics");
        assert!(!second.from_cache);
        assert_eq!(mock.lyrics_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn purge_removes_only_expired_rows() {
        let Some(db) = test_db().await else { return };
        let suffix = Uuid::new_v4();
        for (key, ttl) in [("live", 3600i64), ("stale", -60)] {
            db.put_metadata_cache(&NewMetadataCache {
                cache_key: &format!("purge-{key}-{suffix}"),
                kind: "lyrics",
                payload: &[],
                content_type: "",
                provider: "test",
                source_url: "",
                found: false,
                expires_at: Utc::now() + chrono::Duration::seconds(ttl),
            })
            .await
            .unwrap();
        }
        assert!(db.purge_expired_metadata_cache().await.unwrap() >= 1);
        let left: Vec<String> = sqlx::query_scalar(
            "SELECT cache_key FROM metadata_cache WHERE cache_key LIKE $1 ORDER BY cache_key",
        )
        .bind(format!("purge-%-{suffix}"))
        .fetch_all(db.pool())
        .await
        .unwrap();
        assert_eq!(left, vec![format!("purge-live-{suffix}")]);
    }

    #[tokio::test]
    async fn not_found_lookups_are_negatively_cached() {
        let Some(db) = test_db().await else { return };
        let suffix = Uuid::new_v4().to_string();
        let mock = Arc::new(MockState::new(
            MockReply::Status(404),
            MockReply::Status(404),
            MockReply::Json(r#"{"recordings":[]}"#.into()),
            MockReply::Status(404),
        ));
        let upstream = spawn_mock_upstream(mock.clone()).await;
        let grpc = test_grpc(
            db,
            &upstream,
            Duration::from_secs(3600),
            Duration::from_secs(600),
            true,
        )
        .await;

        let lyrics = GetLyricsRequest {
            title: format!("Missing {suffix}"),
            artist: format!("Artist {suffix}"),
            album: String::new(),
            duration_ms: 60_000,
            recording_id: String::new(),
        };
        let first = grpc
            .get_lyrics(authed(&grpc, lyrics.clone()))
            .await
            .expect("first not found")
            .into_inner();
        assert!(!first.found);
        assert!(!first.from_cache);
        assert_eq!(mock.lyrics_calls.load(Ordering::SeqCst), 1);
        let second = grpc
            .get_lyrics(authed(&grpc, lyrics))
            .await
            .expect("cached not found")
            .into_inner();
        assert!(!second.found);
        assert!(second.from_cache);
        assert_eq!(mock.lyrics_calls.load(Ordering::SeqCst), 1);

        let recording_id = format!("mbid-{}", Uuid::new_v4());
        let metadata_request = GetTrackMetadataRequest {
            recording_id: recording_id.clone(),
            ..Default::default()
        };
        let first = grpc
            .get_track_metadata(authed(&grpc, metadata_request.clone()))
            .await
            .expect("first metadata not found")
            .into_inner();
        assert!(!first.found);
        assert!(!first.from_cache);
        assert_eq!(mock.mb_calls.load(Ordering::SeqCst), 1);
        let second = grpc
            .get_track_metadata(authed(&grpc, metadata_request))
            .await
            .expect("cached metadata not found")
            .into_inner();
        assert!(!second.found);
        assert!(second.from_cache);
        assert_eq!(mock.mb_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn upstream_errors_and_parse_failures_are_not_cached() {
        let Some(db) = test_db().await else { return };
        let suffix = Uuid::new_v4().to_string();
        let mock = Arc::new(MockState::new(
            MockReply::Status(503),
            MockReply::Status(404),
            MockReply::Json(r#"{"recordings":[]}"#.into()),
            MockReply::Status(404),
        ));
        let upstream = spawn_mock_upstream(mock.clone()).await;
        let grpc = test_grpc(
            db,
            &upstream,
            Duration::from_secs(3600),
            Duration::from_secs(600),
            true,
        )
        .await;

        let request = GetLyricsRequest {
            title: format!("Flaky {suffix}"),
            artist: format!("Artist {suffix}"),
            album: String::new(),
            duration_ms: 60_000,
            recording_id: String::new(),
        };
        let error = grpc
            .get_lyrics(authed(&grpc, request.clone()))
            .await
            .expect_err("upstream 503");
        assert_eq!(error.code(), tonic::Code::Unavailable);
        let error = grpc
            .get_lyrics(authed(&grpc, request.clone()))
            .await
            .expect_err("upstream 503 again");
        assert_eq!(error.code(), tonic::Code::Unavailable);
        assert_eq!(mock.lyrics_calls.load(Ordering::SeqCst), 2);

        mock.set_lyrics(MockReply::Json(r#"{"plainLyrics":"recovered"}"#.into()));
        let recovered = grpc
            .get_lyrics(authed(&grpc, request))
            .await
            .expect("recovered lookup")
            .into_inner();
        assert!(recovered.found);
        assert!(!recovered.from_cache);
        assert_eq!(mock.lyrics_calls.load(Ordering::SeqCst), 3);

        let parse_request = GetLyricsRequest {
            title: format!("Malformed {suffix}"),
            artist: format!("Artist {suffix}"),
            album: String::new(),
            duration_ms: 60_000,
            recording_id: String::new(),
        };
        mock.set_lyrics(MockReply::Json("{not json".into()));
        let error = grpc
            .get_lyrics(authed(&grpc, parse_request.clone()))
            .await
            .expect_err("parse error");
        assert_eq!(error.code(), tonic::Code::Internal);
        let error = grpc
            .get_lyrics(authed(&grpc, parse_request))
            .await
            .expect_err("parse error not cached");
        assert_eq!(error.code(), tonic::Code::Internal);
        assert_eq!(mock.lyrics_calls.load(Ordering::SeqCst), 5);
    }

    #[tokio::test]
    async fn track_metadata_lookup_and_search_are_cached() {
        let Some(db) = test_db().await else { return };
        let suffix = Uuid::new_v4().to_string();
        let recording_id = format!("rec-{}", Uuid::new_v4());
        let lookup_json = format!(
            r#"{{
                "id": "{recording_id}",
                "title": "Lookup Title",
                "length": 200000,
                "artist-credit": [{{"name": "Lookup Artist", "artist": {{"name": "Lookup Artist"}}}}],
                "releases": [{{"id": "release-a", "title": "Lookup Album", "artist-credit": [{{"name": "Album Artist"}}]}}],
                "isrcs": ["US-AAA-11111"]
            }}"#
        );
        let search_json = format!(
            r#"{{
                "recordings": [{{
                    "id": "search-{suffix}",
                    "title": "Search Title",
                    "length": 180000,
                    "artist-credit": [{{"artist": {{"name": "Search Artist"}}}}],
                    "releases": [{{"id": "release-b", "title": "Search Album"}}],
                    "isrcs": ["GB-BBB-22222"]
                }}]
            }}"#
        );
        let mock = Arc::new(MockState::new(
            MockReply::Json(r#"{"plainLyrics":"none"}"#.into()),
            MockReply::Json(lookup_json),
            MockReply::Json(search_json),
            MockReply::Status(404),
        ));
        let upstream = spawn_mock_upstream(mock.clone()).await;
        let grpc = test_grpc(
            db,
            &upstream,
            Duration::from_secs(3600),
            Duration::from_secs(600),
            true,
        )
        .await;

        let request = GetTrackMetadataRequest {
            recording_id: recording_id.clone(),
            ..Default::default()
        };
        let first = grpc
            .get_track_metadata(authed(&grpc, request.clone()))
            .await
            .expect("metadata lookup")
            .into_inner();
        assert!(first.found);
        assert!(!first.from_cache);
        assert_eq!(first.recording_id, recording_id);
        assert_eq!(first.title, "Lookup Title");
        assert_eq!(first.artist, "Lookup Artist");
        assert_eq!(first.album, "Lookup Album");
        assert_eq!(first.album_artist, "Album Artist");
        assert_eq!(first.release_ids, vec!["release-a"]);
        assert_eq!(first.duration_ms, 200_000);
        assert_eq!(first.isrc, "US-AAA-11111");
        assert_eq!(mock.mb_calls.load(Ordering::SeqCst), 1);

        let second = grpc
            .get_track_metadata(authed(&grpc, request))
            .await
            .expect("cached metadata lookup")
            .into_inner();
        assert!(second.found);
        assert!(second.from_cache);
        assert_eq!(second.title, "Lookup Title");
        assert_eq!(mock.mb_calls.load(Ordering::SeqCst), 1);

        let search_request = GetTrackMetadataRequest {
            title: format!("Search Title {suffix}"),
            artist: format!("Search Artist {suffix}"),
            ..Default::default()
        };
        let searched = grpc
            .get_track_metadata(authed(&grpc, search_request.clone()))
            .await
            .expect("metadata search")
            .into_inner();
        assert!(searched.found);
        assert!(!searched.from_cache);
        assert_eq!(searched.title, "Search Title");
        assert_eq!(searched.release_ids, vec!["release-b"]);
        assert_eq!(mock.mb_calls.load(Ordering::SeqCst), 2);

        let searched_again = grpc
            .get_track_metadata(authed(&grpc, search_request))
            .await
            .expect("cached metadata search")
            .into_inner();
        assert!(searched_again.found);
        assert!(searched_again.from_cache);
        assert_eq!(mock.mb_calls.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn cover_art_resolves_recording_through_musicbrainz_and_caches() {
        let Some(db) = test_db().await else { return };
        let recording_id = format!("rec-{}", Uuid::new_v4());
        let release_id = format!("rel-{}", Uuid::new_v4());
        let recording_json = format!(
            r#"{{
                "id": "{recording_id}",
                "title": "Cover Track",
                "length": 123000,
                "artist-credit": [{{"name": "Cover Artist"}}],
                "releases": [{{"id": "{release_id}", "title": "Cover Album"}}]
            }}"#
        );
        let image = vec![0xff, 0xd8, 0xff, 0xe0, 1, 2, 3, 4];
        let mock = Arc::new(MockState::new(
            MockReply::Json(r#"{"plainLyrics":"none"}"#.into()),
            MockReply::Json(recording_json),
            MockReply::Json(r#"{"recordings":[]}"#.into()),
            MockReply::Image(image.clone(), "image/jpeg"),
        ));
        let upstream = spawn_mock_upstream(mock.clone()).await;
        let grpc = test_grpc(
            db,
            &upstream,
            Duration::from_secs(3600),
            Duration::from_secs(600),
            true,
        )
        .await;

        let request = GetCoverArtRequest {
            release_id: String::new(),
            recording_id: recording_id.clone(),
            title: String::new(),
            artist: String::new(),
            size: String::new(),
        };
        let first = grpc
            .get_cover_art(authed(&grpc, request.clone()))
            .await
            .expect("cover lookup")
            .into_inner();
        assert!(first.found);
        assert!(!first.from_cache);
        assert_eq!(first.image, image);
        assert_eq!(first.content_type, "image/jpeg");
        assert!(
            first
                .source_url
                .ends_with(&format!("/front-{DEFAULT_COVER_SIZE}"))
        );
        assert_eq!(mock.cover_calls.load(Ordering::SeqCst), 1);
        assert_eq!(mock.mb_calls.load(Ordering::SeqCst), 1);

        let second = grpc
            .get_cover_art(authed(&grpc, request))
            .await
            .expect("cached cover lookup")
            .into_inner();
        assert!(second.found);
        assert!(second.from_cache);
        assert_eq!(second.image, image);
        assert_eq!(mock.cover_calls.load(Ordering::SeqCst), 1);
        assert_eq!(mock.mb_calls.load(Ordering::SeqCst), 1);

        let metadata = grpc
            .get_track_metadata(authed(
                &grpc,
                GetTrackMetadataRequest {
                    recording_id,
                    ..Default::default()
                },
            ))
            .await
            .expect("metadata should be cached by cover lookup")
            .into_inner();
        assert!(metadata.found);
        assert!(metadata.from_cache);
        assert_eq!(metadata.release_ids, vec![release_id]);
        assert_eq!(mock.mb_calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn cover_art_rejects_non_image_content_type_without_caching() {
        let Some(db) = test_db().await else { return };
        let release_id = format!("rel-{}", Uuid::new_v4());
        let mock = Arc::new(MockState::new(
            MockReply::Json(r#"{"plainLyrics":"none"}"#.into()),
            MockReply::Status(404),
            MockReply::Json(r#"{"recordings":[]}"#.into()),
            MockReply::Image(b"<html>not an image</html>".to_vec(), "text/html"),
        ));
        let upstream = spawn_mock_upstream(mock.clone()).await;
        let grpc = test_grpc(
            db,
            &upstream,
            Duration::from_secs(3600),
            Duration::from_secs(600),
            true,
        )
        .await;
        let request = GetCoverArtRequest {
            release_id: release_id.clone(),
            ..Default::default()
        };
        let error = grpc
            .get_cover_art(authed(&grpc, request.clone()))
            .await
            .expect_err("html should be rejected");
        assert_eq!(error.code(), tonic::Code::Internal);
        let error = grpc
            .get_cover_art(authed(&grpc, request))
            .await
            .expect_err("failure should not be cached");
        assert_eq!(error.code(), tonic::Code::Internal);
        assert_eq!(mock.cover_calls.load(Ordering::SeqCst), 2);

        mock.set_cover(MockReply::Image(vec![1, 2, 3], "image/png"));
        let response = grpc
            .get_cover_art(authed(
                &grpc,
                GetCoverArtRequest {
                    release_id,
                    ..Default::default()
                },
            ))
            .await
            .expect("cover after fix")
            .into_inner();
        assert!(response.found);
        assert_eq!(response.content_type, "image/png");
    }

    #[tokio::test]
    async fn metadata_rpcs_require_bearer_jwt_and_respect_disable_flag() {
        let Some(db) = test_db().await else { return };
        let suffix = Uuid::new_v4().to_string();
        let mock = Arc::new(MockState::new(
            MockReply::Json(r#"{"plainLyrics":"authorized lyrics"}"#.into()),
            MockReply::Status(404),
            MockReply::Json(r#"{"recordings":[]}"#.into()),
            MockReply::Status(404),
        ));
        let upstream = spawn_mock_upstream(mock.clone()).await;
        let grpc = test_grpc(
            db.clone(),
            &upstream,
            Duration::from_secs(3600),
            Duration::from_secs(600),
            true,
        )
        .await;

        let lyrics = GetLyricsRequest {
            title: format!("Auth {suffix}"),
            artist: format!("Artist {suffix}"),
            album: String::new(),
            duration_ms: 60_000,
            recording_id: String::new(),
        };
        let error = grpc
            .get_lyrics(Request::new(lyrics.clone()))
            .await
            .expect_err("missing auth");
        assert_eq!(error.code(), tonic::Code::Unauthenticated);

        let mut bad_request = Request::new(lyrics.clone());
        bad_request.metadata_mut().insert(
            "authorization",
            tonic::metadata::MetadataValue::from_static("Bearer not-a-jwt"),
        );
        let error = grpc.get_lyrics(bad_request).await.expect_err("bad token");
        assert_eq!(error.code(), tonic::Code::Unauthenticated);

        let response = grpc
            .get_lyrics(authed(&grpc, lyrics))
            .await
            .expect("authorized call")
            .into_inner();
        assert!(response.found);
        assert_eq!(mock.lyrics_calls.load(Ordering::SeqCst), 1);

        let disabled = test_grpc(
            db,
            &upstream,
            Duration::from_secs(3600),
            Duration::from_secs(600),
            false,
        )
        .await;
        let metadata_request = GetTrackMetadataRequest {
            recording_id: format!("mbid-{suffix}"),
            ..Default::default()
        };
        let error = disabled
            .get_track_metadata(Request::new(metadata_request.clone()))
            .await
            .expect_err("disabled without auth still requires auth");
        assert_eq!(error.code(), tonic::Code::Unauthenticated);

        let error = disabled
            .get_track_metadata(authed(&disabled, metadata_request))
            .await
            .expect_err("disabled service");
        assert_eq!(error.code(), tonic::Code::FailedPrecondition);
    }
}
