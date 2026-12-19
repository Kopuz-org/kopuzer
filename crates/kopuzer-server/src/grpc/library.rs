//! `LibraryService`: serves a scanned self-host music folder to every
//! authenticated user on this Kopuzer instance.

use std::io::SeekFrom;
use std::pin::Pin;

use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use kopuzer_proto::v1::library_service_server::LibraryService;
use kopuzer_proto::v1::{
    GetLibraryStatsRequest, GetLibraryTrackRequest, LibraryChunk, LibraryScanSummary, LibraryStats,
    LibraryTrack, ListLibraryTracksRequest, ListLibraryTracksResponse, RescanLibraryRequest,
    StreamLibraryTrackRequest,
};
use tokio::io::{AsyncReadExt, AsyncSeekExt};
use tokio::sync::mpsc;
use tokio_stream::Stream;
use tokio_stream::wrappers::ReceiverStream;
use tonic::{Request, Response, Status};
use uuid::Uuid;

use crate::db::LibraryTrackRow;
use crate::grpc::AppState;
use crate::self_host::{TrackPathError, resolve_track_file};

const DEFAULT_PAGE_LIMIT: u32 = 100;
const MAX_PAGE_LIMIT: u32 = 500;
const STREAM_CHUNK_SIZE: usize = 64 * 1024;
const PAGE_TOKEN_PREFIX: &str = "v1:";

fn normalize_page_limit(limit: u32) -> i64 {
    if limit == 0 {
        i64::from(DEFAULT_PAGE_LIMIT)
    } else {
        i64::from(limit.min(MAX_PAGE_LIMIT))
    }
}

fn encode_page_token(offset: u64) -> String {
    URL_SAFE_NO_PAD.encode(format!("{PAGE_TOKEN_PREFIX}{offset}"))
}

fn decode_page_token(token: &str) -> Result<u64, Status> {
    let token = token.trim();
    if token.is_empty() {
        return Ok(0);
    }
    let decoded = URL_SAFE_NO_PAD
        .decode(token)
        .map_err(|_| Status::invalid_argument("invalid page_token"))?;
    let text = std::str::from_utf8(&decoded)
        .map_err(|_| Status::invalid_argument("invalid page_token"))?;
    let digits = text
        .strip_prefix(PAGE_TOKEN_PREFIX)
        .ok_or_else(|| Status::invalid_argument("invalid page_token"))?;
    if digits.is_empty() || !digits.bytes().all(|byte| byte.is_ascii_digit()) {
        return Err(Status::invalid_argument("invalid page_token"));
    }
    digits
        .parse::<u64>()
        .map_err(|_| Status::invalid_argument("invalid page_token"))
}

fn parse_track_id(raw: &str) -> Result<Uuid, Status> {
    Uuid::parse_str(raw.trim()).map_err(|_| Status::invalid_argument("invalid track_id"))
}

fn track_to_proto(row: LibraryTrackRow) -> LibraryTrack {
    LibraryTrack {
        id: row.id.to_string(),
        title: row.title,
        artist: row.artist,
        album: row.album,
        track_number: u32::try_from(row.track_number).unwrap_or(0),
        duration_ms: u64::try_from(row.duration_ms).unwrap_or(0),
        size_bytes: u64::try_from(row.size_bytes).unwrap_or(0),
        content_type: row.content_type,
        relative_path: row.relative_path,
        explicit: row.explicit,
    }
}

#[derive(Clone)]
pub struct LibraryGrpc {
    state: AppState,
}

impl LibraryGrpc {
    pub fn new(state: AppState) -> Self {
        Self { state }
    }

    /// Every RPC requires a Bearer JWT and, once authenticated, an enabled
    /// self-host library. All authenticated users share the same library; there
    /// is no admin role, so `Rescan` and `GetStats` are open to any account.
    fn authorize<T>(&self, request: &Request<T>) -> Result<(), Status> {
        let _auth = self.state.authenticate(request)?;
        if !self.state.library.is_configured() {
            return Err(Status::failed_precondition(
                "self-host library mode is not configured (set SELF_HOST_MUSIC_DIR)",
            ));
        }
        Ok(())
    }
}

#[tonic::async_trait]
impl LibraryService for LibraryGrpc {
    type StreamTrackStream = Pin<Box<dyn Stream<Item = Result<LibraryChunk, Status>> + Send>>;

    #[tracing::instrument(skip(self, request))]
    async fn list_tracks(
        &self,
        request: Request<ListLibraryTracksRequest>,
    ) -> Result<Response<ListLibraryTracksResponse>, Status> {
        self.authorize(&request)?;
        let req = request.into_inner();
        let limit = normalize_page_limit(req.limit);
        let offset = decode_page_token(&req.page_token)?;
        let offset = i64::try_from(offset)
            .map_err(|_| Status::invalid_argument("page_token offset is too large"))?;
        let query = req.query.trim();
        let query = (!query.is_empty()).then_some(query);

        let (rows, has_more) = self
            .state
            .db
            .list_library_tracks(limit, offset, query)
            .await
            .map_err(|error| Status::internal(error.to_string()))?;

        let next_page_token = if has_more {
            encode_page_token(offset.saturating_add(rows.len() as i64) as u64)
        } else {
            String::new()
        };

        Ok(Response::new(ListLibraryTracksResponse {
            tracks: rows.into_iter().map(track_to_proto).collect(),
            next_page_token,
        }))
    }

    #[tracing::instrument(skip(self, request))]
    async fn get_track(
        &self,
        request: Request<GetLibraryTrackRequest>,
    ) -> Result<Response<LibraryTrack>, Status> {
        self.authorize(&request)?;
        let track_id = parse_track_id(&request.into_inner().track_id)?;
        let row = self
            .state
            .db
            .get_library_track(track_id)
            .await
            .map_err(|error| Status::internal(error.to_string()))?
            .filter(|row| row.available)
            .ok_or_else(|| Status::not_found("track not found"))?;
        Ok(Response::new(track_to_proto(row)))
    }

    #[tracing::instrument(skip(self, request))]
    async fn stream_track(
        &self,
        request: Request<StreamLibraryTrackRequest>,
    ) -> Result<Response<Self::StreamTrackStream>, Status> {
        self.authorize(&request)?;
        let req = request.into_inner();
        let track_id = parse_track_id(&req.track_id)?;

        let row = self
            .state
            .db
            .get_library_track(track_id)
            .await
            .map_err(|error| Status::internal(error.to_string()))?
            .filter(|row| row.available)
            .ok_or_else(|| Status::not_found("track not found"))?;

        let root = self.state.library.root().ok_or_else(|| {
            Status::failed_precondition("self-host library mode is not configured")
        })?;
        let path = resolve_track_file(root, &row.relative_path).map_err(|error| match error {
            TrackPathError::NotFound => Status::not_found("track file not found"),
            TrackPathError::EscapesRoot => {
                Status::not_found("track file resolves outside the library root")
            }
            _ => Status::not_found("track file path is invalid"),
        })?;

        let file = tokio::fs::File::open(&path)
            .await
            .map_err(|error| match error.kind() {
                std::io::ErrorKind::NotFound => Status::not_found("track file not found"),
                _ => Status::internal(error.to_string()),
            })?;
        let metadata = file
            .metadata()
            .await
            .map_err(|error| Status::internal(error.to_string()))?;
        let total_size = metadata.len();
        if req.offset > total_size {
            return Err(Status::out_of_range(format!(
                "offset {} exceeds track size {total_size}",
                req.offset
            )));
        }
        let remaining = total_size - req.offset;
        let length = if req.length == 0 {
            remaining
        } else {
            req.length.min(remaining)
        };

        let (tx, rx) = mpsc::channel::<Result<LibraryChunk, Status>>(8);
        tokio::spawn(stream_file(
            file,
            req.offset,
            length,
            total_size,
            row.content_type,
            tx,
        ));

        Ok(Response::new(Box::pin(ReceiverStream::new(rx))))
    }

    #[tracing::instrument(skip(self, request))]
    async fn rescan(
        &self,
        request: Request<RescanLibraryRequest>,
    ) -> Result<Response<LibraryScanSummary>, Status> {
        self.authorize(&request)?;
        let summary = self
            .state
            .library
            .try_rescan(&self.state.db)
            .await
            .ok_or_else(|| Status::aborted("a library scan is already running; try again later"))?
            .map_err(|error| {
                tracing::error!(%error, "self-host library rescan failed");
                Status::internal(format!("library rescan failed: {error}"))
            })?;
        Ok(Response::new(LibraryScanSummary {
            added: summary.added,
            updated: summary.updated,
            removed: summary.removed,
            total: summary.total,
        }))
    }

    #[tracing::instrument(skip(self, request))]
    async fn get_stats(
        &self,
        request: Request<GetLibraryStatsRequest>,
    ) -> Result<Response<LibraryStats>, Status> {
        self.authorize(&request)?;
        let stats = self
            .state
            .db
            .library_stats()
            .await
            .map_err(|error| Status::internal(error.to_string()))?;
        let last_scanned_at_unix_ms = stats
            .last_scanned_at
            .map(|timestamp| timestamp.timestamp_millis())
            .unwrap_or(0)
            .max(self.state.library.last_scanned_at_ms());
        Ok(Response::new(LibraryStats {
            track_count: u32::try_from(stats.track_count).unwrap_or(u32::MAX),
            total_bytes: u64::try_from(stats.total_bytes).unwrap_or(0),
            root_path: self.state.library.root_display(),
            last_scanned_at_unix_ms,
        }))
    }
}

async fn stream_file(
    mut file: tokio::fs::File,
    start: u64,
    length: u64,
    total_size: u64,
    content_type: String,
    tx: mpsc::Sender<Result<LibraryChunk, Status>>,
) {
    if length == 0 {
        return;
    }
    if let Err(error) = file.seek(SeekFrom::Start(start)).await {
        let _ = tx
            .send(Err(Status::internal(format!(
                "failed to seek track: {error}"
            ))))
            .await;
        return;
    }

    let mut remaining = length;
    let mut offset = start;
    let buffer_size = usize::try_from(length)
        .unwrap_or(usize::MAX)
        .min(STREAM_CHUNK_SIZE);
    let mut buffer = vec![0u8; buffer_size.max(1)];

    while remaining > 0 {
        let to_read = usize::try_from(remaining.min(STREAM_CHUNK_SIZE as u64)).unwrap_or(0);
        if to_read == 0 {
            break;
        }
        let read = match file.read(&mut buffer[..to_read]).await {
            Ok(0) => break,
            Ok(read) => read,
            Err(error) => {
                let _ = tx
                    .send(Err(Status::internal(format!(
                        "failed to read track: {error}"
                    ))))
                    .await;
                return;
            }
        };
        let chunk = LibraryChunk {
            data: buffer[..read].to_vec(),
            content_type: content_type.clone(),
            offset,
            total_size,
        };
        if tx.send(Ok(chunk)).await.is_err() {
            return;
        }
        // A short read is not end of file; only `Ok(0)` is.
        offset = offset.saturating_add(read as u64);
        remaining -= read as u64;
    }
}

#[cfg(test)]
mod validation_tests {
    use super::*;

    #[test]
    fn page_tokens_round_trip_and_validate() {
        assert_eq!(decode_page_token("").unwrap(), 0);
        assert_eq!(decode_page_token("   ").unwrap(), 0);
        let token = encode_page_token(1234);
        assert_eq!(decode_page_token(&token).unwrap(), 1234);
        assert_ne!(token, "1234");

        for bad in ["not-base64!!", "aGVsbG8", "../../etc"] {
            assert_eq!(
                decode_page_token(bad).unwrap_err().code(),
                tonic::Code::InvalidArgument,
                "token {bad:?} should be rejected"
            );
        }
        let wrong_version = URL_SAFE_NO_PAD.encode("v2:10");
        assert_eq!(
            decode_page_token(&wrong_version).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
        let negative = URL_SAFE_NO_PAD.encode("v1:-1");
        assert_eq!(
            decode_page_token(&negative).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
        let overflow = URL_SAFE_NO_PAD.encode("v1:9999999999999999999999999999");
        assert_eq!(
            decode_page_token(&overflow).unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }

    #[test]
    fn page_limits_use_default_and_cap() {
        assert_eq!(normalize_page_limit(0), 100);
        assert_eq!(normalize_page_limit(1), 1);
        assert_eq!(normalize_page_limit(250), 250);
        assert_eq!(normalize_page_limit(500), 500);
        assert_eq!(normalize_page_limit(501), 500);
        assert_eq!(normalize_page_limit(u32::MAX), 500);
    }

    #[test]
    fn track_ids_must_be_uuids() {
        let id = Uuid::new_v4();
        assert_eq!(parse_track_id(&id.to_string()).unwrap(), id);
        assert_eq!(
            parse_track_id("../track").unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
        assert_eq!(
            parse_track_id("").unwrap_err().code(),
            tonic::Code::InvalidArgument
        );
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use std::path::{Path, PathBuf};
    use std::sync::Arc;
    use std::time::Duration;

    use futures_util::StreamExt;
    use kopuzer_proto::v1::library_service_server::LibraryService;
    use tokio::io::{AsyncReadExt, AsyncWriteExt};
    use tokio::sync::Mutex;

    use crate::auth::mint_access_token;
    use crate::auth::oauth::OAuthVerifier;
    use crate::auth::passkey::PasskeyService;
    use crate::config::{
        BackupConfig, Config, FamilyConfig, JwtConfig, MetadataConfig, OAuthConfig, PairingConfig,
        PasskeyConfig, RateLimitConfig, ScrobbleConfig, SelfHostConfig, SocialConfig, StatsConfig,
        TelemetryConfig,
    };
    use crate::db::tests::test_db;
    use crate::db::{Database, ScannedLibraryTrack};
    use crate::redis_store::RedisStore;
    use crate::self_host::SelfHostLibrary;
    use crate::telemetry::Metrics;

    static LIBRARY_DB_LOCK: Mutex<()> = Mutex::const_new(());

    fn temp_root(name: &str) -> PathBuf {
        let dir =
            std::env::temp_dir().join(format!("kopuzer-library-test-{name}-{}", Uuid::new_v4()));
        fs::create_dir_all(&dir).unwrap();
        dir.canonicalize().unwrap()
    }

    fn write_file(root: &Path, relative: &str, bytes: &[u8]) {
        let path = root.join(relative);
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent).unwrap();
        }
        fs::write(path, bytes).unwrap();
    }

    /// Minimal RESP responder so `RedisStore::connect` succeeds in tests that
    /// never touch Redis. It acknowledges every command with `+OK`.
    async fn fake_redis_store() -> RedisStore {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        tokio::spawn(async move {
            while let Ok((mut stream, _)) = listener.accept().await {
                tokio::spawn(async move {
                    let mut buffer = [0u8; 4096];
                    loop {
                        let read = match stream.read(&mut buffer).await {
                            Ok(0) | Err(_) => break,
                            Ok(read) => read,
                        };
                        let commands = buffer[..read]
                            .iter()
                            .filter(|byte| **byte == b'*')
                            .count()
                            .max(1);
                        if stream
                            .write_all("+OK\r\n".repeat(commands).as_bytes())
                            .await
                            .is_err()
                        {
                            break;
                        }
                    }
                });
            }
        });
        RedisStore::connect(
            &format!("redis://{addr}/"),
            RateLimitConfig {
                max_login_attempts: 3,
                cooldown_secs: 3600,
            },
        )
        .await
        .expect("connect fake redis")
    }

    async fn test_state(db: &Database, library: SelfHostConfig) -> AppState {
        let library = Arc::new(SelfHostLibrary::from_config(&library).expect("library state"));
        let config = Arc::new(Config {
            grpc_addr: "127.0.0.1:0".parse().unwrap(),
            http_addr: "127.0.0.1:0".parse().unwrap(),
            database_url: "postgres://unused".into(),
            redis_url: "redis://unused".into(),
            trust_proxy_headers: false,
            jwt: JwtConfig {
                secret: "library-test-secret-0123456789abcdef".into(),
                issuer: "kopuzer".into(),
                access_ttl: Duration::from_secs(900),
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
                rp_origin: "http://localhost:8080".into(),
                rp_name: "Kopuz".into(),
            },
            locker: crate::config::LockerConfig::for_test(),
            family: FamilyConfig::default(),
            telemetry: TelemetryConfig {
                otel_enabled: false,
                otlp_endpoint: String::new(),
                service_name: "kopuzer".into(),
                prometheus_metrics_enabled: false,
                json_logs: false,
            },
            stats: StatsConfig {
                recap_share_ttl_secs: 3600,
            },
            self_host: SelfHostConfig {
                music_dir: library.root().map(Path::to_path_buf),
                scan_on_startup: false,
                rescan_interval_secs: 0,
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
            metadata: MetadataConfig {
                enabled: false,
                lrclib_base_url: "https://lrclib.net".into(),
                coverart_base_url: "https://coverartarchive.org".into(),
                musicbrainz_base_url: "https://musicbrainz.org".into(),
                user_agent: "kopuzer-test".into(),
                http_timeout: Duration::from_secs(10),
                positive_ttl: Duration::from_secs(3600),
                negative_ttl: Duration::from_secs(300),
            },
            web_player_enabled: true,
            web_player_allowed_origins: vec!["*".into()],
            web_player_dir: std::path::PathBuf::new(),
            scrobble: ScrobbleConfig::default(),
        });
        let redis = fake_redis_store().await;
        let oauth = OAuthVerifier::new(OAuthConfig::default()).expect("oauth verifier");
        let passkeys = PasskeyService::new(&config.passkey).expect("passkey service");
        let metrics = Arc::new(Metrics::new().expect("metrics"));
        let locker = crate::locker::Locker::new(db.clone(), &config.locker, Arc::clone(&metrics))
            .expect("locker service");
        let family =
            crate::family::FamilyService::new(db.clone(), locker.clone(), config.family.clone());
        AppState {
            config,
            db: db.clone(),
            redis,
            oauth,
            passkeys,
            locker,
            family,
            metrics,
            library,
        }
    }

    fn bearer_request<T>(token: &str, message: T) -> Request<T> {
        let mut request = Request::new(message);
        request
            .metadata_mut()
            .insert("authorization", format!("Bearer {token}").parse().unwrap());
        request
    }

    fn token_for(state: &AppState) -> String {
        mint_access_token(&state.config.jwt, Uuid::new_v4(), "test-device")
            .unwrap()
            .0
    }

    async fn collect_stream(
        grpc: &LibraryGrpc,
        token: &str,
        track_id: &str,
        offset: u64,
        length: u64,
    ) -> Result<Vec<LibraryChunk>, Status> {
        let response = grpc
            .stream_track(bearer_request(
                token,
                StreamLibraryTrackRequest {
                    track_id: track_id.into(),
                    offset,
                    length,
                },
            ))
            .await?;
        let mut stream = response.into_inner();
        let mut chunks = Vec::new();
        while let Some(item) = stream.next().await {
            chunks.push(item?);
        }
        Ok(chunks)
    }

    async fn lock_and_prepare() -> Option<(Database, tokio::sync::MutexGuard<'static, ()>)> {
        let db = test_db().await?;
        let guard = LIBRARY_DB_LOCK.lock().await;
        db.clear_library_tracks().await.unwrap();
        Some((db, guard))
    }

    #[tokio::test]
    async fn unreachable_root_keeps_tracks_and_returning_files_keep_ids() {
        let Some((db, _guard)) = lock_and_prepare().await else {
            return;
        };
        let root = temp_root("unmount");
        write_file(&root, "Artist/Album/song.mp3", b"song");
        let state = test_state(
            &db,
            SelfHostConfig {
                music_dir: Some(root.clone()),
                scan_on_startup: false,
                rescan_interval_secs: 0,
            },
        )
        .await;
        let list = || async {
            db.list_library_tracks(100, 0, None)
                .await
                .unwrap()
                .0
                .into_iter()
                .map(|row| row.id)
                .collect::<Vec<_>>()
        };
        state.library.rescan(&db).await.unwrap();
        let ids = list().await;
        assert_eq!(ids.len(), 1);

        // The folder disappears (an unmounted share): the scan fails and the
        // index is left alone instead of looking like an empty library.
        let parked = root.with_extension("parked");
        fs::rename(&root, &parked).unwrap();
        assert!(state.library.rescan(&db).await.is_err());
        assert_eq!(list().await, ids);
        fs::rename(&parked, &root).unwrap();

        // A file that goes away and comes back keeps its track id.
        let song = root.join("Artist/Album/song.mp3");
        let held = root.join("song.held");
        fs::rename(&song, &held).unwrap();
        assert_eq!(state.library.rescan(&db).await.unwrap().removed, 1);
        assert!(list().await.is_empty());
        assert_eq!(state.library.rescan(&db).await.unwrap().removed, 0);
        fs::rename(&held, &song).unwrap();
        state.library.rescan(&db).await.unwrap();
        assert_eq!(list().await, ids);
    }

    #[tokio::test]
    async fn scan_list_get_stats_and_rescan_mutations() {
        let Some((db, _guard)) = lock_and_prepare().await else {
            return;
        };
        let root = temp_root("scan");
        let audio_long: Vec<u8> = (0..140_000u32).map(|i| (i % 251) as u8).collect();
        write_file(&root, "Artist/Album/one.mp3", &audio_long);
        write_file(&root, "Artist/Album/two.flac", b"flac data");
        write_file(&root, ".hidden.mp3", b"hidden");
        write_file(&root, ".hidden-dir/secret.mp3", b"secret");
        write_file(&root, "Artist/Album/cover.txt", b"not audio");
        #[cfg(unix)]
        {
            let outside = root
                .parent()
                .unwrap()
                .join(format!("kopuzer-outside-{}.mp3", Uuid::new_v4()));
            fs::write(&outside, b"outside").unwrap();
            std::os::unix::fs::symlink(&outside, root.join("linked.mp3")).unwrap();
        }

        let state = test_state(
            &db,
            SelfHostConfig {
                music_dir: Some(root.clone()),
                scan_on_startup: false,
                rescan_interval_secs: 0,
            },
        )
        .await;
        let grpc = LibraryGrpc::new(state.clone());
        let token = token_for(&state);

        let summary = grpc
            .rescan(bearer_request(&token, RescanLibraryRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            (
                summary.added,
                summary.updated,
                summary.removed,
                summary.total
            ),
            (2, 0, 0, 2)
        );

        // Concurrent rescans never queue: one runs, and a request that finds
        // a scan in progress is refused with ABORTED instead of rescanning.
        let (first, second) = tokio::join!(
            grpc.rescan(bearer_request(&token, RescanLibraryRequest {})),
            grpc.rescan(bearer_request(&token, RescanLibraryRequest {})),
        );
        let mut succeeded = 0;
        for result in [first, second] {
            match result {
                Ok(summary) => {
                    let summary = summary.into_inner();
                    assert_eq!((summary.total, summary.updated), (2, 0));
                    succeeded += 1;
                }
                Err(status) => assert_eq!(status.code(), tonic::Code::Aborted),
            }
        }
        assert!(succeeded >= 1);

        let listed = grpc
            .list_tracks(bearer_request(
                &token,
                ListLibraryTracksRequest {
                    limit: 0,
                    page_token: String::new(),
                    query: String::new(),
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(listed.tracks.len(), 2);
        assert!(listed.next_page_token.is_empty());
        let one = listed
            .tracks
            .iter()
            .find(|track| track.title == "one")
            .expect("one track");
        assert_eq!(one.artist, "Artist");
        assert_eq!(one.album, "Album");
        assert_eq!(one.relative_path, "Artist/Album/one.mp3");
        assert_eq!(one.content_type, "audio/mpeg");
        assert_eq!(one.size_bytes, audio_long.len() as u64);
        let one_id = one.id.clone();

        let fetched = grpc
            .get_track(bearer_request(
                &token,
                GetLibraryTrackRequest {
                    track_id: one_id.clone(),
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(fetched.id, one_id);
        assert_eq!(fetched.title, "one");

        let stats = grpc
            .get_stats(bearer_request(&token, GetLibraryStatsRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(stats.track_count, 2);
        assert_eq!(
            stats.total_bytes,
            audio_long.len() as u64 + b"flac data".len() as u64
        );
        assert_eq!(stats.root_path, root.to_string_lossy());
        assert!(stats.last_scanned_at_unix_ms > 0);

        // Query is case-insensitive and LIKE wildcards are literal.
        let filtered = grpc
            .list_tracks(bearer_request(
                &token,
                ListLibraryTracksRequest {
                    limit: 10,
                    page_token: String::new(),
                    query: "ONE".into(),
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(filtered.tracks.len(), 1);
        assert_eq!(filtered.tracks[0].id, one_id);
        let wildcard = grpc
            .list_tracks(bearer_request(
                &token,
                ListLibraryTracksRequest {
                    limit: 10,
                    page_token: String::new(),
                    query: "%".into(),
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert!(wildcard.tracks.is_empty());

        // Pagination walks the library one track at a time.
        let page1 = grpc
            .list_tracks(bearer_request(
                &token,
                ListLibraryTracksRequest {
                    limit: 1,
                    page_token: String::new(),
                    query: String::new(),
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(page1.tracks.len(), 1);
        assert!(!page1.next_page_token.is_empty());
        let page2 = grpc
            .list_tracks(bearer_request(
                &token,
                ListLibraryTracksRequest {
                    limit: 1,
                    page_token: page1.next_page_token,
                    query: String::new(),
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(page2.tracks.len(), 1);
        assert!(page2.next_page_token.is_empty());
        assert_ne!(page1.tracks[0].id, page2.tracks[0].id);

        // Unchanged rescan keeps ids and reports no updates.
        let unchanged = grpc
            .rescan(bearer_request(&token, RescanLibraryRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            (
                unchanged.added,
                unchanged.updated,
                unchanged.removed,
                unchanged.total
            ),
            (0, 0, 0, 2)
        );
        assert_eq!(
            grpc.get_track(bearer_request(
                &token,
                GetLibraryTrackRequest {
                    track_id: one_id.clone(),
                }
            ))
            .await
            .unwrap()
            .into_inner()
            .id,
            one_id
        );

        // Editing a file reports an update and preserves its id.
        let mut changed_bytes = audio_long.clone();
        changed_bytes.extend_from_slice(b"extra");
        write_file(&root, "Artist/Album/one.mp3", &changed_bytes);
        let updated = grpc
            .rescan(bearer_request(&token, RescanLibraryRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            (
                updated.added,
                updated.updated,
                updated.removed,
                updated.total
            ),
            (0, 1, 0, 2)
        );
        let refetched = grpc
            .get_track(bearer_request(
                &token,
                GetLibraryTrackRequest {
                    track_id: one_id.clone(),
                },
            ))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(refetched.id, one_id);
        assert_eq!(refetched.size_bytes, changed_bytes.len() as u64);

        // New file is reported as added, deleted file as removed.
        write_file(&root, "Other/Album/three.ogg", b"ogg data");
        let added = grpc
            .rescan(bearer_request(&token, RescanLibraryRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            (added.added, added.updated, added.removed, added.total),
            (1, 0, 0, 3)
        );
        fs::remove_file(root.join("Artist/Album/two.flac")).unwrap();
        let removed = grpc
            .rescan(bearer_request(&token, RescanLibraryRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(
            (
                removed.added,
                removed.updated,
                removed.removed,
                removed.total
            ),
            (0, 0, 1, 2)
        );
        let after = grpc
            .get_stats(bearer_request(&token, GetLibraryStatsRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(after.track_count, 2);

        fs::remove_dir_all(&root).unwrap();
    }

    #[tokio::test]
    async fn streams_exact_bytes_for_full_and_range_reads() {
        let Some((db, _guard)) = lock_and_prepare().await else {
            return;
        };
        let root = temp_root("stream");
        let bytes: Vec<u8> = (0..140_000u32).map(|i| (i % 253) as u8).collect();
        write_file(&root, "Artist/Album/data.mp3", &bytes);
        let state = test_state(
            &db,
            SelfHostConfig {
                music_dir: Some(root.clone()),
                scan_on_startup: false,
                rescan_interval_secs: 0,
            },
        )
        .await;
        let grpc = LibraryGrpc::new(state.clone());
        let token = token_for(&state);
        let summary = grpc
            .rescan(bearer_request(&token, RescanLibraryRequest {}))
            .await
            .unwrap()
            .into_inner();
        assert_eq!(summary.total, 1);
        let listed = grpc
            .list_tracks(bearer_request(
                &token,
                ListLibraryTracksRequest {
                    limit: 10,
                    page_token: String::new(),
                    query: String::new(),
                },
            ))
            .await
            .unwrap()
            .into_inner();
        let track_id = listed.tracks[0].id.clone();

        let full = collect_stream(&grpc, &token, &track_id, 0, 0)
            .await
            .unwrap();
        assert!(full.len() >= 3, "expected multiple 64 KiB chunks");
        assert!(
            full.iter()
                .all(|chunk| chunk.data.len() <= STREAM_CHUNK_SIZE)
        );
        let mut assembled = Vec::new();
        for chunk in &full {
            assert_eq!(chunk.offset, assembled.len() as u64);
            assert_eq!(chunk.total_size, bytes.len() as u64);
            assert_eq!(chunk.content_type, "audio/mpeg");
            assembled.extend_from_slice(&chunk.data);
        }
        assert_eq!(assembled, bytes);

        let ranged = collect_stream(&grpc, &token, &track_id, 1000, 5000)
            .await
            .unwrap();
        let mut range_bytes = Vec::new();
        assert_eq!(ranged[0].offset, 1000);
        for chunk in &ranged {
            assert_eq!(chunk.total_size, bytes.len() as u64);
            range_bytes.extend_from_slice(&chunk.data);
        }
        assert_eq!(range_bytes, bytes[1000..6000]);

        let to_end = collect_stream(&grpc, &token, &track_id, 139_990, 0)
            .await
            .unwrap();
        let tail: Vec<u8> = to_end.into_iter().flat_map(|chunk| chunk.data).collect();
        assert_eq!(tail, bytes[139_990..]);

        let at_end = collect_stream(&grpc, &token, &track_id, bytes.len() as u64, 0)
            .await
            .unwrap();
        assert!(at_end.is_empty());

        let past_end = collect_stream(&grpc, &token, &track_id, bytes.len() as u64 + 1, 0)
            .await
            .unwrap_err();
        assert_eq!(past_end.code(), tonic::Code::OutOfRange);

        let unknown = collect_stream(&grpc, &token, &Uuid::new_v4().to_string(), 0, 0)
            .await
            .unwrap_err();
        assert_eq!(unknown.code(), tonic::Code::NotFound);

        let malformed = collect_stream(&grpc, &token, "../data.mp3", 0, 0)
            .await
            .unwrap_err();
        assert_eq!(malformed.code(), tonic::Code::InvalidArgument);

        // A row that points outside the root is rejected during streaming.
        let outside = root
            .parent()
            .unwrap()
            .join(format!("kopuzer-outside-{}.mp3", Uuid::new_v4()));
        fs::write(&outside, b"outside bytes").unwrap();
        db.apply_library_scan(&[ScannedLibraryTrack {
            relative_path: "../outside.mp3".into(),
            title: "outside".into(),
            artist: String::new(),
            album: String::new(),
            track_number: 0,
            duration_ms: 0,
            size_bytes: 13,
            content_type: "audio/mpeg".into(),
            explicit: false,
            mtime_unix_ms: 1,
        }])
        .await
        .unwrap();
        let escaped_id = grpc
            .list_tracks(bearer_request(
                &token,
                ListLibraryTracksRequest {
                    limit: 10,
                    page_token: String::new(),
                    query: "outside".into(),
                },
            ))
            .await
            .unwrap()
            .into_inner()
            .tracks[0]
            .id
            .clone();
        let escaped = collect_stream(&grpc, &token, &escaped_id, 0, 0)
            .await
            .unwrap_err();
        assert_eq!(escaped.code(), tonic::Code::NotFound);
        let _ = fs::remove_file(&outside);

        // A file removed after scanning is reported as not found.
        write_file(&root, "removed.mp3", b"gone soon");
        grpc.rescan(bearer_request(&token, RescanLibraryRequest {}))
            .await
            .unwrap();
        let removed_id = grpc
            .list_tracks(bearer_request(
                &token,
                ListLibraryTracksRequest {
                    limit: 10,
                    page_token: String::new(),
                    query: "removed".into(),
                },
            ))
            .await
            .unwrap()
            .into_inner()
            .tracks[0]
            .id
            .clone();
        fs::remove_file(root.join("removed.mp3")).unwrap();
        let missing = collect_stream(&grpc, &token, &removed_id, 0, 0)
            .await
            .unwrap_err();
        assert_eq!(missing.code(), tonic::Code::NotFound);

        fs::remove_dir_all(&root).unwrap();
    }

    #[tokio::test]
    async fn enforces_auth_and_reports_unconfigured_mode() {
        let Some((db, _guard)) = lock_and_prepare().await else {
            return;
        };
        let root = temp_root("auth");
        let enabled = test_state(
            &db,
            SelfHostConfig {
                music_dir: Some(root.clone()),
                scan_on_startup: false,
                rescan_interval_secs: 0,
            },
        )
        .await;
        let grpc = LibraryGrpc::new(enabled.clone());

        let missing_auth = grpc
            .list_tracks(Request::new(ListLibraryTracksRequest {
                limit: 0,
                page_token: String::new(),
                query: String::new(),
            }))
            .await
            .unwrap_err();
        assert_eq!(missing_auth.code(), tonic::Code::Unauthenticated);

        let bad_token = grpc
            .list_tracks(bearer_request(
                "not-a-jwt",
                ListLibraryTracksRequest {
                    limit: 0,
                    page_token: String::new(),
                    query: String::new(),
                },
            ))
            .await
            .unwrap_err();
        assert_eq!(bad_token.code(), tonic::Code::Unauthenticated);

        let token = token_for(&enabled);
        grpc.list_tracks(bearer_request(
            &token,
            ListLibraryTracksRequest {
                limit: 0,
                page_token: String::new(),
                query: String::new(),
            },
        ))
        .await
        .unwrap();

        let disabled = test_state(
            &db,
            SelfHostConfig {
                music_dir: None,
                scan_on_startup: false,
                rescan_interval_secs: 0,
            },
        )
        .await;
        let grpc = LibraryGrpc::new(disabled.clone());
        let token = token_for(&disabled);
        let track_id = Uuid::new_v4().to_string();

        assert_eq!(
            grpc.list_tracks(bearer_request(
                &token,
                ListLibraryTracksRequest {
                    limit: 0,
                    page_token: String::new(),
                    query: String::new(),
                },
            ))
            .await
            .unwrap_err()
            .code(),
            tonic::Code::FailedPrecondition
        );
        assert_eq!(
            grpc.get_track(bearer_request(
                &token,
                GetLibraryTrackRequest {
                    track_id: track_id.clone(),
                },
            ))
            .await
            .unwrap_err()
            .code(),
            tonic::Code::FailedPrecondition
        );
        let stream_err = match grpc
            .stream_track(bearer_request(
                &token,
                StreamLibraryTrackRequest {
                    track_id: track_id.clone(),
                    offset: 0,
                    length: 0,
                },
            ))
            .await
        {
            Ok(_) => panic!("expected failed_precondition"),
            Err(status) => status,
        };
        assert_eq!(stream_err.code(), tonic::Code::FailedPrecondition);
        assert_eq!(
            grpc.rescan(bearer_request(&token, RescanLibraryRequest {}))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );
        assert_eq!(
            grpc.get_stats(bearer_request(&token, GetLibraryStatsRequest {}))
                .await
                .unwrap_err()
                .code(),
            tonic::Code::FailedPrecondition
        );

        fs::remove_dir_all(&root).unwrap();
    }
}
