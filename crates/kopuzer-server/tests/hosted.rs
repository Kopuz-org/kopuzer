use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

use axum::Router;
use axum::body::{Body, Bytes, to_bytes};
use axum::http::{Method, Request, StatusCode, header};
use axum::response::Response;
use futures_util::stream;
use kopuzer_server::auth::mint_access_token;
use kopuzer_server::auth::oauth::OAuthVerifier;
use kopuzer_server::auth::passkey::PasskeyService;
use kopuzer_server::config::{
    BackupConfig, Config, FamilyConfig, JwtConfig, LockerConfig, LockerStorageBackend,
    MetadataConfig, OAuthConfig, PairingConfig, PasskeyConfig, RateLimitConfig, ScrobbleConfig,
    SelfHostConfig, SocialConfig, StatsConfig, TelemetryConfig, TranscodeConfig,
};
use kopuzer_server::db::Database;
use kopuzer_server::family::FamilyService;
use kopuzer_server::grpc::AppState;
use kopuzer_server::locker::Locker;
use kopuzer_server::redis_store::RedisStore;
use kopuzer_server::self_host::SelfHostLibrary;
use kopuzer_server::telemetry::Metrics;
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::TcpListener;
use tokio::task::JoinHandle;
use tower::ServiceExt;
use uuid::Uuid;

struct TestEnv {
    db: Database,
    router: Router,
    jwt: JwtConfig,
    root: PathBuf,
    redis_task: JoinHandle<()>,
}

impl TestEnv {
    async fn cleanup(self) {
        self.redis_task.abort();
        let _ = tokio::fs::remove_dir_all(&self.root).await;
    }

    async fn user(&self) -> (Uuid, String) {
        let user_id = self
            .db
            .create_user_with_password(&format!("{}@hosted-test.invalid", Uuid::new_v4()), "x", "")
            .await
            .expect("create test user")
            .id;
        let (token, _) =
            mint_access_token(&self.jwt, user_id, "hosted-test-device").expect("mint access token");
        (user_id, token)
    }
}

async fn setup(quota_bytes: u64, max_track_bytes: u64) -> Option<TestEnv> {
    let url = std::env::var("KOPUZER_TEST_DATABASE_URL").ok()?;
    let db = Database::connect(&url)
        .await
        .expect("connect test database");
    db.migrate().await.expect("migrate test database");

    let root = std::env::temp_dir().join(format!("kopuzer-hosted-it-{}", Uuid::new_v4()));
    let data_dir = root.join("data");
    let tmp_dir = root.join("tmp");
    let locker_config = LockerConfig {
        backend: LockerStorageBackend::Local,
        data_dir: data_dir.clone(),
        tmp_dir,
        max_track_bytes,
        quota_bytes,
        s3: None,
        transcode: TranscodeConfig {
            enabled: true,
            ffmpeg_path: "ffmpeg".to_string(),
            cache_dir: data_dir.join("transcodes"),
            cache_max_bytes: 256 * 1024 * 1024,
            timeout: Duration::from_secs(30),
            max_concurrent: 2,
        },
    };
    let rate_limit = RateLimitConfig {
        max_login_attempts: 3,
        cooldown_secs: 3600,
    };
    let (redis, redis_task) = connect_fake_redis(rate_limit.clone()).await;
    let jwt = JwtConfig {
        secret: "0123456789abcdef0123456789abcdef".into(),
        issuer: "kopuzer-hosted-test".into(),
        access_ttl: Duration::from_secs(900),
        refresh_ttl: Duration::from_secs(3600),
    };
    let passkey_config = PasskeyConfig {
        enabled: false,
        rp_id: "localhost".into(),
        rp_origin: "http://localhost:8080".into(),
        rp_name: "Kopuz".into(),
    };
    let metrics = Arc::new(Metrics::new().expect("metrics"));
    let locker = Locker::new(db.clone(), &locker_config, Arc::clone(&metrics)).expect("locker");
    let config = Config {
        grpc_addr: "127.0.0.1:0".parse().unwrap(),
        http_addr: "127.0.0.1:0".parse().unwrap(),
        database_url: url,
        redis_url: String::new(),
        trust_proxy_headers: false,
        jwt: jwt.clone(),
        rate_limit,
        oauth: OAuthConfig::default(),
        passkey: passkey_config.clone(),
        locker: locker_config,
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
            otlp_endpoint: "http://127.0.0.1:4317".into(),
            service_name: "kopuzer-hosted-test".into(),
            prometheus_metrics_enabled: false,
            json_logs: false,
        },
        metadata: MetadataConfig {
            enabled: false,
            lrclib_base_url: "https://lrclib.net".into(),
            coverart_base_url: "https://coverartarchive.org".into(),
            musicbrainz_base_url: "https://musicbrainz.org".into(),
            user_agent: "kopuzer-hosted-test".into(),
            http_timeout: Duration::from_secs(10),
            positive_ttl: Duration::from_secs(3600),
            negative_ttl: Duration::from_secs(300),
        },
        self_host: SelfHostConfig::default(),
        web_player_enabled: true,
        web_player_allowed_origins: vec!["*".into()],
        web_player_dir: std::path::PathBuf::new(),
        scrobble: ScrobbleConfig::default(),
    };
    let oauth = OAuthVerifier::new(OAuthConfig::default()).expect("oauth");
    let passkeys = PasskeyService::new(&passkey_config).expect("passkeys");
    let library = Arc::new(
        SelfHostLibrary::from_config(&config.self_host).expect("hosted test self-host library"),
    );
    let family = FamilyService::new(db.clone(), locker.clone(), config.family.clone());
    let state = AppState {
        config: Arc::new(config),
        db: db.clone(),
        redis,
        oauth,
        passkeys,
        locker,
        family,
        metrics,
        library,
    };
    let router = kopuzer_server::http::router(state);
    Some(TestEnv {
        db,
        router,
        jwt,
        root,
        redis_task,
    })
}

async fn connect_fake_redis(rate_limit: RateLimitConfig) -> (RedisStore, JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind fake redis");
    let addr = listener.local_addr().expect("fake redis addr");
    let task = tokio::spawn(async move {
        loop {
            let Ok((mut stream, _)) = listener.accept().await else {
                break;
            };
            tokio::spawn(async move {
                let mut buffer = Vec::new();
                let mut chunk = [0u8; 1024];
                loop {
                    let read = match stream.read(&mut chunk).await {
                        Ok(0) | Err(_) => break,
                        Ok(read) => read,
                    };
                    buffer.extend_from_slice(&chunk[..read]);
                    let (commands, consumed) = parse_resp_commands(&buffer);
                    if consumed > 0 {
                        buffer.drain(..consumed);
                    }
                    for command in commands {
                        let name = command
                            .first()
                            .map(|arg| arg.to_ascii_uppercase())
                            .unwrap_or_default();
                        let reply = if name == "PING" {
                            "+PONG\r\n"
                        } else {
                            "+OK\r\n"
                        };
                        if stream.write_all(reply.as_bytes()).await.is_err() {
                            return;
                        }
                    }
                }
            });
        }
    });
    let redis = RedisStore::connect(&format!("redis://{addr}"), rate_limit)
        .await
        .expect("connect fake redis");
    (redis, task)
}

fn parse_resp_commands(buffer: &[u8]) -> (Vec<Vec<String>>, usize) {
    let mut position = 0;
    let mut commands = Vec::new();
    while position < buffer.len() {
        if buffer[position] != b'*' {
            break;
        }
        let Some(header_end) = find_crlf(&buffer[position..]) else {
            break;
        };
        let Some(count) = std::str::from_utf8(&buffer[position + 1..position + header_end])
            .ok()
            .and_then(|raw| raw.parse::<usize>().ok())
        else {
            break;
        };
        let mut cursor = position + header_end + 2;
        let mut args = Vec::with_capacity(count);
        let mut complete = true;
        for _ in 0..count {
            if cursor >= buffer.len() || buffer[cursor] != b'$' {
                complete = false;
                break;
            }
            let Some(len_end) = find_crlf(&buffer[cursor..]) else {
                complete = false;
                break;
            };
            let Some(len) = std::str::from_utf8(&buffer[cursor + 1..cursor + len_end])
                .ok()
                .and_then(|raw| raw.parse::<usize>().ok())
            else {
                complete = false;
                break;
            };
            let start = cursor + len_end + 2;
            let end = start + len;
            if end + 2 > buffer.len() {
                complete = false;
                break;
            }
            args.push(String::from_utf8_lossy(&buffer[start..end]).into_owned());
            cursor = end + 2;
        }
        if !complete {
            break;
        }
        commands.push(args);
        position = cursor;
    }
    (commands, position)
}

fn find_crlf(buffer: &[u8]) -> Option<usize> {
    buffer.windows(2).position(|window| window == b"\r\n")
}

fn sha256(data: &[u8]) -> String {
    hex::encode(Sha256::digest(data))
}

/// Content-hash dedup is global, so every test run uses fresh bytes.
fn unique_bytes(len: usize) -> Vec<u8> {
    let seed = *Uuid::new_v4().as_bytes();
    (0..len)
        .map(|i| seed[i % seed.len()] ^ (i as u8).wrapping_mul(31))
        .collect()
}

async fn send(router: &Router, request: Request<Body>) -> Response {
    router
        .clone()
        .oneshot(request)
        .await
        .expect("router response")
}

async fn body_bytes(response: Response) -> Vec<u8> {
    to_bytes(response.into_body(), 64 * 1024 * 1024)
        .await
        .expect("response body")
        .to_vec()
}

async fn assert_error(
    response: Response,
    expected_status: StatusCode,
    expected_code: &str,
) -> Value {
    assert_eq!(response.status(), expected_status);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("application/json")
    );
    let body = body_bytes(response).await;
    let value: Value = serde_json::from_slice(&body).expect("json error envelope");
    assert_eq!(value["error"]["code"], expected_code);
    let message = value["error"]["message"]
        .as_str()
        .expect("error message string");
    assert!(!message.is_empty());
    value
}

async fn assert_head_error(response: Response, expected_status: StatusCode) {
    assert_eq!(response.status(), expected_status);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("application/json")
    );
    assert!(body_bytes(response).await.is_empty());
}

fn upload_request(token: &str, filename: &str, content_type: &str, data: &[u8]) -> Request<Body> {
    Request::builder()
        .method(Method::POST)
        .uri("/api/v1/hosted/tracks")
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .header(header::CONTENT_TYPE, content_type)
        .header("x-track-filename", filename)
        .header("x-track-title", "Song")
        .header("x-track-artist", "Artist")
        .header("x-track-album", "Album")
        .header("x-track-number", "3")
        .header("x-track-explicit", "true")
        .header(header::CONTENT_LENGTH, data.len().to_string())
        .body(Body::from(data.to_vec()))
        .expect("upload request")
}

async fn upload_track(env: &TestEnv, token: &str, filename: &str, data: &[u8]) -> Value {
    let response = send(
        &env.router,
        upload_request(token, filename, "audio/flac", data),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let location = response
        .headers()
        .get(header::LOCATION)
        .and_then(|value| value.to_str().ok())
        .expect("location header")
        .to_string();
    let track: Value = serde_json::from_slice(&body_bytes(response).await).expect("track json");
    assert_eq!(
        location,
        format!("/api/v1/hosted/tracks/{}", track["id"].as_str().unwrap())
    );
    track
}

#[tokio::test]
async fn metadata_and_openapi_are_public() {
    let Some(env) = setup(10 * 1024 * 1024, 1024 * 1024).await else {
        return;
    };

    let response = send(
        &env.router,
        Request::builder()
            .uri("/api/v1/hosted")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("application/json")
    );
    let metadata: Value =
        serde_json::from_slice(&body_bytes(response).await).expect("metadata json");
    assert_eq!(metadata["name"], "kopuzer-hosted-music");
    assert!(metadata["version"].as_str().is_some_and(|v| !v.is_empty()));
    assert_eq!(metadata["authentication"]["required"], false);
    assert!(
        metadata["authentication"]["notes"]
            .as_str()
            .is_some_and(|notes| notes.contains("public"))
    );
    let endpoints = metadata["endpoints"].as_array().expect("endpoints array");
    assert!(
        endpoints
            .iter()
            .any(|item| { item["method"] == "POST" && item["path"] == "/api/v1/hosted/tracks" })
    );
    assert!(
        metadata["capabilities"]
            .as_array()
            .is_some_and(|c| !c.is_empty())
    );

    let response = send(
        &env.router,
        Request::builder()
            .uri("/api/v1/hosted/openapi.yaml")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .is_some_and(|value| value.contains("yaml"))
    );
    let document = String::from_utf8(body_bytes(response).await).expect("yaml utf8");
    assert!(document.contains("openapi: 3.0.3"));
    assert!(document.contains("/api/v1/hosted/tracks/{id}/stream"));
    assert!(document.contains("access_token"));
    assert!(document.contains("Range"));

    env.cleanup().await;
}

#[tokio::test]
async fn upload_list_get_usage_delete_roundtrip() {
    let Some(env) = setup(10 * 1024 * 1024, 1024 * 1024).await else {
        return;
    };
    let (_, token) = env.user().await;
    let data = unique_bytes(37);
    let hash = sha256(&data);

    let response = send(
        &env.router,
        Request::builder()
            .method(Method::POST)
            .uri("/api/v1/hosted/tracks")
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header(header::CONTENT_TYPE, "audio/flac")
            .header("x-track-filename", "Song.flac")
            .header("x-track-title", "Song")
            .header("x-track-artist", "Artist")
            .header("x-track-album", "Album")
            .header("x-track-number", "3")
            .header("x-track-explicit", "true")
            .header("x-track-sha256", &hash)
            .header(header::CONTENT_LENGTH, data.len().to_string())
            .body(Body::from(data.clone()))
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let location = response
        .headers()
        .get(header::LOCATION)
        .and_then(|value| value.to_str().ok())
        .expect("location")
        .to_string();
    let track: Value = serde_json::from_slice(&body_bytes(response).await).expect("track json");
    let track_id = track["id"].as_str().expect("track id").to_string();
    assert_eq!(location, format!("/api/v1/hosted/tracks/{track_id}"));
    assert_eq!(track["filename"], "Song.flac");
    assert_eq!(track["title"], "Song");
    assert_eq!(track["artist"], "Artist");
    assert_eq!(track["album"], "Album");
    assert_eq!(track["content_type"], "audio/flac");
    assert_eq!(track["size_bytes"], data.len() as u64);
    assert_eq!(track["sha256"], hash);
    assert_eq!(track["track_number"], 3);
    assert_eq!(track["explicit"], true);
    assert!(
        track["created_at_unix_ms"]
            .as_i64()
            .is_some_and(|value| value > 0)
    );
    assert!(track.get("contentType").is_none());

    let response = send(
        &env.router,
        Request::builder()
            .uri("/api/v1/hosted/tracks")
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let list: Value = serde_json::from_slice(&body_bytes(response).await).expect("list json");
    assert_eq!(list["tracks"].as_array().unwrap().len(), 1);
    assert_eq!(list["tracks"][0]["id"], track_id);
    assert_eq!(list["next_page_token"], "");

    let response = send(
        &env.router,
        Request::builder()
            .uri(format!("/api/v1/hosted/tracks/{track_id}"))
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let fetched: Value = serde_json::from_slice(&body_bytes(response).await).expect("track json");
    assert_eq!(fetched["id"], track_id);
    assert_eq!(fetched["filename"], "Song.flac");

    let response = send(
        &env.router,
        Request::builder()
            .uri("/api/v1/hosted/usage")
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let usage: Value = serde_json::from_slice(&body_bytes(response).await).expect("usage json");
    assert_eq!(usage["used_bytes"], data.len() as u64);
    assert_eq!(usage["quota_bytes"], 10 * 1024 * 1024);
    assert_eq!(usage["track_count"], 1);

    let response = send(
        &env.router,
        Request::builder()
            .uri(format!("/api/v1/hosted/tracks/{track_id}/stream"))
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(body_bytes(response).await, data);

    let response = send(
        &env.router,
        Request::builder()
            .method(Method::DELETE)
            .uri(format!("/api/v1/hosted/tracks/{track_id}"))
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::NO_CONTENT);
    assert!(body_bytes(response).await.is_empty());

    let response = send(
        &env.router,
        Request::builder()
            .uri(format!("/api/v1/hosted/tracks/{track_id}"))
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_error(response, StatusCode::NOT_FOUND, "not_found").await;

    let response = send(
        &env.router,
        Request::builder()
            .uri(format!("/api/v1/hosted/tracks/{track_id}/stream"))
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_error(response, StatusCode::NOT_FOUND, "not_found").await;

    let response = send(
        &env.router,
        Request::builder()
            .uri("/api/v1/hosted/usage")
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    let usage: Value = serde_json::from_slice(&body_bytes(response).await).expect("usage json");
    assert_eq!(usage["used_bytes"], 0);
    assert_eq!(usage["track_count"], 0);

    env.cleanup().await;
}

#[tokio::test]
async fn upload_streams_chunked_body_and_defaults_filename() {
    let Some(env) = setup(10 * 1024 * 1024, 1024 * 1024).await else {
        return;
    };
    let (_, token) = env.user().await;
    let data = unique_bytes(53);
    let chunks: Vec<Result<Bytes, std::convert::Infallible>> = data
        .chunks(7)
        .map(|chunk| Ok(Bytes::from(chunk.to_vec())))
        .collect();
    let body = Body::from_stream(stream::iter(chunks));
    let response = send(
        &env.router,
        Request::builder()
            .method(Method::POST)
            .uri("/api/v1/hosted/tracks")
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header(header::CONTENT_TYPE, "audio/mpeg")
            .body(body)
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::CREATED);
    let track: Value = serde_json::from_slice(&body_bytes(response).await).expect("track json");
    assert_eq!(track["filename"], "upload");
    assert_eq!(track["title"], "upload");
    assert_eq!(track["content_type"], "audio/mpeg");
    assert_eq!(track["size_bytes"], data.len() as u64);
    assert_eq!(track["sha256"], sha256(&data));

    env.cleanup().await;
}

#[tokio::test]
async fn upload_validation_and_limits_use_error_envelope() {
    let Some(env) = setup(1024, 64).await else {
        return;
    };
    let (_, token) = env.user().await;
    let data = unique_bytes(10);

    let response = send(
        &env.router,
        Request::builder()
            .method(Method::POST)
            .uri("/api/v1/hosted/tracks")
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header(header::CONTENT_TYPE, "audio/flac")
            .header("x-track-filename", "bad.flac")
            .header("x-track-sha256", "00".repeat(32))
            .body(Body::from(data.clone()))
            .unwrap(),
    )
    .await;
    assert_error(response, StatusCode::BAD_REQUEST, "invalid_argument").await;

    let response = send(
        &env.router,
        Request::builder()
            .method(Method::POST)
            .uri("/api/v1/hosted/tracks")
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header("x-track-filename", "notes.txt")
            .body(Body::from(data.clone()))
            .unwrap(),
    )
    .await;
    assert_error(response, StatusCode::BAD_REQUEST, "invalid_argument").await;

    let response = send(
        &env.router,
        Request::builder()
            .method(Method::POST)
            .uri("/api/v1/hosted/tracks")
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header(header::CONTENT_TYPE, "audio/flac")
            .header("x-track-number", "abc")
            .body(Body::from(data.clone()))
            .unwrap(),
    )
    .await;
    assert_error(response, StatusCode::BAD_REQUEST, "invalid_argument").await;

    let response = send(
        &env.router,
        Request::builder()
            .method(Method::POST)
            .uri("/api/v1/hosted/tracks")
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header(header::CONTENT_TYPE, "audio/flac")
            .header("x-track-explicit", "maybe")
            .body(Body::from(data.clone()))
            .unwrap(),
    )
    .await;
    assert_error(response, StatusCode::BAD_REQUEST, "invalid_argument").await;

    let response = send(
        &env.router,
        Request::builder()
            .method(Method::POST)
            .uri("/api/v1/hosted/tracks")
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header(header::CONTENT_TYPE, "audio/flac")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_error(response, StatusCode::BAD_REQUEST, "invalid_argument").await;

    let oversized = unique_bytes(65);
    let response = send(
        &env.router,
        upload_request(&token, "big.flac", "audio/flac", &oversized),
    )
    .await;
    assert_error(
        response,
        StatusCode::TOO_MANY_REQUESTS,
        "resource_exhausted",
    )
    .await;

    env.cleanup().await;
}

#[tokio::test]
async fn quota_exhaustion_returns_429() {
    let Some(env) = setup(20, 100).await else {
        return;
    };
    let (_, token) = env.user().await;
    let first = unique_bytes(15);
    upload_track(&env, &token, "one.flac", &first).await;

    let second = unique_bytes(10);
    let response = send(
        &env.router,
        upload_request(&token, "two.flac", "audio/flac", &second),
    )
    .await;
    assert_error(
        response,
        StatusCode::TOO_MANY_REQUESTS,
        "resource_exhausted",
    )
    .await;

    let response = send(
        &env.router,
        Request::builder()
            .uri("/api/v1/hosted/usage")
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    let usage: Value = serde_json::from_slice(&body_bytes(response).await).expect("usage json");
    assert_eq!(usage["used_bytes"], 15);
    assert_eq!(usage["track_count"], 1);

    env.cleanup().await;
}

#[tokio::test]
async fn streaming_supports_ranges_head_and_query_token() {
    let Some(env) = setup(10 * 1024 * 1024, 1024 * 1024).await else {
        return;
    };
    let (_, token) = env.user().await;
    let data = unique_bytes(70_000 + 123);
    let track = upload_track(&env, &token, "long.flac", &data).await;
    let track_id = track["id"].as_str().unwrap().to_string();
    let size = data.len() as u64;

    let response = send(
        &env.router,
        Request::builder()
            .uri(format!("/api/v1/hosted/tracks/{track_id}/stream"))
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("audio/flac")
    );
    assert_eq!(
        response
            .headers()
            .get(header::ACCEPT_RANGES)
            .and_then(|value| value.to_str().ok()),
        Some("bytes")
    );
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok()),
        Some(size.to_string().as_str())
    );
    assert_eq!(body_bytes(response).await, data);

    let range_cases: [(&str, usize, usize, u64, u64); 4] = [
        ("bytes=10-19", 10, 20, 10, 19),
        ("bytes=70000-", 70_000, data.len(), 70_000, size - 1),
        (
            "bytes=-16",
            data.len() - 16,
            data.len(),
            size - 16,
            size - 1,
        ),
        ("bytes=0-0", 0, 1, 0, 0),
    ];
    for (range, start, end, expected_start, expected_end) in range_cases {
        let response = send(
            &env.router,
            Request::builder()
                .uri(format!("/api/v1/hosted/tracks/{track_id}/stream"))
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .header(header::RANGE, range)
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(
            response.status(),
            StatusCode::PARTIAL_CONTENT,
            "range {range}"
        );
        assert_eq!(
            response
                .headers()
                .get(header::CONTENT_RANGE)
                .and_then(|value| value.to_str().ok()),
            Some(format!("bytes {expected_start}-{expected_end}/{size}").as_str()),
            "range {range}"
        );
        assert_eq!(
            response
                .headers()
                .get(header::CONTENT_LENGTH)
                .and_then(|value| value.to_str().ok()),
            Some((end - start).to_string().as_str()),
            "range {range}"
        );
        assert_eq!(
            response
                .headers()
                .get(header::ACCEPT_RANGES)
                .and_then(|value| value.to_str().ok()),
            Some("bytes")
        );
        assert_eq!(
            body_bytes(response).await,
            data[start..end],
            "range {range}"
        );
    }

    let clamped = send(
        &env.router,
        Request::builder()
            .uri(format!("/api/v1/hosted/tracks/{track_id}/stream"))
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header(header::RANGE, "bytes=69990-999999")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(clamped.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        clamped
            .headers()
            .get(header::CONTENT_RANGE)
            .and_then(|value| value.to_str().ok()),
        Some(format!("bytes 69990-{}/{size}", size - 1).as_str())
    );
    assert_eq!(body_bytes(clamped).await, data[69_990..]);

    for invalid_range in [
        format!("bytes={size}-"),
        format!("bytes={}-{}", size + 5, size + 10),
        "bytes=abc".to_string(),
        "bytes=0-1,4-5".to_string(),
        "items=0-1".to_string(),
        "bytes=10-5".to_string(),
    ] {
        let response = send(
            &env.router,
            Request::builder()
                .uri(format!("/api/v1/hosted/tracks/{track_id}/stream"))
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .header(header::RANGE, &invalid_range)
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(
            response.status(),
            StatusCode::RANGE_NOT_SATISFIABLE,
            "range {invalid_range}"
        );
        assert_eq!(
            response
                .headers()
                .get(header::CONTENT_RANGE)
                .and_then(|value| value.to_str().ok()),
            Some(format!("bytes */{size}").as_str()),
            "range {invalid_range}"
        );
        assert_error(response, StatusCode::RANGE_NOT_SATISFIABLE, "out_of_range").await;
    }

    let response = send(
        &env.router,
        Request::builder()
            .method(Method::HEAD)
            .uri(format!("/api/v1/hosted/tracks/{track_id}/stream"))
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok()),
        Some(size.to_string().as_str())
    );
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("audio/flac")
    );
    assert!(response.headers().get(header::CONTENT_RANGE).is_none());
    assert!(body_bytes(response).await.is_empty());

    let response = send(
        &env.router,
        Request::builder()
            .method(Method::HEAD)
            .uri(format!("/api/v1/hosted/tracks/{track_id}/stream"))
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header(header::RANGE, "bytes=5-9")
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::PARTIAL_CONTENT);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_RANGE)
            .and_then(|value| value.to_str().ok()),
        Some(format!("bytes 5-9/{size}").as_str())
    );
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok()),
        Some("5")
    );
    assert!(body_bytes(response).await.is_empty());

    let response = send(
        &env.router,
        Request::builder()
            .method(Method::HEAD)
            .uri(format!("/api/v1/hosted/tracks/{track_id}/stream"))
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header(header::RANGE, format!("bytes={size}-"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::RANGE_NOT_SATISFIABLE);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_RANGE)
            .and_then(|value| value.to_str().ok()),
        Some(format!("bytes */{size}").as_str())
    );
    assert!(body_bytes(response).await.is_empty());

    // A full access token in the query string is refused: URLs leak into
    // history and proxy logs.
    let response = send(
        &env.router,
        Request::builder()
            .uri(format!(
                "/api/v1/hosted/tracks/{track_id}/stream?access_token={token}"
            ))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_error(response, StatusCode::UNAUTHORIZED, "unauthenticated").await;

    // Media players without header support use a signed, expiring URL.
    let response = send(
        &env.router,
        Request::builder()
            .method(Method::POST)
            .uri(format!("/api/v1/hosted/tracks/{track_id}/stream-url"))
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let minted: Value = serde_json::from_slice(&body_bytes(response).await).unwrap();
    let signed_url = minted["url"].as_str().unwrap().to_string();
    assert!(signed_url.contains("sig="));
    assert!(!signed_url.contains(&token));
    assert!(minted["expires_at_unix_ms"].as_i64().unwrap() > 0);

    let response = send(
        &env.router,
        Request::builder()
            .uri(&signed_url)
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(body_bytes(response).await, data);

    let response = send(
        &env.router,
        Request::builder()
            .method(Method::HEAD)
            .uri(&signed_url)
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_LENGTH)
            .and_then(|value| value.to_str().ok()),
        Some(size.to_string().as_str())
    );
    assert!(body_bytes(response).await.is_empty());

    // Tampering with the signature, expiry or target track is rejected.
    let tampered_sig = signed_url.replace("sig=", "sig=x");
    let later = {
        let exp: u64 = signed_url
            .split("exp=")
            .nth(1)
            .and_then(|rest| rest.split('&').next())
            .unwrap()
            .parse()
            .unwrap();
        signed_url.replace(&format!("exp={exp}"), &format!("exp={}", exp + 60))
    };
    let other_track = upload_track(&env, &token, "other.flac", b"other track bytes").await;
    let other_id = other_track["id"].as_str().unwrap();
    let wrong_track = signed_url.replace(track_id.as_str(), other_id);
    for uri in [tampered_sig, later, wrong_track] {
        let response = send(
            &env.router,
            Request::builder().uri(&uri).body(Body::empty()).unwrap(),
        )
        .await;
        assert_error(response, StatusCode::UNAUTHORIZED, "unauthenticated").await;
    }

    // A header still takes precedence over query parameters.
    let response = send(
        &env.router,
        Request::builder()
            .uri(format!(
                "/api/v1/hosted/tracks/{track_id}/stream?access_token=not-a-token"
            ))
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(body_bytes(response).await, data);

    env.cleanup().await;
}

#[tokio::test]
async fn authentication_and_ownership_errors() {
    let Some(env) = setup(10 * 1024 * 1024, 1024 * 1024).await else {
        return;
    };
    let (_, owner_token) = env.user().await;
    let (_, other_token) = env.user().await;
    let track = upload_track(&env, &owner_token, "mine.flac", &unique_bytes(16)).await;
    let track_id = track["id"].as_str().unwrap().to_string();
    let missing_id = Uuid::new_v4().to_string();

    for (method, uri) in [
        (Method::GET, "/api/v1/hosted/tracks".to_string()),
        (Method::POST, "/api/v1/hosted/tracks".to_string()),
        (Method::GET, format!("/api/v1/hosted/tracks/{track_id}")),
        (Method::DELETE, format!("/api/v1/hosted/tracks/{track_id}")),
        (
            Method::GET,
            format!("/api/v1/hosted/tracks/{track_id}/stream"),
        ),
        (
            Method::HEAD,
            format!("/api/v1/hosted/tracks/{track_id}/stream"),
        ),
        (Method::GET, "/api/v1/hosted/usage".to_string()),
    ] {
        let response = send(
            &env.router,
            Request::builder()
                .method(method.clone())
                .uri(&uri)
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(
            response.status(),
            StatusCode::UNAUTHORIZED,
            "{method} {uri}"
        );
        assert_eq!(
            response
                .headers()
                .get(header::WWW_AUTHENTICATE)
                .and_then(|value| value.to_str().ok()),
            Some("Bearer")
        );
        if method == Method::HEAD {
            assert_head_error(response, StatusCode::UNAUTHORIZED).await;
        } else {
            let value = assert_error(response, StatusCode::UNAUTHORIZED, "unauthenticated").await;
            assert_eq!(value["error"]["code"], "unauthenticated");
        }

        let response = send(
            &env.router,
            Request::builder()
                .method(method.clone())
                .uri(&uri)
                .header(header::AUTHORIZATION, "Bearer not-a-valid-jwt")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        if method == Method::HEAD {
            assert_head_error(response, StatusCode::UNAUTHORIZED).await;
        } else {
            assert_error(response, StatusCode::UNAUTHORIZED, "unauthenticated").await;
        }

        let response = send(
            &env.router,
            Request::builder()
                .method(method.clone())
                .uri(&uri)
                .header(header::AUTHORIZATION, "Basic credentials")
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        if method == Method::HEAD {
            assert_head_error(response, StatusCode::UNAUTHORIZED).await;
        } else {
            assert_error(response, StatusCode::UNAUTHORIZED, "unauthenticated").await;
        }
    }

    // Foreign tracks are private: another user sees 404 for metadata, stream, delete.
    let response = send(
        &env.router,
        Request::builder()
            .uri(format!("/api/v1/hosted/tracks/{track_id}"))
            .header(header::AUTHORIZATION, format!("Bearer {other_token}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_error(response, StatusCode::NOT_FOUND, "not_found").await;

    let response = send(
        &env.router,
        Request::builder()
            .uri(format!("/api/v1/hosted/tracks/{track_id}/stream"))
            .header(header::AUTHORIZATION, format!("Bearer {other_token}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_error(response, StatusCode::NOT_FOUND, "not_found").await;

    let response = send(
        &env.router,
        Request::builder()
            .method(Method::DELETE)
            .uri(format!("/api/v1/hosted/tracks/{track_id}"))
            .header(header::AUTHORIZATION, format!("Bearer {other_token}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_error(response, StatusCode::NOT_FOUND, "not_found").await;

    let response = send(
        &env.router,
        Request::builder()
            .uri(format!("/api/v1/hosted/tracks/{missing_id}"))
            .header(header::AUTHORIZATION, format!("Bearer {owner_token}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_error(response, StatusCode::NOT_FOUND, "not_found").await;

    // Invalid IDs and query parameters map to 400 with the same envelope.
    let response = send(
        &env.router,
        Request::builder()
            .uri("/api/v1/hosted/tracks/not-a-uuid")
            .header(header::AUTHORIZATION, format!("Bearer {owner_token}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_error(response, StatusCode::BAD_REQUEST, "invalid_argument").await;

    let response = send(
        &env.router,
        Request::builder()
            .uri("/api/v1/hosted/tracks?limit=abc")
            .header(header::AUTHORIZATION, format!("Bearer {owner_token}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_error(response, StatusCode::BAD_REQUEST, "invalid_argument").await;

    let response = send(
        &env.router,
        Request::builder()
            .uri("/api/v1/hosted/tracks?page_token=garbage!")
            .header(header::AUTHORIZATION, format!("Bearer {owner_token}"))
            .body(Body::empty())
            .unwrap(),
    )
    .await;
    assert_error(response, StatusCode::BAD_REQUEST, "invalid_argument").await;

    env.cleanup().await;
}

#[tokio::test]
async fn list_paginates_with_limit_and_page_token() {
    let Some(env) = setup(10 * 1024 * 1024, 1024 * 1024).await else {
        return;
    };
    let (_, token) = env.user().await;
    let mut uploaded_ids = Vec::new();
    for index in 0..5 {
        let track = upload_track(
            &env,
            &token,
            &format!("track-{index}.mp3"),
            &unique_bytes(24),
        )
        .await;
        uploaded_ids.push(track["id"].as_str().unwrap().to_string());
    }

    let mut seen = Vec::new();
    let mut page_token = String::new();
    for _ in 0..4 {
        let uri = if page_token.is_empty() {
            "/api/v1/hosted/tracks?limit=2".to_string()
        } else {
            format!("/api/v1/hosted/tracks?limit=2&page_token={page_token}")
        };
        let response = send(
            &env.router,
            Request::builder()
                .uri(&uri)
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .body(Body::empty())
                .unwrap(),
        )
        .await;
        assert_eq!(response.status(), StatusCode::OK);
        let page: Value = serde_json::from_slice(&body_bytes(response).await).expect("page json");
        let tracks = page["tracks"].as_array().expect("tracks");
        assert!(tracks.len() <= 2);
        for track in tracks {
            seen.push(track["id"].as_str().unwrap().to_string());
        }
        page_token = page["next_page_token"].as_str().unwrap().to_string();
        if page_token.is_empty() {
            break;
        }
    }
    assert_eq!(seen.len(), 5);
    let unique: std::collections::HashSet<_> = seen.iter().collect();
    assert_eq!(unique.len(), 5);
    assert!(page_token.is_empty());
    for id in &uploaded_ids {
        assert!(seen.contains(id));
    }

    env.cleanup().await;
}
