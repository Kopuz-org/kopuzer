use std::collections::{BTreeMap, VecDeque};
use std::sync::{Arc, LazyLock, Mutex};

use axum::Router;
use axum::body::{Body, Bytes};
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::Response;
use axum::routing::post;
use chrono::Utc;
use kopuzer_proto::v1::{
    ListScrobbleQueueRequest, RetryScrobblesRequest, ScrobbleRecord, SubmitScrobblesRequest,
    UpdateScrobbleSettingsRequest,
};
use kopuzer_server::config::ScrobbleConfig;
use kopuzer_server::db::Database;
use kopuzer_server::grpc::scrobble::{
    MAX_ARTIST_LEN, MAX_BATCH_SIZE, MAX_SECRET_LEN, MAX_USERNAME_LEN, get_settings,
    list_scrobble_queue, retry_scrobbles, submit_scrobbles, update_settings,
};
use kopuzer_server::scrobble::{ScrobbleRelay, lastfm_signature};
use tokio::net::TcpListener;
use uuid::Uuid;

static TEST_LOCK: LazyLock<tokio::sync::Mutex<()>> = LazyLock::new(|| tokio::sync::Mutex::new(()));

struct TestContext {
    db: Database,
    pool: sqlx::PgPool,
}

async fn setup() -> Option<(tokio::sync::MutexGuard<'static, ()>, TestContext)> {
    let url = std::env::var("KOPUZER_TEST_DATABASE_URL").ok()?;
    let guard = TEST_LOCK.lock().await;
    let db = Database::connect(&url)
        .await
        .expect("connect test database");
    db.migrate().await.expect("migrate test database");
    let pool = sqlx::PgPool::connect(&url)
        .await
        .expect("connect raw test pool");
    sqlx::query("DELETE FROM scrobble_queue")
        .execute(&pool)
        .await
        .expect("clear scrobble_queue");
    sqlx::query("DELETE FROM scrobble_settings")
        .execute(&pool)
        .await
        .expect("clear scrobble_settings");
    Some((guard, TestContext { db, pool }))
}

async fn create_user(db: &Database) -> Uuid {
    db.create_user_with_password(&format!("{}@test.invalid", Uuid::new_v4()), "x", "")
        .await
        .expect("create test user")
        .id
}

fn record(artist: &str, track: &str, client_id: &str) -> ScrobbleRecord {
    ScrobbleRecord {
        artist: artist.to_string(),
        track: track.to_string(),
        album: "Album".to_string(),
        album_artist: "Album Artist".to_string(),
        played_at_unix_ms: Utc::now().timestamp_millis() - 60_000,
        duration_ms: 180_000,
        musicbrainz_recording_id: "mbid-1".to_string(),
        isrc: "USRC17607839".to_string(),
        client_id: client_id.to_string(),
    }
}

async fn enable_lastfm(db: &Database, user: Uuid) {
    update_settings(
        db,
        user,
        UpdateScrobbleSettingsRequest {
            enabled: true,
            lastfm_enabled: true,
            lastfm_session_key: "lfm-session".to_string(),
            lastfm_username: "alice".to_string(),
            ..Default::default()
        },
    )
    .await
    .expect("enable lastfm");
}

async fn enable_listenbrainz(db: &Database, user: Uuid) {
    update_settings(
        db,
        user,
        UpdateScrobbleSettingsRequest {
            enabled: true,
            listenbrainz_enabled: true,
            listenbrainz_token: "lb-token".to_string(),
            listenbrainz_username: "bob".to_string(),
            ..Default::default()
        },
    )
    .await
    .expect("enable listenbrainz");
}

async fn enable_both(db: &Database, user: Uuid) {
    update_settings(
        db,
        user,
        UpdateScrobbleSettingsRequest {
            enabled: true,
            lastfm_enabled: true,
            listenbrainz_enabled: true,
            lastfm_session_key: "lfm-session".to_string(),
            lastfm_username: "alice".to_string(),
            listenbrainz_token: "lb-token".to_string(),
            listenbrainz_username: "bob".to_string(),
            ..Default::default()
        },
    )
    .await
    .expect("enable both services");
}

#[derive(Clone)]
struct MockResponse {
    status: StatusCode,
    body: String,
    retry_after: Option<u64>,
}

impl MockResponse {
    fn ok_lastfm() -> Self {
        Self {
            status: StatusCode::OK,
            body: r#"{"scrobbles":{"@attr":{"accepted":1,"ignored":0}}}"#.to_string(),
            retry_after: None,
        }
    }

    fn ok_listenbrainz() -> Self {
        Self {
            status: StatusCode::OK,
            body: r#"{"status":"ok"}"#.to_string(),
            retry_after: None,
        }
    }

    fn status(status: u16, body: &str) -> Self {
        Self {
            status: StatusCode::from_u16(status).expect("valid status"),
            body: body.to_string(),
            retry_after: None,
        }
    }

    fn retry_after(mut self, secs: u64) -> Self {
        self.retry_after = Some(secs);
        self
    }
}

#[derive(Clone, Default)]
struct MockState {
    lastfm_requests: Arc<Mutex<Vec<BTreeMap<String, String>>>>,
    lastfm_responses: Arc<Mutex<VecDeque<MockResponse>>>,
    listenbrainz_requests: Arc<Mutex<Vec<(String, serde_json::Value)>>>,
    listenbrainz_responses: Arc<Mutex<VecDeque<MockResponse>>>,
}

struct MockServer {
    base_url: String,
    state: MockState,
}

impl MockServer {
    async fn start() -> Self {
        let state = MockState::default();
        let app = Router::new()
            .route("/lastfm", post(mock_lastfm))
            .route("/1/submit-listens", post(mock_listenbrainz))
            .with_state(state.clone());
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind mock server");
        let addr = listener.local_addr().expect("mock server address");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Self {
            base_url: format!("http://{addr}"),
            state,
        }
    }

    fn push_lastfm(&self, response: MockResponse) {
        self.state
            .lastfm_responses
            .lock()
            .unwrap()
            .push_back(response);
    }

    fn push_listenbrainz(&self, response: MockResponse) {
        self.state
            .listenbrainz_responses
            .lock()
            .unwrap()
            .push_back(response);
    }

    fn relay(&self, db: &Database, mut config: ScrobbleConfig) -> ScrobbleRelay {
        config.lastfm_base_url = format!("{}/lastfm", self.base_url);
        config.listenbrainz_base_url = self.base_url.clone();
        ScrobbleRelay::new(db.clone(), Arc::new(config)).expect("build relay")
    }
}

fn build_response(response: MockResponse) -> Response {
    let mut builder = Response::builder()
        .status(response.status)
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(retry_after) = response.retry_after {
        builder = builder.header(header::RETRY_AFTER, retry_after.to_string());
    }
    builder
        .body(Body::from(response.body))
        .expect("build mock response")
}

async fn mock_lastfm(State(state): State<MockState>, body: Bytes) -> Response {
    let params: BTreeMap<String, String> =
        url::form_urlencoded::parse(&body).into_owned().collect();
    state.lastfm_requests.lock().unwrap().push(params);
    let response = state
        .lastfm_responses
        .lock()
        .unwrap()
        .pop_front()
        .unwrap_or_else(MockResponse::ok_lastfm);
    build_response(response)
}

async fn mock_listenbrainz(
    State(state): State<MockState>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let auth = headers
        .get("authorization")
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_string();
    let json: serde_json::Value = serde_json::from_slice(&body).unwrap_or(serde_json::Value::Null);
    state
        .listenbrainz_requests
        .lock()
        .unwrap()
        .push((auth, json));
    let response = state
        .listenbrainz_responses
        .lock()
        .unwrap()
        .pop_front()
        .unwrap_or_else(MockResponse::ok_listenbrainz);
    build_response(response)
}

fn default_relay_config() -> ScrobbleConfig {
    ScrobbleConfig {
        enabled: true,
        lastfm_api_key: "api-key".to_string(),
        lastfm_api_secret: "api-secret".to_string(),
        retry_base_secs: 30,
        retry_max_secs: 6 * 3600,
        max_attempts: 8,
        worker_interval_secs: 15,
        batch_size: 500,
        ..Default::default()
    }
}

#[tokio::test]
async fn settings_defaults_validation_and_masking() {
    let Some((_guard, ctx)) = setup().await else {
        return;
    };
    let user = create_user(&ctx.db).await;

    let defaults = get_settings(&ctx.db, user).await.unwrap();
    assert!(!defaults.enabled);
    assert!(!defaults.lastfm_enabled);
    assert!(!defaults.listenbrainz_enabled);
    assert!(!defaults.has_lastfm_session_key);
    assert!(!defaults.has_listenbrainz_token);
    assert!(defaults.lastfm_username.is_empty());
    assert!(defaults.listenbrainz_username.is_empty());

    let invalid_cases = [
        UpdateScrobbleSettingsRequest {
            enabled: true,
            lastfm_enabled: true,
            lastfm_session_key: String::new(),
            lastfm_username: "alice".to_string(),
            ..Default::default()
        },
        UpdateScrobbleSettingsRequest {
            enabled: true,
            lastfm_enabled: true,
            lastfm_session_key: "key".to_string(),
            lastfm_username: "  ".to_string(),
            ..Default::default()
        },
        UpdateScrobbleSettingsRequest {
            enabled: true,
            listenbrainz_enabled: true,
            listenbrainz_token: String::new(),
            ..Default::default()
        },
        UpdateScrobbleSettingsRequest {
            enabled: true,
            ..Default::default()
        },
        UpdateScrobbleSettingsRequest {
            enabled: false,
            lastfm_session_key: "x".repeat(MAX_SECRET_LEN + 1),
            ..Default::default()
        },
        UpdateScrobbleSettingsRequest {
            enabled: false,
            lastfm_username: "x".repeat(MAX_USERNAME_LEN + 1),
            ..Default::default()
        },
    ];
    for req in invalid_cases {
        let error = update_settings(&ctx.db, user, req).await.unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }

    let updated = update_settings(
        &ctx.db,
        user,
        UpdateScrobbleSettingsRequest {
            enabled: true,
            lastfm_enabled: true,
            listenbrainz_enabled: true,
            lastfm_session_key: "  lfm-secret  ".to_string(),
            lastfm_username: "  alice  ".to_string(),
            listenbrainz_token: "lb-secret".to_string(),
            listenbrainz_username: "  bob  ".to_string(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(updated.enabled);
    assert!(updated.lastfm_enabled);
    assert!(updated.listenbrainz_enabled);
    assert!(updated.has_lastfm_session_key);
    assert!(updated.has_listenbrainz_token);
    assert_eq!(updated.lastfm_username, "alice");
    assert_eq!(updated.listenbrainz_username, "bob");
    let debug = format!("{updated:?}");
    assert!(!debug.contains("lfm-secret"));
    assert!(!debug.contains("lb-secret"));

    let fetched = get_settings(&ctx.db, user).await.unwrap();
    assert!(fetched.has_lastfm_session_key);
    assert!(fetched.has_listenbrainz_token);
    assert_eq!(fetched.lastfm_username, "alice");
    assert_eq!(fetched.listenbrainz_username, "bob");

    let preserved = update_settings(
        &ctx.db,
        user,
        UpdateScrobbleSettingsRequest {
            enabled: true,
            lastfm_enabled: true,
            listenbrainz_enabled: true,
            lastfm_session_key: "   ".to_string(),
            lastfm_username: "alice".to_string(),
            listenbrainz_token: String::new(),
            listenbrainz_username: "bob".to_string(),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(preserved.has_lastfm_session_key);
    assert!(preserved.has_listenbrainz_token);

    let cleared_while_enabled = update_settings(
        &ctx.db,
        user,
        UpdateScrobbleSettingsRequest {
            enabled: true,
            lastfm_enabled: true,
            lastfm_username: "alice".to_string(),
            clear_lastfm_session_key: true,
            ..Default::default()
        },
    )
    .await
    .unwrap_err();
    assert_eq!(cleared_while_enabled.code(), tonic::Code::InvalidArgument);

    let cleared = update_settings(
        &ctx.db,
        user,
        UpdateScrobbleSettingsRequest {
            enabled: false,
            lastfm_enabled: false,
            listenbrainz_enabled: false,
            clear_lastfm_session_key: true,
            clear_listenbrainz_token: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(!cleared.enabled);
    assert!(!cleared.has_lastfm_session_key);
    assert!(!cleared.has_listenbrainz_token);
    assert!(cleared.lastfm_username.is_empty());

    let stored_key: String =
        sqlx::query_scalar("SELECT lastfm_session_key FROM scrobble_settings WHERE user_id = $1")
            .bind(user)
            .fetch_one(&ctx.pool)
            .await
            .unwrap();
    assert!(stored_key.is_empty());
}

#[tokio::test]
async fn submit_requires_enabled_relay_and_valid_records() {
    let Some((_guard, ctx)) = setup().await else {
        return;
    };
    let user = create_user(&ctx.db).await;
    let valid = record("Artist", "Track", "client-1");

    let disabled = submit_scrobbles(
        &ctx.db,
        user,
        SubmitScrobblesRequest {
            scrobbles: vec![valid.clone()],
        },
    )
    .await
    .unwrap_err();
    assert_eq!(disabled.code(), tonic::Code::FailedPrecondition);

    update_settings(
        &ctx.db,
        user,
        UpdateScrobbleSettingsRequest {
            enabled: false,
            lastfm_enabled: false,
            ..Default::default()
        },
    )
    .await
    .unwrap();
    let still_disabled = submit_scrobbles(
        &ctx.db,
        user,
        SubmitScrobblesRequest {
            scrobbles: vec![valid.clone()],
        },
    )
    .await
    .unwrap_err();
    assert_eq!(still_disabled.code(), tonic::Code::FailedPrecondition);

    enable_lastfm(&ctx.db, user).await;

    let mut bad_cases = Vec::new();
    let mut missing_artist = valid.clone();
    missing_artist.artist = "   ".to_string();
    bad_cases.push(missing_artist);
    let mut missing_track = valid.clone();
    missing_track.track = String::new();
    bad_cases.push(missing_track);
    let mut zero_duration = valid.clone();
    zero_duration.duration_ms = 0;
    bad_cases.push(zero_duration);
    let mut zero_played_at = valid.clone();
    zero_played_at.played_at_unix_ms = 0;
    bad_cases.push(zero_played_at);
    let mut future = valid.clone();
    future.played_at_unix_ms = Utc::now().timestamp_millis() + 11 * 60 * 1000;
    bad_cases.push(future);
    let mut long_artist = valid.clone();
    long_artist.artist = "a".repeat(MAX_ARTIST_LEN + 1);
    bad_cases.push(long_artist);

    for bad in bad_cases {
        let error = submit_scrobbles(
            &ctx.db,
            user,
            SubmitScrobblesRequest {
                scrobbles: vec![bad],
            },
        )
        .await
        .unwrap_err();
        assert_eq!(error.code(), tonic::Code::InvalidArgument);
    }

    let too_many = vec![valid; MAX_BATCH_SIZE + 1];
    let error = submit_scrobbles(
        &ctx.db,
        user,
        SubmitScrobblesRequest {
            scrobbles: too_many,
        },
    )
    .await
    .unwrap_err();
    assert_eq!(error.code(), tonic::Code::InvalidArgument);

    let valid_submit = submit_scrobbles(
        &ctx.db,
        user,
        SubmitScrobblesRequest {
            scrobbles: vec![record("Artist", "Track", "client-1")],
        },
    )
    .await
    .unwrap();
    assert_eq!(valid_submit.queued_count, 1);
    assert_eq!(valid_submit.deduplicated_count, 0);
}

#[tokio::test]
async fn queue_deduplication_is_per_service_and_skips_empty_client_ids() {
    let Some((_guard, ctx)) = setup().await else {
        return;
    };
    let user = create_user(&ctx.db).await;
    let other_user = create_user(&ctx.db).await;
    enable_both(&ctx.db, user).await;

    let with_client = vec![
        record("Artist", "Track", "client-1"),
        record("Artist", "Other", "client-1"),
        record("Artist", "Track", "client-1"),
    ];
    let first = submit_scrobbles(
        &ctx.db,
        user,
        SubmitScrobblesRequest {
            scrobbles: with_client.clone(),
        },
    )
    .await
    .unwrap();
    assert_eq!(first.queued_count, 2);
    assert_eq!(first.deduplicated_count, 4);

    let repeat = submit_scrobbles(
        &ctx.db,
        user,
        SubmitScrobblesRequest {
            scrobbles: with_client,
        },
    )
    .await
    .unwrap();
    assert_eq!(repeat.queued_count, 0);
    assert_eq!(repeat.deduplicated_count, 6);

    let without_client = vec![record("Artist", "One", ""), record("Artist", "Two", "")];
    let no_ids = submit_scrobbles(
        &ctx.db,
        user,
        SubmitScrobblesRequest {
            scrobbles: without_client.clone(),
        },
    )
    .await
    .unwrap();
    assert_eq!(no_ids.queued_count, 4);
    assert_eq!(no_ids.deduplicated_count, 0);

    let no_ids_again = submit_scrobbles(
        &ctx.db,
        user,
        SubmitScrobblesRequest {
            scrobbles: without_client,
        },
    )
    .await
    .unwrap();
    assert_eq!(no_ids_again.queued_count, 4);
    assert_eq!(no_ids_again.deduplicated_count, 0);

    let all = list_scrobble_queue(
        &ctx.db,
        user,
        ListScrobbleQueueRequest {
            limit: 0,
            status: String::new(),
        },
    )
    .await
    .unwrap();
    assert_eq!(all.items.len(), 10);
    assert!(all.items.iter().all(|item| item.status == "pending"));
    let created: Vec<i64> = all
        .items
        .iter()
        .map(|item| item.created_at_unix_ms)
        .collect();
    assert!(created.windows(2).all(|pair| pair[0] >= pair[1]));

    let pending = list_scrobble_queue(
        &ctx.db,
        user,
        ListScrobbleQueueRequest {
            limit: 3,
            status: "pending".to_string(),
        },
    )
    .await
    .unwrap();
    assert_eq!(pending.items.len(), 3);
    let sent = list_scrobble_queue(
        &ctx.db,
        user,
        ListScrobbleQueueRequest {
            limit: 500,
            status: "sent".to_string(),
        },
    )
    .await
    .unwrap();
    assert!(sent.items.is_empty());

    let invalid_status = list_scrobble_queue(
        &ctx.db,
        user,
        ListScrobbleQueueRequest {
            limit: 0,
            status: "bogus".to_string(),
        },
    )
    .await
    .unwrap_err();
    assert_eq!(invalid_status.code(), tonic::Code::InvalidArgument);

    let other_list = list_scrobble_queue(
        &ctx.db,
        other_user,
        ListScrobbleQueueRequest {
            limit: 100,
            status: String::new(),
        },
    )
    .await
    .unwrap();
    assert!(other_list.items.is_empty());
}

#[tokio::test]
async fn worker_delivers_to_both_services_with_expected_auth_and_body() {
    let Some((_guard, ctx)) = setup().await else {
        return;
    };
    let user = create_user(&ctx.db).await;
    enable_both(&ctx.db, user).await;
    let mock = MockServer::start().await;

    let mut submitted = record("Artist", "Track", "client-1");
    submitted.album = "Album".to_string();
    submitted.album_artist = "Album Artist".to_string();
    submitted.played_at_unix_ms = Utc::now().timestamp_millis() - 60_000;
    let expected_seconds = submitted.played_at_unix_ms / 1000;
    submit_scrobbles(
        &ctx.db,
        user,
        SubmitScrobblesRequest {
            scrobbles: vec![submitted],
        },
    )
    .await
    .unwrap();

    let relay = mock.relay(&ctx.db, default_relay_config());
    let counts = relay.process_due_once().await.unwrap();
    assert_eq!(counts.claimed, 2);
    assert_eq!(counts.sent, 2);
    assert_eq!(counts.retried, 0);
    assert_eq!(counts.failed, 0);

    let lastfm = mock.state.lastfm_requests.lock().unwrap().clone();
    assert_eq!(lastfm.len(), 1);
    let params = &lastfm[0];
    assert_eq!(
        params.get("method").map(String::as_str),
        Some("track.scrobble")
    );
    assert_eq!(params.get("api_key").map(String::as_str), Some("api-key"));
    assert_eq!(params.get("sk").map(String::as_str), Some("lfm-session"));
    assert_eq!(params.get("artist").map(String::as_str), Some("Artist"));
    assert_eq!(params.get("track").map(String::as_str), Some("Track"));
    assert_eq!(params.get("album").map(String::as_str), Some("Album"));
    assert_eq!(
        params.get("albumArtist").map(String::as_str),
        Some("Album Artist")
    );
    assert_eq!(params.get("mbid").map(String::as_str), Some("mbid-1"));
    assert_eq!(params.get("format").map(String::as_str), Some("json"));
    assert_eq!(
        params.get("timestamp").map(String::as_str),
        Some(expected_seconds.to_string().as_str())
    );
    let mut unsigned = params.clone();
    let api_sig = unsigned.remove("api_sig").expect("api_sig present");
    unsigned.remove("format");
    assert_eq!(api_sig, lastfm_signature(&unsigned, "api-secret"));

    let listenbrainz = mock.state.listenbrainz_requests.lock().unwrap().clone();
    assert_eq!(listenbrainz.len(), 1);
    let (auth, body) = &listenbrainz[0];
    assert_eq!(auth, "Token lb-token");
    assert_eq!(body["listen_type"], "import");
    assert_eq!(body["payload"][0]["listened_at"], expected_seconds);
    let metadata = &body["payload"][0]["track_metadata"];
    assert_eq!(metadata["artist_name"], "Artist");
    assert_eq!(metadata["track_name"], "Track");
    assert_eq!(metadata["release_name"], "Album");
    assert_eq!(metadata["additional_info"]["recording_mbid"], "mbid-1");
    assert_eq!(metadata["additional_info"]["isrc"], "USRC17607839");
    assert_eq!(metadata["additional_info"]["duration_ms"], 180_000);
    assert_eq!(metadata["additional_info"]["media_player"], "Kopuz");

    let queue = list_scrobble_queue(
        &ctx.db,
        user,
        ListScrobbleQueueRequest {
            limit: 100,
            status: String::new(),
        },
    )
    .await
    .unwrap();
    assert_eq!(queue.items.len(), 2);
    for item in &queue.items {
        assert_eq!(item.status, "sent");
        assert_eq!(item.attempts, 1);
        assert!(item.sent_at_unix_ms > 0);
        assert!(item.last_error.is_empty());
    }
}

#[tokio::test]
async fn failures_increment_attempts_and_schedule_backoff() {
    let Some((_guard, ctx)) = setup().await else {
        return;
    };
    let user = create_user(&ctx.db).await;
    enable_both(&ctx.db, user).await;
    let mock = MockServer::start().await;
    mock.push_lastfm(MockResponse::status(
        200,
        r#"{"error":16,"message":"Temporary error"}"#,
    ));
    mock.push_listenbrainz(MockResponse::status(500, "upstream down"));

    submit_scrobbles(
        &ctx.db,
        user,
        SubmitScrobblesRequest {
            scrobbles: vec![record("Artist", "Track", "client-1")],
        },
    )
    .await
    .unwrap();

    let before = Utc::now().timestamp_millis();
    let relay = mock.relay(&ctx.db, default_relay_config());
    let counts = relay.process_due_once().await.unwrap();
    assert_eq!(counts.claimed, 2);
    assert_eq!(counts.sent, 0);
    assert_eq!(counts.retried, 2);
    assert_eq!(counts.failed, 0);

    let queue = list_scrobble_queue(
        &ctx.db,
        user,
        ListScrobbleQueueRequest {
            limit: 100,
            status: "pending".to_string(),
        },
    )
    .await
    .unwrap();
    assert_eq!(queue.items.len(), 2);
    for item in &queue.items {
        assert_eq!(item.attempts, 1);
        let delta = item.next_attempt_at_unix_ms - before;
        assert!(
            (25_000..=40_000).contains(&delta),
            "retry scheduled {delta}ms ahead"
        );
        if item.service == "lastfm" {
            assert!(item.last_error.contains("lastfm error 16"));
            assert!(item.last_error.contains("Temporary error"));
        } else {
            assert!(item.last_error.contains("listenbrainz returned HTTP 500"));
            assert!(item.last_error.contains("upstream down"));
        }
    }
}

#[tokio::test]
async fn listenbrainz_rate_limit_uses_retry_after() {
    let Some((_guard, ctx)) = setup().await else {
        return;
    };
    let user = create_user(&ctx.db).await;
    enable_listenbrainz(&ctx.db, user).await;
    let mock = MockServer::start().await;
    mock.push_listenbrainz(MockResponse::status(429, "slow down").retry_after(120));

    submit_scrobbles(
        &ctx.db,
        user,
        SubmitScrobblesRequest {
            scrobbles: vec![record("Artist", "Track", "client-1")],
        },
    )
    .await
    .unwrap();

    let mut config = default_relay_config();
    config.retry_base_secs = 10;
    config.retry_max_secs = 3600;
    let relay = mock.relay(&ctx.db, config);
    let before = Utc::now().timestamp_millis();
    let counts = relay.process_due_once().await.unwrap();
    assert_eq!(counts.retried, 1);

    let queue = list_scrobble_queue(
        &ctx.db,
        user,
        ListScrobbleQueueRequest {
            limit: 100,
            status: String::new(),
        },
    )
    .await
    .unwrap();
    assert_eq!(queue.items.len(), 1);
    assert_eq!(queue.items[0].attempts, 1);
    assert!(queue.items[0].last_error.contains("HTTP 429"));
    let delta = queue.items[0].next_attempt_at_unix_ms - before;
    assert!(
        (115_000..=130_000).contains(&delta),
        "retry-after scheduled {delta}ms ahead"
    );
}

#[tokio::test]
async fn max_attempts_marks_queue_row_failed() {
    let Some((_guard, ctx)) = setup().await else {
        return;
    };
    let user = create_user(&ctx.db).await;
    enable_listenbrainz(&ctx.db, user).await;
    let mock = MockServer::start().await;
    mock.push_listenbrainz(MockResponse::status(500, "first failure"));
    mock.push_listenbrainz(MockResponse::status(500, "second failure"));

    submit_scrobbles(
        &ctx.db,
        user,
        SubmitScrobblesRequest {
            scrobbles: vec![record("Artist", "Track", "client-1")],
        },
    )
    .await
    .unwrap();

    let mut config = default_relay_config();
    config.retry_base_secs = 0;
    config.retry_max_secs = 0;
    config.max_attempts = 2;
    let relay = mock.relay(&ctx.db, config);

    let first = relay.process_due_once().await.unwrap();
    assert_eq!(first.claimed, 1);
    assert_eq!(first.retried, 1);
    assert_eq!(first.failed, 0);

    let pending = list_scrobble_queue(
        &ctx.db,
        user,
        ListScrobbleQueueRequest {
            limit: 100,
            status: "pending".to_string(),
        },
    )
    .await
    .unwrap();
    assert_eq!(pending.items.len(), 1);
    assert_eq!(pending.items[0].attempts, 1);

    let second = relay.process_due_once().await.unwrap();
    assert_eq!(second.claimed, 1);
    assert_eq!(second.failed, 1);
    assert_eq!(second.retried, 0);

    let failed = list_scrobble_queue(
        &ctx.db,
        user,
        ListScrobbleQueueRequest {
            limit: 100,
            status: "failed".to_string(),
        },
    )
    .await
    .unwrap();
    assert_eq!(failed.items.len(), 1);
    assert_eq!(failed.items[0].attempts, 2);
    assert!(failed.items[0].last_error.contains("HTTP 500"));
    assert!(failed.items[0].last_error.contains("second failure"));

    let third = relay.process_due_once().await.unwrap();
    assert_eq!(third.claimed, 0);
}

#[tokio::test]
async fn retry_requeues_failed_rows_for_owner_only() {
    let Some((_guard, ctx)) = setup().await else {
        return;
    };
    let user = create_user(&ctx.db).await;
    let other_user = create_user(&ctx.db).await;
    enable_listenbrainz(&ctx.db, user).await;
    let mock = MockServer::start().await;
    mock.push_listenbrainz(MockResponse::status(500, "boom-1"));
    mock.push_listenbrainz(MockResponse::status(500, "boom-2"));

    submit_scrobbles(
        &ctx.db,
        user,
        SubmitScrobblesRequest {
            scrobbles: vec![
                record("Artist", "One", "client-1"),
                record("Artist", "Two", "client-2"),
            ],
        },
    )
    .await
    .unwrap();

    let mut config = default_relay_config();
    config.max_attempts = 1;
    let relay = mock.relay(&ctx.db, config);
    let counts = relay.process_due_once().await.unwrap();
    assert_eq!(counts.failed, 2);

    let failed = list_scrobble_queue(
        &ctx.db,
        user,
        ListScrobbleQueueRequest {
            limit: 100,
            status: "failed".to_string(),
        },
    )
    .await
    .unwrap();
    assert_eq!(failed.items.len(), 2);
    let first_id = failed.items[0].id.clone();
    let second_id = failed.items[1].id.clone();

    let invalid = retry_scrobbles(
        &ctx.db,
        user,
        RetryScrobblesRequest {
            ids: vec!["not-a-uuid".to_string()],
        },
    )
    .await
    .unwrap_err();
    assert_eq!(invalid.code(), tonic::Code::InvalidArgument);

    let single = retry_scrobbles(
        &ctx.db,
        user,
        RetryScrobblesRequest {
            ids: vec![first_id.clone()],
        },
    )
    .await
    .unwrap();
    assert_eq!(single.requeued_count, 1);

    let repeat = retry_scrobbles(
        &ctx.db,
        user,
        RetryScrobblesRequest {
            ids: vec![first_id],
        },
    )
    .await
    .unwrap();
    assert_eq!(repeat.requeued_count, 0);

    let other = retry_scrobbles(
        &ctx.db,
        other_user,
        RetryScrobblesRequest {
            ids: vec![second_id],
        },
    )
    .await
    .unwrap();
    assert_eq!(other.requeued_count, 0);

    let all_failed = retry_scrobbles(&ctx.db, user, RetryScrobblesRequest { ids: Vec::new() })
        .await
        .unwrap();
    assert_eq!(all_failed.requeued_count, 1);

    let pending = list_scrobble_queue(
        &ctx.db,
        user,
        ListScrobbleQueueRequest {
            limit: 100,
            status: "pending".to_string(),
        },
    )
    .await
    .unwrap();
    assert_eq!(pending.items.len(), 2);
    for item in &pending.items {
        assert_eq!(item.attempts, 0);
        assert!(item.last_error.is_empty());
        assert!(item.next_attempt_at_unix_ms <= Utc::now().timestamp_millis() + 5_000);
    }
}

#[tokio::test]
async fn credential_errors_fail_without_retrying() {
    let Some((_guard, ctx)) = setup().await else {
        return;
    };
    let user = create_user(&ctx.db).await;
    enable_both(&ctx.db, user).await;
    let mock = MockServer::start().await;
    mock.push_lastfm(MockResponse::status(
        200,
        r#"{"error":9,"message":"Invalid session key"}"#,
    ));
    mock.push_listenbrainz(MockResponse::status(401, "invalid token"));

    submit_scrobbles(
        &ctx.db,
        user,
        SubmitScrobblesRequest {
            scrobbles: vec![record("Artist", "Track", "client-perm")],
        },
    )
    .await
    .unwrap();

    let relay = mock.relay(&ctx.db, default_relay_config());
    let counts = relay.process_due_once().await.unwrap();
    assert_eq!((counts.claimed, counts.retried, counts.failed), (2, 0, 2));
    let failed = list_scrobble_queue(
        &ctx.db,
        user,
        ListScrobbleQueueRequest {
            limit: 100,
            status: "failed".to_string(),
        },
    )
    .await
    .unwrap();
    assert_eq!(failed.items.len(), 2);
    assert!(failed.items.iter().all(|item| item.attempts == 1));
}

#[tokio::test]
async fn claimed_rows_are_not_claimed_again_while_leased() {
    let Some((_guard, ctx)) = setup().await else {
        return;
    };
    let user = create_user(&ctx.db).await;
    enable_lastfm(&ctx.db, user).await;
    submit_scrobbles(
        &ctx.db,
        user,
        SubmitScrobblesRequest {
            scrobbles: vec![record("Artist", "Track", "client-lease")],
        },
    )
    .await
    .unwrap();

    // A second worker polling while the first is still delivering must not
    // pick up the same row and send a duplicate scrobble.
    let first = ctx.db.claim_due_scrobbles(10).await.unwrap();
    assert_eq!(first.len(), 1);
    assert!(first[0].next_attempt_at > Utc::now() + chrono::Duration::minutes(10));
    assert!(ctx.db.claim_due_scrobbles(10).await.unwrap().is_empty());
}
