//! Lightweight Axum HTTP server for Kubernetes liveness/readiness probes
//! (`/healthz`, `/readyz`), optional Prometheus metrics (`/metrics`),
//! OAuth browser callback handoff pages (`/oauth/{provider}/callback`),
//! public playlist share handoff pages (`/s/playlists/{token}`), public
//! listening stats recap share pages (`/recap/{token}`), the versioned hosted
//! music API (`/api/v1/hosted/...`), the GPUI web player (`/`, `/player/*`) and the
//! management console (`/admin`, `/admin.js`, `/admin.css`).

use std::collections::HashMap;
use std::sync::Arc;

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Form, Router};

use crate::grpc::AppState;
use crate::stats::{RecapSnapshot, render_recap_html, render_recap_svg};
use crate::web_player::Bundle;

const ADMIN_HTML: &str = include_str!("../web/admin.html");
const ADMIN_JS: &str = include_str!("../web/admin.js");
const ADMIN_CSS: &str = include_str!("../web/admin.css");
/// The console uses the player's Inter, so both pages read as one product.
const ADMIN_FONTS: [(&str, &[u8]); 4] = [
    (
        "Inter-Regular.ttf",
        include_bytes!("../../kopuzer-web/assets/fonts/Inter-Regular.ttf"),
    ),
    (
        "Inter-Medium.ttf",
        include_bytes!("../../kopuzer-web/assets/fonts/Inter-Medium.ttf"),
    ),
    (
        "Inter-SemiBold.ttf",
        include_bytes!("../../kopuzer-web/assets/fonts/Inter-SemiBold.ttf"),
    ),
    (
        "Inter-Bold.ttf",
        include_bytes!("../../kopuzer-web/assets/fonts/Inter-Bold.ttf"),
    ),
];
const CONTENT_SECURITY_POLICY: &str = "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; media-src 'self' blob:; connect-src 'self' http: https:; object-src 'none'; base-uri 'none'; frame-ancestors 'none'";

pub fn router(state: AppState) -> Router {
    let web_enabled = state.config.web_player_enabled;
    let bundle = if web_enabled {
        let dir = &state.config.web_player_dir;
        let bundle = Bundle::load(dir);
        if bundle.is_none() {
            tracing::warn!(dir = %dir.display(), "web player is not built; `/` explains how to build it");
        }
        bundle
    } else {
        None
    };
    let app = Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics))
        .route("/oauth/{provider}/callback", get(oauth_callback_get))
        .route("/oauth/{provider}/callback", post(oauth_callback_post))
        .route("/recap/{file}", get(recap_public))
        .route("/s/playlists/{token}", get(playlist_share_page))
        .merge(crate::hosted::router())
        .with_state(state);
    app.merge(web_assets_router(web_enabled, bundle))
}

fn web_assets_router(enabled: bool, bundle: Option<Arc<Bundle>>) -> Router {
    if enabled {
        let index_bundle = bundle.clone();
        Router::new()
            .route(
                "/",
                get(move |headers: HeaderMap| async move {
                    match index_bundle {
                        Some(bundle) => bundle.serve("index.html", &headers),
                        None => crate::web_player::not_built(),
                    }
                }),
            )
            .route(
                "/player/{file}",
                get(
                    move |Path(file): Path<String>, headers: HeaderMap| async move {
                        match bundle {
                            Some(bundle) => bundle.serve(&format!("player/{file}"), &headers),
                            None => web_not_found().await,
                        }
                    },
                ),
            )
            .route("/favicon.ico", get(favicon))
            .route("/admin", get(serve_admin))
            .route("/admin/", get(serve_admin))
            .route("/admin.js", get(serve_admin_js))
            .route("/admin.css", get(serve_admin_css))
            .route("/admin/fonts/{file}", get(serve_admin_font))
    } else {
        Router::new()
            .route("/", get(web_not_found))
            .route("/player/{file}", get(web_not_found))
            .route("/favicon.ico", get(web_not_found))
            .route("/admin", get(web_not_found))
            .route("/admin/", get(web_not_found))
            .route("/admin.js", get(web_not_found))
            .route("/admin.css", get(web_not_found))
            .route("/admin/fonts/{file}", get(web_not_found))
    }
}

fn static_asset(body: &'static str, content_type: &'static str) -> Response {
    let mut headers = HeaderMap::new();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-cache"));
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        header::CONTENT_SECURITY_POLICY,
        HeaderValue::from_static(CONTENT_SECURITY_POLICY),
    );
    (headers, body).into_response()
}

async fn serve_admin() -> Response {
    static_asset(ADMIN_HTML, "text/html; charset=utf-8")
}

async fn serve_admin_js() -> Response {
    static_asset(ADMIN_JS, "text/javascript; charset=utf-8")
}

async fn serve_admin_css() -> Response {
    static_asset(ADMIN_CSS, "text/css; charset=utf-8")
}

async fn serve_admin_font(Path(file): Path<String>) -> Response {
    match ADMIN_FONTS.iter().find(|(name, _)| *name == file) {
        Some((_, bytes)) => (
            [
                (header::CONTENT_TYPE, "font/ttf"),
                (header::CACHE_CONTROL, "public, max-age=604800"),
                (header::X_CONTENT_TYPE_OPTIONS, "nosniff"),
            ],
            *bytes,
        )
            .into_response(),
        None => (StatusCode::NOT_FOUND, "not found").into_response(),
    }
}

async fn favicon() -> Response {
    (
        StatusCode::NO_CONTENT,
        [(header::CACHE_CONTROL, "no-cache")],
    )
        .into_response()
}

async fn web_not_found() -> Response {
    (StatusCode::NOT_FOUND, "web player disabled").into_response()
}

async fn healthz() -> &'static str {
    "ok"
}

async fn readyz(State(state): State<AppState>) -> Response {
    let db_ok = state.db.ping().await.is_ok();
    let redis_ok = state.redis.ping().await.is_ok();
    if db_ok && redis_ok {
        (StatusCode::OK, "ready").into_response()
    } else {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            format!("not ready (postgres={db_ok}, redis={redis_ok})"),
        )
            .into_response()
    }
}

async fn metrics(State(state): State<AppState>) -> Response {
    if !state.config.telemetry.prometheus_metrics_enabled {
        return (
            StatusCode::NOT_FOUND,
            "metrics disabled (set PROMETHEUS_METRICS_ENABLED=true or OTEL_ENABLED=true)",
        )
            .into_response();
    }
    match state.metrics.render_prometheus() {
        Ok(body) => (
            StatusCode::OK,
            [(
                header::CONTENT_TYPE,
                "text/plain; version=0.0.4; charset=utf-8",
            )],
            body,
        )
            .into_response(),
        Err(error) => (
            StatusCode::INTERNAL_SERVER_ERROR,
            format!("metrics encode error: {error}"),
        )
            .into_response(),
    }
}

/// Serves public recap shares at `/recap/{token}` (HTML) and
/// `/recap/{token}.svg` (SVG card). Missing or expired tokens return 404.
async fn recap_public(State(state): State<AppState>, Path(file): Path<String>) -> Response {
    let (token, is_svg) = match file.strip_suffix(".svg") {
        Some(token) => (token, true),
        None => (file.as_str(), false),
    };
    if token.is_empty() || token.len() > 256 {
        return recap_not_found();
    }
    let share = match state.db.get_active_recap_share(token).await {
        Ok(Some(share)) => share,
        Ok(None) => return recap_not_found(),
        Err(error) => {
            tracing::error!(%error, "failed to load recap share");
            return (StatusCode::INTERNAL_SERVER_ERROR, "recap unavailable").into_response();
        }
    };
    let snapshot: RecapSnapshot = match serde_json::from_value(share.snapshot) {
        Ok(snapshot) => snapshot,
        Err(error) => {
            tracing::error!(%error, token = %share.token, "invalid recap share snapshot");
            return (StatusCode::INTERNAL_SERVER_ERROR, "recap unavailable").into_response();
        }
    };
    if is_svg {
        recap_response(
            "image/svg+xml; charset=utf-8",
            "default-src 'none'",
            render_recap_svg(&snapshot),
        )
    } else {
        recap_response(
            "text/html; charset=utf-8",
            "default-src 'none'; style-src 'unsafe-inline'",
            render_recap_html(&snapshot),
        )
    }
}

fn recap_response(content_type: &'static str, csp: &'static str, body: String) -> Response {
    let mut headers = HeaderMap::new();
    headers.insert(header::CONTENT_TYPE, HeaderValue::from_static(content_type));
    headers.insert(header::CACHE_CONTROL, HeaderValue::from_static("no-store"));
    headers.insert(
        header::X_CONTENT_TYPE_OPTIONS,
        HeaderValue::from_static("nosniff"),
    );
    headers.insert(
        axum::http::HeaderName::from_static("content-security-policy"),
        HeaderValue::from_static(csp),
    );
    (StatusCode::OK, headers, body).into_response()
}

fn recap_not_found() -> Response {
    (StatusCode::NOT_FOUND, "recap not found").into_response()
}

/// Deep-links OAuth callback parameters (`code`, `state`, `error`) back into
/// the Kopuz desktop/mobile app (`kopuz://auth/callback?...`).
async fn oauth_callback_get(
    Path(provider): Path<String>,
    Query(params): Query<HashMap<String, String>>,
) -> Html<String> {
    render_oauth_handoff(&provider, &params)
}

/// Apple Sign-In uses `response_mode=form_post`, so accept POST form bodies too.
async fn oauth_callback_post(
    Path(provider): Path<String>,
    Form(params): Form<HashMap<String, String>>,
) -> Html<String> {
    render_oauth_handoff(&provider, &params)
}

fn render_oauth_handoff(provider: &str, params: &HashMap<String, String>) -> Html<String> {
    let mut deep_link =
        url::Url::parse("kopuz://auth/callback").expect("valid constant deep-link URL");
    {
        let mut q = deep_link.query_pairs_mut();
        q.append_pair("provider", provider);
        for key in ["code", "state", "error", "error_description", "user"] {
            if let Some(val) = params.get(key) {
                q.append_pair(key, val);
            }
        }
    }
    let href = deep_link.as_str().replace('"', "&quot;");
    Html(format!(
        r#"<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta http-equiv="refresh" content="0;url={href}" />
  <title>Kopuz Sign-In</title>
</head>
<body style="font-family:sans-serif;background:#0e0e11;color:#f5f5f7;display:grid;place-items:center;min-height:100vh;margin:0">
  <main style="text-align:center">
    <h2>Returning to Kopuz...</h2>
    <p><a href="{href}" style="color:#8b5cf6">Open Kopuz</a></p>
  </main>
</body>
</html>"#
    ))
}

/// Public handoff page for an opaque encrypted playlist share. The share
/// title comes from the database and is HTML-escaped. Any URL fragment on this
/// page (for example a client-side decryption key) is preserved and appended
/// to the `kopuz://` deep link by the inline script without hitting the server.
async fn playlist_share_page(State(state): State<AppState>, Path(token): Path<String>) -> Response {
    let token = token.trim();
    match state.db.get_active_playlist_share(token).await {
        Ok(Some(share)) => {
            Html(render_playlist_share_page(&share.title, &share.token)).into_response()
        }
        Ok(None) => (StatusCode::NOT_FOUND, Html(render_playlist_share_missing())).into_response(),
        Err(error) => {
            tracing::warn!(%error, "failed to load playlist share");
            (
                StatusCode::INTERNAL_SERVER_ERROR,
                Html(render_playlist_share_missing()),
            )
                .into_response()
        }
    }
}

fn escape_html(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(ch),
        }
    }
    out
}

fn render_playlist_share_page(title: &str, token: &str) -> String {
    let mut deep_link =
        url::Url::parse("kopuz://playlist/share").expect("valid constant deep-link URL");
    deep_link.query_pairs_mut().append_pair("token", token);
    let href = escape_html(deep_link.as_str());
    let title = escape_html(title);
    format!(
        r##"<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>{title} - Kopuz Playlist</title>
</head>
<body style="font-family:sans-serif;background:#0e0e11;color:#f5f5f7;display:grid;place-items:center;min-height:100vh;margin:0">
  <main style="max-width:32rem;padding:2rem;text-align:center">
    <p style="color:#a1a1aa;margin:0 0 0.5rem">Shared Kopuz playlist</p>
    <h1 style="margin:0 0 1.5rem">{title}</h1>
    <p><a id="open-kopuz" href="{href}" style="color:#8b5cf6">Open in Kopuz</a></p>
    <p style="color:#a1a1aa;font-size:0.9rem">The playlist payload is encrypted end to end. A decryption key in the link fragment stays on this device and is only passed to Kopuz.</p>
  </main>
  <script>
    (function () {{
      var link = document.getElementById("open-kopuz");
      if (link && window.location.hash) {{
        link.href = link.href.split("#")[0] + window.location.hash;
      }}
    }})();
  </script>
</body>
</html>"##
    )
}

fn render_playlist_share_missing() -> String {
    r#"<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1" />
  <title>Playlist Share Not Found - Kopuz</title>
</head>
<body style="font-family:sans-serif;background:#0e0e11;color:#f5f5f7;display:grid;place-items:center;min-height:100vh;margin:0">
  <main style="max-width:32rem;padding:2rem;text-align:center">
    <h1>Playlist share not found</h1>
    <p style="color:#a1a1aa">This link may have been revoked or expired.</p>
  </main>
</body>
</html>"#
        .to_string()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::net::SocketAddr;

    use axum::body::Body;
    use axum::http::Request;
    use chrono::{DateTime, Duration, Utc};
    use kopuzer_proto::v1::stats_service_server::StatsService;
    use kopuzer_proto::v1::{
        CreateRecapShareRequest, DeleteRecapShareRequest, ListenInput, RecordListensRequest,
        UpdateStatsSettingsRequest,
    };
    use tokio::net::TcpListener;
    use uuid::Uuid;

    use tower::ServiceExt;

    use crate::db::tests::{test_db, test_user};
    use crate::db::{Database, NewRecapShare};
    use crate::grpc::stats::StatsGrpc;
    use crate::grpc::test_support::{authed_request, test_state};

    async fn spawn_router(state: AppState) -> SocketAddr {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let app = router(state);
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        addr
    }

    async fn enable_and_record(db: &Database, state: &AppState, grpc: &StatsGrpc, user: Uuid) {
        grpc.update_settings(authed_request(
            state,
            user,
            UpdateStatsSettingsRequest {
                enabled: true,
                purge_existing: false,
            },
        ))
        .await
        .unwrap();
        let played = DateTime::parse_from_rfc3339("2026-05-10T12:00:00Z")
            .unwrap()
            .with_timezone(&Utc);
        grpc.record_listens(authed_request(
            state,
            user,
            RecordListensRequest {
                listens: vec![
                    ListenInput {
                        source: "spotify".into(),
                        track_key: "track-1".into(),
                        title: r#"<script>alert("title")</script>"#.into(),
                        artist: r#"Artist & "Co""#.into(),
                        album: "Album <One>".into(),
                        duration_ms: 120_000,
                        played_at_unix_ms: played.timestamp_millis(),
                        recording_id: String::new(),
                        isrc: String::new(),
                        client_id: "c1".into(),
                    },
                    ListenInput {
                        source: "spotify".into(),
                        track_key: "track-2".into(),
                        title: "<img src=x onerror=alert(1)>".into(),
                        artist: "Artist & \"Co\"".into(),
                        album: "Album <One>".into(),
                        duration_ms: 60_000,
                        played_at_unix_ms: played.timestamp_millis(),
                        recording_id: String::new(),
                        isrc: String::new(),
                        client_id: "c2".into(),
                    },
                ],
            },
        ))
        .await
        .unwrap();
        let _ = db;
    }

    #[tokio::test]
    async fn public_recap_pages_render_escape_and_404_when_missing() {
        let Some(db) = test_db().await else { return };
        let email = format!("private-{}@test.invalid", Uuid::new_v4());
        let user = db
            .create_user_with_password(&email, "x", "")
            .await
            .unwrap()
            .id;
        let state = test_state(db.clone());
        let grpc = StatsGrpc::new(state.clone());
        enable_and_record(&db, &state, &grpc, user).await;

        let share = grpc
            .create_recap_share(authed_request(
                &state,
                user,
                CreateRecapShareRequest {
                    period: "month".into(),
                    anchor: "2026-05".into(),
                    utc_offset_minutes: 0,
                },
            ))
            .await
            .unwrap()
            .into_inner();

        let addr = spawn_router(state.clone()).await;
        let client = reqwest::Client::new();

        let html = client
            .get(format!("http://{addr}{}", share.url_path))
            .send()
            .await
            .unwrap();
        assert_eq!(html.status(), reqwest::StatusCode::OK);
        assert_eq!(
            html.headers().get(reqwest::header::CACHE_CONTROL).unwrap(),
            "no-store"
        );
        assert!(
            html.headers()
                .get(reqwest::header::CONTENT_TYPE)
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("text/html")
        );
        let html_body = html.text().await.unwrap();
        assert!(html_body.contains("<svg"));
        assert!(html_body.contains("&lt;script&gt;alert(&quot;title&quot;)&lt;/script&gt;"));
        assert!(html_body.contains("&lt;img src=x onerror=alert(1)&gt;"));
        assert!(html_body.contains("Artist &amp; &quot;Co&quot;"));
        assert!(html_body.contains("Album &lt;One&gt;"));
        assert!(!html_body.contains("<script>"));
        assert!(!html_body.contains("<img"));
        assert!(!html_body.contains(&email));
        assert!(html_body.contains("Plays"));
        assert!(html_body.contains("2026-05 recap"));

        let svg = client
            .get(format!("http://{addr}{}.svg", share.url_path))
            .send()
            .await
            .unwrap();
        assert_eq!(svg.status(), reqwest::StatusCode::OK);
        assert_eq!(
            svg.headers().get(reqwest::header::CONTENT_TYPE).unwrap(),
            "image/svg+xml; charset=utf-8"
        );
        assert_eq!(
            svg.headers().get(reqwest::header::CACHE_CONTROL).unwrap(),
            "no-store"
        );
        let svg_body = svg.text().await.unwrap();
        assert!(svg_body.starts_with("<svg"));
        assert!(svg_body.contains("&lt;script&gt;alert(&quot;title&quot;)&lt;/script&gt;"));
        assert!(svg_body.contains("&lt;img src=x onerror=alert(1)&gt;"));
        assert!(!svg_body.contains("<script>"));
        assert!(!svg_body.contains("<img"));
        assert!(!svg_body.contains(&email));

        let missing = client
            .get(format!("http://{addr}/recap/does-not-exist"))
            .send()
            .await
            .unwrap();
        assert_eq!(missing.status(), reqwest::StatusCode::NOT_FOUND);
        let missing_svg = client
            .get(format!("http://{addr}/recap/does-not-exist.svg"))
            .send()
            .await
            .unwrap();
        assert_eq!(missing_svg.status(), reqwest::StatusCode::NOT_FOUND);

        // Deleting the share removes public access.
        grpc.delete_recap_share(authed_request(
            &state,
            user,
            DeleteRecapShareRequest {
                token: share.token.clone(),
            },
        ))
        .await
        .unwrap();
        let deleted = client
            .get(format!("http://{addr}{}", share.url_path))
            .send()
            .await
            .unwrap();
        assert_eq!(deleted.status(), reqwest::StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn expired_recap_share_returns_404() {
        let Some(db) = test_db().await else { return };
        let user = test_user(&db).await;
        let snapshot = RecapSnapshot {
            period: "month".into(),
            anchor: "2026-05".into(),
            enabled: true,
            ..Default::default()
        };
        let token = format!("expired-{}", Uuid::new_v4());
        let snapshot_json = serde_json::to_value(&snapshot).unwrap();
        db.create_recap_share(
            &NewRecapShare {
                user_id: user,
                token: &token,
                period: "month",
                anchor: "2026-05",
                utc_offset_minutes: 0,
                snapshot: &snapshot_json,
                expires_at: Utc::now() - Duration::seconds(5),
            },
            50,
        )
        .await
        .unwrap();

        let state = test_state(db);
        let addr = spawn_router(state).await;
        let response = reqwest::Client::new()
            .get(format!("http://{addr}/recap/{token}"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::NOT_FOUND);
        let response = reqwest::Client::new()
            .get(format!("http://{addr}/recap/{token}.svg"))
            .send()
            .await
            .unwrap();
        assert_eq!(response.status(), reqwest::StatusCode::NOT_FOUND);
    }

    #[test]
    fn html_escaping_neutralizes_markup() {
        assert_eq!(
            escape_html("Tom & Jerry <script>\"x\"</script> 'y'"),
            "Tom &amp; Jerry &lt;script&gt;&quot;x&quot;&lt;/script&gt; &#39;y&#39;"
        );
    }

    #[test]
    fn playlist_share_page_escapes_title_and_preserves_fragment_client_side() {
        let page = render_playlist_share_page("<b>My & Playlist</b>", "abc_DEF-123");
        assert!(page.contains("&lt;b&gt;My &amp; Playlist&lt;/b&gt;"));
        assert!(!page.contains("<b>My & Playlist</b>"));
        assert!(page.contains("kopuz://playlist/share?token=abc_DEF-123"));
        assert!(page.contains("window.location.hash"));
    }

    async fn get(uri: &str) -> Response {
        web_assets_router(true, None)
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn explains_an_unbuilt_web_player() {
        let index = get("/").await;
        assert_eq!(index.status(), StatusCode::OK);
        assert_eq!(
            index.headers().get(header::CONTENT_TYPE).unwrap(),
            "text/html; charset=utf-8"
        );
        let body = axum::body::to_bytes(index.into_body(), usize::MAX)
            .await
            .unwrap();
        assert!(String::from_utf8_lossy(&body).contains("build-web.sh"));

        assert_eq!(
            get("/player/kopuzer_web_bg.wasm").await.status(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(get("/favicon.ico").await.status(), StatusCode::NO_CONTENT);
        assert_eq!(get("/app.js").await.status(), StatusCode::NOT_FOUND);
    }

    #[tokio::test]
    async fn web_routes_are_404_when_disabled() {
        for uri in [
            "/",
            "/player/boot.js",
            "/favicon.ico",
            "/admin",
            "/admin.js",
            "/admin.css",
        ] {
            let response = web_assets_router(false, None)
                .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
                .await
                .unwrap();
            assert_eq!(response.status(), StatusCode::NOT_FOUND, "{uri}");
        }
    }

    #[tokio::test]
    async fn serves_management_console_with_csp() {
        for (uri, content_type) in [
            ("/admin", "text/html"),
            ("/admin/", "text/html"),
            ("/admin.js", "text/javascript"),
            ("/admin.css", "text/css"),
        ] {
            let response = get(uri).await;
            assert_eq!(response.status(), StatusCode::OK, "{uri}");
            let headers = response.headers();
            assert!(
                headers
                    .get(header::CONTENT_TYPE)
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .starts_with(content_type),
                "{uri}"
            );
            assert!(
                headers
                    .get(header::CONTENT_SECURITY_POLICY)
                    .unwrap()
                    .to_str()
                    .unwrap()
                    .contains("script-src 'self'"),
                "{uri}"
            );
        }
        let font = get("/admin/fonts/Inter-Regular.ttf").await;
        assert_eq!(font.status(), StatusCode::OK);
        assert_eq!(
            font.headers().get(header::CONTENT_TYPE).unwrap(),
            "font/ttf"
        );
        assert_eq!(
            get("/admin/fonts/../admin.js").await.status(),
            StatusCode::NOT_FOUND
        );
        assert_eq!(
            get("/admin/fonts/nope.ttf").await.status(),
            StatusCode::NOT_FOUND
        );

        // The console must load its own assets so the CSP allows them.
        assert!(ADMIN_HTML.contains(r#"src="/admin.js""#));
        assert!(ADMIN_HTML.contains(r#"href="/admin.css""#));
        assert!(!ADMIN_HTML.contains("<script>"));
        assert!(!ADMIN_HTML.contains("style="));
    }
}
