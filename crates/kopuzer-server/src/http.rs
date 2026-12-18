//! Lightweight Axum HTTP server for Kubernetes liveness/readiness probes
//! (`/healthz`, `/readyz`), optional Prometheus metrics (`/metrics`),
//! OAuth browser callback handoff pages (`/oauth/{provider}/callback`), and
//! the static web player (`/`, `/app.js`, `/styles.css`) and management
//! console (`/admin`, `/admin.js`, `/admin.css`).

use std::collections::HashMap;

use axum::extract::{Path, Query, State};
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Form, Router};

use crate::grpc::AppState;

const INDEX_HTML: &str = include_str!("../web/index.html");
const APP_JS: &str = include_str!("../web/app.js");
const STYLES_CSS: &str = include_str!("../web/styles.css");
const ADMIN_HTML: &str = include_str!("../web/admin.html");
const ADMIN_JS: &str = include_str!("../web/admin.js");
const ADMIN_CSS: &str = include_str!("../web/admin.css");
const CONTENT_SECURITY_POLICY: &str = "default-src 'self'; script-src 'self'; style-src 'self'; img-src 'self' data:; media-src 'self' blob:; connect-src 'self' http: https:; object-src 'none'; base-uri 'none'; frame-ancestors 'none'";

pub fn router(state: AppState) -> Router {
    let web_enabled = state.config.web_player_enabled;
    let app = Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics))
        .route("/oauth/{provider}/callback", get(oauth_callback_get))
        .route("/oauth/{provider}/callback", post(oauth_callback_post))
        .with_state(state);
    app.merge(web_assets_router(web_enabled))
}

fn web_assets_router(enabled: bool) -> Router {
    if enabled {
        Router::new()
            .route("/", get(serve_index))
            .route("/app.js", get(serve_app_js))
            .route("/styles.css", get(serve_styles_css))
            .route("/favicon.ico", get(favicon))
            .route("/admin", get(serve_admin))
            .route("/admin/", get(serve_admin))
            .route("/admin.js", get(serve_admin_js))
            .route("/admin.css", get(serve_admin_css))
    } else {
        Router::new()
            .route("/", get(web_not_found))
            .route("/app.js", get(web_not_found))
            .route("/styles.css", get(web_not_found))
            .route("/favicon.ico", get(web_not_found))
            .route("/admin", get(web_not_found))
            .route("/admin/", get(web_not_found))
            .route("/admin.js", get(web_not_found))
            .route("/admin.css", get(web_not_found))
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

async fn serve_index() -> Response {
    static_asset(INDEX_HTML, "text/html; charset=utf-8")
}

async fn serve_app_js() -> Response {
    static_asset(APP_JS, "text/javascript; charset=utf-8")
}

async fn serve_styles_css() -> Response {
    static_asset(STYLES_CSS, "text/css; charset=utf-8")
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

#[cfg(test)]
mod tests {
    use super::*;
    use axum::body::Body;
    use axum::http::Request;
    use tower::ServiceExt;

    async fn get(uri: &str) -> Response {
        web_assets_router(true)
            .oneshot(Request::builder().uri(uri).body(Body::empty()).unwrap())
            .await
            .unwrap()
    }

    #[tokio::test]
    async fn serves_web_player_assets_with_csp() {
        let index = get("/").await;
        assert_eq!(index.status(), StatusCode::OK);
        assert_eq!(
            index.headers().get(header::CONTENT_TYPE).unwrap(),
            "text/html; charset=utf-8"
        );
        assert!(
            index
                .headers()
                .get(header::CONTENT_SECURITY_POLICY)
                .unwrap()
                .to_str()
                .unwrap()
                .contains("script-src 'self'")
        );
        assert_eq!(
            index.headers().get(header::CACHE_CONTROL).unwrap(),
            "no-cache"
        );

        let js = get("/app.js").await;
        assert_eq!(js.status(), StatusCode::OK);
        assert!(
            js.headers()
                .get(header::CONTENT_TYPE)
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("text/javascript")
        );

        let css = get("/styles.css").await;
        assert_eq!(css.status(), StatusCode::OK);
        assert!(
            css.headers()
                .get(header::CONTENT_TYPE)
                .unwrap()
                .to_str()
                .unwrap()
                .starts_with("text/css")
        );

        let favicon = get("/favicon.ico").await;
        assert_eq!(favicon.status(), StatusCode::NO_CONTENT);
    }

    #[tokio::test]
    async fn web_routes_are_404_when_disabled() {
        for uri in [
            "/",
            "/app.js",
            "/styles.css",
            "/favicon.ico",
            "/admin",
            "/admin.js",
            "/admin.css",
        ] {
            let response = web_assets_router(false)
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
        // The console must load its own assets so the CSP allows them.
        assert!(ADMIN_HTML.contains(r#"src="/admin.js""#));
        assert!(ADMIN_HTML.contains(r#"href="/admin.css""#));
        assert!(!ADMIN_HTML.contains("<script>"));
        assert!(!ADMIN_HTML.contains("style="));
    }
}
