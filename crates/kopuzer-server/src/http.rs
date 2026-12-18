//! Lightweight Axum HTTP server for Kubernetes liveness/readiness probes
//! (`/healthz`, `/readyz`), optional Prometheus metrics (`/metrics`),
//! OAuth browser callback handoff pages (`/oauth/{provider}/callback`), and
//! the versioned hosted music API (`/api/v1/hosted/...`).

use std::collections::HashMap;

use axum::extract::{Path, Query, State};
use axum::http::{StatusCode, header};
use axum::response::{Html, IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Form, Router};

use crate::grpc::AppState;

pub fn router(state: AppState) -> Router {
    Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(readyz))
        .route("/metrics", get(metrics))
        .route("/oauth/{provider}/callback", get(oauth_callback_get))
        .route("/oauth/{provider}/callback", post(oauth_callback_post))
        .merge(crate::hosted::router())
        .with_state(state)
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
