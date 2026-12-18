//! Lightweight Axum HTTP server for Kubernetes liveness/readiness probes
//! (`/healthz`, `/readyz`), optional Prometheus metrics (`/metrics`),
//! OAuth browser callback handoff pages (`/oauth/{provider}/callback`), and
//! public playlist share handoff pages (`/s/playlists/{token}`).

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
        .route("/s/playlists/{token}", get(playlist_share_page))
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
}
