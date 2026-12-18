//! Opt-in plaintext scrobble relay: queue draining, retries with exponential
//! backoff, and delivery clients for Last.fm and ListenBrainz.

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use chrono::{Duration as ChronoDuration, Utc};
use serde_json::{Value, json};
use uuid::Uuid;

use crate::config::ScrobbleConfig;
use crate::db::{Database, ScrobbleQueueRow, ScrobbleSettingsRow};

const BODY_SNIPPET_CHARS: usize = 200;
const HTTP_TIMEOUT_SECS: u64 = 15;

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct ProcessedCounts {
    pub claimed: usize,
    pub sent: usize,
    pub retried: usize,
    pub failed: usize,
}

struct DeliveryError {
    message: String,
    retry_after: Option<Duration>,
    permanent: bool,
}

impl DeliveryError {
    fn retryable(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retry_after: None,
            permanent: false,
        }
    }

    fn with_retry_after(message: impl Into<String>, retry_after: Option<Duration>) -> Self {
        Self {
            message: message.into(),
            retry_after,
            permanent: false,
        }
    }

    /// A response that names a client error: retrying it unchanged cannot
    /// succeed, so it fails at once instead of using up the retry budget.
    fn from_response(message: String, retry_after: Option<Duration>, permanent: bool) -> Self {
        Self {
            message,
            retry_after,
            permanent,
        }
    }

    fn permanent(message: impl Into<String>) -> Self {
        Self {
            message: message.into(),
            retry_after: None,
            permanent: true,
        }
    }
}

#[derive(Clone)]
pub struct ScrobbleRelay {
    db: Database,
    config: Arc<ScrobbleConfig>,
    http: reqwest::Client,
}

impl ScrobbleRelay {
    pub fn new(db: Database, config: impl Into<Arc<ScrobbleConfig>>) -> Result<Self> {
        let config = config.into();
        let http = reqwest::Client::builder()
            .timeout(Duration::from_secs(HTTP_TIMEOUT_SECS))
            .build()
            .context("failed to build scrobble HTTP client")?;
        Ok(Self { db, config, http })
    }

    /// Claim and deliver one batch of due queue rows. Safe to call directly
    /// from tests or a background worker loop.
    pub async fn process_due_once(&self) -> Result<ProcessedCounts> {
        let batch_size = i64::from(self.config.batch_size.max(1));
        let items = self.db.claim_due_scrobbles(batch_size).await?;
        let mut counts = ProcessedCounts {
            claimed: items.len(),
            ..ProcessedCounts::default()
        };
        let mut settings_cache: HashMap<Uuid, Option<ScrobbleSettingsRow>> = HashMap::new();
        let max_attempts = self.config.max_attempts.max(1);

        for item in items {
            let settings = if let Some(cached) = settings_cache.get(&item.user_id) {
                cached.clone()
            } else {
                let loaded = self.db.get_scrobble_settings(item.user_id).await?;
                settings_cache.insert(item.user_id, loaded.clone());
                loaded
            };

            let outcome = match settings.as_ref() {
                Some(settings) => self.deliver(&item, settings).await,
                None => Err(DeliveryError::permanent("scrobble settings not found")),
            };

            match outcome {
                Ok(()) => {
                    self.db.mark_scrobble_sent(item.id).await?;
                    counts.sent += 1;
                }
                Err(error) => {
                    let attempts = item.attempts.max(0) as u32;
                    if error.permanent || attempts >= max_attempts {
                        self.db
                            .mark_scrobble_failed(item.id, &error.message)
                            .await?;
                        counts.failed += 1;
                    } else {
                        let delay = self.retry_delay(attempts, error.retry_after);
                        let next_attempt_at =
                            Utc::now() + ChronoDuration::from_std(delay).unwrap_or_default();
                        self.db
                            .mark_scrobble_retry(item.id, next_attempt_at, &error.message)
                            .await?;
                        counts.retried += 1;
                    }
                }
            }
        }

        Ok(counts)
    }

    fn retry_delay(&self, attempts: u32, retry_after: Option<Duration>) -> Duration {
        let mut delay = retry_backoff(
            attempts,
            self.config.retry_base_secs,
            self.config.retry_max_secs,
        );
        if let Some(retry_after) = retry_after {
            let capped = retry_after.min(Duration::from_secs(self.config.retry_max_secs));
            delay = delay.max(capped);
        }
        delay
    }

    async fn deliver(
        &self,
        item: &ScrobbleQueueRow,
        settings: &ScrobbleSettingsRow,
    ) -> Result<(), DeliveryError> {
        if !settings.enabled {
            return Err(DeliveryError::permanent("scrobble relay is disabled"));
        }
        match item.service.as_str() {
            "lastfm" => {
                if !settings.lastfm_enabled || settings.lastfm_session_key.trim().is_empty() {
                    return Err(DeliveryError::permanent("lastfm relay is not enabled"));
                }
                if self.config.lastfm_api_key.trim().is_empty()
                    || self.config.lastfm_api_secret.trim().is_empty()
                {
                    return Err(DeliveryError::retryable(
                        "LASTFM_API_KEY or LASTFM_API_SECRET is not configured",
                    ));
                }
                self.deliver_lastfm(item, &settings.lastfm_session_key)
                    .await
            }
            "listenbrainz" => {
                if !settings.listenbrainz_enabled || settings.listenbrainz_token.trim().is_empty() {
                    return Err(DeliveryError::permanent(
                        "listenbrainz relay is not enabled",
                    ));
                }
                self.deliver_listenbrainz(item, &settings.listenbrainz_token)
                    .await
            }
            other => Err(DeliveryError::permanent(format!(
                "unknown scrobble service: {other}"
            ))),
        }
    }

    async fn deliver_lastfm(
        &self,
        item: &ScrobbleQueueRow,
        session_key: &str,
    ) -> Result<(), DeliveryError> {
        let mut params = lastfm_scrobble_params(
            &self.config.lastfm_api_key,
            session_key,
            &item.artist,
            &item.track,
            &item.album,
            &item.album_artist,
            item.played_at_unix_ms,
            &item.musicbrainz_recording_id,
        );
        let signature = lastfm_signature(&params, &self.config.lastfm_api_secret);
        params.insert("api_sig".to_string(), signature);
        params.insert("format".to_string(), "json".to_string());

        let response = self
            .http
            .post(&self.config.lastfm_base_url)
            .form(&params)
            .send()
            .await
            .map_err(|error| DeliveryError::retryable(format!("lastfm request failed: {error}")))?;

        let status = response.status();
        let retry_after = parse_retry_after(response.headers());
        let body = response.text().await.unwrap_or_else(|_| String::new());

        if !status.is_success() {
            return Err(DeliveryError::from_response(
                format!(
                    "lastfm returned HTTP {}: {}",
                    status.as_u16(),
                    body_snippet(&body)
                ),
                retry_after,
                http_status_is_permanent(status.as_u16()),
            ));
        }

        let json: Value = serde_json::from_str(&body).map_err(|error| {
            DeliveryError::with_retry_after(
                format!(
                    "lastfm returned invalid JSON ({error}): {}",
                    body_snippet(&body)
                ),
                retry_after,
            )
        })?;

        if let Some(error) = json.get("error") {
            let code = error
                .as_i64()
                .or_else(|| error.as_str().and_then(|raw| raw.parse().ok()))
                .unwrap_or(0);
            let message = json
                .get("message")
                .and_then(Value::as_str)
                .unwrap_or("unknown error");
            return Err(DeliveryError::from_response(
                format!("lastfm error {code}: {message}"),
                retry_after,
                lastfm_error_is_permanent(code),
            ));
        }

        Ok(())
    }

    async fn deliver_listenbrainz(
        &self,
        item: &ScrobbleQueueRow,
        token: &str,
    ) -> Result<(), DeliveryError> {
        let payload = listenbrainz_payload(
            &item.artist,
            &item.track,
            &item.album,
            item.played_at_unix_ms,
            item.duration_ms,
            &item.musicbrainz_recording_id,
            &item.isrc,
        );
        let url = listenbrainz_submit_url(&self.config.listenbrainz_base_url);
        let response = self
            .http
            .post(url)
            .header("Authorization", format!("Token {token}"))
            .json(&payload)
            .send()
            .await
            .map_err(|error| {
                DeliveryError::retryable(format!("listenbrainz request failed: {error}"))
            })?;

        let status = response.status();
        let retry_after = parse_retry_after(response.headers());
        let body = response.text().await.unwrap_or_else(|_| String::new());

        if !status.is_success() {
            return Err(DeliveryError::from_response(
                format!(
                    "listenbrainz returned HTTP {}: {}",
                    status.as_u16(),
                    body_snippet(&body)
                ),
                retry_after,
                http_status_is_permanent(status.as_u16()),
            ));
        }

        Ok(())
    }
}

/// 4xx responses other than 408 (timeout) and 429 (rate limited) mean the
/// request or its credentials are wrong; 5xx and the rest may pass later.
pub fn http_status_is_permanent(status: u16) -> bool {
    (400..500).contains(&status) && status != 408 && status != 429
}

/// Last.fm error codes worth retrying: 8 operation failed, 11 service
/// offline, 16 temporary error, 29 rate limit exceeded. Every other code
/// (invalid session key, invalid API key, bad parameters, suspended key)
/// fails the same way on every attempt.
pub fn lastfm_error_is_permanent(code: i64) -> bool {
    !matches!(code, 8 | 11 | 16 | 29)
}

/// Exponential backoff starting at `base_secs` for attempt 1 and capped at
/// `max_secs`.
pub fn retry_backoff(attempts: u32, base_secs: u64, max_secs: u64) -> Duration {
    let exponent = attempts.saturating_sub(1).min(31);
    let factor = 1u64.checked_shl(exponent).unwrap_or(u64::MAX);
    let secs = base_secs.saturating_mul(factor).min(max_secs);
    Duration::from_secs(secs)
}

/// Last.fm `api_sig`: MD5 of sorted `name + value` pairs followed by the API
/// secret. `format` and `callback` never participate in the signature.
pub fn lastfm_signature(params: &BTreeMap<String, String>, api_secret: &str) -> String {
    let mut input = String::new();
    for (key, value) in params {
        if key == "format" || key == "callback" {
            continue;
        }
        input.push_str(key);
        input.push_str(value);
    }
    input.push_str(api_secret);
    format!("{:x}", md5::compute(input.as_bytes()))
}

#[allow(clippy::too_many_arguments)]
pub fn lastfm_scrobble_params(
    api_key: &str,
    session_key: &str,
    artist: &str,
    track: &str,
    album: &str,
    album_artist: &str,
    played_at_unix_ms: i64,
    recording_mbid: &str,
) -> BTreeMap<String, String> {
    let mut params = BTreeMap::new();
    params.insert("method".to_string(), "track.scrobble".to_string());
    params.insert("api_key".to_string(), api_key.to_string());
    params.insert("sk".to_string(), session_key.to_string());
    params.insert("artist".to_string(), artist.to_string());
    params.insert("track".to_string(), track.to_string());
    params.insert(
        "timestamp".to_string(),
        (played_at_unix_ms / 1000).to_string(),
    );
    if !album.is_empty() {
        params.insert("album".to_string(), album.to_string());
    }
    if !album_artist.is_empty() {
        params.insert("albumArtist".to_string(), album_artist.to_string());
    }
    if !recording_mbid.is_empty() {
        params.insert("mbid".to_string(), recording_mbid.to_string());
    }
    params
}

#[allow(clippy::too_many_arguments)]
pub fn listenbrainz_payload(
    artist: &str,
    track: &str,
    album: &str,
    played_at_unix_ms: i64,
    duration_ms: i64,
    recording_mbid: &str,
    isrc: &str,
) -> Value {
    json!({
        "listen_type": "import",
        "payload": [{
            "listened_at": played_at_unix_ms / 1000,
            "track_metadata": {
                "artist_name": artist,
                "track_name": track,
                "release_name": album,
                "additional_info": {
                    "recording_mbid": recording_mbid,
                    "isrc": isrc,
                    "duration_ms": duration_ms,
                    "media_player": "Kopuz"
                }
            }
        }]
    })
}

fn listenbrainz_submit_url(base: &str) -> String {
    let trimmed = base.trim_end_matches('/');
    if trimmed.ends_with("/1/submit-listens") {
        trimmed.to_string()
    } else {
        format!("{trimmed}/1/submit-listens")
    }
}

fn parse_retry_after(headers: &reqwest::header::HeaderMap) -> Option<Duration> {
    let raw = headers
        .get(reqwest::header::RETRY_AFTER)?
        .to_str()
        .ok()?
        .trim();
    raw.parse::<u64>().ok().map(Duration::from_secs)
}

fn body_snippet(body: &str) -> String {
    let trimmed = body.trim();
    if trimmed.chars().count() <= BODY_SNIPPET_CHARS {
        return trimmed.to_string();
    }
    let snippet: String = trimmed.chars().take(BODY_SNIPPET_CHARS).collect();
    format!("{snippet}...")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn client_errors_are_permanent_and_transient_ones_retry() {
        for status in [400, 401, 403, 404, 422] {
            assert!(http_status_is_permanent(status), "{status}");
        }
        for status in [408, 429, 500, 502, 503] {
            assert!(!http_status_is_permanent(status), "{status}");
        }
        for code in [4, 6, 9, 10, 13, 26] {
            assert!(lastfm_error_is_permanent(code), "{code}");
        }
        for code in [8, 11, 16, 29] {
            assert!(!lastfm_error_is_permanent(code), "{code}");
        }
    }

    #[test]
    fn lastfm_signature_matches_known_md5() {
        let mut params = BTreeMap::new();
        params.insert("method".to_string(), "track.scrobble".to_string());
        params.insert("api_key".to_string(), "key".to_string());
        params.insert("sk".to_string(), "session".to_string());
        params.insert("artist".to_string(), "Artist".to_string());
        params.insert("track".to_string(), "Track".to_string());
        params.insert("timestamp".to_string(), "1000".to_string());
        // MD5("api_keykeyartistArtistmethodtrack.scrobblesksessiontimestamp1000trackTracksecret")
        // computed independently with md5sum for this exact input.
        let expected = "9f02634f5a39105963718e0fd80f47e2";
        assert_eq!(lastfm_signature(&params, "secret"), expected);
    }

    #[test]
    fn lastfm_signature_ignores_format_and_callback() {
        let mut params = BTreeMap::new();
        params.insert("artist".to_string(), "A".to_string());
        params.insert("track".to_string(), "T".to_string());
        let base = lastfm_signature(&params, "s");
        params.insert("format".to_string(), "json".to_string());
        params.insert("callback".to_string(), "cb".to_string());
        assert_eq!(lastfm_signature(&params, "s"), base);
    }

    #[test]
    fn lastfm_params_include_optional_fields_only_when_present() {
        let params = lastfm_scrobble_params(
            "key",
            "sk",
            "Artist",
            "Track",
            "",
            "Album Artist",
            1_700_000_000_999,
            "mbid-1",
        );
        assert_eq!(
            params.get("method").map(String::as_str),
            Some("track.scrobble")
        );
        assert_eq!(
            params.get("timestamp").map(String::as_str),
            Some("1700000000")
        );
        assert_eq!(
            params.get("albumArtist").map(String::as_str),
            Some("Album Artist")
        );
        assert_eq!(params.get("mbid").map(String::as_str), Some("mbid-1"));
        assert!(!params.contains_key("album"));
    }

    #[test]
    fn listenbrainz_payload_matches_api_shape() {
        let payload = listenbrainz_payload(
            "Artist",
            "Track",
            "Album",
            1_700_000_000_250,
            180_000,
            "mbid-1",
            "USRC17607839",
        );
        assert_eq!(payload["listen_type"], "import");
        assert_eq!(payload["payload"][0]["listened_at"], 1_700_000_000i64);
        let meta = &payload["payload"][0]["track_metadata"];
        assert_eq!(meta["artist_name"], "Artist");
        assert_eq!(meta["track_name"], "Track");
        assert_eq!(meta["release_name"], "Album");
        assert_eq!(meta["additional_info"]["recording_mbid"], "mbid-1");
        assert_eq!(meta["additional_info"]["isrc"], "USRC17607839");
        assert_eq!(meta["additional_info"]["duration_ms"], 180_000);
        assert_eq!(meta["additional_info"]["media_player"], "Kopuz");
    }

    #[test]
    fn listenbrainz_url_accepts_base_or_full_endpoint() {
        assert_eq!(
            listenbrainz_submit_url("https://api.listenbrainz.org"),
            "https://api.listenbrainz.org/1/submit-listens"
        );
        assert_eq!(
            listenbrainz_submit_url("https://example.test/1/submit-listens"),
            "https://example.test/1/submit-listens"
        );
    }

    #[test]
    fn backoff_doubles_and_caps() {
        assert_eq!(retry_backoff(1, 30, 21600), Duration::from_secs(30));
        assert_eq!(retry_backoff(2, 30, 21600), Duration::from_secs(60));
        assert_eq!(retry_backoff(3, 30, 21600), Duration::from_secs(120));
        assert_eq!(retry_backoff(20, 30, 21600), Duration::from_secs(21600));
    }
}
