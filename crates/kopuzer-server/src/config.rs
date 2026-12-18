use std::net::SocketAddr;
use std::time::Duration;

use anyhow::{Context, Result};

#[derive(Debug, Clone)]
pub struct Config {
    pub grpc_addr: SocketAddr,
    pub http_addr: SocketAddr,
    pub database_url: String,
    pub redis_url: String,
    pub trust_proxy_headers: bool,
    pub jwt: JwtConfig,
    pub rate_limit: RateLimitConfig,
    pub oauth: OAuthConfig,
    pub passkey: PasskeyConfig,
    pub telemetry: TelemetryConfig,
    pub metadata: MetadataConfig,
    pub scrobble: ScrobbleConfig,
}

#[derive(Debug, Clone)]
pub struct JwtConfig {
    pub secret: String,
    pub issuer: String,
    pub access_ttl: Duration,
    pub refresh_ttl: Duration,
}

#[derive(Debug, Clone)]
pub struct RateLimitConfig {
    pub max_login_attempts: u32,
    pub cooldown_secs: u64,
}

#[derive(Debug, Clone, Default)]
pub struct OAuthConfig {
    pub google: Option<GoogleOAuthConfig>,
    pub apple: Option<AppleOAuthConfig>,
    pub facebook: Option<FacebookOAuthConfig>,
}

#[derive(Debug, Clone)]
pub struct GoogleOAuthConfig {
    pub client_id: String,
    pub client_secret: String,
    /// Optional additional allowed client IDs (e.g. Android / iOS native IDs).
    pub extra_client_ids: Vec<String>,
}

#[derive(Debug, Clone)]
pub struct AppleOAuthConfig {
    /// Service ID (web) or Bundle ID (iOS/macOS).
    pub client_id: String,
    pub extra_client_ids: Vec<String>,
    pub team_id: String,
    pub key_id: String,
    /// ES256 PKCS#8 PEM private key from Apple Developer portal.
    pub private_key_pem: String,
}

#[derive(Debug, Clone)]
pub struct FacebookOAuthConfig {
    pub app_id: String,
    pub app_secret: String,
}

#[derive(Debug, Clone)]
pub struct PasskeyConfig {
    pub enabled: bool,
    pub rp_id: String,
    pub rp_origin: String,
    pub rp_name: String,
}

#[derive(Debug, Clone)]
pub struct TelemetryConfig {
    /// Default OFF (`OTEL_ENABLED=false`). When turned on, exports OTLP traces
    /// and metrics so Grafana / Tempo / Prometheus can ingest them.
    pub otel_enabled: bool,
    pub otlp_endpoint: String,
    pub service_name: String,
    pub prometheus_metrics_enabled: bool,
    pub json_logs: bool,
}

#[derive(Debug, Clone)]
pub struct MetadataConfig {
    /// When false, `MetadataService` RPCs return `FAILED_PRECONDITION` and make
    /// no outbound requests to upstream providers.
    pub enabled: bool,
    pub lrclib_base_url: String,
    pub coverart_base_url: String,
    pub musicbrainz_base_url: String,
    pub user_agent: String,
    pub http_timeout: Duration,
    pub positive_ttl: Duration,
    pub negative_ttl: Duration,
}

#[derive(Debug, Clone)]
pub struct ScrobbleConfig {
    /// Spawn the background delivery worker on server startup.
    pub enabled: bool,
    pub lastfm_api_key: String,
    pub lastfm_api_secret: String,
    pub lastfm_base_url: String,
    pub listenbrainz_base_url: String,
    pub retry_base_secs: u64,
    pub retry_max_secs: u64,
    pub max_attempts: u32,
    pub worker_interval_secs: u64,
    pub batch_size: u32,
}

impl Default for ScrobbleConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            lastfm_api_key: String::new(),
            lastfm_api_secret: String::new(),
            lastfm_base_url: "https://ws.audioscrobbler.com/2.0/".to_string(),
            listenbrainz_base_url: "https://api.listenbrainz.org/1/submit-listens".to_string(),
            retry_base_secs: 30,
            retry_max_secs: 6 * 3600,
            max_attempts: 8,
            worker_interval_secs: 15,
            batch_size: 50,
        }
    }
}

impl Config {
    pub fn from_env() -> Result<Self> {
        let grpc_addr: SocketAddr = env_or("KOPUZER_GRPC_ADDR", "0.0.0.0:50051")
            .parse()
            .context("invalid KOPUZER_GRPC_ADDR")?;
        let http_addr: SocketAddr = env_or("KOPUZER_HTTP_ADDR", "0.0.0.0:8080")
            .parse()
            .context("invalid KOPUZER_HTTP_ADDR")?;
        let database_url = std::env::var("DATABASE_URL").context(
            "DATABASE_URL is required (e.g. postgres://kopuzer:kopuzer@localhost:5432/kopuzer)",
        )?;
        let redis_url = env_or("REDIS_URL", "redis://127.0.0.1:6379");

        let jwt_secret = std::env::var("JWT_SECRET")
            .context("JWT_SECRET is required (use at least 32 random bytes)")?;
        if jwt_secret.len() < 32 {
            anyhow::bail!("JWT_SECRET must be at least 32 characters long");
        }

        let google = opt_env("OAUTH_GOOGLE_CLIENT_ID").map(|client_id| GoogleOAuthConfig {
            client_id,
            client_secret: env_or("OAUTH_GOOGLE_CLIENT_SECRET", ""),
            extra_client_ids: csv_env("OAUTH_GOOGLE_EXTRA_CLIENT_IDS"),
        });

        let apple = opt_env("OAUTH_APPLE_CLIENT_ID").map(|client_id| AppleOAuthConfig {
            client_id,
            extra_client_ids: csv_env("OAUTH_APPLE_EXTRA_CLIENT_IDS"),
            team_id: env_or("OAUTH_APPLE_TEAM_ID", ""),
            key_id: env_or("OAUTH_APPLE_KEY_ID", ""),
            private_key_pem: env_or("OAUTH_APPLE_PRIVATE_KEY_PEM", "").replace("\\n", "\n"),
        });

        let facebook = opt_env("OAUTH_FACEBOOK_APP_ID").map(|app_id| FacebookOAuthConfig {
            app_id,
            app_secret: env_or("OAUTH_FACEBOOK_APP_SECRET", ""),
        });

        let otel_enabled = bool_env("OTEL_ENABLED", false);

        Ok(Self {
            grpc_addr,
            http_addr,
            database_url,
            redis_url,
            trust_proxy_headers: bool_env("TRUST_PROXY_HEADERS", true),
            jwt: JwtConfig {
                secret: jwt_secret,
                issuer: env_or("JWT_ISSUER", "kopuzer"),
                access_ttl: Duration::from_secs(u64_env("JWT_ACCESS_TTL_SECS", 900)),
                refresh_ttl: Duration::from_secs(u64_env("JWT_REFRESH_TTL_SECS", 30 * 24 * 3600)),
            },
            rate_limit: RateLimitConfig {
                max_login_attempts: u32_env("RATE_LIMIT_MAX_LOGIN_ATTEMPTS", 3),
                cooldown_secs: u64_env("RATE_LIMIT_COOLDOWN_SECS", 3600),
            },
            oauth: OAuthConfig {
                google,
                apple,
                facebook,
            },
            passkey: PasskeyConfig {
                enabled: bool_env("PASSKEYS_ENABLED", true),
                rp_id: env_or("WEBAUTHN_RP_ID", "localhost"),
                rp_origin: env_or("WEBAUTHN_RP_ORIGIN", "http://localhost:8080"),
                rp_name: env_or("WEBAUTHN_RP_NAME", "Kopuz"),
            },
            telemetry: TelemetryConfig {
                otel_enabled,
                otlp_endpoint: env_or("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:4317"),
                service_name: env_or("OTEL_SERVICE_NAME", "kopuzer"),
                prometheus_metrics_enabled: bool_env("PROMETHEUS_METRICS_ENABLED", otel_enabled),
                json_logs: bool_env("LOG_JSON", false),
            },
            metadata: MetadataConfig {
                enabled: bool_env("METADATA_CACHE_ENABLED", true),
                lrclib_base_url: base_url_env("LRCLIB_BASE_URL", "https://lrclib.net"),
                coverart_base_url: base_url_env("COVERART_BASE_URL", "https://coverartarchive.org"),
                musicbrainz_base_url: base_url_env(
                    "MUSICBRAINZ_BASE_URL",
                    "https://musicbrainz.org",
                ),
                user_agent: env_or(
                    "METADATA_USER_AGENT",
                    "kopuzer/0.1.0 (https://github.com/Kopuz-org/kopuzer)",
                ),
                http_timeout: Duration::from_secs(u64_env("METADATA_HTTP_TIMEOUT_SECS", 10)),
                positive_ttl: Duration::from_secs(u64_env(
                    "METADATA_POSITIVE_TTL_SECS",
                    7 * 24 * 3600,
                )),
                negative_ttl: Duration::from_secs(u64_env("METADATA_NEGATIVE_TTL_SECS", 3600)),
            },
            scrobble: ScrobbleConfig {
                enabled: bool_env("SCROBBLE_RELAY_ENABLED", true),
                lastfm_api_key: env_or("LASTFM_API_KEY", ""),
                lastfm_api_secret: env_or("LASTFM_API_SECRET", ""),
                lastfm_base_url: env_or("LASTFM_BASE_URL", "https://ws.audioscrobbler.com/2.0/"),
                listenbrainz_base_url: env_or(
                    "LISTENBRAINZ_BASE_URL",
                    "https://api.listenbrainz.org/1/submit-listens",
                ),
                retry_base_secs: u64_env("SCROBBLE_RETRY_BASE_SECS", 30),
                retry_max_secs: u64_env("SCROBBLE_RETRY_MAX_SECS", 6 * 3600),
                max_attempts: u32_env("SCROBBLE_MAX_ATTEMPTS", 8).max(1),
                worker_interval_secs: u64_env("SCROBBLE_WORKER_INTERVAL_SECS", 15).max(1),
                batch_size: u32_env("SCROBBLE_BATCH_SIZE", 50).max(1),
            },
        })
    }
}

fn base_url_env(key: &str, default: &str) -> String {
    env_or(key, default).trim_end_matches('/').to_string()
}

fn env_or(key: &str, default: &str) -> String {
    std::env::var(key)
        .ok()
        .filter(|v| !v.trim().is_empty())
        .unwrap_or_else(|| default.to_string())
}

fn opt_env(key: &str) -> Option<String> {
    std::env::var(key).ok().filter(|v| !v.trim().is_empty())
}

fn csv_env(key: &str) -> Vec<String> {
    opt_env(key)
        .map(|raw| {
            raw.split(',')
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .map(str::to_string)
                .collect()
        })
        .unwrap_or_default()
}

fn bool_env(key: &str, default: bool) -> bool {
    match std::env::var(key) {
        Ok(v) => matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        ),
        Err(_) => default,
    }
}

fn u64_env(key: &str, default: u64) -> u64 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(default)
}

fn u32_env(key: &str, default: u32) -> u32 {
    std::env::var(key)
        .ok()
        .and_then(|v| v.trim().parse().ok())
        .unwrap_or(default)
}
