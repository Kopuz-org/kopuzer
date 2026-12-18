use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::time::Duration;

use anyhow::{Context, Result, bail};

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
    pub locker: LockerConfig,
    pub family: FamilyConfig,
    pub telemetry: TelemetryConfig,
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

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LockerStorageBackend {
    Local,
    S3,
}

#[derive(Debug, Clone)]
pub struct LockerS3Config {
    pub endpoint: String,
    pub bucket: String,
    pub region: String,
    pub access_key: String,
    pub secret_key: String,
    pub path_style: bool,
}

#[derive(Debug, Clone)]
pub struct LockerConfig {
    pub backend: LockerStorageBackend,
    pub data_dir: PathBuf,
    pub tmp_dir: PathBuf,
    pub max_track_bytes: u64,
    pub quota_bytes: u64,
    pub s3: Option<LockerS3Config>,
    pub transcode: TranscodeConfig,
}

#[derive(Debug, Clone)]
pub struct TranscodeConfig {
    pub enabled: bool,
    pub ffmpeg_path: String,
    pub cache_dir: PathBuf,
    pub cache_max_bytes: u64,
    pub timeout: Duration,
    /// ffmpeg jobs allowed at once. Each job also holds one database
    /// connection for its whole run, so this bounds both CPU and pool use.
    pub max_concurrent: usize,
}

impl TranscodeConfig {
    fn from_lookup(lookup: impl Fn(&str) -> Option<String>, data_dir: &Path) -> Result<Self> {
        let enabled = bool_lookup(&lookup, "TRANSCODE_ENABLED", true);
        let ffmpeg_path = lookup("FFMPEG_PATH")
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .unwrap_or_else(|| "ffmpeg".to_string());
        let cache_dir = lookup("TRANSCODE_CACHE_DIR")
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| data_dir.join("transcodes"));
        let cache_max_bytes = parse_u64_lookup(
            &lookup,
            "TRANSCODE_CACHE_MAX_BYTES",
            10 * 1024 * 1024 * 1024,
        )?;
        if cache_max_bytes == 0 {
            bail!("TRANSCODE_CACHE_MAX_BYTES must be greater than 0");
        }
        let timeout_secs = parse_u64_lookup(&lookup, "TRANSCODE_TIMEOUT_SECS", 120)?;
        if timeout_secs < 1 {
            bail!("TRANSCODE_TIMEOUT_SECS must be at least 1");
        }
        let max_concurrent = parse_u64_lookup(&lookup, "TRANSCODE_MAX_CONCURRENT", 2)?;
        if max_concurrent < 1 {
            bail!("TRANSCODE_MAX_CONCURRENT must be at least 1");
        }
        Ok(Self {
            enabled,
            ffmpeg_path,
            cache_dir,
            cache_max_bytes,
            timeout: Duration::from_secs(timeout_secs),
            max_concurrent: usize::try_from(max_concurrent).unwrap_or(usize::MAX),
        })
    }
}

impl LockerConfig {
    pub fn from_env() -> Result<Self> {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let backend = match lookup("LOCKER_STORAGE_BACKEND")
            .map(|v| v.trim().to_ascii_lowercase())
            .filter(|v| !v.is_empty())
            .as_deref()
            .unwrap_or("local")
        {
            "local" | "filesystem" | "fs" => LockerStorageBackend::Local,
            "s3" | "minio" => LockerStorageBackend::S3,
            other => bail!("invalid LOCKER_STORAGE_BACKEND '{other}' (expected local or s3)"),
        };

        let data_dir = PathBuf::from(
            lookup("LOCKER_DATA_DIR")
                .map(|v| v.trim().to_string())
                .filter(|v| !v.is_empty())
                .unwrap_or_else(|| "./data/locker".to_string()),
        );
        let tmp_dir = lookup("LOCKER_TMP_DIR")
            .map(|v| v.trim().to_string())
            .filter(|v| !v.is_empty())
            .map(PathBuf::from)
            .unwrap_or_else(|| data_dir.join("tmp"));

        let quota_bytes = parse_u64_lookup(&lookup, "LOCKER_QUOTA_BYTES", 10 * 1024 * 1024 * 1024)?;
        if quota_bytes == 0 {
            bail!("LOCKER_QUOTA_BYTES must be greater than 0");
        }
        let max_track_bytes =
            parse_u64_lookup(&lookup, "LOCKER_MAX_TRACK_BYTES", 512 * 1024 * 1024)?;
        if max_track_bytes == 0 {
            bail!("LOCKER_MAX_TRACK_BYTES must be greater than 0");
        }

        let s3 = match backend {
            LockerStorageBackend::Local => None,
            LockerStorageBackend::S3 => {
                let required = |key: &str| -> Result<String> {
                    lookup(key)
                        .map(|v| v.trim().to_string())
                        .filter(|v| !v.is_empty())
                        .with_context(|| {
                            format!("{key} is required when LOCKER_STORAGE_BACKEND=s3")
                        })
                };
                let endpoint = required("LOCKER_S3_ENDPOINT")?;
                let parsed = url::Url::parse(&endpoint)
                    .with_context(|| format!("invalid LOCKER_S3_ENDPOINT '{endpoint}'"))?;
                if !matches!(parsed.scheme(), "http" | "https") {
                    bail!("LOCKER_S3_ENDPOINT must use http or https");
                }
                let bucket = required("LOCKER_S3_BUCKET")?;
                if bucket.contains('/') {
                    bail!("LOCKER_S3_BUCKET must not contain '/'");
                }
                Some(LockerS3Config {
                    endpoint: endpoint.trim_end_matches('/').to_string(),
                    bucket,
                    region: lookup("LOCKER_S3_REGION")
                        .map(|v| v.trim().to_string())
                        .filter(|v| !v.is_empty())
                        .unwrap_or_else(|| "us-east-1".to_string()),
                    access_key: required("LOCKER_S3_ACCESS_KEY")?,
                    secret_key: required("LOCKER_S3_SECRET_KEY")?,
                    path_style: bool_lookup(&lookup, "LOCKER_S3_PATH_STYLE", true),
                })
            }
        };

        let transcode = TranscodeConfig::from_lookup(&lookup, &data_dir)?;

        Ok(Self {
            backend,
            data_dir,
            tmp_dir,
            max_track_bytes,
            quota_bytes,
            s3,
            transcode,
        })
    }
}

#[derive(Debug, Clone)]
pub struct FamilyConfig {
    pub max_members: u32,
    pub invite_ttl_secs: u64,
}

impl Default for FamilyConfig {
    fn default() -> Self {
        Self {
            max_members: 12,
            invite_ttl_secs: 86_400,
        }
    }
}

impl FamilyConfig {
    pub fn from_env() -> Result<Self> {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    fn from_lookup(lookup: impl Fn(&str) -> Option<String>) -> Result<Self> {
        let default = Self::default();
        let max_members =
            parse_u64_lookup(&lookup, "FAMILY_MAX_MEMBERS", default.max_members as u64)?;
        if max_members < 2 {
            bail!("FAMILY_MAX_MEMBERS must be at least 2");
        }
        let max_members = u32::try_from(max_members).context("FAMILY_MAX_MEMBERS is too large")?;
        let invite_ttl_secs =
            parse_u64_lookup(&lookup, "FAMILY_INVITE_TTL_SECS", default.invite_ttl_secs)?;
        if invite_ttl_secs < 60 {
            bail!("FAMILY_INVITE_TTL_SECS must be at least 60");
        }
        Ok(Self {
            max_members,
            invite_ttl_secs,
        })
    }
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
            locker: LockerConfig::from_env()?,
            family: FamilyConfig::from_env()?,
            telemetry: TelemetryConfig {
                otel_enabled,
                otlp_endpoint: env_or("OTEL_EXPORTER_OTLP_ENDPOINT", "http://127.0.0.1:4317"),
                service_name: env_or("OTEL_SERVICE_NAME", "kopuzer"),
                prometheus_metrics_enabled: bool_env("PROMETHEUS_METRICS_ENABLED", otel_enabled),
                json_logs: bool_env("LOG_JSON", false),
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

fn parse_u64_lookup(
    lookup: &impl Fn(&str) -> Option<String>,
    key: &str,
    default: u64,
) -> Result<u64> {
    match lookup(key)
        .map(|v| v.trim().to_string())
        .filter(|v| !v.is_empty())
    {
        Some(raw) => raw
            .parse::<u64>()
            .with_context(|| format!("invalid {key} '{raw}' (expected a non-negative integer)")),
        None => Ok(default),
    }
}

fn bool_lookup(lookup: &impl Fn(&str) -> Option<String>, key: &str, default: bool) -> bool {
    match lookup(key) {
        Some(v) => matches!(
            v.trim().to_ascii_lowercase().as_str(),
            "1" | "true" | "yes" | "on"
        ),
        None => default,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::HashMap;

    fn locker_from(pairs: &[(&str, &str)]) -> Result<LockerConfig> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        LockerConfig::from_lookup(|key| map.get(key).cloned())
    }

    #[test]
    fn locker_defaults_are_local_with_sane_limits() {
        let cfg = locker_from(&[]).unwrap();
        assert_eq!(cfg.backend, LockerStorageBackend::Local);
        assert_eq!(cfg.data_dir, PathBuf::from("./data/locker"));
        assert_eq!(cfg.tmp_dir, PathBuf::from("./data/locker/tmp"));
        assert_eq!(cfg.quota_bytes, 10 * 1024 * 1024 * 1024);
        assert_eq!(cfg.max_track_bytes, 512 * 1024 * 1024);
        assert!(cfg.s3.is_none());
        assert!(cfg.transcode.enabled);
        assert_eq!(cfg.transcode.ffmpeg_path, "ffmpeg");
        assert_eq!(
            cfg.transcode.cache_dir,
            PathBuf::from("./data/locker/transcodes")
        );
        assert_eq!(cfg.transcode.cache_max_bytes, 10 * 1024 * 1024 * 1024);
        assert_eq!(cfg.transcode.timeout, Duration::from_secs(120));
    }

    #[test]
    fn transcode_config_parses_overrides_and_validates_limits() {
        let cfg = locker_from(&[
            ("LOCKER_DATA_DIR", "/srv/locker"),
            ("TRANSCODE_ENABLED", "false"),
            ("FFMPEG_PATH", "/usr/local/bin/ffmpeg"),
            ("TRANSCODE_CACHE_MAX_BYTES", "12345"),
            ("TRANSCODE_TIMEOUT_SECS", "5"),
        ])
        .unwrap();
        assert!(!cfg.transcode.enabled);
        assert_eq!(cfg.transcode.ffmpeg_path, "/usr/local/bin/ffmpeg");
        assert_eq!(
            cfg.transcode.cache_dir,
            PathBuf::from("/srv/locker/transcodes")
        );
        assert_eq!(cfg.transcode.cache_max_bytes, 12345);
        assert_eq!(cfg.transcode.timeout, Duration::from_secs(5));

        let cfg = locker_from(&[("TRANSCODE_CACHE_DIR", "/var/cache/kopuzer")]).unwrap();
        assert_eq!(cfg.transcode.cache_dir, PathBuf::from("/var/cache/kopuzer"));

        assert!(locker_from(&[("TRANSCODE_CACHE_MAX_BYTES", "0")]).is_err());
        assert!(locker_from(&[("TRANSCODE_CACHE_MAX_BYTES", "lots")]).is_err());
        assert!(locker_from(&[("TRANSCODE_TIMEOUT_SECS", "0")]).is_err());
        assert!(locker_from(&[("TRANSCODE_TIMEOUT_SECS", "nope")]).is_err());
    }

    #[test]
    fn locker_rejects_zero_or_invalid_limits() {
        assert!(locker_from(&[("LOCKER_QUOTA_BYTES", "0")]).is_err());
        assert!(locker_from(&[("LOCKER_MAX_TRACK_BYTES", "0")]).is_err());
        assert!(locker_from(&[("LOCKER_QUOTA_BYTES", "lots")]).is_err());
    }

    #[test]
    fn locker_s3_requires_endpoint_bucket_and_keys() {
        assert!(locker_from(&[("LOCKER_STORAGE_BACKEND", "s3")]).is_err());
        let cfg = locker_from(&[
            ("LOCKER_STORAGE_BACKEND", "s3"),
            ("LOCKER_S3_ENDPOINT", "http://minio:9000/"),
            ("LOCKER_S3_BUCKET", "kopuzer"),
            ("LOCKER_S3_ACCESS_KEY", "key"),
            ("LOCKER_S3_SECRET_KEY", "secret"),
        ])
        .unwrap();
        assert_eq!(cfg.backend, LockerStorageBackend::S3);
        let s3 = cfg.s3.unwrap();
        assert_eq!(s3.endpoint, "http://minio:9000");
        assert_eq!(s3.region, "us-east-1");
        assert!(s3.path_style);
        assert!(locker_from(&[("LOCKER_STORAGE_BACKEND", "gcs")]).is_err());
    }

    #[test]
    fn locker_tmp_dir_defaults_inside_custom_data_dir() {
        let cfg = locker_from(&[("LOCKER_DATA_DIR", "/var/lib/kopuzer/locker")]).unwrap();
        assert_eq!(cfg.tmp_dir, PathBuf::from("/var/lib/kopuzer/locker/tmp"));
        let cfg = locker_from(&[
            ("LOCKER_DATA_DIR", "/var/lib/kopuzer/locker"),
            ("LOCKER_TMP_DIR", "/tmp/kopuzer"),
        ])
        .unwrap();
        assert_eq!(cfg.tmp_dir, PathBuf::from("/tmp/kopuzer"));
    }

    fn family_from(pairs: &[(&str, &str)]) -> Result<FamilyConfig> {
        let map: HashMap<String, String> = pairs
            .iter()
            .map(|(k, v)| ((*k).to_string(), (*v).to_string()))
            .collect();
        FamilyConfig::from_lookup(|key| map.get(key).cloned())
    }

    #[test]
    fn family_defaults_and_validation() {
        let cfg = family_from(&[]).unwrap();
        assert_eq!(cfg.max_members, 12);
        assert_eq!(cfg.invite_ttl_secs, 86_400);
        assert!(family_from(&[("FAMILY_MAX_MEMBERS", "1")]).is_err());
        assert!(family_from(&[("FAMILY_MAX_MEMBERS", "4")]).is_ok());
        assert!(family_from(&[("FAMILY_INVITE_TTL_SECS", "59")]).is_err());
        assert!(family_from(&[("FAMILY_INVITE_TTL_SECS", "60")]).is_ok());
        assert!(family_from(&[("FAMILY_MAX_MEMBERS", "many")]).is_err());
    }
}
