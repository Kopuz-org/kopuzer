//! Tonic gRPC service implementations for Auth, E2EE Sync, Remote Control, Jam,
//! Music Locker, shared metadata caching, opt-in listening stats, Social, the
//! self-host library, device pairing, encrypted backups, family accounts, and
//! the scrobble relay.

pub mod auth;
pub mod backup;
pub mod family;
pub mod jam;
pub mod library;
pub mod locker;
pub mod metadata;
pub mod pairing;
pub mod remote;
pub mod scrobble;
pub mod social;
pub mod stats;
pub mod sync;

use std::sync::Arc;

use tonic::metadata::MetadataValue;
use tonic::{Request, Status};

use crate::auth::oauth::OAuthVerifier;
use crate::auth::passkey::PasskeyService;
use crate::auth::{AuthenticatedUser, verify_access_token};
use crate::config::Config;
use crate::db::Database;
use crate::family::FamilyService;
use crate::locker::Locker;
use crate::redis_store::{RateLimitStatus, RedisStore};
use crate::self_host::SelfHostLibrary;
use crate::telemetry::Metrics;

#[derive(Clone)]
pub struct AppState {
    pub config: Arc<Config>,
    pub db: Database,
    pub redis: RedisStore,
    pub oauth: OAuthVerifier,
    pub passkeys: PasskeyService,
    pub locker: Locker,
    pub family: FamilyService,
    pub metrics: Arc<Metrics>,
    pub library: Arc<SelfHostLibrary>,
}

impl AppState {
    #[allow(clippy::result_large_err)]
    pub fn authenticate<T>(&self, req: &Request<T>) -> Result<AuthenticatedUser, Status> {
        let header = req
            .metadata()
            .get("authorization")
            .ok_or_else(|| Status::unauthenticated("missing authorization header"))?
            .to_str()
            .map_err(|_| Status::unauthenticated("invalid authorization header"))?;
        let token = header
            .strip_prefix("Bearer ")
            .or_else(|| header.strip_prefix("bearer "))
            .ok_or_else(|| Status::unauthenticated("authorization header must use Bearer token"))?;
        verify_access_token(&self.config.jwt, token)
            .map_err(|_| Status::unauthenticated("invalid or expired access token"))
    }

    pub fn client_ip<T>(&self, req: &Request<T>) -> String {
        if self.config.trust_proxy_headers {
            if let Some(xff) = req
                .metadata()
                .get("x-forwarded-for")
                .and_then(|v| v.to_str().ok())
                .and_then(|raw| raw.split(',').next())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return xff.to_string();
            }
            if let Some(real_ip) = req
                .metadata()
                .get("x-real-ip")
                .and_then(|v| v.to_str().ok())
                .map(str::trim)
                .filter(|s| !s.is_empty())
            {
                return real_ip.to_string();
            }
        }
        req.remote_addr()
            .map(|addr| addr.ip().to_string())
            .unwrap_or_else(|| "unknown".to_string())
    }

    pub async fn enforce_login_rate_limit(&self, ip: &str) -> Result<(), Status> {
        match self.redis.check_login_rate_limit(ip).await {
            Ok(RateLimitStatus::Allowed { .. }) => Ok(()),
            Ok(RateLimitStatus::Blocked { retry_after_secs }) => {
                self.metrics.rate_limit_blocks_total.inc();
                Err(rate_limited_status(retry_after_secs))
            }
            Err(error) => {
                tracing::error!(%error, "Redis rate limit check failed");
                Err(Status::unavailable(
                    "authentication service temporarily unavailable",
                ))
            }
        }
    }

    pub async fn note_login_failure(&self, ip: &str) -> Status {
        self.metrics.auth_failures_total.inc();
        match self.redis.record_login_failure(ip).await {
            Ok(RateLimitStatus::Blocked { retry_after_secs }) => {
                self.metrics.rate_limit_blocks_total.inc();
                rate_limited_status(retry_after_secs)
            }
            Ok(RateLimitStatus::Allowed { remaining }) => Status::unauthenticated(format!(
                "invalid credentials ({remaining} attempt(s) remaining before cooldown)"
            )),
            Err(error) => {
                tracing::error!(%error, "Redis failed to record login failure");
                Status::unauthenticated("invalid credentials")
            }
        }
    }

    pub async fn note_login_success(&self, ip: &str) {
        self.metrics.auth_success_total.inc();
        if let Err(error) = self.redis.reset_login_attempts(ip).await {
            tracing::warn!(%error, %ip, "could not reset Redis login rate-limit counter");
        }
    }
}

fn rate_limited_status(retry_after_secs: u64) -> Status {
    let mut status = Status::resource_exhausted(format!(
        "too many failed login attempts from this IP; try again in {retry_after_secs}s"
    ));
    if let Ok(val) = MetadataValue::try_from(retry_after_secs.to_string()) {
        status.metadata_mut().insert("retry-after", val);
    }
    status
}

#[cfg(test)]
pub(crate) mod test_support {
    use std::sync::Arc;
    use std::time::Duration;

    use tonic::Request;
    use uuid::Uuid;

    use super::AppState;
    use crate::auth::mint_access_token;
    use crate::auth::oauth::OAuthVerifier;
    use crate::auth::passkey::PasskeyService;
    use crate::config::{
        BackupConfig, Config, FamilyConfig, JwtConfig, LockerConfig, MetadataConfig, OAuthConfig,
        PairingConfig, PasskeyConfig, RateLimitConfig, ScrobbleConfig, SelfHostConfig,
        SocialConfig, StatsConfig, TelemetryConfig,
    };
    use crate::db::Database;
    use crate::locker::Locker;
    use crate::redis_store::RedisStore;
    use crate::self_host::SelfHostLibrary;
    use crate::telemetry::Metrics;

    /// Builds an `AppState` backed by the test database without requiring a
    /// live Redis server.
    pub(crate) fn test_state(db: Database) -> AppState {
        let rate_limit = RateLimitConfig {
            max_login_attempts: 3,
            cooldown_secs: 60,
        };
        let passkey = PasskeyConfig {
            enabled: false,
            rp_id: "localhost".into(),
            rp_origin: "http://localhost:8080".into(),
            rp_name: "Kopuz".into(),
        };
        let config = Arc::new(Config {
            grpc_addr: "127.0.0.1:0".parse().unwrap(),
            http_addr: "127.0.0.1:0".parse().unwrap(),
            database_url: "postgres://test".into(),
            redis_url: "redis://127.0.0.1:6379".into(),
            trust_proxy_headers: false,
            jwt: JwtConfig {
                secret: "test-secret-that-is-at-least-32-characters-long".into(),
                issuer: "kopuzer-test".into(),
                access_ttl: Duration::from_secs(900),
                refresh_ttl: Duration::from_secs(3600),
            },
            rate_limit: rate_limit.clone(),
            oauth: OAuthConfig::default(),
            passkey: passkey.clone(),
            locker: LockerConfig::for_test(),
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
                service_name: "kopuzer".into(),
                prometheus_metrics_enabled: false,
                json_logs: false,
            },
            metadata: MetadataConfig {
                enabled: true,
                lrclib_base_url: "https://lrclib.net".into(),
                coverart_base_url: "https://coverartarchive.org".into(),
                musicbrainz_base_url: "https://musicbrainz.org".into(),
                user_agent: "kopuzer-test".into(),
                http_timeout: Duration::from_secs(10),
                positive_ttl: Duration::from_secs(3600),
                negative_ttl: Duration::from_secs(300),
            },
            self_host: SelfHostConfig::default(),
            web_player_enabled: true,
            web_player_allowed_origins: vec!["*".into()],
            web_player_dir: std::path::PathBuf::new(),
            scrobble: ScrobbleConfig::default(),
        });
        let library = Arc::new(
            SelfHostLibrary::from_config(&config.self_host).expect("test self-host library"),
        );
        let metrics = Arc::new(Metrics::new().expect("test metrics"));
        let locker = Locker::new(db.clone(), &config.locker, Arc::clone(&metrics))
            .expect("test locker service");
        let family =
            crate::family::FamilyService::new(db.clone(), locker.clone(), config.family.clone());
        AppState {
            config: Arc::clone(&config),
            db,
            redis: RedisStore::disconnected("redis://127.0.0.1:6379", rate_limit)
                .expect("test Redis store"),
            oauth: OAuthVerifier::new(OAuthConfig::default()).expect("test OAuth verifier"),
            passkeys: PasskeyService::new(&passkey).expect("test passkey service"),
            locker,
            family,
            metrics,
            library,
        }
    }

    pub(crate) fn authed_request<T>(state: &AppState, user_id: Uuid, message: T) -> Request<T> {
        let (token, _) =
            mint_access_token(&state.config.jwt, user_id, "test-device").expect("mint test token");
        let mut request = Request::new(message);
        request.metadata_mut().insert(
            "authorization",
            format!("Bearer {token}")
                .parse()
                .expect("valid metadata value"),
        );
        request
    }
}
