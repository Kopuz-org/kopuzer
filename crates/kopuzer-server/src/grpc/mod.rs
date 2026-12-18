//! Tonic gRPC service implementations for Auth, E2EE Sync, Remote Control, Jam, Music Locker,
//! and Family accounts.

pub mod auth;
pub mod family;
pub mod jam;
pub mod locker;
pub mod remote;
pub mod scrobble;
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
