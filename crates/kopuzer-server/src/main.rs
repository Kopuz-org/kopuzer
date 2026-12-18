use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result};
use axum::http::Method;
use axum::http::header::{self, HeaderName, HeaderValue};
use kopuzer_proto::FILE_DESCRIPTOR_SET;
use kopuzer_proto::v1::auth_service_server::AuthServiceServer;
use kopuzer_proto::v1::backup_service_server::BackupServiceServer;
use kopuzer_proto::v1::family_service_server::FamilyServiceServer;
use kopuzer_proto::v1::jam_service_server::JamServiceServer;
use kopuzer_proto::v1::library_service_server::LibraryServiceServer;
use kopuzer_proto::v1::locker_service_server::LockerServiceServer;
use kopuzer_proto::v1::metadata_service_server::MetadataServiceServer;
use kopuzer_proto::v1::pairing_service_server::PairingServiceServer;
use kopuzer_proto::v1::remote_control_service_server::RemoteControlServiceServer;
use kopuzer_proto::v1::scrobble_service_server::ScrobbleServiceServer;
use kopuzer_proto::v1::social_service_server::SocialServiceServer;
use kopuzer_proto::v1::stats_service_server::StatsServiceServer;
use kopuzer_proto::v1::sync_service_server::SyncServiceServer;
use tonic::transport::Server;
use tonic_web::GrpcWebLayer;
use tower::ServiceBuilder;
use tower_http::cors::{AllowOrigin, CorsLayer};

use kopuzer_server::auth::oauth::OAuthVerifier;
use kopuzer_server::auth::passkey::PasskeyService;
use kopuzer_server::config::Config;
use kopuzer_server::db::Database;
use kopuzer_server::family::FamilyService;
use kopuzer_server::grpc::AppState;
use kopuzer_server::grpc::auth::AuthGrpc;
use kopuzer_server::grpc::backup::BackupGrpc;
use kopuzer_server::grpc::family::FamilyGrpc;
use kopuzer_server::grpc::jam::JamGrpc;
use kopuzer_server::grpc::library::LibraryGrpc;
use kopuzer_server::grpc::locker::LockerGrpc;
use kopuzer_server::grpc::metadata::MetadataGrpc;
use kopuzer_server::grpc::pairing::PairingGrpc;
use kopuzer_server::grpc::remote::RemoteGrpc;
use kopuzer_server::grpc::scrobble::ScrobbleGrpc;
use kopuzer_server::grpc::social::SocialGrpc;
use kopuzer_server::grpc::stats::StatsGrpc;
use kopuzer_server::grpc::sync::SyncGrpc;
use kopuzer_server::locker::Locker;
use kopuzer_server::redis_store::RedisStore;
use kopuzer_server::scrobble::ScrobbleRelay;
use kopuzer_server::self_host::SelfHostLibrary;
use kopuzer_server::telemetry::Metrics;

#[tokio::main]
async fn main() -> Result<()> {
    let config = Arc::new(Config::from_env()?);
    let _telemetry = kopuzer_server::telemetry::init(&config.telemetry)?;

    tracing::info!(
        grpc = %config.grpc_addr,
        http = %config.http_addr,
        otel_enabled = config.telemetry.otel_enabled,
        passkeys_enabled = config.passkey.enabled,
        metadata_enabled = config.metadata.enabled,
        self_host_enabled = config.self_host.enabled(),
        rate_limit_attempts = config.rate_limit.max_login_attempts,
        rate_limit_cooldown_secs = config.rate_limit.cooldown_secs,
        recap_share_ttl_secs = config.stats.recap_share_ttl_secs,
        pairing_ttl_secs = config.pairing.ttl.as_secs(),
        "starting kopuzer"
    );

    let db = Database::connect(&config.database_url).await?;
    db.migrate().await?;
    let redis = RedisStore::connect(&config.redis_url, config.rate_limit.clone()).await?;
    redis.ping().await?;

    let oauth = OAuthVerifier::new(config.oauth.clone())?;
    let passkeys = PasskeyService::new(&config.passkey)?;
    let metrics = Arc::new(Metrics::new()?);
    let locker = Locker::new(db.clone(), &config.locker, Arc::clone(&metrics))?;
    let family = FamilyService::new(db.clone(), locker.clone(), config.family.clone());
    let library = Arc::new(SelfHostLibrary::from_config(&config.self_host)?);

    let state = AppState {
        config: Arc::clone(&config),
        db: db.clone(),
        redis,
        oauth,
        passkeys,
        locker,
        family,
        metrics,
        library,
    };
    let metadata_grpc =
        MetadataGrpc::new(state.clone()).context("failed to build metadata HTTP client")?;
    if config.metadata.enabled {
        let db = state.db.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(std::time::Duration::from_secs(3600));
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                interval.tick().await;
                match db.purge_expired_metadata_cache().await {
                    Ok(0) => {}
                    Ok(purged) => tracing::info!(purged, "purged expired metadata cache rows"),
                    Err(error) => tracing::warn!(%error, "metadata cache purge failed"),
                }
            }
        });
    }

    if state.library.is_configured() {
        if config.self_host.scan_on_startup {
            let db = state.db.clone();
            let library = Arc::clone(&state.library);
            tokio::spawn(async move {
                match library.rescan(&db).await {
                    Ok(summary) => tracing::info!(
                        added = summary.added,
                        updated = summary.updated,
                        removed = summary.removed,
                        total = summary.total,
                        "initial self-host library scan completed"
                    ),
                    Err(error) => {
                        tracing::error!(%error, "initial self-host library scan failed");
                    }
                }
            });
        }
        let interval_secs = config.self_host.rescan_interval_secs;
        if interval_secs > 0 {
            let db = state.db.clone();
            let library = Arc::clone(&state.library);
            tokio::spawn(async move {
                let period = Duration::from_secs(interval_secs);
                let mut interval =
                    tokio::time::interval_at(tokio::time::Instant::now() + period, period);
                interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                loop {
                    interval.tick().await;
                    match library.rescan(&db).await {
                        Ok(summary) => tracing::info!(
                            added = summary.added,
                            updated = summary.updated,
                            removed = summary.removed,
                            total = summary.total,
                            "periodic self-host library scan completed"
                        ),
                        Err(error) => {
                            tracing::error!(%error, "periodic self-host library scan failed");
                        }
                    }
                }
            });
        }
    }

    if config.scrobble.enabled {
        let relay = ScrobbleRelay::new(db.clone(), Arc::new(config.scrobble.clone()))?;
        let interval = std::time::Duration::from_secs(config.scrobble.worker_interval_secs.max(1));
        tokio::spawn(async move {
            let mut ticker = tokio::time::interval(interval);
            ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
            loop {
                ticker.tick().await;
                match relay.process_due_once().await {
                    Ok(counts) if counts.claimed > 0 => {
                        tracing::debug!(
                            claimed = counts.claimed,
                            sent = counts.sent,
                            retried = counts.retried,
                            failed = counts.failed,
                            "scrobble relay batch processed"
                        );
                    }
                    Ok(_) => {}
                    Err(error) => {
                        tracing::warn!(%error, "scrobble relay batch failed");
                    }
                }
            }
        });
    }

    let (mut health_reporter, health_service) = tonic_health::server::health_reporter();
    health_reporter
        .set_serving::<AuthServiceServer<AuthGrpc>>()
        .await;
    health_reporter
        .set_serving::<SyncServiceServer<SyncGrpc>>()
        .await;
    health_reporter
        .set_serving::<RemoteControlServiceServer<RemoteGrpc>>()
        .await;
    health_reporter
        .set_serving::<JamServiceServer<JamGrpc>>()
        .await;
    health_reporter
        .set_serving::<LockerServiceServer<LockerGrpc>>()
        .await;
    health_reporter
        .set_serving::<FamilyServiceServer<FamilyGrpc>>()
        .await;
    health_reporter
        .set_serving::<MetadataServiceServer<MetadataGrpc>>()
        .await;
    health_reporter
        .set_serving::<StatsServiceServer<StatsGrpc>>()
        .await;
    health_reporter
        .set_serving::<SocialServiceServer<SocialGrpc>>()
        .await;
    health_reporter
        .set_serving::<LibraryServiceServer<LibraryGrpc>>()
        .await;
    health_reporter
        .set_serving::<PairingServiceServer<PairingGrpc>>()
        .await;
    health_reporter
        .set_serving::<BackupServiceServer<BackupGrpc>>()
        .await;
    health_reporter
        .set_serving::<ScrobbleServiceServer<ScrobbleGrpc>>()
        .await;

    let reflection = tonic_reflection::server::Builder::configure()
        .register_encoded_file_descriptor_set(FILE_DESCRIPTOR_SET)
        .register_encoded_file_descriptor_set(tonic_health::pb::FILE_DESCRIPTOR_SET)
        .build_v1()
        .context("failed to build gRPC reflection service")?;

    let grpc_server = Server::builder()
        .accept_http1(true)
        .layer(
            ServiceBuilder::new()
                .layer(cors_layer(&config.web_player_allowed_origins))
                .layer(GrpcWebLayer::new()),
        )
        .add_service(health_service)
        .add_service(reflection)
        .add_service(AuthServiceServer::new(AuthGrpc::new(state.clone())))
        .add_service(SyncServiceServer::new(SyncGrpc::new(state.clone())))
        .add_service(RemoteControlServiceServer::new(RemoteGrpc::new(
            state.clone(),
        )))
        .add_service(JamServiceServer::new(JamGrpc::new(state.clone())))
        .add_service(LockerServiceServer::new(LockerGrpc::new(state.clone())))
        .add_service(FamilyServiceServer::new(FamilyGrpc::new(state.clone())))
        .add_service(MetadataServiceServer::new(metadata_grpc))
        .add_service(StatsServiceServer::new(StatsGrpc::new(state.clone())))
        .add_service(SocialServiceServer::new(SocialGrpc::new(state.clone())))
        .add_service(LibraryServiceServer::new(LibraryGrpc::new(state.clone())))
        .add_service(PairingServiceServer::new(PairingGrpc::new(state.clone())))
        .add_service(
            // tonic decodes at most 4 MiB by default; a backup may be up to
            // BACKUP_MAX_BYTES of ciphertext plus its envelope.
            BackupServiceServer::new(BackupGrpc::new(state.clone()))
                .max_decoding_message_size(config.backup.max_bytes.saturating_add(64 * 1024)),
        )
        .add_service(ScrobbleServiceServer::new(ScrobbleGrpc::new(state.clone())))
        .serve_with_shutdown(config.grpc_addr, shutdown_signal());

    let http_router = kopuzer_server::http::router(state);
    let http_listener = tokio::net::TcpListener::bind(config.http_addr)
        .await
        .with_context(|| format!("failed to bind HTTP address {}", config.http_addr))?;
    let http_server =
        axum::serve(http_listener, http_router).with_graceful_shutdown(shutdown_signal());

    tokio::try_join!(
        async { grpc_server.await.context("gRPC server error") },
        async { http_server.await.context("HTTP server error") },
    )?;

    tracing::info!("kopuzer stopped cleanly");
    Ok(())
}

fn cors_layer(allowed_origins: &[String]) -> CorsLayer {
    let allow_origin = if allowed_origins.is_empty() || allowed_origins.iter().any(|o| o == "*") {
        AllowOrigin::any()
    } else {
        AllowOrigin::list(
            allowed_origins
                .iter()
                .filter_map(|origin| HeaderValue::from_str(origin).ok()),
        )
    };

    CorsLayer::new()
        .allow_methods([Method::GET, Method::POST, Method::OPTIONS])
        .allow_headers([
            header::CONTENT_TYPE,
            header::AUTHORIZATION,
            HeaderName::from_static("x-grpc-web"),
            HeaderName::from_static("x-user-agent"),
            HeaderName::from_static("grpc-timeout"),
        ])
        .expose_headers([
            HeaderName::from_static("grpc-status"),
            HeaderName::from_static("grpc-message"),
            HeaderName::from_static("grpc-status-details-bin"),
        ])
        .allow_origin(allow_origin)
}

async fn shutdown_signal() {
    let ctrl_c = async {
        let _ = tokio::signal::ctrl_c().await;
    };

    #[cfg(unix)]
    let terminate = async {
        if let Ok(mut sig) =
            tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())
        {
            sig.recv().await;
        }
    };

    #[cfg(not(unix))]
    let terminate = std::future::pending::<()>();

    tokio::select! {
        _ = ctrl_c => {}
        _ = terminate => {}
    }
    tracing::info!("shutdown signal received");
}
