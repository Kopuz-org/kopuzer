//! Structured tracing, optional OpenTelemetry OTLP exporter (default OFF), and
//! Prometheus metrics registry so operators can plug Kopuzer straight into
//! Grafana, Tempo, and Prometheus.

use anyhow::{Context, Result};
use opentelemetry::KeyValue;
use opentelemetry::trace::TracerProvider as _;
use opentelemetry_otlp::WithExportConfig;
use opentelemetry_sdk::Resource;
use opentelemetry_sdk::trace::SdkTracerProvider;
use prometheus::{Encoder, IntCounter, IntGauge, Registry, TextEncoder};
use tracing_subscriber::layer::SubscriberExt;
use tracing_subscriber::util::SubscriberInitExt;
use tracing_subscriber::{EnvFilter, Layer};

use crate::config::TelemetryConfig;

pub struct TelemetryGuard {
    tracer_provider: Option<SdkTracerProvider>,
}

impl Drop for TelemetryGuard {
    fn drop(&mut self) {
        if let Some(provider) = self.tracer_provider.take() {
            let _ = provider.shutdown();
        }
    }
}

pub struct Metrics {
    registry: Registry,
    pub auth_success_total: IntCounter,
    pub auth_failures_total: IntCounter,
    pub rate_limit_blocks_total: IntCounter,
    pub sync_ops_pushed_total: IntCounter,
    pub locker_uploads_total: IntCounter,
    pub locker_bytes_uploaded_total: IntCounter,
    pub transcode_cache_hits_total: IntCounter,
    pub transcode_cache_misses_total: IntCounter,
    pub transcode_errors_total: IntCounter,
    pub pairing_sessions_created_total: IntCounter,
    pub pairing_sessions_completed_total: IntCounter,
    pub backups_uploaded_total: IntCounter,
    pub backups_deleted_total: IntCounter,
    pub sync_ops_pruned_total: IntCounter,
    pub sync_ops_pruned_bytes_total: IntCounter,
    pub active_device_tunnels: IntGauge,
    pub active_jam_members: IntGauge,
}

impl Metrics {
    pub fn new() -> Result<Self> {
        let registry = Registry::new();

        let auth_success_total = IntCounter::new(
            "kopuzer_auth_success_total",
            "Total successful authentications",
        )?;
        let auth_failures_total = IntCounter::new(
            "kopuzer_auth_failures_total",
            "Total failed authentication attempts",
        )?;
        let rate_limit_blocks_total = IntCounter::new(
            "kopuzer_rate_limit_blocks_total",
            "Total login attempts rejected by the IP cooldown limiter",
        )?;
        let sync_ops_pushed_total = IntCounter::new(
            "kopuzer_sync_ops_pushed_total",
            "Total encrypted sync ops persisted",
        )?;
        let pairing_sessions_created_total = IntCounter::new(
            "kopuzer_pairing_sessions_created_total",
            "Total QR device pairing sessions created",
        )?;
        let pairing_sessions_completed_total = IntCounter::new(
            "kopuzer_pairing_sessions_completed_total",
            "Total QR device pairing sessions completed with a sealed key",
        )?;
        let backups_uploaded_total = IntCounter::new(
            "kopuzer_backups_uploaded_total",
            "Total encrypted full backups stored",
        )?;
        let backups_deleted_total = IntCounter::new(
            "kopuzer_backups_deleted_total",
            "Total encrypted full backups deleted",
        )?;
        let sync_ops_pruned_total = IntCounter::new(
            "kopuzer_sync_ops_pruned_total",
            "Total encrypted sync ops removed by snapshot pruning",
        )?;
        let sync_ops_pruned_bytes_total = IntCounter::new(
            "kopuzer_sync_ops_pruned_bytes_total",
            "Total ciphertext bytes removed by snapshot pruning",
        )?;
        let active_device_tunnels = IntGauge::new(
            "kopuzer_active_device_tunnels",
            "Currently connected remote-control device streams",
        )?;
        let locker_uploads_total = IntCounter::new(
            "kopuzer_locker_uploads_total",
            "Total music locker tracks committed",
        )?;
        let locker_bytes_uploaded_total = IntCounter::new(
            "kopuzer_locker_bytes_uploaded_total",
            "Total bytes received by music locker uploads",
        )?;
        let transcode_cache_hits_total = IntCounter::new(
            "kopuzer_transcode_cache_hits_total",
            "Total music locker transcode requests served from the local cache",
        )?;
        let transcode_cache_misses_total = IntCounter::new(
            "kopuzer_transcode_cache_misses_total",
            "Total music locker transcode requests that required running ffmpeg",
        )?;
        let transcode_errors_total = IntCounter::new(
            "kopuzer_transcode_errors_total",
            "Total failed music locker transcode attempts",
        )?;
        let active_jam_members = IntGauge::new(
            "kopuzer_active_jam_members",
            "Currently connected Jam room listeners",
        )?;

        registry.register(Box::new(auth_success_total.clone()))?;
        registry.register(Box::new(auth_failures_total.clone()))?;
        registry.register(Box::new(rate_limit_blocks_total.clone()))?;
        registry.register(Box::new(sync_ops_pushed_total.clone()))?;
        registry.register(Box::new(locker_uploads_total.clone()))?;
        registry.register(Box::new(locker_bytes_uploaded_total.clone()))?;
        registry.register(Box::new(transcode_cache_hits_total.clone()))?;
        registry.register(Box::new(transcode_cache_misses_total.clone()))?;
        registry.register(Box::new(transcode_errors_total.clone()))?;
        registry.register(Box::new(pairing_sessions_created_total.clone()))?;
        registry.register(Box::new(pairing_sessions_completed_total.clone()))?;
        registry.register(Box::new(backups_uploaded_total.clone()))?;
        registry.register(Box::new(backups_deleted_total.clone()))?;
        registry.register(Box::new(sync_ops_pruned_total.clone()))?;
        registry.register(Box::new(sync_ops_pruned_bytes_total.clone()))?;
        registry.register(Box::new(active_device_tunnels.clone()))?;
        registry.register(Box::new(active_jam_members.clone()))?;

        Ok(Self {
            registry,
            auth_success_total,
            auth_failures_total,
            rate_limit_blocks_total,
            sync_ops_pushed_total,
            locker_uploads_total,
            locker_bytes_uploaded_total,
            transcode_cache_hits_total,
            transcode_cache_misses_total,
            transcode_errors_total,
            pairing_sessions_created_total,
            pairing_sessions_completed_total,
            backups_uploaded_total,
            backups_deleted_total,
            sync_ops_pruned_total,
            sync_ops_pruned_bytes_total,
            active_device_tunnels,
            active_jam_members,
        })
    }

    pub fn render_prometheus(&self) -> Result<String> {
        let metric_families = self.registry.gather();
        let encoder = TextEncoder::new();
        let mut buf = Vec::new();
        encoder.encode(&metric_families, &mut buf)?;
        Ok(String::from_utf8(buf)?)
    }
}

pub fn init(cfg: &TelemetryConfig) -> Result<TelemetryGuard> {
    let filter = EnvFilter::try_from_default_env()
        .unwrap_or_else(|_| EnvFilter::new("kopuzer_server=info,tower_http=info"));

    let fmt_layer = if cfg.json_logs {
        tracing_subscriber::fmt::layer().json().boxed()
    } else {
        tracing_subscriber::fmt::layer().boxed()
    };

    if !cfg.otel_enabled {
        tracing_subscriber::registry()
            .with(filter)
            .with(fmt_layer)
            .init();
        return Ok(TelemetryGuard {
            tracer_provider: None,
        });
    }

    let exporter = opentelemetry_otlp::SpanExporter::builder()
        .with_tonic()
        .with_endpoint(&cfg.otlp_endpoint)
        .build()
        .context("failed to build OpenTelemetry OTLP span exporter")?;

    let resource = Resource::builder()
        .with_attributes([
            KeyValue::new("service.name", cfg.service_name.clone()),
            KeyValue::new("service.version", env!("CARGO_PKG_VERSION")),
        ])
        .build();

    let provider = SdkTracerProvider::builder()
        .with_resource(resource)
        .with_batch_exporter(exporter)
        .build();

    let tracer = provider.tracer("kopuzer");
    let otel_layer = tracing_opentelemetry::layer().with_tracer(tracer);

    tracing_subscriber::registry()
        .with(filter)
        .with(fmt_layer)
        .with(otel_layer)
        .init();

    tracing::info!(
        endpoint = %cfg.otlp_endpoint,
        service = %cfg.service_name,
        "OpenTelemetry OTLP tracing enabled"
    );

    Ok(TelemetryGuard {
        tracer_provider: Some(provider),
    })
}
