# Kopuzer

Central Protobuf + gRPC hub for [Kopuz](https://github.com/Kopuz-org/kopuz): end-to-end encrypted cross-device sync, anywhere remote control (phone <-> desktop), Listen-Together Jam rooms, a personal music locker, family household accounts, and an opt-in Last.fm / ListenBrainz scrobble relay.

See [docs/ARCHITECTURE.md](docs/ARCHITECTURE.md) for the full architectural specification (wire contracts, auth & OAuth email-linking invariants, Redis rate limiter, E2EE sync model, Jam clock sync, schema, and telemetry).

## Features

- **Protobuf + gRPC (`kopuzer-proto`):** Typed `tonic` + `prost` services compiled with pure-Rust `protox` (no system `protoc` needed), with gRPC reflection and standard gRPC health checks.
- **Authentication:**
  - Email + password hashed with **Argon2id** (OWASP parameters, non-blocking worker pool).
  - OAuth logins for **Google**, **Apple**, and **Facebook** (supporting both OAuth2 authorization code / PKCE and native mobile SDK `id_token` / `access_token`).
  - **Cross-service email matching:** Automatically links Google, Apple, Facebook, and password logins into the same user account when both sides carry verified emails.
  - **Optional Passkeys (WebAuthn / FIDO2):** Passwordless registration and sign-in backed by `webauthn-rs` and Redis challenges.
  - Short-lived JWT access tokens + single-use rotating refresh tokens stored hashed in PostgreSQL.
- **Redis IP Rate Limiting:**
  - 3 failed login attempts per IP trigger a **1-hour cooldown** (`RESOURCE_EXHAUSTED` with `retry-after` metadata).
  - Counter resets immediately upon a successful login.
- **E2EE Op-Log Sync (`SyncService`):** Append-only encrypted deltas deduplicated by `(device_id, client_seq)`, live `WatchOps` stream via Redis Pub/Sub, and encrypted snapshots for compaction or queue handoff.
- **Anywhere Remote Control (`RemoteControlService`):** Bidirectional device tunnels + Redis Pub/Sub relay so devices can control each other across any network with E2EE payloads.
- **Listen-Together Jam Rooms (`JamService`):** Short invite codes, server-authoritative clock sync (`JamClockPing`/`JamClockPong`), portable cross-backend track descriptors, and collaborative or host-controlled playback policies.
- **Music Locker (`LockerService`):** Per-user private uploads streamed from S3/MinIO or a local filesystem backend (for development and tests), with streaming SHA-256 validation, content-addressed dedup and ref counting, per-user quotas, keyset pagination, and range streaming. On-demand transcoding to Opus or AAC with a bounded local cache lets mobile clients avoid pulling large lossless files. Kopuz treats it as one more music source next to Jellyfin, Subsonic, and the rest.
- **Opt-in Scrobble Relay (`ScrobbleService`):** Per-user opt-in queue that forwards plaintext listens to Last.fm and ListenBrainz from the hub with deduplication, masked credential storage, exponential retry backoff, and owner-only queue inspection and retry.
- **Family & Household Accounts (`FamilyService`):** Shared household libraries on top of the locker or self-host mode, with separate member accounts and isolated E2EE favorites/history, family profile overrides, owner/adult/child roles, single-use invites with configurable member limits and TTL, opt-in locker sharing, and parental controls for explicit tracks and allowed UTC hours.
- **Observability (Default OFF):** OpenTelemetry OTLP trace exporter (`OTEL_ENABLED=false` by default) and Prometheus `/metrics` endpoint ready for Grafana, Tempo, and Prometheus.

## Quick Start (Docker Compose)

```bash
cp .env.example .env
# Edit JWT_SECRET and optional OAuth credentials in .env
docker compose up -d
```

The music locker defaults to a local Docker volume. To use S3 or MinIO instead, set `LOCKER_STORAGE_BACKEND=s3` and the `LOCKER_S3_*` endpoint, bucket, and credentials in `.env` (see `.env.example`). The container image includes `ffmpeg` and transcoding is enabled by default; tune it with `TRANSCODE_ENABLED`, `FFMPEG_PATH`, `TRANSCODE_CACHE_DIR`, `TRANSCODE_CACHE_MAX_BYTES`, and `TRANSCODE_TIMEOUT_SECS`.

To include Grafana, Prometheus, Tempo, and the OpenTelemetry Collector locally:

```bash
OTEL_ENABLED=true PROMETHEUS_METRICS_ENABLED=true docker compose --profile telemetry up -d
```

Endpoints:
- gRPC: `localhost:50051`
- HTTP health / OAuth callback: `http://localhost:8080/healthz`, `/readyz`, `/oauth/{provider}/callback`
- Prometheus metrics (when enabled): `http://localhost:8080/metrics`
- Grafana (with `--profile telemetry`): `http://localhost:3000` (`admin` / `admin`)

## Kubernetes / Helm

```bash
helm install kopuzer ./charts/kopuzer \
  --set secrets.databaseUrl="postgres://kopuzer:pass@postgres:5432/kopuzer" \
  --set secrets.redisUrl="redis://redis:6379" \
  --set secrets.jwtSecret="$(openssl rand -hex 32)"
```

Enable OpenTelemetry + Prometheus ServiceMonitor for Grafana:

```bash
helm upgrade kopuzer ./charts/kopuzer \
  --reuse-values \
  --set config.telemetry.otelEnabled=true \
  --set config.telemetry.prometheusMetricsEnabled=true \
  --set config.telemetry.otlpEndpoint="http://otel-collector.observability.svc.cluster.local:4317" \
  --set serviceMonitor.enabled=true
```

## Local Development

```bash
cargo fmt --all -- --check
cargo clippy --workspace --all-targets -- -D warnings
cargo test --workspace
```
