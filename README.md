# Kopuzer

Central Protobuf + gRPC hub for [Kopuz](https://github.com/Kopuz-org/kopuz): end-to-end encrypted cross-device sync, anywhere remote control (phone <-> desktop), and Listen-Together Jam rooms.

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
- **Web Player (gRPC-web):** A dependency-free browser client served at `/` on the HTTP listener using the same API over gRPC-web. Sign in, stream audio from a Locker or self-hosted library, inspect online devices and relay pre-encrypted commands, and create or join Jam rooms with playback, queue, and clock controls. Configure with `WEB_PLAYER_ENABLED` and `WEB_PLAYER_ALLOWED_ORIGINS`.
- **Management Console:** `/admin` on the HTTP listener manages everything the signed-in account owns on this server: devices and passkeys, sync log size and pruning, encrypted backups, the self-host library and rescans, locker storage, uploads and stream links, family members, invites and parental controls, social privacy and friends, scrobble accounts and queue, listening recaps and shares, and metadata cache lookups. Sections for features the server does not run say so and name the setting that enables them.
- **Observability (Default OFF):** OpenTelemetry OTLP trace exporter (`OTEL_ENABLED=false` by default) and Prometheus `/metrics` endpoint ready for Grafana, Tempo, and Prometheus.

## Quick Start (Docker Compose)

```bash
cp .env.example .env
# Edit JWT_SECRET and optional OAuth credentials in .env
docker compose up -d
```

To include Grafana, Prometheus, Tempo, and the OpenTelemetry Collector locally:

```bash
OTEL_ENABLED=true PROMETHEUS_METRICS_ENABLED=true docker compose --profile telemetry up -d
```

Endpoints:
- Web player (open in a browser): `http://localhost:8080/`
- Management console: `http://localhost:8080/admin`
- gRPC: `localhost:50051`
- HTTP health / OAuth callback: `http://localhost:8080/healthz`, `/readyz`, `/oauth/{provider}/callback`
- Prometheus metrics (when enabled): `http://localhost:8080/metrics`
- Grafana (with `--profile telemetry`): `http://localhost:3000` (`admin` / `admin`)

The web player talks to the gRPC listener over gRPC-web, defaulting to `http://<host>:50051` when served from port `8080`. Override the endpoint with `?grpc=https://grpc.example.com` when the browser reaches Kopuzer through a different ingress path. Set `WEB_PLAYER_ENABLED=false` to hide the static client and `WEB_PLAYER_ALLOWED_ORIGINS` to a comma-separated list of trusted browser origins in production.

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
