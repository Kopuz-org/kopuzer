# Kopuzer

Central Protobuf + gRPC hub for [Kopuz](https://github.com/Kopuz-org/kopuz): end-to-end encrypted cross-device sync, anywhere remote control (phone <-> desktop), Listen-Together Jam rooms, a personal music locker, family household accounts, a shared catalog metadata cache, opt-in social features, and an opt-in Last.fm / ListenBrainz scrobble relay.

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
- **QR / Short-Code Device Pairing (`PairingService`):** Short-lived pairing sessions with QR payloads or 8-character codes (`PAIRING_TTL_SECS`, default 120s), encrypted key handoff where the hub only stores ciphertext, owner-scoped polling, and single-use result fetching.
- **E2EE Op-Log Sync (`SyncService`):** Append-only encrypted deltas deduplicated by `(device_id, client_seq)`, live `WatchOps` stream via Redis Pub/Sub, encrypted snapshots for compaction or queue handoff, snapshot-scoped op pruning (`PruneOps`), and retention stats (`GetSyncStats`).
- **Encrypted Full Backups (`BackupService`):** E2EE full library database and settings backups restored on a new install, with a configurable size cap (`BACKUP_MAX_BYTES`) and per-device retention (`BACKUP_MAX_PER_DEVICE`) and a per-user cap (`BACKUP_MAX_PER_USER`).
- **Anywhere Remote Control (`RemoteControlService`):** Bidirectional device tunnels + Redis Pub/Sub relay so devices can control each other across any network with E2EE payloads.
- **Listen-Together Jam Rooms (`JamService`):** Short invite codes, server-authoritative clock sync (`JamClockPing`/`JamClockPong`), portable cross-backend track descriptors, collaborative or host-controlled playback policies, and optional public room discovery for authenticated users.
- **Web Player (GPUI on WebAssembly):** The player at `/` is a GPUI app compiled to wasm (`crates/kopuzer-web`) that talks to the hub over gRPC-web. It plays the locker and the self-hosted library from one searchable, sortable list with a queue, shuffle, repeat, seeking, volume, keyboard shortcuts and Media Session keys. Jam rooms play in sync in the tab, using the hub's clock. It also lists your online devices and can relay pre-encrypted commands. Configure with `WEB_PLAYER_ENABLED`, `WEB_PLAYER_DIR` and `WEB_PLAYER_ALLOWED_ORIGINS`.
- **Management Console:** `/admin` on the HTTP listener manages everything the signed-in account owns on this server: devices and passkeys, sync log size and pruning, encrypted backups, the self-host library and rescans, locker storage, uploads and stream links, family members, invites and parental controls, social privacy and friends, scrobble accounts and queue, listening recaps and shares, and metadata cache lookups. Sections for features the server does not run say so and name the setting that enables them.
- **Music Locker (`LockerService`):** Per-user private uploads streamed from S3/MinIO or a local filesystem backend (for development and tests), with streaming SHA-256 validation, content-addressed dedup and ref counting, per-user quotas, keyset pagination, and range streaming. On-demand transcoding to Opus or AAC with a bounded local cache lets mobile clients avoid pulling large lossless files. Kopuz treats it as one more music source next to Jellyfin, Subsonic, and the rest.
- **Hosted Music HTTP API (`/api/v1/hosted`):** Versioned JSON/HTTP interface over the locker that complements the gRPC `LockerService` and works with the web player. Supports bearer-authenticated raw-body uploads, listing, metadata, deletion, usage, full and single-range streaming (with signed, expiring stream URLs for media players that cannot set headers), a consistent JSON error envelope, and an embedded OpenAPI 3.0.3 document at `/api/v1/hosted/openapi.yaml`.
- **Shared Metadata Cache (`MetadataService`):** PostgreSQL-backed cache shared by all users for LRCLIB lyrics, Cover Art Archive front covers, and MusicBrainz recording metadata, with configurable positive/negative TTLs, MusicBrainz rate limiting, and clean upstream error reporting.
- **Opt-in Listening Stats and Recaps (`StatsService`):** Off by default because sync is E2EE; when enabled, records validated and deduplicated listens, computes monthly/yearly totals and top artists/tracks/albums in the caller's UTC offset, and creates expiring public recap cards at `/recap/{token}` (HTML + inline SVG) and `/recap/{token}.svg`.
- **Friends, Privacy & Sharing (`SocialService`):** Opt-in profile discovery and friend requests, friend-only now-playing presence with a configurable TTL, end-to-end encrypted playlist shares behind public `/s/playlists/{token}` handoff links, and public Jam room listing. Every privacy setting defaults to off.
- **Self-Host Music Library (`LibraryService`):** Point `SELF_HOST_MUSIC_DIR` at a music folder on a NAS or home server and Kopuzer scans it (recursively, skipping hidden files and symlinks), reads tags via `lofty`, and streams tracks with byte-range support to every authenticated device. Optional startup and periodic rescans keep the index fresh; auth and sync stay shared with the rest of the instance.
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
- Web player (open in a browser): `http://localhost:8080/`
- Management console: `http://localhost:8080/admin`
- gRPC: `localhost:50051`
- HTTP health / OAuth callback / playlist shares / public recaps / hosted music API: `http://localhost:8080/healthz`, `/readyz`, `/oauth/{provider}/callback`, `/s/playlists/{token}`, `/recap/{token}`, `/recap/{token}.svg`, `/api/v1/hosted` (OpenAPI: `/api/v1/hosted/openapi.yaml`)
- Prometheus metrics (when enabled): `http://localhost:8080/metrics`
- Grafana (with `--profile telemetry`): `http://localhost:3000` (`admin` / `admin`)

## Hosted Music HTTP API

The HTTP server exposes a versioned JSON API over the per-user music locker. It complements the gRPC `LockerService`, works with the web player, and returns all JSON fields in snake_case. `GET /api/v1/hosted` and `GET /api/v1/hosted/openapi.yaml` are public; every other route requires `Authorization: Bearer <access_token>`. Media players that cannot set headers stream through a signed, expiring URL from `POST /api/v1/hosted/tracks/{id}/stream-url`; access tokens are never accepted in the query string.

```bash
export HOST=http://localhost:8080
export TOKEN="<access_token>"

# Upload a track as the raw request body with metadata headers
curl -X POST "$HOST/api/v1/hosted/tracks" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: audio/flac" \
  -H "X-Track-Filename: song.flac" \
  -H "X-Track-Title: Song" \
  -H "X-Track-Artist: Artist" \
  -H "X-Track-Album: Album" \
  --data-binary @song.flac

# List tracks and fetch metadata or usage
curl -H "Authorization: Bearer $TOKEN" "$HOST/api/v1/hosted/tracks?limit=50"
curl -H "Authorization: Bearer $TOKEN" "$HOST/api/v1/hosted/tracks/$TRACK_ID"
curl -H "Authorization: Bearer $TOKEN" "$HOST/api/v1/hosted/usage"

# Stream the full track or a byte range
curl -H "Authorization: Bearer $TOKEN" "$HOST/api/v1/hosted/tracks/$TRACK_ID/stream" -o out.flac
curl -H "Authorization: Bearer $TOKEN" -H "Range: bytes=0-65535" \
  "$HOST/api/v1/hosted/tracks/$TRACK_ID/stream" -o part.bin

# Signed URL for media players that cannot set headers (valid 1 hour)
URL=$(curl -s -X POST -H "Authorization: Bearer $TOKEN" \
  "$HOST/api/v1/hosted/tracks/$TRACK_ID/stream-url" | jq -r .url)
curl "$HOST$URL" -o out.flac

# Delete the track
curl -X DELETE -H "Authorization: Bearer $TOKEN" "$HOST/api/v1/hosted/tracks/$TRACK_ID"
```

Errors use a consistent JSON envelope: `{"error": {"code": "not_found", "message": "track not found"}}`. See `docs/openapi/hosted.yaml` for the complete route, header, range, and error documentation.

The web player talks to the gRPC listener over gRPC-web, defaulting to `http://<host>:50051` when served from port `8080`. Override the endpoint with `?grpc=https://grpc.example.com` when the browser reaches Kopuzer through a different ingress path. Set `WEB_PLAYER_ENABLED=false` to hide the static client and `WEB_PLAYER_ALLOWED_ORIGINS` to a comma-separated list of trusted browser origins in production.

The container image ships the built player. Outside Docker, build it with `scripts/build-web.sh`. It needs rustup's `wasm32-unknown-unknown` target and `wasm-bindgen-cli` 0.2.130, and uses `wasm-opt` (binaryen 119 or newer) and `brotli` when they are installed. A hub started from this checkout finds `crates/kopuzer-web/dist` on its own; elsewhere, point `WEB_PLAYER_DIR` at the output. Without a build, `/` explains how to make one.

## Hosted Music HTTP API

The HTTP server exposes a versioned JSON API over the per-user music locker. It complements the gRPC `LockerService`, works with the web player, and returns all JSON fields in snake_case. `GET /api/v1/hosted` and `GET /api/v1/hosted/openapi.yaml` are public; every other route requires `Authorization: Bearer <access_token>`. Media players that cannot set headers stream through a signed, expiring URL from `POST /api/v1/hosted/tracks/{id}/stream-url`; access tokens are never accepted in the query string.

```bash
export HOST=http://localhost:8080
export TOKEN="<access_token>"

# Upload a track as the raw request body with metadata headers
curl -X POST "$HOST/api/v1/hosted/tracks" \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: audio/flac" \
  -H "X-Track-Filename: song.flac" \
  -H "X-Track-Title: Song" \
  -H "X-Track-Artist: Artist" \
  -H "X-Track-Album: Album" \
  --data-binary @song.flac

# List tracks and fetch metadata or usage
curl -H "Authorization: Bearer $TOKEN" "$HOST/api/v1/hosted/tracks?limit=50"
curl -H "Authorization: Bearer $TOKEN" "$HOST/api/v1/hosted/tracks/$TRACK_ID"
curl -H "Authorization: Bearer $TOKEN" "$HOST/api/v1/hosted/usage"

# Stream the full track or a byte range
curl -H "Authorization: Bearer $TOKEN" "$HOST/api/v1/hosted/tracks/$TRACK_ID/stream" -o out.flac
curl -H "Authorization: Bearer $TOKEN" -H "Range: bytes=0-65535" \
  "$HOST/api/v1/hosted/tracks/$TRACK_ID/stream" -o part.bin

# Signed URL for media players that cannot set headers (valid 1 hour)
URL=$(curl -s -X POST -H "Authorization: Bearer $TOKEN" \
  "$HOST/api/v1/hosted/tracks/$TRACK_ID/stream-url" | jq -r .url)
curl "$HOST$URL" -o out.flac

# Delete the track
curl -X DELETE -H "Authorization: Bearer $TOKEN" "$HOST/api/v1/hosted/tracks/$TRACK_ID"
```

Errors use a consistent JSON envelope: `{"error": {"code": "not_found", "message": "track not found"}}`. See `docs/openapi/hosted.yaml` for the complete route, header, range, and error documentation.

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
