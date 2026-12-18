# Kopuzer Architectural Specification

This document specifies the system architecture, wire contracts, security boundaries, data models, and operational behavior of **Kopuzer**, the central Protobuf + gRPC hub for Kopuz.

## 1. System Overview & Goals

Kopuzer provides three capabilities that benefit from an always-on, horizontally scalable rendezvous layer:

1. **End-to-End Encrypted State Sync (`SyncService`):** Lossless synchronization of listening logs, favorites, playlists, playlist folders, settings, and queue handoff snapshots across desktop and mobile devices, even when devices are never online simultaneously.
2. **Anywhere Remote Control (`RemoteControlService`):** Encrypted bidirectional command relay between a user's online Kopuz daemons over any network (Wi-Fi or cellular) without NAT traversal or port forwarding.
3. **Listen-Together Jam Rooms (`JamService`):** Real-time shared listening rooms with server-authoritative playback clocks and portable cross-backend track descriptors.

### Design Principles

- **Stateless application replicas:** All durable state lives in PostgreSQL; all ephemeral challenges, IP rate limits, presence TTLs, and cross-replica fanout live in Redis. Any number of `kopuzer` pods can run behind a gRPC load balancer.
- **Zero-knowledge sync and remote control:** Sync operations, snapshots, playback state summaries, and remote control commands are opaque AEAD ciphertexts (`ciphertext`, `nonce`, `key_version`). The server never sees plaintext playlists, listening history, or track titles outside explicit Jam rooms.
- **Opt-in observability:** OpenTelemetry OTLP exporting and Prometheus metrics are disabled by default (`OTEL_ENABLED=false`, `PROMETHEUS_METRICS_ENABLED=false`) so minimal self-hosted deployments incur zero telemetry overhead.

## 2. High-Level Topology

```mermaid
flowchart LR
    Desktop["Kopuz Desktop"] -->|gRPC HTTP/2 :50051| Ingress["Ingress / Load Balancer (TLS)"]
    Mobile["Kopuz Mobile"] -->|gRPC HTTP/2 :50051| Ingress
    Browser["OAuth Browser Callback"] -->|HTTPS :8080| Ingress

    Ingress --> Pod1["kopuzer Pod 1"]
    Ingress --> Pod2["kopuzer Pod N"]

    Pod1 --> PG[("PostgreSQL 17\nUsers, Identities, Passkeys,\nSync Ops, Snapshots, Jam Rooms")]
    Pod2 --> PG

    Pod1 --> Redis[("Redis 7\nIP Rate Limits, Challenges,\nPresence TTLs, Pub/Sub Fanout")]
    Pod2 --> Redis

    Pod1 -.->|OTLP gRPC (default OFF)| OTel["OTel Collector -> Tempo"]
    Prom["Prometheus (default OFF)"] -.->|/metrics :8080| Pod1
    Grafana["Grafana"] -.-> Prom
    Grafana -.-> OTel
```

## 3. Wire Protocol & Ports

Kopuzer exposes two listeners:

| Port | Default Bind | Protocol | Purpose |
| ---- | ------------ | -------- | ------- |
| `50051` | `KOPUZER_GRPC_ADDR` | HTTP/2 gRPC | `AuthService`, `SyncService`, `RemoteControlService`, `JamService`, `grpc.health.v1.Health`, `grpc.reflection.v1` |
| `8080` | `KOPUZER_HTTP_ADDR` | HTTP/1.1 | `/healthz`, `/readyz`, `/metrics` (when enabled), `/oauth/{provider}/callback` (GET + POST deep-link handoff to `kopuz://auth/callback`) |

Protobuf contracts live in the standalone `crates/kopuzer-proto` crate (`package kopuzer.v1`), compiled with pure-Rust `protox` so Kopuz clients and CI never require an external `protoc` binary.

### gRPC Service Surface

| Service | RPCs | Streaming | Auth Required |
| ------- | ---- | --------- | ------------- |
| `AuthService` | `RegisterWithPassword`, `LoginWithPassword`, `BeginOauth`, `CompleteOauth`, `BeginPasskeyLogin`, `FinishPasskeyLogin`, `RefreshToken`, `Logout` | Unary | Public (rate-limited on login) |
| `AuthService` | `BeginPasskeyRegistration`, `FinishPasskeyRegistration`, `ListPasskeys`, `DeletePasskey`, `GetProfile`, `RegisterDevice`, `ListDevices`, `RevokeDevice` | Unary | Bearer JWT |
| `SyncService` | `PushOps`, `PullOps`, `PutSnapshot`, `GetSnapshot`, `PruneOps`, `GetSyncStats`, `WatchOps` | Server stream (`WatchOps`) | Bearer JWT |
| `RemoteControlService` | `ConnectDevice`, `ListOnlineDevices`, `SendCommand` | Bidi stream (`ConnectDevice`) | Bearer JWT |
| `JamService` | `CreateRoom`, `JoinRoom`, `LeaveRoom`, `GetRoom`, `JamStream` | Bidi stream (`JamStream`) | Bearer JWT |

## 4. Authentication & Security Architecture

### 4.1 Password Hashing (Argon2id)

- Algorithm: **Argon2id v0x13** with OWASP-recommended parameters (`m = 19 MiB`, `t = 2`, `p = 1`) and a fresh cryptographic random salt per password.
- Execution: Both `hash_password` and `verify_password` run on Tokio's blocking pool (`tokio::task::spawn_blocking`) so expensive KDF operations never starve gRPC I/O workers.
- Minimum password length: 10 characters enforced on registration.

### 4.2 Access & Refresh Tokens

- **Access token:** Short-lived HS256 JWT (`JWT_ACCESS_TTL_SECS`, default `900s` = 15 minutes) carrying claims `sub` (user UUID), `dev` (device ID), `iss`, `iat`, and `exp`. Sent in gRPC metadata as `authorization: Bearer <token>`.
- **Refresh token:** 32 random bytes base64url-encoded, stored in PostgreSQL `refresh_tokens` strictly as its **SHA-256 hex digest** (`JWT_REFRESH_TTL_SECS`, default 30 days).
- **Single-use rotation:** `RefreshToken` atomically marks the presented token revoked (`UPDATE ... WHERE token_hash = $1 AND revoked_at IS NULL AND expires_at > NOW() RETURNING ...`) and mints a fresh access + refresh pair.
- **Device revocation:** `RevokeDevice` sets `devices.revoked_at`, revokes all active refresh tokens for `(user_id, device_id)` in a single transaction, and removes the device from Redis online presence.

### 4.3 OAuth Providers & Cross-Service Email Matching

Supported providers: **Google**, **Apple**, and **Facebook**. Each provider is independently optional and activated by its environment variables.

| Provider | Supported Flows | Cryptographic Verification |
| -------- | --------------- | -------------------------- |
| Google | Auth code (+ PKCE) or native `id_token` | Fetches and caches Google JWKS (`1h` TTL, refreshes on `kid` miss), validates signature, `iss`, `aud` (primary + `extra_client_ids`), `exp` |
| Apple | Auth code (`response_mode=form_post`, dynamic ES256 client secret JWT signed with `APPLE_PRIVATE_KEY_PEM`) or native `id_token` | Fetches and caches Apple JWKS, validates signature, `iss`, `aud`, `exp`; handles string or boolean `email_verified` |
| Facebook | Auth code or native `access_token` | Validates token app ownership via `/debug_token` (`is_valid && app_id == OAUTH_FACEBOOK_APP_ID`), fetches `/v21.0/me` and verifies user ID match |

#### Cross-Service Email Linking Invariant

When `CompleteOauth` completes verification, `Database::resolve_or_link_oauth_user` runs inside a PostgreSQL transaction:

```mermaid
flowchart TD
    Start["OAuth verified: (provider, sub, email, email_verified)"] --> LookupId{"(provider, sub) in user_identities?"}
    LookupId -->|Yes| ReturnExisting["Sign in existing user"]
    LookupId -->|No| HasEmail{"Normalized email matches users row?"}
    HasEmail -->|No| CreateNew["Create new user + user_identities row"]
    HasEmail -->|Yes| BothVerified{"incoming.email_verified AND existing.email_verified?"}
    BothVerified -->|Yes| LinkAccount["Insert user_identities row for existing user\nReturn linked_existing_account = true"]
    BothVerified -->|No| Reject["Rollback & return FAILED_PRECONDITION\n(prevents unverified email takeover)"]
```

This guarantees a user who originally registered with Google can later sign in with Apple or Facebook using the same verified email and land in the exact same account with all devices, sync history, and playlists intact, while blocking account takeover through unverified emails.

### 4.4 Optional Passkeys (WebAuthn / FIDO2)

- Controlled by `PASSKEYS_ENABLED`, `WEBAUTHN_RP_ID`, `WEBAUTHN_RP_ORIGIN`, and `WEBAUTHN_RP_NAME`.
- Powered by `webauthn-rs` with `danger-allow-state-serialisation` so ceremony state (`PasskeyRegistration` / `PasskeyAuthentication`) is stored ephemerally in Redis (`kopuzer:passkey:reg:{challenge_id}`, `kopuzer:passkey:auth:{challenge_id}`, TTL `300s`, consumed atomically via `GETDEL`).
- Because challenges live in Redis rather than process memory, `BeginPasskey*` and `FinishPasskey*` can hit different Kubernetes pods seamlessly.
- Successful assertions update credential counters (`passkey.update_credential`) and persist `passkeys.last_used_at`.

### 4.5 Redis IP Login Rate Limiter

Applied to `RegisterWithPassword`, `LoginWithPassword`, `CompleteOauth`, `BeginPasskeyLogin`, and `FinishPasskeyLogin`.

- **Client IP resolution:** Uses the first entry of `x-forwarded-for` or `x-real-ip` when `TRUST_PROXY_HEADERS=true`; otherwise uses the direct TCP peer IP.
- **Policy (defaults):** `RATE_LIMIT_MAX_LOGIN_ATTEMPTS=3`, `RATE_LIMIT_COOLDOWN_SECS=3600` (1 hour).
- **Atomic failure tracking:** A Redis Lua script executes `INCR kopuzer:auth:login_fail:{ip}`, sets `EXPIRE 3600` on the first failure and resets the 1-hour expiry when failures reach `max_attempts`, and returns `{attempts, ttl}` atomically.
- **Rejection:** While `attempts >= 3`, requests are immediately rejected with gRPC status `RESOURCE_EXHAUSTED` and a `retry-after` metadata header containing remaining seconds.
- **Reset on success:** Any successful login immediately runs `DEL kopuzer:auth:login_fail:{ip}`, clearing the counter for that IP.
- **Fail-closed:** If Redis is unreachable during a rate-limit check, authentication fails closed with `UNAVAILABLE`.

## 5. E2EE Cross-Device State Sync (`SyncService`)

### Zero-Knowledge Contract

The server stores and orders encrypted records without inspecting or decrypting their contents:

- `PushOps(device_id, ops[])`: Up to 500 ops per batch. Each op carries `(client_seq, hlc_ms, namespace, ciphertext, nonce, key_version)`. `device_id` must be empty or match the device the access token was issued to. A namespace is 1 to 64 bytes, an op ciphertext at most 64 KiB, a snapshot ciphertext at most 2 MiB and a nonce at most 64 bytes.
- **Idempotency:** PostgreSQL enforces `UNIQUE (user_id, device_id, client_seq)` with `ON CONFLICT DO NOTHING`. Network retries never duplicate ops and return exact `accepted_count` and `deduplicated_count`.
- **Total ordering:** Every newly accepted op receives a monotonic `BIGSERIAL` `server_seq`. Pushes for one user take a per-user advisory lock until they commit, so a reader never sees a later op before an earlier one, and `PullOps` reads its rows and `latest_server_seq` from one snapshot. A client can therefore move its cursor to `latest_server_seq` once `has_more` is false without skipping anything.
- **Live fanout:** Accepted ops are published to Redis channel `kopuzer:sync:{user_id}`. Connected `WatchOps` streams page through the missed backlog in PostgreSQL (`server_seq > since_server_seq`), then read the log again after each Redis Pub/Sub notification, filtering out echoes from the same `device_id`. Notifications only wake the stream; ops always come from the log, so a large backlog or two pushes published out of order never make a watcher skip an op.
- **Snapshots:** `PutSnapshot` / `GetSnapshot` store one latest E2EE checkpoint per `(user_id, kind)` (for example compacted library state or cross-device queue handoff). `PutSnapshotRequest.namespaces` declares which namespaces the snapshot covers; each is 1 to 64 bytes, at most 32 per snapshot, and duplicates are rejected. An empty list is allowed for checkpoint-only snapshots written by older clients, and is echoed in `SnapshotMeta.namespaces` (both `PutSnapshot` and `GetSnapshot`). `PutSnapshotRequest.expected_updated_at_unix_ms` is an optional optimistic concurrency guard: when set, the write applies only if it equals the existing snapshot's `updated_at_unix_ms` (truncated to milliseconds); a missing snapshot or a mismatch returns `ABORTED` so the client can pull, merge, and retry. The check and write run in one transaction with the snapshot row locked, so concurrent conditional writers have exactly one winner and the new `updated_at_unix_ms` is always at least one millisecond later. When the field is absent, `PutSnapshot` overwrites unconditionally, and still advances `updated_at_unix_ms` by at least one millisecond so the overwrite invalidates any timestamp a client is holding.
- **Pruning:** `PruneOps(snapshot_kind, namespaces[], through_server_seq)` deletes ops with `server_seq <= through_server_seq` for the requested namespaces, using a snapshot whose `through_server_seq` is at least the requested value (a request value of `0` means the snapshot's own `through_server_seq`). The snapshot must exist, have `through_server_seq > 0`, and declare namespaces; if the request lists no namespaces, every namespace the snapshot covers is pruned, otherwise each requested namespace must be covered by the snapshot. Rejections return `FAILED_PRECONDITION`. Pruning runs under the same per-user advisory transaction lock as `PushOps`, so pushes and pruning serialize and a cursor never skips an op committed before the prune. The response reports `deleted_count`, `deleted_bytes` (ciphertext bytes), `remaining_count`, and `highest_server_seq`. Because pruning removes only covered namespaces up to the snapshot boundary, uncovered namespaces and newer ops keep their original `server_seq` values and gaps in the sequence are expected only after a covered range is compacted. Each prune records, per namespace, the highest `server_seq` it deleted (`sync_prune_marks`). `PullOps` and `WatchOps` reject a cursor below the mark for the namespaces they read with `OUT_OF_RANGE` (and `kopuzer-pruned-through` metadata) instead of silently skipping the deleted ops: the client must load the snapshots and resume from their `through_server_seq`. `latest_server_seq` and `highest_server_seq` never fall below the marks, so a cursor does not move backwards when pruning empties the log.
- **Retention stats:** `GetSyncStats` returns the authenticated user's `op_count`, total ciphertext bytes, oldest and newest `server_seq` (`0` when empty), snapshot count, and per-namespace `op_count` and ciphertext bytes.

### Namespaces Kopuz Sends

Kopuz encrypts each op with AES-256-GCM under a key derived from the account key, which only devices holding the recovery code have. These are the namespaces it sends today:

| Namespace | Payload | Merge Strategy |
| --------- | ------- | -------------- |
| `favorites` | `favorite_set { source, track_key, favorited }` | LWW per `(source, track_key)` on `(hlc_ms, device_id)`; unfavorites are tombstones so they do not resurrect |
| `play_counts` | `play_count_sync { source, track_key, count, last_played_at }` | LWW per `(source, track_key)`, counts merged as a maximum |
| `listens` | `listen_recorded { source, track_key, played_at, title, artist, album, ... }` | Append-only; the client deduplicates on import (sent once the Kopuz listening log lands) |

The portable profile (sources without credentials, themes, layout, playback and lyrics settings, Marketplace plugins) is one snapshot of kind `gpui-profile-v1`, restored on first contact and overwritten when it changes locally.

## 6. Anywhere Remote Control (`RemoteControlService`)

1. Each online Kopuz daemon opens a bidirectional `ConnectDevice` gRPC stream and sends `DeviceHello { device_id, name, platform, public_key }`.
2. The server writes presence JSON to Redis key `kopuzer:online:{user_id}:{device_id}` (TTL `90s`, refreshed by heartbeats and `DeviceStateUpdate`) and adds `device_id` to `kopuzer:online_set:{user_id}`.
3. The server subscribes to Redis Pub/Sub channel `kopuzer:remote:{user_id}:{device_id}`.
4. Another device calls `ListOnlineDevices` to populate Kopuz's External Devices picker, encrypts a command payload using the target device's `public_key`, and calls `SendCommand`.
5. `SendCommand` publishes the encrypted `RelayedCommand` onto `kopuzer:remote:{user_id}:{target_device_id}`. Whichever pod holds that device's active stream delivers it immediately and returns `delivered = (subscribers > 0)`.
6. When the stream closes, the server removes the device from Redis presence and decrements `kopuzer_active_device_tunnels`.

## 7. Listen-Together Jam Rooms (`JamService`)

### Room Lifecycle & Authorization

- `CreateRoom` persists a room in `jam_rooms` with a 6-character uppercase invite code drawn from an unambiguous 32-character alphabet (`ABCDEFGHJKLMNPQRSTUVWXYZ23456789`).
- `JoinRoom` resolves the invite code case-insensitively and returns the current `JamRoom` snapshot.
- `JamControlPolicy` is enforced server-side on every mutation frame:
  - `HOST_TRANSPORT_SHARED_QUEUE` (default): Host controls playback (`SetPlayback`) and removals; any member may `Enqueue`.
  - `EVERYONE`: Any room member may control playback, enqueue, and remove tracks.
  - `HOST_ONLY`: Only the host may mutate playback or queue.

### Clock Synchronization & Drift Control

- Every `JamSetPlayback` stamps `anchor_server_ms = Utc::now().timestamp_millis()` and increments `rev` before persisting to PostgreSQL and publishing to Redis channel `kopuzer:jam:{room_id}`.
- Clients measure clock offset against the hub via `JamClockPing` -> `JamClockPong { client_sent_ms, server_received_ms, server_sent_ms }`:
  - `rtt = client_received_ms - client_sent_ms`
  - `offset = ((server_received_ms - client_sent_ms) + (server_sent_ms - client_received_ms)) / 2`
  - Expected live playback position when `playing == true`: `anchor_position_ms + (client_now_ms + offset - anchor_server_ms)`
- Recommended client drift handling: ignore `< 50 ms`, gently nudge playback speed (`0.98x`-`1.02x` via Kopuz's `SetSpeed`) for `50-400 ms`, hard-seek above `400 ms`.

### Cross-Backend Track Resolution

Each `JamTrack` carries `musicbrainz_recording_id`, `isrc`, `title`, `artist`, `album`, `duration_ms`, and optional `source_hints` (e.g. `ytmusic`, `spotify`). Each participant's Kopuz daemon resolves tracks against its own active source (Jellyfin, Navidrome, YouTube Music, Spotify, or local files).

## 8. Data Model & Redis Keyspace

### PostgreSQL Schema (`migrations/20261129000001_initial.sql`)

| Table | Primary Key | Key Indexes / Constraints | Purpose |
| ----- | ----------- | ------------------------- | ------- |
| `users` | `id UUID` | Unique `LOWER(email)` | Core account profile, Argon2id `password_hash`, `email_verified` |
| `user_identities` | `id UUID` | Unique `(provider, provider_subject)`, index `user_id` | Linked Google, Apple, Facebook OAuth identities |
| `passkeys` | `id UUID` | Unique `credential_id`, index `user_id` | Serialized `webauthn-rs` credentials (`JSONB`) |
| `devices` | `(user_id, id)` | Soft-delete via `revoked_at` | Registered Kopuz installs + E2EE public keys |
| `refresh_tokens` | `id UUID` | Unique `token_hash`, index `user_id` | Rotating SHA-256 refresh tokens bound to device |
| `sync_ops` | `server_seq BIGSERIAL` | Unique `(user_id, device_id, client_seq)`, index `(user_id, server_seq)`, index `(user_id, namespace, server_seq)` | Append-only E2EE op-log, prunable by snapshot coverage |
| `sync_snapshots` | `(user_id, kind)` | Upsert per kind | Latest E2EE checkpoint / queue handoff blob plus covered `namespaces TEXT[]` |
| `sync_prune_marks` | `(user_id, namespace)` | — | Highest pruned `server_seq` per namespace; cursors below it are rejected |
| `jam_rooms` | `id UUID` | Unique `invite_code` | Persistent Jam room metadata and JSONB playback/queue state |

### Redis Keyspace & Pub/Sub Channels

| Key / Channel | Type | TTL | Purpose |
| ------------- | ---- | --- | ------- |
| `kopuzer:auth:login_fail:{ip}` | Counter (Lua) | `3600s` | Per-IP failed login attempt counter & cooldown |
| `kopuzer:oauth:state:{state}` | String | `600s` | OAuth CSRF state binding (consumed via `GETDEL`) |
| `kopuzer:passkey:reg:{id}` | JSON String | `300s` | WebAuthn registration ceremony state |
| `kopuzer:passkey:auth:{id}` | JSON String | `300s` | WebAuthn authentication ceremony state |
| `kopuzer:online:{user_id}:{device_id}` | JSON String | `90s` | Online device presence + E2EE playback summary |
| `kopuzer:online_set:{user_id}` | Set | `120s` | Active device ID index per user |
| `kopuzer:sync:{user_id}` | Pub/Sub | n/a | Live E2EE sync op notifications |
| `kopuzer:remote:{user_id}:{device_id}` | Pub/Sub | n/a | Cross-replica remote command relay |
| `kopuzer:jam:{room_id}` | Pub/Sub | n/a | Live Jam playback and membership broadcasts |

## 9. Observability & Telemetry (Default OFF)

Telemetry is controlled by `OTEL_ENABLED` (default `false`) and `PROMETHEUS_METRICS_ENABLED` (default mirrors `OTEL_ENABLED`):

- When `OTEL_ENABLED=false`: Only structured `tracing_subscriber` stdout logs run (human-readable or JSON via `LOG_JSON=true`). No OTLP connections are opened and `/metrics` returns `404`.
- When `OTEL_ENABLED=true`: Spans are batched and exported via OTLP gRPC (`OTEL_EXPORTER_OTLP_ENDPOINT`) with `service.name` and `service.version` resource attributes for Grafana Tempo / OTel Collector.
- When `PROMETHEUS_METRICS_ENABLED=true`: `/metrics` exposes Prometheus text format (`0.0.4`) with:
  - `kopuzer_auth_success_total`
  - `kopuzer_auth_failures_total`
  - `kopuzer_rate_limit_blocks_total`
  - `kopuzer_sync_ops_pushed_total`
  - `kopuzer_sync_ops_pruned_total`
  - `kopuzer_sync_ops_pruned_bytes_total`
  - `kopuzer_active_device_tunnels`
  - `kopuzer_active_jam_members`

## 10. Deployment & Operations

- **Container image (`Dockerfile`):** Multi-stage build (`rust:1-slim-bookworm` -> `debian:bookworm-slim`), non-root user `kopuzer` (`uid 10001`), built-in `HEALTHCHECK` against `/healthz`.
- **Docker Compose (`docker-compose.yml`):** Ships Kopuzer + PostgreSQL 17 + Redis 7 out of the box, plus an opt-in `--profile telemetry` stack (OTel Collector, Tempo, Prometheus, and Grafana with pre-provisioned datasources).
- **Kubernetes Helm Chart (`charts/kopuzer`):** Non-root `readOnlyRootFilesystem` pods, separate gRPC (`appProtocol: grpc`) and HTTP Ingress support, `existingSecret` support for Vault/ExternalSecrets, `/healthz` + `/readyz` probes, optional HPA, and optional Prometheus Operator `ServiceMonitor`.
- **Graceful shutdown:** Handles `SIGINT` and `SIGTERM`, draining both Tonic gRPC and Axum HTTP servers and flushing any active OpenTelemetry span batch before process exit.
