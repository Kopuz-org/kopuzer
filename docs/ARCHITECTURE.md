# Kopuzer Architectural Specification

This document specifies the system architecture, wire contracts, security boundaries, data models, and operational behavior of **Kopuzer**, the central Protobuf + gRPC hub for Kopuz.

## 1. System Overview & Goals

Kopuzer provides ten capabilities that benefit from an always-on, horizontally scalable rendezvous layer:

1. **End-to-End Encrypted State Sync (`SyncService`):** Lossless synchronization of listening logs, favorites, playlists, playlist folders, settings, and queue handoff snapshots across desktop and mobile devices, even when devices are never online simultaneously.
2. **Anywhere Remote Control (`RemoteControlService`):** Encrypted bidirectional command relay between a user's online Kopuz daemons over any network (Wi-Fi or cellular) without NAT traversal or port forwarding.
3. **Listen-Together Jam Rooms (`JamService`):** Real-time shared listening rooms with server-authoritative playback clocks and portable cross-backend track descriptors.
4. **Music Locker (`LockerService`):** Per-user private uploads of audio files stored in S3/MinIO (or a local filesystem backend for development) and streamed to any of the user's devices with range requests, content-hash deduplication, and per-user quotas.
5. **Family & Household Accounts (`FamilyService`):** Shared household libraries on top of the music locker or self-host mode, with separate member profiles, roles, single-use invites, opt-in locker sharing, and optional parental controls.
6. **Shared Metadata Cache (`MetadataService`):** Server-side caching of public lyrics, cover art, and MusicBrainz recording metadata so devices share one copy and stay within upstream rate limits.
7. **Opt-in Listening Stats and Recaps (`StatsService`):** Users who explicitly opt in can record plaintext listen metadata and fetch monthly/yearly recaps, top artists, tracks, and albums, plus expiring public share cards.
8. **Opt-In Social Features (`SocialService`):** Friends, profile discovery, friend-only now-playing presence, encrypted playlist share links, and public Jam room discovery. Nothing is shared unless the user explicitly enables it.
9. **Self-Host Music Library (`LibraryService`):** Optional scanning and streaming of a local music folder for NAS and home-server deployments, sharing the same accounts, devices, and sync state as the rest of Kopuzer.
10. **Opt-in Scrobble Relay (`ScrobbleService`):** Optional server-side forwarding of plaintext listens to Last.fm and ListenBrainz with queued retries, so offline devices do not lose scrobbles and service tokens live in one place.

### Design Principles

- **Stateless application replicas:** All durable state lives in PostgreSQL; all ephemeral challenges, IP rate limits, presence TTLs, and cross-replica fanout live in Redis. Any number of `kopuzer` pods can run behind a gRPC load balancer.
- **Zero-knowledge sync and remote control:** Sync operations, snapshots, playback state summaries, and remote control commands are opaque AEAD ciphertexts (`ciphertext`, `nonce`, `key_version`). The server never sees plaintext playlists, listening history, or track titles outside explicit Jam rooms, metadata cache lookups, the opt-in `StatsService` listening stats flow (`RecordListens`), and users who opt in to the scrobble relay. Sync itself stays end-to-end encrypted even when listening stats or the scrobble relay are enabled.
- **Shared public catalog cache:** Lyrics, cover art, and MusicBrainz metadata are public catalog data. Cached entries live in PostgreSQL and are shared by all authenticated users.
- **Opt-in observability:** OpenTelemetry OTLP exporting and Prometheus metrics are disabled by default (`OTEL_ENABLED=false`, `PROMETHEUS_METRICS_ENABLED=false`) so minimal self-hosted deployments incur zero telemetry overhead.

## 2. High-Level Topology

```mermaid
flowchart LR
    Desktop["Kopuz Desktop"] -->|gRPC HTTP/2 :50051| Ingress["Ingress / Load Balancer (TLS)"]
    Mobile["Kopuz Mobile"] -->|gRPC HTTP/2 :50051| Ingress
    Browser["Web Player + gRPC-web (HTTP/1.1) :8080 / :50051"] --> Ingress
    OAuthBrowser["OAuth Browser Callback"] -->|HTTPS :8080| Ingress

    Ingress --> Pod1["kopuzer Pod 1"]
    Ingress --> Pod2["kopuzer Pod N"]

    Pod1 --> PG[("PostgreSQL 17\nUsers, Identities, Passkeys,\nSync Ops, Snapshots, Jam Rooms,\nMetadata Cache, Library Tracks, Backups")]
    Pod2 --> PG

    Pod1 --> Redis[("Redis 7\nIP Rate Limits, Challenges,\nPresence TTLs, Pub/Sub Fanout")]
    Pod2 --> Redis

    Pod1 --> S3[("S3 / MinIO or Local Disk\nMusic Locker Blobs")]
    Pod2 --> S3

    Pod1 -.->|OTLP gRPC (default OFF)| OTel["OTel Collector -> Tempo"]
    Prom["Prometheus (default OFF)"] -.->|/metrics :8080| Pod1
    Grafana["Grafana"] -.-> Prom
    Grafana -.-> OTel
```

## 3. Wire Protocol & Ports

Kopuzer exposes two listeners:

| Port | Default Bind | Protocol | Purpose |
| ---- | ------------ | -------- | ------- |
| `50051` | `KOPUZER_GRPC_ADDR` | HTTP/2 gRPC + HTTP/1.1 gRPC-web | `AuthService`, `SyncService`, `BackupService`, `RemoteControlService`, `JamService`, `LockerService`, `FamilyService`, `MetadataService`, `LibraryService`, `PairingService`, `SocialService`, `ScrobbleService`, `StatsService`, `grpc.health.v1.Health`, `grpc.reflection.v1`, and gRPC-web browser access |
| `8080` | `KOPUZER_HTTP_ADDR` | HTTP/1.1 | `/healthz`, `/readyz`, `/metrics` (when enabled), `/oauth/{provider}/callback` (GET + POST deep-link handoff to `kopuz://auth/callback`), `/s/playlists/{token}` (public playlist share handoff page), public `/recap/{token}` and `/recap/{token}.svg` share cards, `/api/v1/hosted/...` (JSON/HTTP music hosting API), and the web player bundle (`/`, `/player/*`, `/favicon.ico`) |

Protobuf contracts live in the standalone `crates/kopuzer-proto` crate (`package kopuzer.v1`), compiled with pure-Rust `protox` so Kopuz clients and CI never require an external `protoc` binary.

### gRPC Service Surface

| Service | RPCs | Streaming | Auth Required |
| ------- | ---- | --------- | ------------- |
| `AuthService` | `RegisterWithPassword`, `LoginWithPassword`, `BeginOauth`, `CompleteOauth`, `BeginPasskeyLogin`, `FinishPasskeyLogin`, `RefreshToken`, `Logout` | Unary | Public (rate-limited on login) |
| `AuthService` | `BeginPasskeyRegistration`, `FinishPasskeyRegistration`, `ListPasskeys`, `DeletePasskey`, `GetProfile`, `RegisterDevice`, `ListDevices`, `RevokeDevice` | Unary | Bearer JWT |
| `SyncService` | `PushOps`, `PullOps`, `PutSnapshot`, `GetSnapshot`, `PruneOps`, `GetSyncStats`, `WatchOps` | Server stream (`WatchOps`) | Bearer JWT |
| `BackupService` | `UploadBackup`, `ListBackups`, `GetBackup`, `DeleteBackup` | Unary | Bearer JWT |
| `RemoteControlService` | `ConnectDevice`, `ListOnlineDevices`, `SendCommand` | Bidi stream (`ConnectDevice`) | Bearer JWT |
| `JamService` | `CreateRoom`, `JoinRoom`, `LeaveRoom`, `GetRoom`, `JamStream`, `SendJamFrame`, `WatchJamRoom` | Bidi stream (`JamStream`), server stream (`WatchJamRoom`) | Bearer JWT |
| `LockerService` | `UploadTrack`, `ListTracks`, `GetTrack`, `DeleteTrack`, `StreamTrack`, `GetUsage` | Client stream (`UploadTrack`), server stream (`StreamTrack`) | Bearer JWT |
| `FamilyService` | `CreateFamily`, `GetFamily`, `UpdateFamily`, `DeleteFamily`, `CreateInvite`, `JoinFamily`, `LeaveFamily`, `RemoveMember`, `UpdateMember`, `SetParentalControls`, `GetParentalControls`, `ListFamilyTracks`, `StreamFamilyTrack` | Server stream (`StreamFamilyTrack`) | Bearer JWT |
| `MetadataService` | `GetLyrics`, `GetCoverArt`, `GetTrackMetadata` | Unary | Bearer JWT |
| `LibraryService` | `ListTracks`, `GetTrack`, `StreamTrack`, `Rescan`, `GetStats` | Server stream (`StreamTrack`) | Bearer JWT |
| `PairingService` | `CreatePairingSession`, `GetPairingSession`, `CompletePairing` | Unary | Bearer JWT (session owner) |
| `PairingService` | `SubmitNewDevice`, `FetchPairingResult` | Unary | Pairing bearer token or short code |
| `SocialService` | `GetPrivacySettings`, `UpdatePrivacySettings`, `SearchProfiles`, `SendFriendRequest`, `RespondFriendRequest`, `RemoveFriend`, `ListFriends`, `ListFriendRequests`, `UpdateNowPlaying`, `GetNowPlaying`, `CreatePlaylistShare`, `RevokePlaylistShare`, `ListPublicJamRooms` | Unary | Bearer JWT |
| `SocialService` | `GetPlaylistShare` | Unary | Public by share token |
| `ScrobbleService` | `GetSettings`, `UpdateSettings`, `SubmitScrobbles`, `ListScrobbleQueue`, `RetryScrobbles` | Unary | Bearer JWT |
| `StatsService` | `GetSettings`, `UpdateSettings`, `RecordListens`, `GetRecap`, `CreateRecapShare`, `DeleteRecapShare` | Unary | Bearer JWT |

### Web Player, gRPC-web & CORS

The server hosts the web player from the HTTP listener (`/`, `/player/*`, `/favicon.ico`) and exposes the same API over gRPC-web on the gRPC listener via `tonic-web`. The player is a GPUI app compiled to `wasm32-unknown-unknown` (`crates/kopuzer-web`, its own Cargo workspace). It draws to one canvas through WebGPU, falling back to WebGL 2, with Inter and its icons embedded. It generates its protobuf types from `kopuzer-proto` with `prost` and speaks gRPC-web over `fetch`. The Tonic server enables HTTP/1.1 alongside HTTP/2 so existing native clients, health checks, and reflection keep working unchanged.

- `WEB_PLAYER_ENABLED` (default `true`) controls whether the static web routes respond. When disabled they return `404`; the gRPC-web layer remains active.
- `WEB_PLAYER_ALLOWED_ORIGINS` is a comma-separated CORS allowlist (default `*`). Methods `GET`, `POST`, `OPTIONS` are allowed with the gRPC-web headers (`content-type`, `authorization`, `x-grpc-web`, `x-user-agent`, `grpc-timeout`) and exposed trailer headers (`grpc-status`, `grpc-message`, `grpc-status-details-bin`).
- The web client authenticates with bearer access tokens kept in `sessionStorage`, refreshes expired tokens once through `RefreshToken`, and never uses cookies. TLS terminates at the ingress in production; browser apps served over HTTPS must call an HTTPS gRPC-web endpoint.
- `WEB_PLAYER_DIR` names the built bundle (`scripts/build-web.sh`). The hub reads it once at startup and serves the `.br` or `.gz` copy the browser accepts, with an `x-uncompressed-length` header for the loader's progress bar. Without a bundle, `/` serves a page explaining how to build one.
- Player responses carry a `Content-Security-Policy` that allows only self-hosted scripts plus `wasm-unsafe-eval`. Styles may be inline, because GPUI styles its canvas and IME textarea. Media may come from `blob:` and the hub. Responses also send `Cache-Control: no-cache`.
- The browser uses the unary/server-streaming Jam RPCs `SendJamFrame` and `WatchJamRoom` because gRPC-web does not support bidirectional streams. Playback controls, queue mutations, presence, policy enforcement, and clock synchronization match `JamStream`. Locker (`LockerService`), self-hosted library (`LibraryService`), and public room discovery (`SocialService`) calls are made by method path and show an unavailable notice when those optional services are not registered.
- Locker tracks play from a signed `/api/v1/hosted/tracks/{id}/stream-url`, so the browser seeks with range requests. Self-hosted tracks are buffered from `LibraryService/StreamTrack` before they play.
- Jam tracks the player enqueues carry `source_hints` (`kopuzer.locker` or `kopuzer.library` mapped to the track id). With "Listen in this tab" on, the player matches the room's current track by hint, or else by title and artist. It plays the match at the room's playhead, projected onto the hub clock from the lowest-latency `JamClockPing`, and corrects drift over 750 ms.

### Management Console

`/admin` (with `/admin.js` and `/admin.css`) serves a management console from the same static bundle, under the same CSP and `WEB_PLAYER_ENABLED` switch. It shares the web player's `sessionStorage` session and gRPC-web endpoint resolution (including `?grpc=`), so signing in once covers both pages in a tab. The console is per-account: Kopuzer has no admin role, so it manages what the signed-in user owns.

- **Overview:** `/healthz`, `/readyz` and `/metrics` reachability, the signed-in user and device, and a feature grid. Each optional service is probed with a cheap call; `UNIMPLEMENTED` means the build lacks the service, and `FAILED_PRECONDITION` from `LibraryService`/`MetadataService` means it is switched off (`SELF_HOST_MUSIC_DIR`, `METADATA_CACHE_ENABLED`). Any other answer, such as `NOT_FOUND` from `GetFamily`, counts as enabled.
- **Account & devices:** profile, `ListDevices` merged with `ListOnlineDevices`, `RevokeDevice`, `ListPasskeys`/`DeletePasskey`, and pairing availability. Pairing itself stays in the apps because it hands over the E2EE key, which the console never holds.
- **Sync:** `GetSyncStats` totals and per-namespace sizes, and a guarded `PruneOps` form.
- **Backups:** `ListBackups`, `GetBackup` downloads (still encrypted, as JSON with base64 `nonce` and `ciphertext`) and `DeleteBackup`.
- **Self-host library:** `GetStats`, `Rescan` (reports `ABORTED` as a scan already running) and `ListTracks` search with paging.
- **Music locker:** `GetUsage` against the quota, `ListTracks`, `DeleteTrack`, uploads through `POST /api/v1/hosted/tracks` (gRPC-web cannot client-stream `UploadTrack`), and signed stream links from `POST /api/v1/hosted/tracks/{id}/stream-url`.
- **Family:** create or join; rename, leave and delete; members with role changes, ownership transfer, locker sharing and removal; invites; a parental controls editor that shows UTC windows in local time; and the shared family library.
- **Social:** privacy settings, friends and requests, profile search, playlist share revocation and live public Jam rooms.
- **Scrobbling:** Last.fm and ListenBrainz settings (credentials are write-only) and the delivery queue with retry for failed rows.
- **Listening stats:** recording on/off (optionally purging history), month/year recaps in the browser's UTC offset, and recap share cards.
- **Metadata cache:** a lookup tool for `GetTrackMetadata`, `GetLyrics` and `GetCoverArt` that shows whether each answer came from the shared cache.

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

### 4.6 QR / Short-Code Device Pairing (`PairingService`)

Getting the account key onto a new phone no longer requires copying the long recovery code. A signed-in desktop creates a short-lived pairing session and the new device picks up the encrypted key through the hub:

1. The authenticated desktop calls `CreatePairingSession`. The hub returns `session_id`, an unguessable `pairing_token` (32 random bytes, base64url), an 8-character `pairing_code` from the unambiguous alphabet `ABCDEFGHJKLMNPQRSTUVWXYZ23456789`, and a `qr_payload` of the form `kopuz://pair?session=<session_id>&token=<pairing_token>`. TTL comes from `PAIRING_TTL_SECS` (default `120s`, minimum `30s`). Per-user creation is rate-limited to 30 sessions per 60 seconds.
2. The unauthenticated new device calls `SubmitNewDevice` with either the token or the short code plus `device_name`, `device_platform`, and its `public_key` bytes. Validation caps field sizes and requires a non-empty public key. Retrying with the same data is idempotent; a different key cannot overwrite an already submitted session. Valid sessions move from `waiting_for_device` to `device_ready`.
3. The desktop polls `GetPairingSession` (owner only) to observe status, expiry, and the new device's public key, name, and platform.
4. The desktop encrypts the account key for the new device's public key and calls `CompletePairing` with `ciphertext`, `nonce`, and `key_version`. The hub checks session ownership and `device_ready` status, caps ciphertext at 64 KiB and nonce at 64 bytes, and stores only the opaque sealed bytes. Sessions move to `completed` and cannot be overwritten.
5. The new device calls `FetchPairingResult` with its bearer token. Polling before completion returns the current status without consuming anything; a `completed` result returns `ciphertext`, `nonce`, `key_version`, `user_id`, and `session_id` once and atomically deletes the session and its token/code lookup keys so the bearer token cannot be replayed.

**Security notes:** The hub never sees the plaintext account key or device private key, only the routing metadata and ciphertext sealed for the new device's public key. Owner RPCs enforce that the JWT `sub` matches the session `user_id`; other users receive `NOT_FOUND`. Non-owner responses omit the new device public key. Session state transitions and single-use result consumption run as Redis Lua scripts so concurrent replicas cannot race. The pairing code is case-insensitive on input but only normalized uppercase alphabet characters are accepted. Expired sessions are reported as `expired` at read time.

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
| `playlists` | Versioned playlist create/update/delete and track entry put/move/delete payloads with stable UUIDs, fractional order keys, and tombstones | LWW meta and entry content/order registers on `(hlc_ms, device_id, client_seq)`; tombstones are retained; equal order keys break ties on entry id |
| `playlist_folders` | Versioned folder create/update/move/delete and playlist membership set/move/remove payloads | LWW folder and membership registers with the same comparator; tombstones are retained; missing or cyclic parents and deleted folders resolve to root deterministically |

The complete versioned JSON schemas, encryption constraints, merge rules, limits, and examples for the `playlists` and `playlist_folders` namespaces are specified in `docs/SYNC_PAYLOADS.md`. Queue handoff uses snapshot kind `queue-handoff-v1` for the latest active queue and `queue-handoff-v1:<device_id>` per device (the full kind must stay within 64 bytes); its payload and restore rules are also specified in `docs/SYNC_PAYLOADS.md`.

The portable profile (sources without credentials, themes, layout, playback and lyrics settings, Marketplace plugins) is one snapshot of kind `gpui-profile-v1`, restored on first contact and overwritten when it changes locally.

### Encrypted Full Backups (`BackupService`)

`BackupService` lets a device upload an opaque E2EE backup of its whole library database and settings and restore it on a new install, using the same account key as sync. The server stores only ciphertext and never decrypts backup payloads.

- `UploadBackup(device_id, label, schema_version, ciphertext, nonce, key_version)`: `device_id` follows the same binding rule as sync writes (empty uses the token device, a different claimed device returns `PERMISSION_DENIED`, and an empty token device accepts the claimed one). Ciphertext must be 1 byte to `BACKUP_MAX_BYTES` (default 64 MiB), the nonce at most 64 bytes, the label at most 128 bytes, and `key_version` at least 1. Retention keeps the newest `BACKUP_MAX_PER_DEVICE` (default 5, minimum 1) backups per `(user_id, device_id)` and deletes older rows in the same transaction as the insert. Because a token without a device may claim any `device_id`, a user may also hold at most `BACKUP_MAX_PER_USER` (default 20) backups in total; an upload that would exceed it after per-device trimming stores nothing and returns `RESOURCE_EXHAUSTED`. The `BackupService` accepts gRPC messages up to `BACKUP_MAX_BYTES` plus 64 KiB.
- `ListBackups(device_id)`: Returns metadata newest first, optionally filtered to one device.
- `GetBackup(id)`: Returns `found`, metadata, ciphertext, and nonce, enforcing ownership.
- `DeleteBackup(id)`: Deletes a backup owned by the caller, returning `NOT_FOUND` otherwise.

## 6. Anywhere Remote Control (`RemoteControlService`)

1. Each online Kopuz daemon opens a bidirectional `ConnectDevice` gRPC stream and sends `DeviceHello { device_id, name, platform, public_key }`.
2. The server writes presence JSON to Redis key `kopuzer:online:{user_id}:{device_id}` (TTL `90s`, refreshed by heartbeats and `DeviceStateUpdate`) and adds `device_id` to `kopuzer:online_set:{user_id}`.
3. The server subscribes to Redis Pub/Sub channel `kopuzer:remote:{user_id}:{device_id}`.
4. Another device calls `ListOnlineDevices` to populate Kopuz's External Devices picker, encrypts a command payload using the target device's `public_key`, and calls `SendCommand`.
5. `SendCommand` publishes the encrypted `RelayedCommand` onto `kopuzer:remote:{user_id}:{target_device_id}`. Whichever pod holds that device's active stream delivers it immediately and returns `delivered = (subscribers > 0)`.
6. When the stream closes, the server removes the device from Redis presence and decrements `kopuzer_active_device_tunnels`.

## 7. Listen-Together Jam Rooms (`JamService`)

### Room Lifecycle & Authorization

- `CreateRoom` persists a room in `jam_rooms` with a 6-character uppercase invite code drawn from an unambiguous 32-character alphabet (`ABCDEFGHJKLMNPQRSTUVWXYZ23456789`). Rooms are private by default (`jam_rooms.is_public = FALSE`); `CreateRoomRequest.is_public` opts a room into public discovery.
- `JoinRoom` resolves the invite code case-insensitively and returns the current `JamRoom` snapshot. Public rooms are still joined with the invite code; `ListPublicJamRooms` only advertises them to authenticated users.
- `JamControlPolicy` is enforced server-side on every mutation frame:
  - `HOST_TRANSPORT_SHARED_QUEUE` (default): Host controls playback (`SetPlayback`) and removals; any member may `Enqueue`.
  - `EVERYONE`: Any room member may control playback, enqueue, and remove tracks.
  - `HOST_ONLY`: Only the host may mutate playback or queue.

### Clock Synchronization & Drift Control

- Every `JamSetPlayback` stamps `anchor_server_ms = Utc::now().timestamp_millis()` and increments `rev` before persisting to PostgreSQL and publishing to Redis channel `kopuzer:jam:{room_id}`.
- `SendJamFrame` applies `JamClientFrame` payloads through the same policy checks as `JamStream` and returns `JamFrameAck`; `WatchJamRoom` registers presence, sends an initial room snapshot, and forwards live broadcasts until the client disconnects. Playback and queue frames are accepted only from a device that currently has `WatchJamRoom` or `JamStream` open for the room as the same user; otherwise the call fails with `FAILED_PRECONDITION`. A `JamClockPing` needs no presence and its `JamClockPong` is returned in `JamFrameAck.clock_pong` to the sender only, so browser clients compute RTT and clock offset without a Redis round trip or fan-out to other members.
- Clients measure clock offset against the hub via `JamClockPing` -> `JamClockPong { client_sent_ms, server_received_ms, server_sent_ms }`:
  - `rtt = client_received_ms - client_sent_ms`
  - `offset = ((server_received_ms - client_sent_ms) + (server_sent_ms - client_received_ms)) / 2`
  - Expected live playback position when `playing == true`: `anchor_position_ms + (client_now_ms + offset - anchor_server_ms)`
- Recommended client drift handling: ignore `< 50 ms`, gently nudge playback speed (`0.98x`-`1.02x` via Kopuz's `SetSpeed`) for `50-400 ms`, hard-seek above `400 ms`.

### Cross-Backend Track Resolution

Each `JamTrack` carries `musicbrainz_recording_id`, `isrc`, `title`, `artist`, `album`, `duration_ms`, and optional `source_hints` (e.g. `ytmusic`, `spotify`). Each participant's Kopuz daemon resolves tracks against its own active source (Jellyfin, Navidrome, YouTube Music, Spotify, or local files).

## 8. Music Locker (`LockerService`)

Kopuz sees the locker as one more music source next to Jellyfin, Subsonic, and the rest. Every RPC requires a Bearer JWT; tracks are private to the user who uploaded them and another user receives `NOT_FOUND` for foreign track IDs.

### Upload and Validation

- `UploadTrack` is a client stream. The first message must be `UploadTrackMeta`, followed by raw `chunk` messages. Metadata appearing again mid-stream is rejected.
- The server writes chunks to a temp file under `LOCKER_TMP_DIR` while computing a streaming SHA-256. Temp files are removed on success and on any error.
- `LOCKER_MAX_TRACK_BYTES` (default `512 MiB`) caps the received size. Declared `size_bytes`, when non-zero, must match the received size; declared `sha256`, when present, must match the computed digest. Mismatches return `INVALID_ARGUMENT`.
- `filename`, `title`, `artist`, `album`, and `content_type` have length and control-character validation. `content_type` is required to be an `audio/*` type; when empty it is inferred from the extension (`.flac`, `.mp3`, `.m4a`/`.mp4`, `.ogg`, `.opus`, `.wav`, `.aac`). An empty title defaults to the filename stem.

### Storage Backends and Configuration

| Variable | Default | Purpose |
| -------- | ------- | ------- |
| `LOCKER_STORAGE_BACKEND` | `local` | `local` filesystem or `s3` (S3/MinIO) |
| `LOCKER_DATA_DIR` | `./data/locker` | Local blob root |
| `LOCKER_TMP_DIR` | `<LOCKER_DATA_DIR>/tmp` | Upload staging directory |
| `LOCKER_MAX_TRACK_BYTES` | `536870912` (512 MiB) | Per-track upload limit, must be > 0 |
| `LOCKER_QUOTA_BYTES` | `10737418240` (10 GiB) | Per-user quota, must be > 0 |
| `LOCKER_S3_ENDPOINT` | required for `s3` | S3/MinIO endpoint URL |
| `LOCKER_S3_BUCKET` | required for `s3` | Bucket name |
| `LOCKER_S3_REGION` | `us-east-1` | SigV4 signing region |
| `LOCKER_S3_ACCESS_KEY` | required for `s3` | Access key ID |
| `LOCKER_S3_SECRET_KEY` | required for `s3` | Secret access key |
| `LOCKER_S3_PATH_STYLE` | `true` | Path-style requests (recommended for MinIO) |

Configuration is validated at startup: `s3` requires endpoint, bucket, access key, and secret key, and limits must be positive. The S3 backend sends SigV4-signed `PUT`, `GET`, `DELETE`, and `HEAD` requests (with `x-amz-content-sha256` payload hashes and signed `Range` headers) using `reqwest`. Object keys are sharded as `blobs/<first two hash chars>/<sha256>` and validated against path traversal.

### Deduplication, Ref Counting, and Quota

- `locker_blobs` is a global table keyed by SHA-256 storing `object_key`, `size_bytes`, and `ref_count`. `locker_tracks.blob_hash` references it.
- Uploading bytes whose blob already exists reuses the stored object and increments `ref_count` instead of writing a second object. A user may upload the same bytes again under different metadata; that creates another track row sharing the blob.
- Deleting a track decrements `ref_count`. When it reaches zero the blob row is deleted and the stored object is removed before that transaction commits, while the blob row is still locked. A concurrent upload of the same bytes waits on that row, sees it gone, and writes the object again, so a late delete can never remove an object a newer track depends on. A failed object delete is logged and only leaks storage.
- Per-user usage is the sum of the sizes of distinct blobs referenced by that user's tracks. The quota check runs inside the upload transaction under a per-user advisory lock (`pg_advisory_xact_lock`), so concurrent uploads cannot exceed the quota. Re-uploading a blob the user already references adds no quota. Exceeding the quota returns `RESOURCE_EXHAUSTED`.
- `GetUsage` returns `used_bytes`, `quota_bytes`, and `track_count`.

### Listing and Streaming

- `ListTracks` returns tracks newest first with a deterministic `(created_at DESC, id DESC)` order. `limit` defaults to `100` and is capped at `500`; `page_token` is an opaque base64 keyset cursor encoding the last track's timestamp and ID. Invalid tokens return `INVALID_ARGUMENT`.
- `StreamTrack` serves `STREAM_QUALITY_UNSPECIFIED` and `STREAM_QUALITY_ORIGINAL` as the stored bytes with `transcoded = false`. The Opus and AAC qualities are transcoded on demand and served with `transcoded = true`, the output `content_type`, and the transcoded `total_size`.
- Byte ranges are supported via `offset` and `length` (`length = 0` streams to the end). `offset > size` returns `OUT_OF_RANGE`, while `offset == size` yields an empty stream. For transcoded qualities the range applies to the transcoded bytes. Chunks are emitted at most 64 KiB each with `content_type`, absolute `offset`, and `total_size`.

### Hosted Music HTTP API (`/api/v1/hosted`)

The Axum HTTP server exposes a versioned JSON/HTTP interface over the same `Locker` used by the gRPC `LockerService`. It complements gRPC for browser and media-player clients, including the Kopuz web player, and uses snake_case JSON fields matching the protobuf contract.

| Method | Path | Auth | Purpose |
| ------ | ---- | ---- | ------- |
| `GET` | `/api/v1/hosted` | Public | API name, version, capabilities, endpoints, and auth notes |
| `GET` | `/api/v1/hosted/openapi.yaml` | Public | Embedded OpenAPI 3.0.3 document (`docs/openapi/hosted.yaml`) |
| `POST` | `/api/v1/hosted/tracks` | Bearer JWT | Raw-body streaming upload (`201 Created`, `Location` header, `LockerTrack` JSON) |
| `GET` | `/api/v1/hosted/tracks` | Bearer JWT | Paginated list (`limit`, `page_token`) returning `tracks` and `next_page_token` |
| `GET` | `/api/v1/hosted/tracks/{id}` | Bearer JWT | Track metadata (`404` when missing or owned by another user) |
| `DELETE` | `/api/v1/hosted/tracks/{id}` | Bearer JWT | Delete a track (`204 No Content`, or `404`) |
| `GET` / `HEAD` | `/api/v1/hosted/tracks/{id}/stream` | Bearer JWT or a signed URL (`uid`, `exp`, `sig`) | Full (`200`) or single byte-range (`206`) streaming; `HEAD` returns headers only |
| `POST` | `/api/v1/hosted/tracks/{id}/stream-url` | Bearer JWT | Mint a signed stream URL for one track (`?ttl_secs=`, default 3600, max 21600). The HMAC-SHA256 signature, keyed with `JWT_SECRET`, covers user, track and expiry. Full access tokens are never accepted in the query string, since URLs leak into history and proxy logs |
| `GET` | `/api/v1/hosted/usage` | Bearer JWT | `used_bytes`, `quota_bytes`, and `track_count` |

- **Uploads:** The request body is the raw audio stream mapped into `UploadTrackMeta` from `X-Track-Filename` (default `upload`), `X-Track-Title`, `X-Track-Artist`, `X-Track-Album`, `X-Track-Number`, `X-Track-Explicit`, `Content-Type`, and optional `X-Track-Sha256`. The Axum default body limit is disabled on this route so `LOCKER_MAX_TRACK_BYTES` and the per-user quota apply.
- **Streaming:** Supports one `Range: bytes=start-end`, `bytes=start-`, or `bytes=-suffix` header. Responses include `Accept-Ranges: bytes`, `Content-Type` from the stored track, and exact `Content-Length`; ranged responses add `Content-Range`. Unsatisfiable or malformed ranges (including multi-range headers) return `416 Range Not Satisfiable` with `Content-Range: bytes */<size>`. The stream maps locker `TrackChunk` data directly to the response body without buffering the full track.
- **Errors:** All errors use `{"error": {"code": "<snake_case>", "message": "<human message>"}}` with gRPC status mapping (`INVALID_ARGUMENT` 400, `UNAUTHENTICATED` 401, `PERMISSION_DENIED` 403, `NOT_FOUND` 404, `FAILED_PRECONDITION` 412, `OUT_OF_RANGE` 416, `RESOURCE_EXHAUSTED` 429, `UNIMPLEMENTED` 501, `UNAVAILABLE` 503, `ABORTED` 409, default 500 with a generic message). Internal error details are logged rather than returned to clients.

### Server-Side Transcoding and Local Cache

- Transcoding is performed with `ffmpeg` into a local cache under `TRANSCODE_CACHE_DIR` (default `<LOCKER_DATA_DIR>/transcodes`). Transcodes are never written to the locker blob store. Cache entries depend only on the source blob hash and quality, so users with identical blobs share entries.
- Quality mapping:

| Quality | Codec | Bitrate | Container | `content_type` | Extension |
| ------- | ----- | ------- | --------- | -------------- | --------- |
| `STREAM_QUALITY_OPUS_64` | `libopus` | `64k` | `ogg` | `audio/ogg` | `ogg` |
| `STREAM_QUALITY_OPUS_96` | `libopus` | `96k` | `ogg` | `audio/ogg` | `ogg` |
| `STREAM_QUALITY_OPUS_128` | `libopus` | `128k` | `ogg` | `audio/ogg` | `ogg` |
| `STREAM_QUALITY_AAC_128` | `aac` | `128k` | `adts` | `audio/aac` | `aac` |
| `STREAM_QUALITY_AAC_192` | `aac` | `192k` | `adts` | `audio/aac` | `aac` |

- ffmpeg is invoked as `ffmpeg -vn -map 0:a:0 -c:a <codec> -b:a <k>k -f <container> <output>` against a temporary source file streamed to disk. The output is written to a temporary file in the cache directory and atomically renamed into place.
- Cache metadata lives in the `transcode_cache` table keyed by `(blob_hash, quality)` and stores the relative `object_key` (`transcodes/<hash>/<quality>.<ext>`), `size_bytes`, `content_type`, and access timestamps. Cache hits verify that the file still exists and matches the recorded size, then update `last_accessed_at`.
- Concurrent misses for the same `(blob_hash, quality)` serialize on a PostgreSQL transaction-scoped advisory lock (`pg_advisory_xact_lock`), so only one ffmpeg run executes while the others read the resulting cache entry. Temporary input and output files are removed on every error path.
- After inserting an entry, least recently accessed entries are evicted in the same transaction until the total cached size is at most `TRANSCODE_CACHE_MAX_BYTES`; evicted files are removed best-effort after commit.
- Deleting the last track that references a blob removes its blob row, which cascades `transcode_cache` rows, and the server removes the corresponding cache files.
- Errors: `TRANSCODE_ENABLED=false` returns `FAILED_PRECONDITION` (`transcoding is disabled`). A missing or failing ffmpeg returns `FAILED_PRECONDITION` or `INTERNAL` with the spawn error or an stderr snippet. Timeouts return `INTERNAL`.

| Variable | Default | Purpose |
| -------- | ------- | ------- |
| `TRANSCODE_ENABLED` | `true` | Enable on-demand transcoding |
| `FFMPEG_PATH` | `ffmpeg` | ffmpeg executable path |
| `TRANSCODE_CACHE_DIR` | `<LOCKER_DATA_DIR>/transcodes` | Local transcode cache root |
| `TRANSCODE_CACHE_MAX_BYTES` | `10737418240` (10 GiB) | Cache size cap, must be > 0 |
| `TRANSCODE_TIMEOUT_SECS` | `120` | Per-transcode timeout, minimum 1 |
| `TRANSCODE_MAX_CONCURRENT` | `2` | ffmpeg jobs run at once; more wait. Each job holds one DB connection while it runs, minimum 1 |

## 9. Family & Household Accounts (`FamilyService`)

Households share a music library across separate Kopuz profiles. Every RPC requires a Bearer JWT, and a user belongs to at most one family at a time.

### Family Model and Member Isolation

- **Separate accounts:** Every family member is a distinct Kopuz user account with its own user ID, devices, and E2EE sync state. Favorites, listening history, playlists, and settings stay isolated per `user_id` because they are synced under that member's own account key.
- **Family display overrides:** `FamilyMember.profile_name` (max 80 chars) and `avatar_url` (max 512 chars) are family-level display overrides only. `profile_name` falls back to the account `display_name` in `owner_display_name`; an empty avatar override falls back to the account avatar.
- **Roles:** `OWNER`, `ADULT`, and `CHILD`. A family has exactly one owner. The owner can rename the family, delete it, change roles, transfer ownership, remove non-owners, edit non-owner profiles and sharing, and manage parental controls. Adults can rename the family, create invites, remove non-owner members, and manage parental controls, but cannot delete the family, change roles, or remove the owner. Children cannot invite, remove, or manage controls. Any member can update their own profile and sharing.
- **Ownership transfer:** `UpdateMember` with `update_role = true` and `role = FAMILY_ROLE_OWNER` transfers ownership to another member who is currently an `ADULT`; the outgoing owner becomes an `ADULT` in the same transaction.
- **Leaving and removal:** An owner with remaining members must transfer ownership or remove them before leaving; the last member leaving deletes the family. `RemoveMember` cannot target the owner or yourself (use `LeaveFamily`).

### Invites and Limits

- Codes are 8 characters drawn from `ABCDEFGHJKLMNPQRSTUVWXYZ23456789`, single-use, and expire after `FAMILY_INVITE_TTL_SECS` (default `86400`, minimum `60`).
- `CreateInvite` is available to owners and adults. `FAMILY_ROLE_UNSPECIFIED` defaults to `ADULT`; `FAMILY_ROLE_OWNER` is coerced to `ADULT`; `CHILD` is allowed.
- A family holds at most 50 unused invites at once; expired ones are purged when a new invite is created, and the 51st pending invite returns `RESOURCE_EXHAUSTED`.
- An invite carries its creator's authority: if the creator leaves, is removed, or is changed to `CHILD`, their pending invites return `NOT_FOUND` on join.
- `JoinFamily` validates the code, expiry, single-use state, caller's current family membership, and `FAMILY_MAX_MEMBERS` (default `12`, minimum `2`) inside one transaction with row locks on the invite and family rows. Concurrent joins with the same code therefore succeed for exactly one caller.

### Shared Libraries

- Locker sharing is opt-in per member: `share_locker` defaults to `false`. `ListFamilyTracks` returns tracks owned by members of the caller's family with `share_locker = true`; a member's own tracks appear in the family listing only when their own `share_locker` is also `true`.
- Results are ordered newest first by `(created_at DESC, id DESC)`, with `limit` defaulting to `100` and capped at `500`, and an opaque keyset `page_token`.
- `StreamFamilyTrack` accepts a track when the caller owns it or the owner shares their locker and both are in the same family; otherwise it returns `NOT_FOUND`. It validates parental controls before delegating to the locker's range streaming and on-demand transcoding. As in `LockerService`, `STREAM_QUALITY_UNSPECIFIED` and `STREAM_QUALITY_ORIGINAL` serve the stored bytes, and the Opus/AAC qualities are transcoded on demand.

### Parental Controls

- Controls are stored per child member and can be set by the owner or an adult. They are enforced only while the member's role is `CHILD`, and changing a child to `ADULT` deletes their stored controls, so a later demotion starts from defaults. Reading is allowed for the child themselves or for an owner/adult in the same family; owner/adult self-reads return defaults.
- `allow_explicit = false` hides explicit tracks from that child's `ListFamilyTracks` results and rejects explicit tracks in `StreamFamilyTrack` with `PERMISSION_DENIED`.
- `allowed_start_minute_utc` and `allowed_end_minute_utc` are UTC minutes in `0..=1440`. Both `0` means all day; otherwise the window is `[start, end)` and wraps across midnight when `start > end`. Streaming outside the window returns `PERMISSION_DENIED` (`outside allowed hours`). Equal non-zero start and end values are rejected.
- `max_track_duration_ms` is stored and returned (`0` means unlimited). Locker track metadata does not carry duration yet, so this limit is informational until duration metadata is added to the locker contract.

### Family Configuration

| Variable | Default | Purpose |
| -------- | ------- | ------- |
| `FAMILY_MAX_MEMBERS` | `12` | Maximum members per family, minimum `2` |
| `FAMILY_INVITE_TTL_SECS` | `86400` | Invite lifetime in seconds, minimum `60` |

## 10. Shared Metadata Cache (`MetadataService`)

`MetadataService` is a shared, server-side cache in front of three public catalog providers. Every RPC requires a Bearer JWT (`AppState::authenticate`), validates that search keys are present and bounded in length (text fields at most 512 bytes, MBIDs at most 128 bytes, ISRCs at most 32 bytes), and returns `INVALID_ARGUMENT` on bad input. When `METADATA_CACHE_ENABLED=false`, RPCs return `FAILED_PRECONDITION` after authentication and make no outbound requests.

### Upstream Providers

| RPC | Provider | Upstream Request | Notes |
| --- | -------- | ---------------- | ----- |
| `GetLyrics` | LRCLIB (`LRCLIB_BASE_URL`, default `https://lrclib.net`) | `GET /api/get?track_name=...&artist_name=...&album_name=...&duration=...` | Duration is sent in seconds (`duration_ms / 1000`). `syncedLyrics` is parsed from LRC timestamps into `LyricLine` entries; `plainLyrics` populates `plain_lyrics` and is derived from synced lines when absent. Upstream 404 or empty lyrics returns `found=false`. |
| `GetCoverArt` | Cover Art Archive (`COVERART_BASE_URL`, default `https://coverartarchive.org`) | `GET /release/{release_id}/front-{size}` | `size` defaults to `500` and accepts `250`, `500`, or `1200`. Redirects are followed (up to 10). Only `image/*` content types are accepted, with a 10 MiB body cap. When `release_id` is missing, the release is resolved through MusicBrainz recording metadata using `recording_id` (or title/artist search) and each returned release ID is tried in order. |
| `GetTrackMetadata` | MusicBrainz (`MUSICBRAINZ_BASE_URL`, default `https://musicbrainz.org`) | `GET /ws/2/recording/{mbid}?fmt=json&inc=releases+artist-credits` or `GET /ws/2/recording?query=...&fmt=json&limit=1` | Parses title, artist credit, first release album and album artist, release IDs, duration, and ISRC. MusicBrainz requests are globally rate limited to at most 1 request per second per replica and send `METADATA_USER_AGENT` (default `kopuzer/0.1.0 (https://github.com/Kopuz-org/kopuzer)`). |

All upstream HTTP calls use `METADATA_HTTP_TIMEOUT_SECS` (default `10`). Network failures, timeouts, and non-404 upstream HTTP errors return gRPC `UNAVAILABLE` and are not cached. Malformed upstream payloads, unexpected non-image cover responses, and oversized bodies return `INTERNAL` and are not cached. Upstream 404s are cached as negative entries.

### Cache Storage, Keys, and TTLs

Cached entries live in PostgreSQL table `metadata_cache` (`cache_key TEXT PRIMARY KEY`, `kind`, `payload BYTEA`, `content_type`, `provider`, `source_url`, `found`, `fetched_at`, `expires_at`) and are shared across all users. Payloads are self-contained encoded protobuf messages; cover rows also store the image content type. Fresh rows with `expires_at > NOW()` are served with `from_cache=true`, including negative entries (`found=false`, `from_cache=true`). Expired rows are ignored and deleted on read; when `METADATA_ENABLED` is on, an hourly task also deletes every expired row so keys that are never requested again do not accumulate.

Cache keys are namespaced by kind and normalized (trimmed, case-folded, whitespace-collapsed) query:

| Kind | Key format |
| ---- | ---------- |
| Lyrics | `lyrics:<sha256(length-prefixed normalized title, artist, album, duration_ms, recording_id)>` |
| Cover art | `cover:<release_id>:<size>`, or `cover:recording:<recording_id>:<size>` / `cover:search:<sha256>:<size>` when no release ID is supplied |
| Track metadata | `meta:<recording_id>`, `meta:isrc:<isrc>`, or `meta:search:<sha256 of normalized title/artist>` |

`METADATA_POSITIVE_TTL_SECS` (default `604800`, 7 days) applies to found results and `METADATA_NEGATIVE_TTL_SECS` (default `3600`, 1 hour) applies to negative markers. Writes use `INSERT ... ON CONFLICT DO UPDATE`, so concurrent misses for the same key are safe: duplicate upstream fetches may occur (single-flight coalescing is not implemented), but each row is replaced atomically with a complete payload and readers never observe partial data.

## 11. Friends, Presence & Sharing (`SocialService`)

### Privacy Defaults

All three privacy booleans live in `social_privacy_settings` and default to `false` for every user: `discoverable`, `share_now_playing`, and `allow_friend_requests`. `GetPrivacySettings` returns the stored row or all-false defaults. `UpdatePrivacySettings` is a replace-all update: proto3 booleans that are not set become `false`, so clients send the complete desired state.

### Profile Discovery & Friendships

- `SearchProfiles` returns at most 20 users with `discoverable = true`, excluding the caller. It matches `display_name ILIKE %query%` (with LIKE metacharacters escaped) or an exact case-insensitive email match when the query looks like an email. Blank queries return an empty list. Results expose `user_id`, `display_name`, `avatar_url`, and `relationship` (`none`, `friend`, `incoming_request`, or `outgoing_request`); email addresses are never returned.
- `friendships` stores one canonical ordered pair `(user_low, user_high)` with `requested_by` and status `pending` or `accepted`.
- `SendFriendRequest` requires an existing target other than the caller, with `discoverable = true` and `allow_friend_requests = true`. Existing accepted friendships and pending requests (in either direction) return `ALREADY_EXISTS`; a reverse pending request tells the caller to respond instead.
- `RespondFriendRequest` is accepted only from the addressee (the party that is not `requested_by`) of a pending request. Accepting sets `accepted` and `responded_at`; rejecting deletes the pending row and returns a `rejected` `Friendship` without persisting it. `RemoveFriend` deletes an accepted pair. `ListFriends` returns accepted friends; `ListFriendRequests` returns incoming and outgoing pending requests.
- Privacy changes affect discovery and new requests immediately, while accepted friendships remain until removed. Now-playing visibility is checked at read time.

### Now Playing

- `UpdateNowPlaying` requires `share_now_playing = true` and returns `FAILED_PRECONDITION` when sharing is disabled, except `clear = true`, which always deletes the caller's row. Field lengths are bounded (`source` <= 64 bytes, `track_key` <= 512, `title`/`artist`/`album` <= 512) and `position_ms` must be non-negative.
- `social_now_playing` stores one row per user with `updated_at = NOW()` and nothing in Redis. `GetNowPlaying` is allowed for the caller or an accepted friend, requires the target's `share_now_playing = true` at read time, and returns `found = false` when the target has disabled sharing or the row is older than `SOCIAL_NOW_PLAYING_TTL_SECS` (default `600` seconds). `updated_at_unix_ms` is included.

### Encrypted Playlist Shares

- The server treats `ciphertext` as an opaque encrypted payload and never decrypts it. `CreatePlaylistShare` validates `title` (1 to 200 characters), non-empty `ciphertext` (at most 2 MiB), `nonce` (at most 64 bytes), `key_version`, and `expires_in_secs` (0 uses `PLAYLIST_SHARE_TTL_SECS`, default 90 days; negative values and values over 365 days are rejected). A user may hold at most 100 unrevoked, unexpired shares; past that `CreatePlaylistShare` returns `RESOURCE_EXHAUSTED`.
- Each share gets a 32-byte random URL-safe base64 token and returns `url_path = /s/playlists/{token}`. `GetPlaylistShare` is public by token and returns `NOT_FOUND` when missing, revoked, or expired. `RevokePlaylistShare` requires auth and the owner; revoking someone else's token returns `NOT_FOUND`.
- `GET /s/playlists/{token}` serves a small HTML handoff page that displays the escaped share title and links to `kopuz://playlist/share?token=...`. Any URL fragment (for example a client-side decryption key) is preserved by a tiny inline script and passed to Kopuz locally; missing or expired tokens return 404.

### Public Jam Rooms

- `jam_rooms.is_public` defaults to `FALSE`; existing rooms remain private after migration. `ListPublicJamRooms` requires authentication, returns only `is_public = TRUE` rooms that currently have at least one connected member (Redis presence), newest first (default limit 50, max 100), joins the host display name, and includes `invite_code`, `policy`, and `member_count`. Rooms are never deleted, so idle public rooms are not advertised; the newest 500 public rooms are considered per call. Joining still requires the invite code.

### Social Configuration

| Variable | Default | Purpose |
| -------- | ------- | ------- |
| `SOCIAL_NOW_PLAYING_TTL_SECS` | `600` | Maximum age of a now-playing row before `GetNowPlaying` reports `found = false` |
| `PLAYLIST_SHARE_TTL_SECS` | `7776000` (90 days) | Default playlist share lifetime when `expires_in_secs = 0` |

## 12. Self-Host Music Library (`LibraryService`)

Self-host mode turns a Kopuzer instance into a small personal music server for people running it on a NAS or home server: point it at a folder, and every authenticated Kopuz device can browse and stream it from anywhere. Accounts, devices, tokens, remote control, and E2EE sync are shared with the rest of the instance.

### Configuration

| Variable | Default | Meaning |
| -------- | ------- | ------- |
| `SELF_HOST_MUSIC_DIR` | unset | Folder to scan and serve. Empty or unset disables self-host mode; every `LibraryService` RPC then returns `FAILED_PRECONDITION`. The folder must exist and be a directory at startup. |
| `SELF_HOST_SCAN_ON_STARTUP` | `true` | Spawn a background scan after migrations. The scan runs after the server is wired and never blocks startup. |
| `SELF_HOST_RESCAN_INTERVAL_SECS` | `0` | `0` disables periodic rescans. Positive values below `60` are raised to `60` seconds; the periodic task runs after the initial delay. |

### Scanning and Metadata

- The folder is walked recursively, skipping entries whose names start with `.` and skipping symlinks entirely (files and directories) so links cannot create cycles or escape the root.
- Indexed extensions: `flac`, `mp3`, `m4a`, `mp4`, `ogg`, `opus`, `wav`, `aac`, `aiff`, `wma`. Content types are inferred from the extension (`audio/flac`, `audio/mpeg`, `audio/mp4`, `audio/ogg`, `audio/opus`, `audio/wav`, `audio/aac`, `audio/aiff`, `audio/x-ms-wma`).
- Tags and duration are read with `lofty` on a blocking worker. Missing tags fall back to the filename stem for title, parent directories (`Artist/Album/track.ext`) for artist and album, and explicit defaults to `false`. Unparseable/dummy files are still indexed with fallback metadata and duration `0`.
- Scans are serialized by an in-process Tokio mutex. Each scan replaces the index in one PostgreSQL transaction: new rows are inserted, changed rows are updated in place, unchanged rows only refresh `scanned_at`/`available`, and rows whose files disappeared are marked `available = FALSE` (hidden from every RPC) rather than deleted. The track `id` is preserved across rescans as long as `relative_path` is unchanged, including when a file disappears and later returns. If the root itself cannot be resolved or listed (for example an unmounted share), the scan fails and the index is left untouched instead of being treated as an empty library.

### API Behavior and Streams

- `ListTracks` supports `query` (case-insensitive substring match on title, artist, album, and relative path with literal `%`/`_`/`\`), default `limit` 100 (max 500), and an opaque base64url `page_token`. Invalid tokens return `INVALID_ARGUMENT`.
- `GetTrack` returns the stored metadata for a track id; unknown, unavailable, or malformed ids fail (`NOT_FOUND` / `INVALID_ARGUMENT`).
- `StreamTrack` opens the canonicalized file under the root, verifies the canonical path is still inside the root, and streams 64 KiB `LibraryChunk` frames carrying `content_type`, chunk byte `offset`, and `total_size`. `length = 0` reads to end of file; `offset > total_size` returns `OUT_OF_RANGE`; `offset == total_size` returns an empty stream. Files removed after scanning return `NOT_FOUND`. Reads seek and run on Tokio's async file I/O so streaming does not block async workers.
- `Rescan` returns `{ added, updated, removed, total }`, where `removed` counts tracks newly marked unavailable. A `Rescan` that arrives while another scan (manual, startup, or periodic) is running returns `ABORTED` instead of queueing a second full scan.
- `GetStats` returns available track count, total bytes, canonical root path, and the last scan timestamp in Unix milliseconds (`0` if never scanned).

### Storage

`library_tracks` (migration `20261218000003_self_host_library.sql`) stores `id UUID PRIMARY KEY`, unique `relative_path`, metadata fields, `size_bytes`, `content_type`, `mtime_unix_ms`, `available`, `scanned_at`, and `updated_at`, with indexes on `(available, title)` and `(available, artist)` for listing.

### Security Notes

- Every `LibraryService` RPC requires a Bearer JWT verified with `AppState::authenticate`.
- The library is instance-wide: all authenticated users share the same tracks. There is no admin role, so `Rescan` and `GetStats` are available to any authenticated user.
- Stored relative paths are validated to contain only normal components; before streaming, the path is joined to the canonical root, canonicalized, and checked with `starts_with(canonical_root)`, which blocks `..` traversal and symlinks that point outside the root.
- Mount the music folder read-only in containers (`:ro`); Kopuzer only reads it. Self-host mode is per replica or shared volume, unlike the database-backed sync state.

## 13. Opt-in Listening Stats and Recaps (`StatsService`)

Listening stats are strictly opt-in and off by default because sync is otherwise end-to-end encrypted. Only `RecordListens` carries plaintext listen metadata (`source`, `track_key`, `title`, `artist`, `album`, `duration_ms`, `played_at`, optional ids); all other sync namespaces remain opaque AEAD ciphertexts.

- **Settings:** `GetSettings` returns `enabled` (`false` when no settings row exists). `UpdateSettings` with `enabled=true` records the opt-in. Setting `enabled=false` keeps retained history unless `purge_existing=true`, which deletes the user's `listen_events` and `recap_shares` in one transaction. While disabled, `RecordListens` fails with `FAILED_PRECONDITION("listening stats are disabled, enable opt-in first")`.
- **Validation and deduplication:** `RecordListens` accepts at most 500 listens per batch. `source` (64 bytes), `track_key` (512), `title` (512), and `artist` (512) are required and non-empty after trimming. `album` (512), `recording_id` (128), `isrc` (64), and `client_id` (128) are optional. `duration_ms` must be 1 to 24 hours, and `played_at_unix_ms` must be positive and at most 5 minutes in the future. When `client_id` is non-empty, duplicates are deduplicated per `(user_id, client_id)` through a partial unique index with `ON CONFLICT DO NOTHING`; the response reports `accepted` and `deduplicated` counts. Empty `client_id` values are never deduplicated.
- **Recap bounds:** `GetRecap` and `CreateRecapShare` take `period` (`"month"` or `"year"`, empty defaults to `"month"`), `anchor` (`YYYY-MM` or `YYYY`, empty defaults to the current period in the supplied offset), and `utc_offset_minutes` (clamped to `-840..=840`). Local midnight at the period start and end are converted from the fixed offset to UTC, yielding a half-open `[start, end)` range used for all queries. `Recap.period_start` and `Recap.period_end` are UTC RFC 3339 timestamps.
- **Aggregations:** Totals are `COUNT(*)`, `SUM(duration_ms)`, `COUNT(DISTINCT LOWER(BTRIM(artist)))`, and `COUNT(DISTINCT (source, track_key))`. Top lists are computed in PostgreSQL with the `(user_id, played_at)` index and deterministic ordering (`plays DESC`, `total_ms DESC`, `key ASC`, with `source ASC` for tracks): top 5 artists (`key = LOWER(BTRIM(artist))`), top 10 tracks (grouped by `(source, track_key)`), and top 5 albums (`key = LOWER(BTRIM(album))`, skipping empty albums). When stats are disabled, `GetRecap` still validates the period and returns an empty recap with `enabled=false` and zero totals instead of exposing retained events.
- **Shares:** `CreateRecapShare` freezes the computed recap as JSONB in `recap_shares` under a random 32-byte base64url token and returns `url_path = "/recap/{token}"` with `expires_at_unix_ms`. Links expire after `RECAP_SHARE_TTL_SECS` (default 30 days, minimum 60 seconds); later listens never mutate an existing snapshot. `DeleteRecapShare` removes only the caller's own share. A user may hold at most 50 unexpired recap shares (`RESOURCE_EXHAUSTED` past that); creating a share also deletes that user's expired ones.
- **Public HTTP:** `GET /recap/{token}` returns an HTML page with a summary and an inline SVG card; `GET /recap/{token}.svg` returns the card as `image/svg+xml`. Both are unauthenticated, return 404 when a token is missing or expired, send `Cache-Control: no-store`, escape all untrusted text, use no external scripts, and never expose the user's email.

## 14. Opt-in Scrobble Relay (`ScrobbleService`)

Devices can submit listens to the hub once and let the server forward them to Last.fm and ListenBrainz with retries. This is opt-in per user and is the one place where listen metadata is stored in plaintext.

### Plaintext Security Note

- E2EE sync stays end-to-end encrypted. Only users who explicitly enable the scrobble relay submit plaintext `artist`, `track`, `album`, `album_artist`, `played_at_unix_ms`, `duration_ms`, `musicbrainz_recording_id`, and `isrc` values through `SubmitScrobbles`.
- Last.fm session keys and ListenBrainz tokens are stored server-side in `scrobble_settings` so devices do not each need a copy. `GetSettings` returns only booleans (`has_lastfm_session_key`, `has_listenbrainz_token`) and never echoes the raw secrets.
- Defaults are fully off: `enabled = false`, both services disabled, and no credentials. `UpdateSettings` validates that enabling the relay requires at least one enabled service with a stored credential, that enabling Last.fm requires a session key plus non-empty username, and that enabling ListenBrainz requires a token. Empty incoming secrets preserve stored values unless the matching `clear_*` flag is set. Inputs are trimmed and length-capped.

### RPC Behavior

- `SubmitScrobbles` requires the relay to be enabled with at least one configured service (`FAILED_PRECONDITION` otherwise), accepts at most 500 records per request, and validates non-empty artist/track, sane field lengths, `duration_ms > 0`, `played_at_unix_ms > 0`, and at most 10 minutes of clock skew into the future. Each record is queued once per currently enabled service with status `pending`; rows with a non-empty `client_id` deduplicate per `(user_id, service, client_id)` and rows without one are always inserted. Responses report `queued_count` and `deduplicated_count`.
- `ListScrobbleQueue` is owner-only, supports an optional `pending` / `sent` / `failed` status filter, returns newest first, and defaults to 100 rows with a maximum of 500.
- `RetryScrobbles` is owner-only and requeues the specified failed rows (or all failed rows for the caller when `ids` is empty) with `attempts = 0`, `last_error = ''`, and `next_attempt_at = NOW()`.

### Background Worker & Retry Policy

A background task spawned at server startup drains due rows when `SCROBBLE_RELAY_ENABLED=true`. `claim_due_scrobbles` claims rows in a transaction using `FOR UPDATE SKIP LOCKED`, ordered by `next_attempt_at`, increments `attempts` when claimed, and pushes `next_attempt_at` 15 minutes out as a lease, so a row being delivered is not due for another replica or the next tick (no duplicate scrobbles). Settling the row (sent, retry, failed) replaces the lease; if the worker dies mid-delivery the row becomes due again when the lease ends. Upstream calls only happen for users whose relay and matching service are still enabled.

- **Last.fm:** POSTs `track.scrobble` form data to `LASTFM_BASE_URL` (default `https://ws.audioscrobbler.com/2.0/`) with `api_key`, `sk`, `artist`, `track`, optional `album`, `albumArtist`, and `mbid`, `timestamp` in seconds, and `format=json`. `api_sig` is the MD5 of sorted parameter `name + value` pairs (excluding `format` and `callback`) followed by `LASTFM_API_SECRET`. HTTP 200 JSON responses with an `error` field/code are treated as failures.
- **ListenBrainz:** POSTs JSON `listen_type: "import"` to `LISTENBRAINZ_BASE_URL` (default `https://api.listenbrainz.org/1/submit-listens`; a base URL without the path gets `/1/submit-listens` appended) with `Authorization: Token <token>`. Non-2xx responses fail with status and body snippet; 429 honors `Retry-After` seconds when present.
- **Backoff:** exponential delay starting at `SCROBBLE_RETRY_BASE_SECS` (default 30) for attempt 1, doubling per attempt, capped at `SCROBBLE_RETRY_MAX_SECS` (default 6 hours). After `SCROBBLE_MAX_ATTEMPTS` (default 8) the row becomes `failed`. Delivery failures set `last_error` and keep status `pending` until the next attempt; disabled settings or disabled services fail the row immediately. Worker interval is `SCROBBLE_WORKER_INTERVAL_SECS` (default 15) and batch size is `SCROBBLE_BATCH_SIZE` (default 50).
- **Configuration:** `LASTFM_API_KEY` and `LASTFM_API_SECRET` supply the hub's Last.fm application credentials. `LASTFM_BASE_URL` and `LISTENBRAINZ_BASE_URL` can point at test doubles.

## 15. Data Model & Redis Keyspace

### PostgreSQL Schema (`migrations/20261129000001_initial.sql`, `migrations/20261218000001_encrypted_backups.sql`, `migrations/20261218000002_music_locker.sql`, `migrations/20261218000003_self_host_library.sql`, `migrations/20261218000005_metadata_cache.sql`, `migrations/20261218000006_scrobble_relay.sql`, `migrations/20261218000007_listening_stats.sql`, `migrations/20261218000008_social.sql`, `migrations/20261218000009_transcode_cache.sql`, and `migrations/20261218000010_family_accounts.sql`)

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
| `jam_rooms` | `id UUID` | Unique `invite_code`, partial public index on `is_public = TRUE` | Persistent Jam room metadata, `is_public` flag, and JSONB playback/queue state |
| `locker_blobs` | `hash TEXT` | Unique object per hash, `ref_count` | Global content-addressed locker blob metadata |
| `locker_tracks` | `id UUID` | Index `(user_id, created_at DESC, id DESC)`, index `blob_hash` | Per-user music locker tracks referencing `locker_blobs` |
| `families` | `id UUID` | `owner_user_id` references `users` | Household metadata and current owner |
| `family_members` | `(family_id, user_id)` | Unique `user_id` (one family per user), role, profile overrides, `share_locker` | Family memberships and roles |
| `family_invites` | `code TEXT` | Index `family_id` | Single-use invites with role, expiry, and `used_at` |
| `family_parental_controls` | `(family_id, user_id)` | Composite FK to `family_members` with cascade | Per-child explicit and allowed-hours controls |
| `transcode_cache` | `(blob_hash, quality)` | FK to `locker_blobs(hash)` with `ON DELETE CASCADE`, index `last_accessed_at` | Local transcoded output metadata keyed by source blob and stream quality |
| `metadata_cache` | `cache_key TEXT` | Index `expires_at` | Shared lyrics, cover art, and MusicBrainz cache with positive/negative TTLs |
| `encrypted_backups` | `id UUID` | Indexes `(user_id, device_id, created_at DESC)` and `(user_id, created_at DESC)` | Retention-capped E2EE full library/settings backups per device |
| `library_tracks` | `id UUID` | Unique `relative_path`, indexes `(available, title)` and `(available, artist)` | Self-host music index (metadata, path, size, mtime, availability, scan timestamps) |
| `listening_stats_settings` | `user_id UUID` | FK `users(id)` cascade | Opt-in flag and update timestamp for listening stats |
| `listen_events` | `id BIGSERIAL` | Unique `(user_id, client_id) WHERE client_id <> ''`, index `(user_id, played_at)` | Plaintext listen metadata stored only after opt-in |
| `recap_shares` | `token TEXT` | Index `(user_id, expires_at)` | Frozen recap snapshots for public share cards |
| `social_privacy_settings` | `user_id UUID` | Partial index where `discoverable = TRUE` | Per-user privacy booleans, all default `FALSE` |
| `friendships` | `(user_low, user_high)` | `CHECK (user_low < user_high)`, indexes on `user_high` and pending `requested_by` | Canonical friend requests and accepted friendships |
| `social_now_playing` | `user_id UUID` | Index on `updated_at` | Latest track presence with read-time TTL |
| `playlist_shares` | `token TEXT` | Indexes on `owner_user_id` and `expires_at` | Opaque encrypted playlist share payloads and expiry/revocation state |
| `scrobble_settings` | `user_id UUID` | Defaults all off | Opt-in relay flags, usernames, and server-side Last.fm session key / ListenBrainz token |
| `scrobble_queue` | `id UUID` | Partial unique `(user_id, service, client_id)` where `client_id <> ''`; indexes `(status, next_attempt_at)` and `(user_id, created_at DESC)` | Plaintext listen queue per service with attempts, `last_error`, and retry schedule |

### Redis Keyspace & Pub/Sub Channels

| Key / Channel | Type | TTL | Purpose |
| ------------- | ---- | --- | ------- |
| `kopuzer:auth:login_fail:{ip}` | Counter (Lua) | `3600s` | Per-IP failed login attempt counter & cooldown |
| `kopuzer:oauth:state:{state}` | String | `600s` | OAuth CSRF state binding (consumed via `GETDEL`) |
| `kopuzer:passkey:reg:{id}` | JSON String | `300s` | WebAuthn registration ceremony state |
| `kopuzer:passkey:auth:{id}` | JSON String | `300s` | WebAuthn authentication ceremony state |
| `kopuzer:online:{user_id}:{device_id}` | JSON String | `90s` | Online device presence + E2EE playback summary |
| `kopuzer:online_set:{user_id}` | Set | `120s` | Active device ID index per user |
| `kopuzer:pairing:session:{session_id}` | JSON String | `PAIRING_TTL_SECS` | Pairing session status, owner/device routing metadata, sealed key ciphertext |
| `kopuzer:pairing:token:{token}` | String | `PAIRING_TTL_SECS` | Pairing bearer token to `session_id` lookup |
| `kopuzer:pairing:code:{code}` | String | `PAIRING_TTL_SECS` | Short pairing code to `session_id` lookup |
| `kopuzer:pairing:create:{user_id}` | Counter (Lua) | `60s` | Per-user pairing session creation rate limit |
| `kopuzer:sync:{user_id}` | Pub/Sub | n/a | Live E2EE sync op notifications |
| `kopuzer:remote:{user_id}:{device_id}` | Pub/Sub | n/a | Cross-replica remote command relay |
| `kopuzer:jam:{room_id}` | Pub/Sub | n/a | Live Jam playback and membership broadcasts |

## 16. Observability & Telemetry (Default OFF)

Telemetry is controlled by `OTEL_ENABLED` (default `false`) and `PROMETHEUS_METRICS_ENABLED` (default mirrors `OTEL_ENABLED`):

- When `OTEL_ENABLED=false`: Only structured `tracing_subscriber` stdout logs run (human-readable or JSON via `LOG_JSON=true`). No OTLP connections are opened and `/metrics` returns `404`.
- When `OTEL_ENABLED=true`: Spans are batched and exported via OTLP gRPC (`OTEL_EXPORTER_OTLP_ENDPOINT`) with `service.name` and `service.version` resource attributes for Grafana Tempo / OTel Collector.
- When `PROMETHEUS_METRICS_ENABLED=true`: `/metrics` exposes Prometheus text format (`0.0.4`) with:
  - `kopuzer_auth_success_total`
  - `kopuzer_auth_failures_total`
  - `kopuzer_rate_limit_blocks_total`
  - `kopuzer_sync_ops_pushed_total`
  - `kopuzer_locker_uploads_total`
  - `kopuzer_locker_bytes_uploaded_total`
  - `kopuzer_transcode_cache_hits_total`
  - `kopuzer_transcode_cache_misses_total`
  - `kopuzer_transcode_errors_total`
  - `kopuzer_pairing_sessions_created_total`
  - `kopuzer_pairing_sessions_completed_total`
  - `kopuzer_backups_uploaded_total`
  - `kopuzer_backups_deleted_total`
  - `kopuzer_sync_ops_pruned_total`
  - `kopuzer_sync_ops_pruned_bytes_total`
  - `kopuzer_active_device_tunnels`
  - `kopuzer_active_jam_members`

## 17. Deployment & Operations

- **Container image (`Dockerfile`):** Multi-stage build (`rust:1-slim-bookworm` -> `debian:bookworm-slim`), non-root user `kopuzer` (`uid 10001`), built-in `HEALTHCHECK` against `/healthz`. The runtime image installs `ffmpeg` so locker transcoding works out of the box.
- **Docker Compose (`docker-compose.yml`):** Ships Kopuzer + PostgreSQL 17 + Redis 7 out of the box, plus an opt-in `--profile telemetry` stack (OTel Collector, Tempo, Prometheus, and Grafana with pre-provisioned datasources). The music locker uses a local volume by default; S3/MinIO is optional and enabled with `LOCKER_STORAGE_BACKEND=s3` plus the `LOCKER_S3_*` variables. The transcode cache shares the locker volume and is configured with the `TRANSCODE_*` variables. Self-host mode is documented with a commented read-only music volume example and `SELF_HOST_*` environment variables.
- **Kubernetes Helm Chart (`charts/kopuzer`):** Non-root `readOnlyRootFilesystem` pods, separate gRPC (`appProtocol: grpc`) and HTTP Ingress support, `existingSecret` support for Vault/ExternalSecrets, `/healthz` + `/readyz` probes, optional HPA, optional Prometheus Operator `ServiceMonitor`, and `config.selfHost` values rendered into the ConfigMap.
- **Graceful shutdown:** Handles `SIGINT` and `SIGTERM`, draining both Tonic gRPC and Axum HTTP servers and flushing any active OpenTelemetry span batch before process exit.
- **Recap share TTL:** `RECAP_SHARE_TTL_SECS` controls public recap link lifetime (default `2592000` = 30 days, clamped to at least 60 seconds).
