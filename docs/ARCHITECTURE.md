# Kopuzer Architectural Specification

This document specifies the system architecture, wire contracts, security boundaries, data models, and operational behavior of **Kopuzer**, the central Protobuf + gRPC hub for Kopuz.

## 1. System Overview & Goals

Kopuzer provides five capabilities that benefit from an always-on, horizontally scalable rendezvous layer:

1. **End-to-End Encrypted State Sync (`SyncService`):** Lossless synchronization of listening logs, favorites, playlists, playlist folders, settings, and queue handoff snapshots across desktop and mobile devices, even when devices are never online simultaneously.
2. **Anywhere Remote Control (`RemoteControlService`):** Encrypted bidirectional command relay between a user's online Kopuz daemons over any network (Wi-Fi or cellular) without NAT traversal or port forwarding.
3. **Listen-Together Jam Rooms (`JamService`):** Real-time shared listening rooms with server-authoritative playback clocks and portable cross-backend track descriptors.
4. **Music Locker (`LockerService`):** Per-user private uploads of audio files stored in S3/MinIO (or a local filesystem backend for development) and streamed to any of the user's devices with range requests, content-hash deduplication, and per-user quotas.
5. **Family & Household Accounts (`FamilyService`):** Shared household libraries on top of the music locker or self-host mode, with separate member profiles, roles, single-use invites, opt-in locker sharing, and optional parental controls.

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
| `50051` | `KOPUZER_GRPC_ADDR` | HTTP/2 gRPC | `AuthService`, `SyncService`, `RemoteControlService`, `JamService`, `LockerService`, `FamilyService`, `grpc.health.v1.Health`, `grpc.reflection.v1` |
| `8080` | `KOPUZER_HTTP_ADDR` | HTTP/1.1 | `/healthz`, `/readyz`, `/metrics` (when enabled), `/oauth/{provider}/callback` (GET + POST deep-link handoff to `kopuz://auth/callback`) |

Protobuf contracts live in the standalone `crates/kopuzer-proto` crate (`package kopuzer.v1`), compiled with pure-Rust `protox` so Kopuz clients and CI never require an external `protoc` binary.

### gRPC Service Surface

| Service | RPCs | Streaming | Auth Required |
| ------- | ---- | --------- | ------------- |
| `AuthService` | `RegisterWithPassword`, `LoginWithPassword`, `BeginOauth`, `CompleteOauth`, `BeginPasskeyLogin`, `FinishPasskeyLogin`, `RefreshToken`, `Logout` | Unary | Public (rate-limited on login) |
| `AuthService` | `BeginPasskeyRegistration`, `FinishPasskeyRegistration`, `ListPasskeys`, `DeletePasskey`, `GetProfile`, `RegisterDevice`, `ListDevices`, `RevokeDevice` | Unary | Bearer JWT |
| `SyncService` | `PushOps`, `PullOps`, `PutSnapshot`, `GetSnapshot`, `WatchOps` | Server stream (`WatchOps`) | Bearer JWT |
| `RemoteControlService` | `ConnectDevice`, `ListOnlineDevices`, `SendCommand` | Bidi stream (`ConnectDevice`) | Bearer JWT |
| `JamService` | `CreateRoom`, `JoinRoom`, `LeaveRoom`, `GetRoom`, `JamStream` | Bidi stream (`JamStream`) | Bearer JWT |
| `LockerService` | `UploadTrack`, `ListTracks`, `GetTrack`, `DeleteTrack`, `StreamTrack`, `GetUsage` | Client stream (`UploadTrack`), server stream (`StreamTrack`) | Bearer JWT |
| `FamilyService` | `CreateFamily`, `GetFamily`, `UpdateFamily`, `DeleteFamily`, `CreateInvite`, `JoinFamily`, `LeaveFamily`, `RemoveMember`, `UpdateMember`, `SetParentalControls`, `GetParentalControls`, `ListFamilyTracks`, `StreamFamilyTrack` | Server stream (`StreamFamilyTrack`) | Bearer JWT |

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
- **Snapshots:** `PutSnapshot` / `GetSnapshot` store one latest E2EE checkpoint per `(user_id, kind)` (for example compacted library state or cross-device queue handoff).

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
- `StreamTrack` serves `STREAM_QUALITY_UNSPECIFIED` and `STREAM_QUALITY_ORIGINAL` as the stored bytes with `transcoded = false`; the Opus/AAC qualities currently return `UNIMPLEMENTED`.
- Byte ranges are supported via `offset` and `length` (`length = 0` streams to the end). `offset > size` returns `OUT_OF_RANGE`, while `offset == size` yields an empty stream. Chunks are emitted at most 64 KiB each with `content_type`, absolute `offset`, and `total_size`.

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
- `StreamFamilyTrack` accepts a track when the caller owns it or the owner shares their locker and both are in the same family; otherwise it returns `NOT_FOUND`. It validates parental controls before delegating to the locker's range streaming. As in `LockerService`, only `STREAM_QUALITY_UNSPECIFIED` and `STREAM_QUALITY_ORIGINAL` are currently served; other qualities return `UNIMPLEMENTED`.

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

## 10. Data Model & Redis Keyspace

### PostgreSQL Schema (`migrations/20261129000001_initial.sql`, `20261218000002_music_locker.sql`, and `20261218000010_family_accounts.sql`)

| Table | Primary Key | Key Indexes / Constraints | Purpose |
| ----- | ----------- | ------------------------- | ------- |
| `users` | `id UUID` | Unique `LOWER(email)` | Core account profile, Argon2id `password_hash`, `email_verified` |
| `user_identities` | `id UUID` | Unique `(provider, provider_subject)`, index `user_id` | Linked Google, Apple, Facebook OAuth identities |
| `passkeys` | `id UUID` | Unique `credential_id`, index `user_id` | Serialized `webauthn-rs` credentials (`JSONB`) |
| `devices` | `(user_id, id)` | Soft-delete via `revoked_at` | Registered Kopuz installs + E2EE public keys |
| `refresh_tokens` | `id UUID` | Unique `token_hash`, index `user_id` | Rotating SHA-256 refresh tokens bound to device |
| `sync_ops` | `server_seq BIGSERIAL` | Unique `(user_id, device_id, client_seq)`, index `(user_id, server_seq)` | Append-only E2EE op-log |
| `sync_snapshots` | `(user_id, kind)` | Upsert per kind | Latest E2EE checkpoint / queue handoff blob |
| `jam_rooms` | `id UUID` | Unique `invite_code` | Persistent Jam room metadata and JSONB playback/queue state |
| `locker_blobs` | `hash TEXT` | Unique object per hash, `ref_count` | Global content-addressed locker blob metadata |
| `locker_tracks` | `id UUID` | Index `(user_id, created_at DESC, id DESC)`, index `blob_hash` | Per-user music locker tracks referencing `locker_blobs` |
| `families` | `id UUID` | `owner_user_id` references `users` | Household metadata and current owner |
| `family_members` | `(family_id, user_id)` | Unique `user_id` (one family per user), role, profile overrides, `share_locker` | Family memberships and roles |
| `family_invites` | `code TEXT` | Index `family_id` | Single-use invites with role, expiry, and `used_at` |
| `family_parental_controls` | `(family_id, user_id)` | Composite FK to `family_members` with cascade | Per-child explicit and allowed-hours controls |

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

## 11. Observability & Telemetry (Default OFF)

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
  - `kopuzer_active_device_tunnels`
  - `kopuzer_active_jam_members`

## 12. Deployment & Operations

- **Container image (`Dockerfile`):** Multi-stage build (`rust:1-slim-bookworm` -> `debian:bookworm-slim`), non-root user `kopuzer` (`uid 10001`), built-in `HEALTHCHECK` against `/healthz`.
- **Docker Compose (`docker-compose.yml`):** Ships Kopuzer + PostgreSQL 17 + Redis 7 out of the box, plus an opt-in `--profile telemetry` stack (OTel Collector, Tempo, Prometheus, and Grafana with pre-provisioned datasources). The music locker uses a local volume by default; S3/MinIO is optional and enabled with `LOCKER_STORAGE_BACKEND=s3` plus the `LOCKER_S3_*` variables.
- **Kubernetes Helm Chart (`charts/kopuzer`):** Non-root `readOnlyRootFilesystem` pods, separate gRPC (`appProtocol: grpc`) and HTTP Ingress support, `existingSecret` support for Vault/ExternalSecrets, `/healthz` + `/readyz` probes, optional HPA, and optional Prometheus Operator `ServiceMonitor`.
- **Graceful shutdown:** Handles `SIGINT` and `SIGTERM`, draining both Tonic gRPC and Axum HTTP servers and flushing any active OpenTelemetry span batch before process exit.
