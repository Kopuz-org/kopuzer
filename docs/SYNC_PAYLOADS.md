# Kopuz Sync Payload Contract

This document specifies the plaintext JSON payloads encrypted into Kopuzer sync ops and snapshots for playlists, playlist folders, and queue handoff. The server treats every payload as opaque ciphertext; the schemas, merge rules, and limits in this document are the contract between Kopuz clients.

## 1. Transport Envelope and Encryption

Each op is sent in `PushOps` and stored with these server-visible fields:

- `namespace`: `playlists` or `playlist_folders` for the op payloads in this document. Namespaces are 1 to 64 bytes.
- `hlc_ms`: hybrid logical clock timestamp in epoch milliseconds, an `int64`.
- `device_id`: the originating device. The server requires it to match the authenticated device token.
- `client_seq`: strictly increasing per `device_id`, used for server-side deduplication.
- `key_version`: key identifier, `1` today.
- `ciphertext` and `nonce`: AEAD output and nonce.

The plaintext inside `ciphertext` is a UTF-8 JSON object with no byte-order mark. Encrypt each payload as follows:

- Algorithm: AES-256-GCM with a 32-byte key derived from the account key, using the same key derivation and `key_version` selection as the existing E2EE sync namespaces described in `docs/ARCHITECTURE.md`.
- Nonce: 12 random bytes from a CSPRNG, unique for every encryption under a given key. The server accepts nonces up to 64 bytes.
- Tag: 16 bytes appended to the ciphertext (`ciphertext = encrypted_bytes || tag`).
- AAD: ASCII bytes of `kopuzer-sync-v1:` followed by the server-visible namespace for ops (`playlists` or `playlist_folders`), or the snapshot kind for snapshots (`queue-handoff-v1` or `queue-handoff-v1:<device_id>`). The AAD is not transmitted; both sides reconstruct it from the namespace or kind.
- Key versions greater than the client supports are left unapplied until a client with that key version is available.

Size limits enforced by `SyncService`:

| Item | Limit | Plaintext budget |
| ---- | ----- | ---------------- |
| Op ciphertext | 65536 bytes (64 KiB) | 65520 bytes after the 16-byte tag |
| Snapshot ciphertext | 2097152 bytes (2 MiB) | 2097136 bytes after the 16-byte tag |
| Nonce | 64 bytes | 12 bytes recommended |
| Ops per `PushOps` request | 500 | n/a |
| Namespace | 1 to 64 bytes | `playlists` / `playlist_folders` |
| Snapshot kind | 1 to 64 bytes | `queue-handoff-v1` / `queue-handoff-v1:<device_id>` |

If a single op would exceed the 64 KiB ciphertext limit, split a large playlist change into multiple ops (for example one `playlist.entry.put` per entry). A queue snapshot that would exceed 2 MiB must be trimmed to fit; clients should cap queues at 1000 entries.

## 2. Common Op Shape and Conflict Ordering

Every op payload has this shape:

```json
{
  "v": 1,
  "type": "playlist.create",
  "hlc_ms": 1760000000123,
  "device_id": "desktop-1",
  "playlist_id": "7b0f0a2e-4a51-4f53-9a1a-3d5f6c2b9e10",
  "...": "type-specific fields"
}
```

Common fields:

| Field | Type | Required | Notes |
| ----- | ---- | -------- | ----- |
| `v` | integer | yes | Payload schema version. Version `1` is defined here. Clients must not apply unknown major versions. |
| `type` | string | yes | One of the op types listed in sections 3 and 4. |
| `hlc_ms` | integer | yes | Must equal the enclosing op's `hlc_ms`. |
| `device_id` | string | yes | Must equal the enclosing op's `device_id`. 1 to 47 ASCII bytes matching `[A-Za-z0-9._-]`. |

Rules:

- Unknown fields are ignored for forward compatibility within `v: 1`.
- Missing required fields, wrong JSON types, invalid UUIDs, or a mismatch between the envelope and the server-visible `hlc_ms` or `device_id` make an op invalid; invalid ops are kept in the log but not applied.
- The LWW order key of an op is the tuple `(hlc_ms, device_id, client_seq)` compared numerically for `hlc_ms` and `client_seq` and byte-wise lexicographically for `device_id`. The greater tuple wins. `client_seq` is the op's server-side `client_seq` field; it provides a total order when one device emits two ops with the same `hlc_ms`. Server arrival order (`server_seq`) never decides conflicts.
- A register holds a last-writer-wins value and its winning tuple. An incoming write replaces the value only if its tuple is strictly greater than the stored tuple. Duplicate tuples are no-ops, so replaying the log is idempotent.
- A tombstone is a register value with `deleted: true` (or an explicit delete op) that stays in state once written; it is never removed by merge. Older writes with lower tuples cannot resurrect a deleted item.
- All UUID fields are canonical lowercase hyphenated RFC 4122 UUID strings (36 characters, for example `7b0f0a2e-4a51-4f53-9a1a-3d5f6c2b9e10`). Generate new ids with random UUID v4. An id is not reused after a tombstone unless the newer write intentionally restores the same entity.
- All integer fields are JSON integers (no floats, no quoted numbers). Timestamps are epoch milliseconds and must be non-negative.

### Track Descriptor

Playlist entries and queue entries identify tracks with the same descriptor:

```json
{
  "source": "jellyfin",
  "track_key": "2f9c8f5a7c4a4c1e",
  "title": "Example Song",
  "artist": "Example Artist",
  "album": "Example Album",
  "duration_ms": 245000
}
```

| Field | Type | Required | Constraints |
| ----- | ---- | -------- | ----------- |
| `source` | string | yes | 1 to 64 bytes, lowercase `[a-z0-9_-]`; identifies the provider or backing backend. |
| `track_key` | string | yes | 1 to 512 UTF-8 bytes; opaque, stable within `source`. Track identity is the pair `(source, track_key)`. |
| `title` | string | no | 0 to 1024 UTF-8 bytes. |
| `artist` | string | no | 0 to 1024 UTF-8 bytes. |
| `album` | string | no | 0 to 1024 UTF-8 bytes. |
| `duration_ms` | integer | no | 0 to 86400000. |

Metadata fields are hints for display and may be missing or stale; never use them to decide track identity.

### Ordering Keys (Fractional Indexing)

Track entry order inside a playlist and sibling order inside folders use fractional indexing strings so two offline devices can insert at different positions without rewriting the whole list.

- Alphabet: `0123456789ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz` (base 62, whose ASCII byte order matches its index order). Digits are indexed `0..61`.
- An order key is a non-empty string of at most 256 alphabet characters. Keys compare with ordinary UTF-8 byte-wise lexicographic comparison; a prefix sorts before a longer string that starts with it.
- Equal order keys are resolved by the accompanying stable id (`entry_id`, `folder_id`, or `playlist_id`) in ascending byte-wise order. Clients should still avoid duplicate keys by generating keys through the function below.

`between(lo, hi)` generates a key strictly between `lo` and `hi`. `lo` is `null` for the start of a list and `hi` is `null` for the end. `digit(c)` is the index of character `c` in the alphabet, and `char(d)` is the character at index `d`.

```
between(lo, hi):
  if lo is not null and hi is not null and not (lo < hi): error
  if lo is null and hi is null: return "V"  # digit 31
  if hi is null:
    # greater_than(lo)
    find the first index i with digit(lo[i]) < 61
    if found: return lo[0..i] + char(digit(lo[i]) + 1)
    return lo + "V"
  if lo is null:
    # less_than(hi)
    find the first index i with digit(hi[i]) > 0
    if found: return hi[0..i] + char(digit(hi[i]) - 1)
    if len(hi) > 1: return hi[0..len(hi)-1]
    return null  # hi is "0": no non-empty key sorts before it
  let k be the length of the common prefix of lo and hi
  if k < len(lo) and k < len(hi):
    let l = digit(lo[k]), h = digit(hi[k])
    if h - l >= 2: return lo[0..k] + char(floor((l + h) / 2))
    # h == l + 1
    return lo[0..k+1] + between(lo[k+1..], null)
  if k == len(lo):
    # lo is a proper prefix of hi
    let h = digit(hi[k])
    if h > 0: return lo + char(floor(h / 2))
    if k + 1 < len(hi): return hi[0..k+1]
    return null  # lo and hi are adjacent
  # k == len(hi) cannot happen when lo < hi
```

Usage:

- First item in an empty list: `between(null, null)` = `"V"`.
- Insert after `last`: `between(last, null)`.
- Insert before `first`: `between(null, first)`.
- Insert between neighbors: `between(prev, next)`.
- Tie-break collisions never violate convergence because the stable id is the secondary sort key.
- If `between` returns `null` or a key longer than 256 bytes, rebalance that list: assign each item in the current order a fresh key. With `n` items and `L = max(6, digits_base62(64 * (n + 1)))`, item `i` (0-based) receives the exactly `L`-character base-62 encoding of `floor((i + 1) * 62^L / (n + 1))`, left-padded with `"0"`. Apply the new keys as ordinary LWW updates (`playlist.entry.move` or `folder.move` / `folder.playlist.move`) with the current `hlc_ms`, `device_id`, and fresh `client_seq` values. Concurrent rebalances converge because each key is an LWW register and final order still falls back to the stable id.

## 3. Namespace `playlists`

State is a map `playlist_id -> PlaylistRecord`.

Each `PlaylistRecord` has two LWW registers:

- `meta`: `{ title, description, deleted }`, updated by `playlist.create`, `playlist.update`, and `playlist.delete`.
- `entries`: a map `entry_id -> EntryRecord`.

Each `EntryRecord` has two independent LWW registers:

- `content`: either `{ deleted: false, track: TrackDescriptor }` or `{ deleted: true }`.
- `order_key`: `{ order_key }`.

Keeping `content` and `order_key` as separate registers means a concurrent metadata update and reorder both survive: they only conflict when they write the same register, and then the higher `(hlc_ms, device_id, client_seq)` tuple wins.

### Op Types

| `type` | Fields | Register written |
| ------ | ------ | ---------------- |
| `playlist.create` | `playlist_id`, `title`, `description` | `meta = { title, description, deleted: false }` |
| `playlist.update` | `playlist_id`, `title`, `description` | `meta = { title, description, deleted: false }` (full replacement of both fields) |
| `playlist.delete` | `playlist_id` | `meta = { title: "", description: "", deleted: true }` |
| `playlist.entry.put` | `playlist_id`, `entry_id`, `track`, `order_key`, `added_at_ms` | `content = { deleted: false, track }` and `order_key = { order_key }` |
| `playlist.entry.move` | `playlist_id`, `entry_id`, `order_key` | `order_key = { order_key }` |
| `playlist.entry.delete` | `playlist_id`, `entry_id` | `content = { deleted: true }`; `order_key` is retained but ignored while deleted |

Field constraints:

- `title`: 0 to 1024 UTF-8 bytes; required on create/update.
- `description`: 0 to 4096 UTF-8 bytes; required on create/update (use `""` when empty).
- `entry_id`: UUID string; generated once when the entry is first added. A new addition after deletion gets a new `entry_id` and is never reused for a different track.
- `track`: Track Descriptor, required on `playlist.entry.put`.
- `order_key`: 1 to 256 alphabet characters, required on `playlist.entry.put` and `playlist.entry.move`.
- `added_at_ms`: integer 0 to 4102444800000 (year 2100); required on `playlist.entry.put`.

### Materialization and Merge Rules

1. Apply every valid `playlists` op in any order (server log order, live watch order, or snapshot order); the register rules make the result independent of order.
2. A playlist exists for display only when its `meta` register exists and `deleted` is false. A `playlist.delete` tombstone is retained indefinitely. A later `playlist.create` or `playlist.update` with a greater tuple replaces the tombstone and restores the playlist with the new title and description; older updates cannot resurrect it.
3. Entry content and order registers may be applied while a playlist is deleted; they are hidden until the playlist is live again. A `playlist.entry.delete` tombstone prevents an older `playlist.entry.put` from resurrecting the track. A newer `playlist.entry.put` for the same `entry_id` replaces the tombstone (used for undo or restore).
4. Live entries of a playlist are all `EntryRecord`s whose `content` exists and is not deleted and whose `order_key` register exists, sorted ascending by `(order_key, entry_id)` with byte-wise lexicographic comparison. Entries without an `order_key` are ignored until one arrives.
5. Deleting a playlist does not emit entry deletes; the playlist tombstone hides the whole record. Because tombstones are retained, a delayed old entry op cannot bring back a deleted playlist. This namespace does not model global track deletion or local track availability; an unavailable `(source, track_key)` is still a valid entry and is resolved locally by the client.

### Examples

`playlist.create` plaintext, with `hlc_ms = 1760000000100`, `device_id = "desktop-1"`:

```json
{
  "v": 1,
  "type": "playlist.create",
  "hlc_ms": 1760000000100,
  "device_id": "desktop-1",
  "playlist_id": "7b0f0a2e-4a51-4f53-9a1a-3d5f6c2b9e10",
  "title": "Late Night",
  "description": "Slow tracks for coding"
}
```

`playlist.entry.put`:

```json
{
  "v": 1,
  "type": "playlist.entry.put",
  "hlc_ms": 1760000000200,
  "device_id": "desktop-1",
  "playlist_id": "7b0f0a2e-4a51-4f53-9a1a-3d5f6c2b9e10",
  "entry_id": "b6d4f8e2-6d9a-4a83-9a4d-0f8a3c1e2b71",
  "track": {
    "source": "jellyfin",
    "track_key": "2f9c8f5a7c4a4c1e",
    "title": "Example Song",
    "artist": "Example Artist",
    "album": "Example Album",
    "duration_ms": 245000
  },
  "order_key": "V",
  "added_at_ms": 1760000000200
}
```

`playlist.entry.move` reorders after an earlier entry whose key is `"V"`:

```json
{
  "v": 1,
  "type": "playlist.entry.move",
  "hlc_ms": 1760000000300,
  "device_id": "desktop-1",
  "playlist_id": "7b0f0a2e-4a51-4f53-9a1a-3d5f6c2b9e10",
  "entry_id": "b6d4f8e2-6d9a-4a83-9a4d-0f8a3c1e2b71",
  "order_key": "W"
}
```

`playlist.entry.delete` and `playlist.delete`:

```json
{
  "v": 1,
  "type": "playlist.entry.delete",
  "hlc_ms": 1760000000400,
  "device_id": "phone-1",
  "playlist_id": "7b0f0a2e-4a51-4f53-9a1a-3d5f6c2b9e10",
  "entry_id": "b6d4f8e2-6d9a-4a83-9a4d-0f8a3c1e2b71"
}
```

```json
{
  "v": 1,
  "type": "playlist.delete",
  "hlc_ms": 1760000010000,
  "device_id": "phone-1",
  "playlist_id": "7b0f0a2e-4a51-4f53-9a1a-3d5f6c2b9e10"
}
```

Convergence example: desktop at `hlc_ms = 1760000000300` moves entry `b6d4...` to `"W"` while phone at `hlc_ms = 1760000000350` moves the same entry to `"X"`. Both devices end with `"X"` because `(1760000000350, "phone-1", client_seq)` is greater. If phone instead deleted the entry at `hlc_ms = 1760000000250`, the desktop move at `300` still updates `order_key`, but `content` stays tombstoned because delete touched only `content`; the entry remains deleted in sorted order.

## 4. Namespace `playlist_folders`

State is:

- Folders: `folder_id -> FolderRecord` with LWW registers:
  - `meta`: `{ name, parent_id, deleted }`
  - `order_key`: `{ order_key }`
- Playlist membership: `playlist_id -> MembershipRecord` with LWW registers:
  - `folder`: `{ kind: "folder", folder_id }`, `{ kind: "root" }`, or `{ deleted: true }` (tombstone)
  - `order_key`: `{ order_key }`

### Op Types

| `type` | Fields | Register written |
| ------ | ------ | ---------------- |
| `folder.create` | `folder_id`, `name`, `parent_id`, `order_key` | `meta = { name, parent_id, deleted: false }` and `order_key = { order_key }` |
| `folder.update` | `folder_id`, `name`, `parent_id` | `meta = { name, parent_id, deleted: false }` (full replacement) |
| `folder.move` | `folder_id`, `order_key` | `order_key = { order_key }` |
| `folder.delete` | `folder_id` | `meta = { name: "", parent_id: null, deleted: true }` |
| `folder.playlist.set` | `playlist_id`, `folder_id`, `order_key` | `folder = { kind: "folder", folder_id }` and `order_key = { order_key }`; `folder_id` may be `null` to place the playlist at root via `folder = { kind: "root" }` |
| `folder.playlist.move` | `playlist_id`, `order_key` | `order_key = { order_key }` |
| `folder.playlist.remove` | `playlist_id` | `folder = { deleted: true }` tombstone; `order_key` is retained |

Field constraints:

- `folder_id`: UUID string, generated once per folder.
- `name`: 1 to 512 UTF-8 bytes on create/update; may be empty only in a delete tombstone.
- `parent_id`: UUID string or `null` (root). Referenced folders may not have arrived yet.
- `order_key`: 1 to 256 alphabet characters, generated with `between` from section 2.
- `playlist_id` in membership ops refers to a `playlists` namespace playlist; membership ops do not create or delete playlists.

### Materialization and Merge Rules

1. Apply folder and membership registers using the same LWW comparator and rule as section 2. Order of arrival never matters.
2. A folder is live only when its `meta` register exists, `deleted` is false, and its `order_key` register exists. A `folder.delete` tombstone is retained indefinitely; only a later `folder.create` or `folder.update` with a greater tuple can restore that `folder_id`.
3. Effective parent of a live folder is `parent_id` when the parent folder is also live. If `parent_id` is `null`, points to a missing or tombstoned folder, or creates a cycle, the folder is treated as a top-level folder for display; do not emit repair ops for this. To compute cycles deterministically, process live folders in ascending `folder_id` order and attach each folder to its parent only if that parent is already attached without a cycle; otherwise treat the folder as top-level. Sibling folders sort ascending by `(order_key, folder_id)`.
4. Effective container of a playlist:
   - `folder` register with `kind: "folder"` and a live target folder: that folder.
   - `folder` register with `kind: "folder"` whose target is missing or tombstoned: root. If the folder is later restored by a newer create/update, the playlist reattaches to it deterministically.
   - `folder` register with `kind: "root"`, missing, or `deleted: true` (tombstone): root.
5. Playlists within a container sort ascending by `(membership order_key, playlist_id)` with byte-wise lexicographic comparison. Playlists that have no membership `order_key` register sort after those that do, by `playlist_id`. A `folder.playlist.remove` tombstone retains its `order_key` for root ordering and prevents an older `folder.playlist.set` from reattaching the playlist to a folder; a newer `folder.playlist.set` overrides the tombstone.
6. Deleting a folder does not delete playlists or child folders. Membership to a deleted folder displays at root as described above, and child folders whose parent is deleted display at top level. Tombstones for folders and memberships are retained indefinitely so delayed ops cannot resurrect them.

### Examples

`folder.create`:

```json
{
  "v": 1,
  "type": "folder.create",
  "hlc_ms": 1760000020000,
  "device_id": "desktop-1",
  "folder_id": "a1e6f3c4-8c1e-4c0b-9b0a-5f1e2d3c4b5a",
  "name": "Workout",
  "parent_id": null,
  "order_key": "V"
}
```

`folder.playlist.set` placing a playlist in that folder:

```json
{
  "v": 1,
  "type": "folder.playlist.set",
  "hlc_ms": 1760000020100,
  "device_id": "desktop-1",
  "playlist_id": "7b0f0a2e-4a51-4f53-9a1a-3d5f6c2b9e10",
  "folder_id": "a1e6f3c4-8c1e-4c0b-9b0a-5f1e2d3c4b5a",
  "order_key": "V"
}
```

`folder.update` renaming and nesting a folder, `folder.playlist.remove`, and `folder.delete`:

```json
{
  "v": 1,
  "type": "folder.update",
  "hlc_ms": 1760000020200,
  "device_id": "phone-1",
  "folder_id": "a1e6f3c4-8c1e-4c0b-9b0a-5f1e2d3c4b5a",
  "name": "Gym",
  "parent_id": "c2d7a4b5-9d2e-4e1a-8c1b-6a2f3e4d5c6b"
}
```

```json
{
  "v": 1,
  "type": "folder.playlist.remove",
  "hlc_ms": 1760000020300,
  "device_id": "phone-1",
  "playlist_id": "7b0f0a2e-4a51-4f53-9a1a-3d5f6c2b9e10"
}
```

```json
{
  "v": 1,
  "type": "folder.delete",
  "hlc_ms": 1760000020400,
  "device_id": "phone-1",
  "folder_id": "a1e6f3c4-8c1e-4c0b-9b0a-5f1e2d3c4b5a"
}
```

Convergence example: desktop creates folder `a1e6...` with `order_key: "V"` at `hlc_ms = 20000` while phone creates a different folder `b2f7...` with the same key at `hlc_ms = 20050`. Both folders are live on both devices; the tie on `"V"` sorts by `folder_id`, so `a1e6...` appears before `b2f7...` everywhere. If phone then deletes `a1e6...`, a delayed older `folder.update` from desktop cannot resurrect it, and a playlist assigned to `a1e6...` appears at root.

## 5. Queue Handoff Snapshots

Queue handoff uses `SyncService.PutSnapshot` and `SyncService.GetSnapshot`. Snapshots are opaque ciphertexts stored one per `(user_id, kind)`.

### Snapshot Kind Convention

- `queue-handoff-v1`: the latest active queue shared by the account, regardless of source device. This is the convenience pointer a phone reads to discover "what was I playing on desktop". The payload's `device_id` identifies the device that produced it. The server's `SnapshotMeta.device_id` must equal the payload `device_id`; clients ignore a mismatch.
- `queue-handoff-v1:<device_id>`: that device's own latest queue snapshot. The suffix is the exact registered device id. This is the authoritative, contention-free per-device channel; a phone fetches the desktop queue with `GetSnapshot(kind = "queue-handoff-v1:<desktop_device_id>")`. A device only writes its own per-device kind.

Length limit: the prefix `queue-handoff-v1:` is 17 ASCII bytes and `GetSnapshot`/`PutSnapshot` accept kinds up to 64 bytes, so `<device_id>` must be 1 to 47 ASCII bytes. Device ids longer than 47 bytes cannot form a valid per-device kind; clients should enforce the 47-byte limit when registering a device id used for queue handoff. The shared kind `queue-handoff-v1` is 16 bytes and always valid.

### Payload Schema

```json
{
  "v": 1,
  "device_id": "desktop-1",
  "hlc_ms": 1760000030000,
  "playing": true,
  "position_ms": 42000,
  "current": {
    "entry_id": "d3e8a5c6-ae3f-4f2b-9d2c-7b3a4f5e6d7c",
    "source": "jellyfin",
    "track_key": "2f9c8f5a7c4a4c1e",
    "title": "Example Song",
    "artist": "Example Artist",
    "album": "Example Album",
    "duration_ms": 245000
  },
  "queue": [
    {
      "entry_id": "d3e8a5c6-ae3f-4f2b-9d2c-7b3a4f5e6d7c",
      "source": "jellyfin",
      "track_key": "2f9c8f5a7c4a4c1e",
      "title": "Example Song",
      "artist": "Example Artist",
      "album": "Example Album",
      "duration_ms": 245000
    },
    {
      "entry_id": "e4f9b6d7-bf40-4a3c-8e3d-8c4b5a6f7e8d",
      "source": "jellyfin",
      "track_key": "9a1b2c3d4e5f6a7b",
      "title": "Next Song",
      "artist": "Example Artist",
      "album": "Example Album",
      "duration_ms": 198000
    }
  ]
}
```

Fields:

| Field | Type | Required | Constraints |
| ----- | ---- | -------- | ----------- |
| `v` | integer | yes | Must be `1`. |
| `device_id` | string | yes | 1 to 47 ASCII bytes; must match the snapshot kind suffix for per-device snapshots and `SnapshotMeta.device_id` for both kinds. |
| `hlc_ms` | integer | yes | Capture time as HLC epoch milliseconds, non-negative. Also used to compare shared snapshots. |
| `playing` | boolean | yes | Whether the source device was playing when captured. Informational on restore. |
| `position_ms` | integer | yes | Playback position in milliseconds at capture, 0 to 86400000. |
| `current` | object or null | yes | Current entry, or `null` if no track is current. When non-null: `entry_id` (UUID), `source`, `track_key` required; `title`, `artist`, `album`, `duration_ms` optional with the Track Descriptor constraints. |
| `queue` | array | yes | 0 to 1000 entries. Each entry has required `entry_id` (UUID), `source`, `track_key` and optional metadata fields from the Track Descriptor. Entry ids are unique within `queue`; a duplicate entry id keeps the first occurrence. |

If `current` is non-null, its `entry_id`, `source`, and `track_key` must match an entry in `queue`; if no matching entry exists, clients treat `current` as `null` on restore. If `queue` is empty, `current` must be `null` and `position_ms` must be 0.

### Writing Rules

- Write the per-device kind `queue-handoff-v1:<device_id>` whenever local queue state changes meaningfully (queue contents, current entry, play/pause, or seek), debounced to at most once every few seconds, and on app pause or shutdown. Set `through_server_seq` to the latest applied sync `server_seq` so snapshot metadata reflects the client's sync position. A snapshot is a point-in-time checkpoint, not an op; it does not need to be emitted as an op.
- Write the shared kind `queue-handoff-v1` only when the local queue is active (current entry non-null) and this device is the active producer. Before writing it, call `GetSnapshot("queue-handoff-v1")`; if a snapshot exists, decrypt it and skip the write when the stored payload's `(hlc_ms, device_id)` is greater than the local payload's `(hlc_ms, device_id)` and the stored snapshot is fresh enough to represent another active device. This is a best-effort client guard: `PutSnapshot` on the current server is an unconditional last-write-wins upsert per `(user_id, kind)`, it does not compare `through_server_seq` or `hlc_ms`, and there is no server-side conditional write or compare-and-swap. Concurrent writers can still overwrite each other; per-device kinds remain authoritative and contention-free.
- The server keeps one row per `(user_id, kind)`, replacing the previous ciphertext, nonce, `device_id`, `through_server_seq`, and `key_version` on each `PutSnapshot`. `GetSnapshot` returns the latest row for that kind or `found: false`.
- A queue snapshot payload must fit under the 2 MiB ciphertext limit (2097136 bytes plaintext). Trim the tail of `queue` and/or omit optional metadata if needed; never exceed the limit.

### Reading and Restore Rules

A receiving device (for example a phone taking over from a desktop):

1. Use `GetSnapshot("queue-handoff-v1:<desktop_device_id>")` to fetch the desktop queue. Optionally also call `GetSnapshot("queue-handoff-v1")` to show the latest active queue from any device. Validate the kind length before calling if the device id is long.
2. Reject or ignore a snapshot when `found` is false, decryption fails (wrong key version, nonce, or AAD), `v != 1`, the payload is malformed, the payload `device_id` does not match the kind suffix (for per-device kinds) or `SnapshotMeta.device_id` (for the shared kind), or the payload exceeds the size limits. Clients may keep the last valid snapshot per kind according to `(hlc_ms, device_id)` so an older cached snapshot never replaces a newer decrypted one.
3. Do not automatically change a local queue that is currently playing or has unsaved local edits. Present the received queue as a handoff suggestion ("Continue from <device>") and apply it only on explicit user action, or automatically when the local queue is empty and playback is stopped.
4. On restore, replace the local queue with the payload's `queue` entries (preserving their `entry_id` and `(source, track_key)` identities), set the current entry to the matching `current` entry if present, and set the playback position to `min(position_ms, duration_ms)` when `duration_ms` is known (otherwise `max(position_ms, 0)`).
5. Restore playback paused by default, even when `playing` is true. The UI shows the source device's `playing` state and may offer a "resume playing" action; if chosen, playback starts from the restored position without extrapolating elapsed time from `hlc_ms`. If `playing` is true and `position_ms` is already at or past the track duration, start paused at the end of the track.
6. Do not emit the restored entries as new `playlists` ops. Queue handoff is a snapshot-only feature; it does not mutate playlists or folders.
7. Entries whose track is not available locally remain in the queue with their stable `entry_id` and a placeholder resolve state, so subsequent sync or device handoff preserves them.

## 6. Compatibility With the Current Server (Master)

The contract above uses only features present in `master`:

- `PushOps` accepts ops in any namespace from 1 to 64 bytes and stores `namespace`, `hlc_ms`, `device_id`, `client_seq`, `ciphertext`, `nonce`, and `key_version` unchanged. It deduplicates on `(user_id, device_id, client_seq)` and assigns monotonic `server_seq` values under a per-user lock, so clients can rely on `PullOps` and `WatchOps` delivering all ops without gaps. Conflict resolution uses the op's `hlc_ms` and `device_id` (plus `client_seq` for a total order), never `server_seq`.
- `PullOps` supports filtering by one namespace, so a client can sync `playlists` and `playlist_folders` independently with the same `since_server_seq` cursor or share one cursor across all namespaces.
- `PutSnapshot` / `GetSnapshot` accept any kind from 1 to 64 bytes and keep the latest row per `(user_id, kind)`. There is no server-side conditional write in `master`; the writing rules in section 5 use `GetSnapshot` and payload `hlc_ms` as a best-effort client guard only.
- No new RPC, protobuf field, or server feature is required for these payloads. Server-side validation only checks namespace and kind lengths and ciphertext/nonce sizes; all JSON validation and merge logic happen in clients after decryption.
