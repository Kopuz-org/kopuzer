// Kopuzer management console. Talks to the gRPC services over gRPC-web and
// to the hosted HTTP API on this origin. Every feature is optional: a service
// the server does not register answers UNIMPLEMENTED and its section says so.
(function () {
  "use strict";

  // Shared with the web player so one sign-in covers both pages in a tab.
  const STORAGE = {
    access: "kopuzer_web_access_token",
    refresh: "kopuzer_web_refresh_token",
    device: "kopuzer_web_device_id",
  };

  const state = {
    endpoint: resolveGrpcEndpoint(),
    accessToken: "",
    refreshToken: "",
    deviceId: "",
    user: null,
    section: "overview",
    features: {},
    renderSeq: 0,
  };

  function resolveGrpcEndpoint() {
    const override = new URLSearchParams(window.location.search).get("grpc");
    if (override) return override.replace(/\/+$/, "");
    if (window.location.port === "8080") {
      return `${window.location.protocol}//${window.location.hostname}:50051`;
    }
    return window.location.origin;
  }

  // ---------------------------------------------------------------------------
  // Protobuf: messages are declared as "name:number:type" lists; a leading `*`
  // marks a repeated field. Field names match the .proto files.
  // ---------------------------------------------------------------------------

  const SCHEMAS = {};
  const VARINT_TYPES = new Set(["uint32", "uint64", "int32", "int64", "bool", "enum"]);
  const textEncoder = new TextEncoder();
  const textDecoder = new TextDecoder();

  function msg(name, spec) {
    SCHEMAS[name] = spec
      .trim()
      .split(/\s+/)
      .filter(Boolean)
      .map((token) => {
        const repeated = token.startsWith("*");
        const [field, num, type] = (repeated ? token.slice(1) : token).split(":");
        return { field, num: Number(num), type, repeated };
      });
  }

  msg("Empty", "");
  // auth.proto
  msg("LoginWithPasswordRequest", "email:1:string password:2:string device_id:3:string device_name:4:string device_platform:5:string");
  msg("RefreshTokenRequest", "refresh_token:1:string");
  msg("UserProfile", "user_id:1:string email:2:string email_verified:3:bool display_name:4:string");
  msg("DeviceInfo", "device_id:1:string name:2:string platform:3:string public_key:4:bytes created_at_unix:5:int64 last_seen_at_unix:6:int64");
  msg("AuthResponse", "access_token:1:string access_expires_at_unix:2:int64 refresh_token:3:string refresh_expires_at_unix:4:int64 user:5:UserProfile device:6:DeviceInfo");
  msg("ListDevicesResponse", "*devices:1:DeviceInfo");
  msg("RevokeDeviceRequest", "device_id:1:string");
  msg("PasskeyInfo", "id:1:string name:2:string created_at_unix:3:int64 last_used_at_unix:4:int64");
  msg("ListPasskeysResponse", "*passkeys:1:PasskeyInfo");
  msg("DeletePasskeyRequest", "passkey_id:1:string");
  // remote.proto
  msg("OnlineDevice", "device_id:1:string name:2:string platform:3:string last_heartbeat_unix_ms:7:int64");
  msg("ListOnlineDevicesResponse", "*devices:1:OnlineDevice");
  // pairing.proto
  msg("GetPairingSessionRequest", "session_id:1:string");
  // sync.proto
  msg("NamespaceStats", "namespace:1:string op_count:2:uint64 ciphertext_bytes:3:uint64");
  msg("GetSyncStatsResponse", "op_count:1:uint64 total_ciphertext_bytes:2:uint64 oldest_server_seq:3:uint64 newest_server_seq:4:uint64 snapshot_count:5:uint64 *namespaces:6:NamespaceStats");
  msg("PruneOpsRequest", "snapshot_kind:1:string *namespaces:2:string through_server_seq:3:uint64");
  msg("PruneOpsResponse", "deleted_count:1:uint64 deleted_bytes:2:uint64 remaining_count:3:uint64 highest_server_seq:4:uint64");
  // backup.proto
  msg("BackupMeta", "id:1:string device_id:2:string label:3:string schema_version:4:uint32 size_bytes:5:uint64 key_version:6:uint32 created_at_unix_ms:7:int64");
  msg("ListBackupsRequest", "device_id:1:string");
  msg("ListBackupsResponse", "*backups:1:BackupMeta");
  msg("BackupIdRequest", "id:1:string");
  msg("BackupPayload", "found:1:bool meta:2:BackupMeta ciphertext:3:bytes nonce:4:bytes");
  // library.proto
  msg("LibraryTrack", "id:1:string title:2:string artist:3:string album:4:string track_number:5:uint32 duration_ms:6:uint64 size_bytes:7:uint64 content_type:8:string relative_path:9:string explicit:10:bool");
  msg("ListLibraryTracksRequest", "limit:1:uint32 page_token:2:string query:3:string");
  msg("ListLibraryTracksResponse", "*tracks:1:LibraryTrack next_page_token:2:string");
  msg("LibraryScanSummary", "added:1:uint32 updated:2:uint32 removed:3:uint32 total:4:uint32");
  msg("LibraryStats", "track_count:1:uint32 total_bytes:2:uint64 root_path:3:string last_scanned_at_unix_ms:4:int64");
  // locker.proto
  msg("LockerTrack", "id:1:string filename:2:string title:3:string artist:4:string album:5:string content_type:6:string size_bytes:7:uint64 sha256:8:string track_number:9:uint32 explicit:10:bool created_at_unix_ms:11:int64");
  msg("ListTracksRequest", "limit:1:uint32 page_token:2:string");
  msg("ListTracksResponse", "*tracks:1:LockerTrack next_page_token:2:string");
  msg("TrackIdRequest", "track_id:1:string");
  msg("LockerUsage", "used_bytes:1:uint64 quota_bytes:2:uint64 track_count:3:uint64");
  // family.proto
  msg("FamilyMember", "user_id:1:string display_name:2:string profile_name:3:string avatar_url:4:string role:5:enum share_locker:6:bool joined_at_unix_ms:7:int64");
  msg("Family", "id:1:string name:2:string owner_user_id:3:string *members:4:FamilyMember created_at_unix_ms:5:int64");
  msg("FamilyNameRequest", "name:1:string");
  msg("CreateInviteRequest", "role:1:enum");
  msg("FamilyInvite", "code:1:string family_id:2:string role:3:enum expires_at_unix_ms:4:int64");
  msg("JoinFamilyRequest", "code:1:string profile_name:2:string");
  msg("UserIdRequest", "user_id:1:string");
  msg("UpdateMemberRequest", "user_id:1:string profile_name:2:string avatar_url:3:string update_profile:4:bool share_locker:5:bool update_sharing:6:bool role:7:enum update_role:8:bool");
  msg("ParentalControls", "user_id:1:string allow_explicit:2:bool max_track_duration_ms:3:uint64 allowed_start_minute_utc:4:uint32 allowed_end_minute_utc:5:uint32 updated_at_unix_ms:6:int64");
  msg("SetParentalControlsRequest", "user_id:1:string allow_explicit:2:bool max_track_duration_ms:3:uint64 allowed_start_minute_utc:4:uint32 allowed_end_minute_utc:5:uint32");
  msg("FamilyTrack", "track:1:LockerTrack owner_user_id:2:string owner_display_name:3:string");
  msg("ListFamilyTracksResponse", "*tracks:1:FamilyTrack next_page_token:2:string");
  // social.proto
  msg("PrivacySettings", "discoverable:1:bool share_now_playing:2:bool allow_friend_requests:3:bool");
  msg("SearchProfilesRequest", "query:1:string");
  msg("ProfileSummary", "user_id:1:string display_name:2:string avatar_url:3:string relationship:4:string");
  msg("SearchProfilesResponse", "*profiles:1:ProfileSummary");
  msg("SendFriendRequestRequest", "target_user_id:1:string");
  msg("RespondFriendRequestRequest", "requester_user_id:1:string accept:2:bool");
  msg("RemoveFriendRequest", "friend_user_id:1:string");
  msg("Friendship", "user_id:1:string display_name:2:string avatar_url:3:string status:4:string requested_by_user_id:5:string created_at_unix_ms:6:int64");
  msg("ListFriendsResponse", "*friends:1:Friendship");
  msg("ListFriendRequestsResponse", "*incoming:1:Friendship *outgoing:2:Friendship");
  msg("TokenRequest", "token:1:string");
  msg("ListPublicJamRoomsRequest", "limit:1:uint32");
  msg("PublicJamRoom", "room_id:1:string invite_code:2:string name:3:string host_user_id:4:string host_display_name:5:string policy:6:int32 created_at_unix_ms:7:int64 member_count:8:uint32");
  msg("ListPublicJamRoomsResponse", "*rooms:1:PublicJamRoom");
  // scrobble.proto
  msg("ScrobbleSettings", "enabled:1:bool lastfm_enabled:2:bool listenbrainz_enabled:3:bool lastfm_username:4:string has_lastfm_session_key:5:bool has_listenbrainz_token:6:bool listenbrainz_username:7:string");
  msg("UpdateScrobbleSettingsRequest", "enabled:1:bool lastfm_enabled:2:bool listenbrainz_enabled:3:bool lastfm_session_key:4:string clear_lastfm_session_key:5:bool listenbrainz_token:6:string clear_listenbrainz_token:7:bool lastfm_username:8:string listenbrainz_username:9:string");
  msg("ScrobbleRecord", "artist:1:string track:2:string album:3:string album_artist:4:string played_at_unix_ms:5:int64 duration_ms:6:uint64");
  msg("ListScrobbleQueueRequest", "limit:1:uint32 status:2:string");
  msg("ScrobbleQueueItem", "id:1:string scrobble:2:ScrobbleRecord service:3:string status:4:string attempts:5:uint32 last_error:6:string next_attempt_at_unix_ms:7:int64 created_at_unix_ms:8:int64 sent_at_unix_ms:9:int64");
  msg("ListScrobbleQueueResponse", "*items:1:ScrobbleQueueItem");
  msg("RetryScrobblesRequest", "*ids:1:string");
  msg("RetryScrobblesResponse", "requeued_count:1:uint32");
  // stats.proto
  msg("StatsSettings", "enabled:1:bool");
  msg("UpdateStatsSettingsRequest", "enabled:1:bool purge_existing:2:bool");
  msg("RecapRequest", "period:1:string anchor:2:string utc_offset_minutes:3:int32");
  msg("TopItem", "key:1:string title:2:string artist:3:string album:4:string plays:5:uint64 total_ms:6:uint64");
  msg("Recap", "period:1:string period_start:2:string period_end:3:string total_plays:4:uint64 total_ms:5:uint64 unique_artists:6:uint64 unique_tracks:7:uint64 *top_artists:8:TopItem *top_tracks:9:TopItem *top_albums:10:TopItem enabled:11:bool");
  msg("RecapShare", "token:1:string url_path:2:string expires_at_unix_ms:3:int64");
  // metadata.proto
  msg("GetTrackMetadataRequest", "recording_id:1:string isrc:2:string title:3:string artist:4:string");
  msg("TrackMetadata", "found:1:bool recording_id:2:string title:3:string artist:4:string album:5:string album_artist:6:string *release_ids:7:string duration_ms:8:uint64 isrc:9:string from_cache:10:bool");
  msg("GetLyricsRequest", "title:1:string artist:2:string album:3:string duration_ms:4:uint64 recording_id:5:string");
  msg("LyricLine", "timestamp_ms:1:int64 text:2:string");
  msg("LyricsResponse", "found:1:bool synced:2:bool plain_lyrics:3:string *lines:4:LyricLine provider:5:string source_url:6:string from_cache:7:bool");
  msg("GetCoverArtRequest", "release_id:1:string recording_id:2:string title:3:string artist:4:string size:5:string");
  msg("CoverArtResponse", "found:1:bool image:2:bytes content_type:3:string source_url:4:string from_cache:5:bool");

  class Writer {
    constructor() {
      this.parts = [];
      this.size = 0;
    }
    push(bytes) {
      this.parts.push(bytes);
      this.size += bytes.length;
    }
    varint(value) {
      let n = typeof value === "bigint" ? value : BigInt(Math.trunc(Number(value) || 0));
      if (n < 0n) n = BigInt.asUintN(64, n);
      const out = [];
      do {
        let b = Number(n & 0x7fn);
        n >>= 7n;
        if (n > 0n) b |= 0x80;
        out.push(b);
      } while (n > 0n);
      this.push(Uint8Array.from(out));
    }
    tag(num, wireType) {
      this.varint((num << 3) | wireType);
    }
    lengthDelimited(bytes) {
      this.varint(bytes.length);
      this.push(bytes);
    }
    finish() {
      const out = new Uint8Array(this.size);
      let offset = 0;
      for (const part of this.parts) {
        out.set(part, offset);
        offset += part.length;
      }
      return out;
    }
  }

  class Reader {
    constructor(bytes) {
      this.bytes = bytes;
      this.pos = 0;
    }
    get done() {
      return this.pos >= this.bytes.length;
    }
    varint() {
      let result = 0n;
      let shift = 0n;
      for (;;) {
        if (this.pos >= this.bytes.length) throw new Error("truncated varint");
        const b = this.bytes[this.pos++];
        result |= BigInt(b & 0x7f) << shift;
        if ((b & 0x80) === 0) return result;
        shift += 7n;
        if (shift > 70n) throw new Error("varint too long");
      }
    }
    take(length) {
      if (length < 0 || this.pos + length > this.bytes.length) throw new Error("truncated field");
      const out = this.bytes.subarray(this.pos, this.pos + length);
      this.pos += length;
      return out;
    }
    skip(wireType) {
      if (wireType === 0) this.varint();
      else if (wireType === 1) this.take(8);
      else if (wireType === 2) this.take(Number(this.varint()));
      else if (wireType === 5) this.take(4);
      else throw new Error(`unsupported wire type ${wireType}`);
    }
  }

  function writeField(w, f, value) {
    switch (f.type) {
      case "string": {
        if (!f.repeated && !value) return;
        w.tag(f.num, 2);
        w.lengthDelimited(textEncoder.encode(String(value)));
        return;
      }
      case "bytes":
        if (!f.repeated && value.length === 0) return;
        w.tag(f.num, 2);
        w.lengthDelimited(value);
        return;
      case "bool":
        if (!value) return;
        w.tag(f.num, 0);
        w.varint(1);
        return;
      case "uint32":
      case "uint64":
      case "int32":
      case "int64":
      case "enum":
        if (!value) return;
        w.tag(f.num, 0);
        w.varint(value);
        return;
      default:
        w.tag(f.num, 2);
        w.lengthDelimited(encode(f.type, value));
    }
  }

  function encode(type, obj) {
    const spec = SCHEMAS[type];
    if (!spec) throw new Error(`unknown message ${type}`);
    const w = new Writer();
    for (const f of spec) {
      const value = obj ? obj[f.field] : undefined;
      if (value === undefined || value === null) continue;
      for (const item of f.repeated ? value : [value]) writeField(w, f, item);
    }
    return w.finish();
  }

  function defaultValue(f) {
    if (f.repeated) return [];
    if (f.type === "string") return "";
    if (f.type === "bytes") return new Uint8Array(0);
    if (f.type === "bool") return false;
    return VARINT_TYPES.has(f.type) ? 0 : null;
  }

  function decode(type, bytes) {
    const spec = SCHEMAS[type];
    if (!spec) throw new Error(`unknown message ${type}`);
    const out = {};
    const byNum = new Map();
    for (const f of spec) {
      out[f.field] = defaultValue(f);
      byNum.set(f.num, f);
    }
    const r = new Reader(bytes || new Uint8Array(0));
    while (!r.done) {
      const tag = r.varint();
      const num = Number(tag >> 3n);
      const wireType = Number(tag & 7n);
      const f = byNum.get(num);
      if (!f || (VARINT_TYPES.has(f.type) ? wireType !== 0 : wireType !== 2)) {
        r.skip(wireType);
        continue;
      }
      let value;
      if (VARINT_TYPES.has(f.type)) {
        const raw = r.varint();
        if (f.type === "bool") value = raw !== 0n;
        else if (f.type === "int32" || f.type === "int64") value = Number(BigInt.asIntN(64, raw));
        else value = Number(raw);
      } else {
        const body = r.take(Number(r.varint()));
        if (f.type === "string") value = textDecoder.decode(body);
        else if (f.type === "bytes") value = body.slice();
        else value = decode(f.type, body);
      }
      if (f.repeated) out[f.field].push(value);
      else out[f.field] = value;
    }
    return out;
  }

  // ---------------------------------------------------------------------------
  // gRPC-web transport
  // ---------------------------------------------------------------------------

  const CODE = {
    INVALID_ARGUMENT: 3,
    NOT_FOUND: 5,
    ALREADY_EXISTS: 6,
    PERMISSION_DENIED: 7,
    RESOURCE_EXHAUSTED: 8,
    FAILED_PRECONDITION: 9,
    ABORTED: 10,
    UNIMPLEMENTED: 12,
    UNAVAILABLE: 14,
    UNAUTHENTICATED: 16,
  };

  class RpcError extends Error {
    constructor(code, message) {
      super(message || `request failed (${code})`);
      this.name = "RpcError";
      this.code = code;
    }
  }

  function httpStatusToCode(status) {
    if (status === 400) return CODE.INVALID_ARGUMENT;
    if (status === 401) return CODE.UNAUTHENTICATED;
    if (status === 403) return CODE.PERMISSION_DENIED;
    if (status === 404 || status === 501) return CODE.UNIMPLEMENTED;
    if (status === 409) return CODE.ALREADY_EXISTS;
    if (status === 413 || status === 429) return CODE.RESOURCE_EXHAUSTED;
    return status >= 500 ? CODE.UNAVAILABLE : 2;
  }

  function parseStatus(raw) {
    if (raw === null || raw === undefined || raw === "") return null;
    const value = Number.parseInt(String(raw).trim(), 10);
    return Number.isNaN(value) ? null : value;
  }

  function decodeMessageHeader(raw) {
    if (!raw) return "";
    try {
      return decodeURIComponent(raw);
    } catch (_) {
      return String(raw);
    }
  }

  function parseFrames(buffer, onMessage, onTrailers) {
    let offset = 0;
    while (buffer.length - offset >= 5) {
      const flag = buffer[offset];
      const length = new DataView(buffer.buffer, buffer.byteOffset + offset + 1, 4).getUint32(0, false);
      if (buffer.length - offset - 5 < length) break;
      const payload = buffer.subarray(offset + 5, offset + 5 + length);
      if (flag & 0x80) onTrailers(textDecoder.decode(payload));
      else onMessage(payload.slice());
      offset += 5 + length;
    }
    if (offset !== buffer.length) throw new RpcError(CODE.UNAVAILABLE, "truncated gRPC-web response");
  }

  async function grpcCall(path, body, token) {
    const headers = {
      "Content-Type": "application/grpc-web+proto",
      "X-Grpc-Web": "1",
      "X-User-Agent": "kopuzer-console",
    };
    if (token) headers.Authorization = `Bearer ${token}`;
    const frame = new Uint8Array(5 + body.length);
    new DataView(frame.buffer).setUint32(1, body.length, false);
    frame.set(body, 5);

    let response;
    try {
      response = await fetch(state.endpoint + path, { method: "POST", headers, body: frame, cache: "no-store" });
    } catch (_) {
      throw new RpcError(CODE.UNAVAILABLE, `Kopuzer is unreachable at ${state.endpoint}`);
    }
    const headerStatus = parseStatus(response.headers.get("grpc-status"));
    const headerMessage = decodeMessageHeader(response.headers.get("grpc-message"));
    if (headerStatus !== null && headerStatus !== 0) throw new RpcError(headerStatus, headerMessage);
    if (!response.ok) throw new RpcError(httpStatusToCode(response.status), headerMessage || `HTTP ${response.status}`);

    const messages = [];
    let trailerStatus = null;
    let trailerMessage = "";
    parseFrames(
      new Uint8Array(await response.arrayBuffer()),
      (payload) => messages.push(payload),
      (text) => {
        for (const line of text.split(/\r?\n/)) {
          const index = line.indexOf(":");
          if (index <= 0) continue;
          const name = line.slice(0, index).trim().toLowerCase();
          const value = line.slice(index + 1).trim();
          if (name === "grpc-status") trailerStatus = parseStatus(value);
          else if (name === "grpc-message") trailerMessage = decodeMessageHeader(value);
        }
      },
    );
    if (trailerStatus !== null && trailerStatus !== 0) throw new RpcError(trailerStatus, trailerMessage);
    return messages;
  }

  let refreshing = null;

  function refreshSession() {
    if (!state.refreshToken) return Promise.resolve(false);
    if (!refreshing) {
      refreshing = (async () => {
        try {
          const [bytes] = await grpcCall(
            "/kopuzer.v1.AuthService/RefreshToken",
            encode("RefreshTokenRequest", { refresh_token: state.refreshToken }),
            null,
          );
          const auth = decode("AuthResponse", bytes);
          if (!auth.access_token) return false;
          applyAuth(auth);
          return true;
        } catch (_) {
          return false;
        } finally {
          refreshing = null;
        }
      })();
    }
    return refreshing;
  }

  async function withRefresh(operation) {
    try {
      return await operation();
    } catch (error) {
      if (error.code !== CODE.UNAUTHENTICATED) throw error;
      if (await refreshSession()) return operation();
      sessionExpired();
      throw error;
    }
  }

  function rpc(service, method, requestType, request, responseType) {
    return withRefresh(async () => {
      const [bytes] = await grpcCall(
        `/kopuzer.v1.${service}/${method}`,
        encode(requestType, request || {}),
        state.accessToken,
      );
      return decode(responseType, bytes);
    });
  }

  // Hosted music HTTP API on this origin (same server, HTTP port).
  function hostedApi(method, path, options) {
    const opts = options || {};
    return withRefresh(async () => {
      let response;
      try {
        response = await fetch(path, {
          method,
          headers: Object.assign({ Authorization: `Bearer ${state.accessToken}` }, opts.headers || {}),
          body: opts.body,
          cache: "no-store",
        });
      } catch (_) {
        throw new RpcError(CODE.UNAVAILABLE, "The hosted music API is unreachable");
      }
      const text = await response.text();
      let json = null;
      try {
        json = text ? JSON.parse(text) : null;
      } catch (_) {
        json = null;
      }
      if (!response.ok) {
        const err = json && (json.error || json);
        const message = (err && (err.message || err.detail)) || text || `HTTP ${response.status}`;
        if (response.status === 404 && !json) {
          throw new RpcError(CODE.UNIMPLEMENTED, "The hosted music API is not available on this server");
        }
        throw new RpcError(httpStatusToCode(response.status), typeof message === "string" ? message : `HTTP ${response.status}`);
      }
      return json;
    });
  }

  // ---------------------------------------------------------------------------
  // DOM helpers
  // ---------------------------------------------------------------------------

  function h(tag, props, ...children) {
    const node = document.createElement(tag);
    if (props) {
      for (const [key, value] of Object.entries(props)) {
        if (value === undefined || value === null || value === false) continue;
        if (key === "class") node.className = value;
        else if (key.startsWith("on") && typeof value === "function") node.addEventListener(key.slice(2), value);
        else if (typeof value !== "string" && key in node) node[key] = value;
        else node.setAttribute(key, value === true ? "" : value);
      }
    }
    append(node, children);
    return node;
  }

  function append(node, ...children) {
    for (const child of children.flat(Infinity)) {
      if (child === undefined || child === null || child === false) continue;
      node.append(child instanceof Node ? child : String(child));
    }
    return node;
  }

  function $(id) {
    return document.getElementById(id);
  }

  // The same line icons the web player draws, so both pages read as one product.
  const ICON_PATHS = {
    overview: '<rect x="3.5" y="3.5" width="7" height="7" rx="1.6"/><rect x="13.5" y="3.5" width="7" height="7" rx="1.6"/><rect x="3.5" y="13.5" width="7" height="7" rx="1.6"/><rect x="13.5" y="13.5" width="7" height="7" rx="1.6"/>',
    account: '<rect x="2" y="4" width="14" height="10.5" rx="1.8"/><path d="M6 19h6"/><path d="M9 14.5V19"/><rect x="17.5" y="8" width="4.5" height="12" rx="1.2"/>',
    sync: '<path d="M20 11.5A8 8 0 0 0 6 6.6L4 8.5"/><path d="M4 4v4.5h4.5"/><path d="M4 12.5A8 8 0 0 0 18 17.4l2-1.9"/><path d="M20 20v-4.5h-4.5"/>',
    backups: '<rect x="3" y="4" width="18" height="5" rx="1.5"/><path d="M5 9v9a2 2 0 0 0 2 2h10a2 2 0 0 0 2-2V9"/><path d="M10 13h4"/>',
    library: '<rect x="3" y="4" width="18" height="7" rx="1.8"/><rect x="3" y="13" width="18" height="7" rx="1.8"/><path d="M7 7.5h.01"/><path d="M7 16.5h.01"/>',
    locker: '<path d="M7 18.5h10a4.5 4.5 0 0 0 .6-9 6 6 0 0 0-11.5 1.6A3.8 3.8 0 0 0 7 18.5z"/>',
    family: '<circle cx="9" cy="8" r="3.5"/><path d="M2.5 20c.7-3.5 3.3-5.5 6.5-5.5s5.8 2 6.5 5.5"/><path d="M15.5 4.8a3.5 3.5 0 0 1 0 6.4"/><path d="M18 14.8c1.9.7 3.1 2.4 3.5 5.2"/>',
    social: '<circle cx="12" cy="12" r="9"/><path d="M3 12h18"/><path d="M12 3c2.5 2.6 3.7 5.6 3.7 9s-1.2 6.4-3.7 9c-2.5-2.6-3.7-5.6-3.7-9S9.5 5.6 12 3z"/>',
    scrobble: '<circle cx="12" cy="12" r="2"/><path d="M8 8a5.7 5.7 0 0 0 0 8"/><path d="M16 16a5.7 5.7 0 0 0 0-8"/><path d="M5 5a10 10 0 0 0 0 14"/><path d="M19 19a10 10 0 0 0 0-14"/>',
    stats: '<path d="M4 20V10"/><path d="M10 20V4"/><path d="M16 20v-7"/><path d="M22 20H2"/>',
    metadata: '<path d="M9 18V5.5l11-2V16"/><circle cx="6.5" cy="18" r="2.5"/><circle cx="17.5" cy="16" r="2.5"/>',
    note: '<path d="M9 18V5.5l11-2V16"/><circle cx="6.5" cy="18" r="2.5"/><circle cx="17.5" cy="16" r="2.5"/>',
    headphones: '<path d="M3.5 17v-4a8.5 8.5 0 0 1 17 0v4"/><rect x="3.5" y="14" width="4.5" height="6.5" rx="1.5"/><rect x="16" y="14" width="4.5" height="6.5" rx="1.5"/>',
    logout: '<path d="M14.5 4H18a2 2 0 0 1 2 2v12a2 2 0 0 1-2 2h-3.5"/><path d="M9.5 8l-4 4 4 4"/><path d="M5.5 12H15"/>',
  };

  const SVG_NS = "http://www.w3.org/2000/svg";
  const iconParser = new DOMParser();

  function icon(name) {
    const svg = document.createElementNS(SVG_NS, "svg");
    svg.setAttribute("viewBox", "0 0 24 24");
    svg.setAttribute("fill", "none");
    svg.setAttribute("stroke", "currentColor");
    svg.setAttribute("stroke-width", "2");
    svg.setAttribute("stroke-linecap", "round");
    svg.setAttribute("stroke-linejoin", "round");
    svg.setAttribute("aria-hidden", "true");
    const markup = `<svg xmlns="${SVG_NS}">${ICON_PATHS[name] || ICON_PATHS.note}</svg>`;
    const parsed = iconParser.parseFromString(markup, "image/svg+xml").documentElement;
    for (const child of Array.from(parsed.childNodes)) svg.append(document.importNode(child, true));
    return svg;
  }

  function hydrateIcons(root) {
    for (const slot of root.querySelectorAll("[data-icon]")) {
      slot.replaceChildren(icon(slot.dataset.icon));
    }
  }

  function initials(text) {
    const words = String(text || "").split(/[^\p{L}\p{N}]+/u).filter(Boolean);
    return ((words[0] || "?")[0] + (words[1] ? words[1][0] : "")).toUpperCase();
  }

  // Matches the player's avatar colors: a stable hue from the user id.
  function avatarColor(seed) {
    let hash = 0x811c9dc5;
    for (const byte of new TextEncoder().encode(String(seed || ""))) {
      hash = Math.imul(hash ^ byte, 0x01000193) >>> 0;
    }
    const hue = ((hash % 360) + 21.6) % 360;
    return `hsl(${hue.toFixed(0)}, 55%, 42%)`;
  }

  function toast(text, kind) {
    const node = h("div", { class: `toast ${kind || ""}` }, text);
    $("toasts").append(node);
    setTimeout(() => node.remove(), kind === "error" ? 7000 : 4000);
  }

  function describeError(error, fallback) {
    if (error instanceof RpcError) {
      if (error.code === CODE.UNIMPLEMENTED) return "This feature is not enabled on this server.";
      if (error.code === CODE.UNAVAILABLE) return error.message || "Kopuzer is unreachable.";
      if (error.code === CODE.UNAUTHENTICATED) return "Your session expired. Sign in again.";
      return error.message || fallback || "Request failed.";
    }
    return (error && error.message) || fallback || "Something went wrong.";
  }

  // Runs `task` with `button` disabled; reports failures as a toast.
  async function busy(button, task) {
    const buttons = Array.isArray(button) ? button : [button];
    for (const b of buttons) if (b) b.disabled = true;
    try {
      return await task();
    } catch (error) {
      toast(describeError(error), "error");
      return undefined;
    } finally {
      for (const b of buttons) if (b) b.disabled = false;
    }
  }

  function formatBytes(value) {
    const n = Number(value) || 0;
    if (n < 1024) return `${n} B`;
    const units = ["KB", "MB", "GB", "TB"];
    let v = n / 1024;
    let i = 0;
    while (v >= 1024 && i < units.length - 1) {
      v /= 1024;
      i += 1;
    }
    return `${v >= 100 ? v.toFixed(0) : v.toFixed(1)} ${units[i]}`;
  }

  function formatNumber(value) {
    return (Number(value) || 0).toLocaleString();
  }

  function formatDuration(ms) {
    const total = Math.round((Number(ms) || 0) / 1000);
    const hours = Math.floor(total / 3600);
    const minutes = Math.floor((total % 3600) / 60);
    const seconds = total % 60;
    if (hours > 0) return `${hours}h ${String(minutes).padStart(2, "0")}m`;
    return `${minutes}:${String(seconds).padStart(2, "0")}`;
  }

  function formatTime(ms) {
    if (!ms) return "—";
    return new Date(ms).toLocaleString(undefined, { dateStyle: "medium", timeStyle: "short" });
  }

  function formatRelative(ms) {
    if (!ms) return "never";
    const diff = Date.now() - ms;
    const future = diff < 0;
    const seconds = Math.abs(diff) / 1000;
    let text;
    if (seconds < 60) text = "moments";
    else if (seconds < 3600) text = `${Math.round(seconds / 60)} min`;
    else if (seconds < 86400) text = `${Math.round(seconds / 3600)} h`;
    else text = `${Math.round(seconds / 86400)} d`;
    return future ? `in ${text}` : `${text} ago`;
  }

  function shortId(id) {
    return id && id.length > 10 ? `${id.slice(0, 8)}…` : id || "";
  }

  function stat(label, value, title) {
    return h("div", { class: "stat", title: title || null }, h("div", { class: "label" }, label), h("div", { class: typeof value === "string" && value.length > 14 ? "value long" : "value" }, value));
  }

  function chip(text, kind) {
    return h("span", { class: `chip ${kind || ""}` }, text);
  }

  function card(title, ...children) {
    return h("section", { class: "card" }, title ? h("h2", null, title) : null, ...children);
  }

  function table(headers, rows, emptyText) {
    if (!rows.length) return h("p", { class: "empty" }, emptyText || "Nothing here yet.");
    return h(
      "div",
      { class: "table-wrap" },
      h(
        "table",
        null,
        h("thead", null, h("tr", null, headers.map((head) => (typeof head === "string" ? h("th", null, head) : h("th", { class: head.class }, head.label))))),
        h("tbody", null, rows),
      ),
    );
  }

  function checkbox(label, checked, hint, props) {
    const input = h("input", Object.assign({ type: "checkbox", checked: Boolean(checked) }, props || {}));
    const node = h("label", { class: "check" }, input, h("span", null, label, hint ? h("small", null, hint) : null));
    return { node, input };
  }

  function field(label, input, hint) {
    return h("label", { class: "field" }, h("span", null, label), input, hint ? h("small", null, hint) : null);
  }

  function meter(fraction) {
    const pct = Math.max(0, Math.min(1, fraction || 0));
    const bar = h("div");
    bar.style.width = `${(pct * 100).toFixed(1)}%`;
    return h("div", { class: `meter ${pct >= 0.98 ? "full" : pct >= 0.85 ? "high" : ""}`, role: "meter", "aria-valuenow": String(Math.round(pct * 100)), "aria-valuemin": "0", "aria-valuemax": "100" }, bar);
  }

  function errorNotice(error, fallback) {
    return h("p", { class: "notice notice-error" }, describeError(error, fallback));
  }

  async function copyText(text, label) {
    try {
      await navigator.clipboard.writeText(text);
      toast(`${label || "Copied"} to clipboard.`, "ok");
    } catch (_) {
      toast("Copy failed; select the text and copy it manually.", "error");
    }
  }

  function downloadBlob(filename, blob) {
    const url = URL.createObjectURL(blob);
    const link = h("a", { href: url, download: filename });
    document.body.append(link);
    link.click();
    link.remove();
    setTimeout(() => URL.revokeObjectURL(url), 1000);
  }

  function bytesToBase64(bytes) {
    let binary = "";
    for (let i = 0; i < bytes.length; i += 0x8000) {
      binary += String.fromCharCode.apply(null, bytes.subarray(i, i + 0x8000));
    }
    return btoa(binary);
  }

  function minutesToTime(minutes) {
    const m = ((Number(minutes) || 0) % 1440 + 1440) % 1440;
    return `${String(Math.floor(m / 60)).padStart(2, "0")}:${String(m % 60).padStart(2, "0")}`;
  }

  function timeToMinutes(value) {
    const [hh, mm] = String(value || "00:00").split(":").map((n) => Number.parseInt(n, 10) || 0);
    return hh * 60 + mm;
  }

  // ---------------------------------------------------------------------------
  // Session
  // ---------------------------------------------------------------------------

  function loadSession() {
    try {
      state.accessToken = sessionStorage.getItem(STORAGE.access) || "";
      state.refreshToken = sessionStorage.getItem(STORAGE.refresh) || "";
      state.deviceId = sessionStorage.getItem(STORAGE.device) || "";
    } catch (_) {
      // Storage can be unavailable in private modes.
    }
  }

  function saveSession() {
    try {
      for (const [key, value] of [
        [STORAGE.access, state.accessToken],
        [STORAGE.refresh, state.refreshToken],
        [STORAGE.device, state.deviceId],
      ]) {
        if (value) sessionStorage.setItem(key, value);
        else sessionStorage.removeItem(key);
      }
    } catch (_) {
      // Ignore storage failures.
    }
  }

  function applyAuth(auth) {
    if (auth.access_token) state.accessToken = auth.access_token;
    if (auth.refresh_token) state.refreshToken = auth.refresh_token;
    if (auth.device && auth.device.device_id) state.deviceId = auth.device.device_id;
    if (auth.user) state.user = auth.user;
    saveSession();
  }

  function clearSession() {
    state.accessToken = "";
    state.refreshToken = "";
    state.deviceId = "";
    state.user = null;
    state.features = {};
    saveSession();
  }

  function sessionExpired() {
    clearSession();
    showAuth("Your session expired. Sign in again.");
  }

  function showAuth(message) {
    $("app").hidden = true;
    $("session").hidden = true;
    $("auth").hidden = false;
    $("auth-endpoint").textContent = state.endpoint;
    const error = $("auth-error");
    error.hidden = !message;
    error.textContent = message || "";
    $("auth-email").focus();
  }

  function showApp() {
    $("auth").hidden = true;
    $("app").hidden = false;
    $("session").hidden = false;
    const name = state.user ? state.user.display_name || state.user.email : "";
    $("session-name").textContent = name;
    $("session-name").title = state.user ? state.user.email : "";
    $("session-host").textContent = window.location.host;
    const avatar = $("session-avatar");
    avatar.textContent = initials(name);
    avatar.style.background = avatarColor(state.user ? state.user.user_id : name);
    renderNav();
    probeAll();
    const fromHash = window.location.hash.replace(/^#/, "");
    showSection(SECTIONS.some((s) => s.id === fromHash) ? fromHash : "overview");
  }

  async function handleLogin(event) {
    event.preventDefault();
    const email = $("auth-email").value.trim();
    const password = $("auth-password").value;
    if (!email || !password) {
      showAuth("Enter your email and password.");
      return;
    }
    const submit = $("auth-submit");
    submit.disabled = true;
    try {
      const [bytes] = await grpcCall(
        "/kopuzer.v1.AuthService/LoginWithPassword",
        encode("LoginWithPasswordRequest", {
          email,
          password,
          device_id: state.deviceId,
          device_name: "Kopuzer Console",
          device_platform: "web",
        }),
        null,
      );
      applyAuth(decode("AuthResponse", bytes));
      $("auth-password").value = "";
      showApp();
    } catch (error) {
      showAuth(describeError(error, "Sign in failed."));
    } finally {
      submit.disabled = false;
    }
  }

  async function handleLogout() {
    const refresh = state.refreshToken;
    clearSession();
    showAuth();
    if (refresh) {
      try {
        await grpcCall("/kopuzer.v1.AuthService/Logout", encode("RefreshTokenRequest", { refresh_token: refresh }), null);
      } catch (_) {
        // The local session is already gone.
      }
    }
  }

  async function restoreSession() {
    loadSession();
    if (!state.accessToken && !state.refreshToken) {
      showAuth();
      return;
    }
    try {
      state.user = await rpc("AuthService", "GetProfile", "Empty", {}, "UserProfile");
      showApp();
    } catch (error) {
      if (error.code !== CODE.UNAUTHENTICATED) showAuth(describeError(error));
    }
  }

  // ---------------------------------------------------------------------------
  // Sections and feature detection
  // ---------------------------------------------------------------------------

  const SECTIONS = [
    { id: "overview", label: "Overview", render: renderOverview },
    {
      id: "account",
      label: "Account & devices",
      description: "Signed-in devices, passkeys and device pairing.",
      render: renderAccount,
    },
    {
      id: "sync",
      label: "Sync",
      description: "Encrypted sync log size, snapshots and pruning.",
      probe: () => rpc("SyncService", "GetSyncStats", "Empty", {}, "GetSyncStatsResponse"),
      render: renderSync,
    },
    {
      id: "backups",
      label: "Backups",
      description: "Encrypted full backups uploaded by your devices.",
      probe: () => rpc("BackupService", "ListBackups", "ListBackupsRequest", {}, "ListBackupsResponse"),
      render: renderBackups,
    },
    {
      id: "library",
      label: "Self-host library",
      description: "Music folder on the server: scanning and browsing.",
      hint: "Set SELF_HOST_MUSIC_DIR to a music folder and restart the server.",
      offWhen: (error) => error.code === CODE.FAILED_PRECONDITION,
      probe: () => rpc("LibraryService", "GetStats", "Empty", {}, "LibraryStats"),
      render: renderLibrary,
    },
    {
      id: "locker",
      label: "Music locker",
      description: "Your uploaded music, storage quota and stream links.",
      probe: () => rpc("LockerService", "GetUsage", "Empty", {}, "LockerUsage"),
      render: renderLocker,
    },
    {
      id: "family",
      label: "Family",
      description: "Household members, invites, shared lockers and parental controls.",
      probe: () => rpc("FamilyService", "GetFamily", "Empty", {}, "Family"),
      render: renderFamily,
    },
    {
      id: "social",
      label: "Social",
      description: "Privacy, friends, playlist shares and public Jam rooms.",
      probe: () => rpc("SocialService", "GetPrivacySettings", "Empty", {}, "PrivacySettings"),
      render: renderSocial,
    },
    {
      id: "scrobble",
      label: "Scrobbling",
      description: "Last.fm and ListenBrainz relay and delivery queue.",
      probe: () => rpc("ScrobbleService", "GetSettings", "Empty", {}, "ScrobbleSettings"),
      render: renderScrobble,
    },
    {
      id: "stats",
      label: "Listening stats",
      description: "Opt-in listening history, recaps and share cards.",
      probe: () => rpc("StatsService", "GetSettings", "Empty", {}, "StatsSettings"),
      render: renderStats,
    },
    {
      id: "metadata",
      label: "Metadata cache",
      description: "Shared lyrics, cover art and MusicBrainz lookups.",
      hint: "Set METADATA_CACHE_ENABLED=true.",
      offWhen: (error) => error.code === CODE.FAILED_PRECONDITION,
      probe: () => rpc("MetadataService", "GetTrackMetadata", "GetTrackMetadataRequest", {}, "TrackMetadata"),
      render: renderMetadata,
    },
  ];

  // A service exists unless it answers UNIMPLEMENTED; any other error (such as
  // NOT_FOUND for "no family yet") still proves it is registered.
  async function probe(section) {
    if (!section.probe) return "on";
    try {
      await section.probe();
      return "on";
    } catch (error) {
      if (error.code === CODE.UNIMPLEMENTED || (section.offWhen && section.offWhen(error))) return "off";
      if (error.code === CODE.UNAVAILABLE || error.code === CODE.UNAUTHENTICATED) return "unknown";
      return "on";
    }
  }

  function probeAll() {
    for (const section of SECTIONS) {
      if (!section.probe) continue;
      state.features[section.id] = "checking";
      probe(section).then((status) => {
        state.features[section.id] = status;
        renderNav();
        if (state.section === "overview") updateOverviewFeature(section.id);
      });
    }
  }

  const NAV_GROUPS = [
    { label: null, ids: ["overview"] },
    { label: "Account", ids: ["account", "sync", "backups"] },
    { label: "Music", ids: ["library", "locker", "metadata"] },
    { label: "People", ids: ["family", "social"] },
    { label: "Listening", ids: ["scrobble", "stats"] },
  ];

  function renderNav() {
    const nav = $("nav");
    const item = (section) => {
      const status = state.features[section.id];
      const dot = section.probe ? h("span", { class: `dot ${status === "on" ? "on" : status === "off" ? "off" : ""}`, title: statusLabel(status) }) : null;
      return h(
        "li",
        null,
        h(
          "button",
          { type: "button", "aria-current": state.section === section.id ? "page" : null, onclick: () => showSection(section.id) },
          icon(section.id),
          h("span", { class: "nav-label" }, section.label),
          dot,
        ),
      );
    };
    const rows = [];
    for (const group of NAV_GROUPS) {
      if (group.label) rows.push(h("li", { class: "nav-group", "aria-hidden": "true" }, group.label));
      for (const id of group.ids) {
        const section = SECTIONS.find((s) => s.id === id);
        if (section) rows.push(item(section));
      }
    }
    nav.replaceChildren(...rows);
  }

  function statusLabel(status) {
    if (status === "on") return "Enabled";
    if (status === "off") return "Not enabled";
    if (status === "unknown") return "Unknown";
    return "Checking…";
  }

  function statusChip(status) {
    return chip(statusLabel(status), status === "on" ? "ok" : status === "off" ? "" : "warn");
  }

  function disabledNotice(section) {
    return h(
      "div",
      { class: "notice notice-off" },
      h("strong", null, `${section.label} is not enabled on this server.`),
      h("span", { class: "muted" }, section.hint || "This server build does not include this feature yet. Update Kopuzer to a version that ships it."),
    );
  }

  function header(title, subtitle, ...actions) {
    return h("div", { class: "view-header" }, h("div", null, h("h1", null, title), subtitle ? h("p", null, subtitle) : null), actions.length ? h("div", { class: "actions" }, actions) : null);
  }

  async function showSection(id) {
    const section = SECTIONS.find((s) => s.id === id) || SECTIONS[0];
    state.section = section.id;
    if (window.location.hash !== `#${section.id}`) history.replaceState(null, "", `#${section.id}`);
    renderNav();
    const seq = ++state.renderSeq;
    const view = $("view");
    view.replaceChildren(header(section.label, section.description), h("p", { class: "loading" }, "Loading…"));
    if (section.probe && state.features[section.id] !== "on") {
      const status = await probe(section);
      state.features[section.id] = status;
      renderNav();
      if (seq !== state.renderSeq) return;
      if (status === "off") {
        view.replaceChildren(header(section.label, section.description), disabledNotice(section));
        return;
      }
    }
    // Each renderer builds into a detached node so a slow section never
    // overwrites the one the user navigated to afterwards.
    const root = h("div", { class: "view-body" });
    root.style.display = "contents";
    const rerender = () => {
      if (seq === state.renderSeq) showSection(section.id);
    };
    try {
      await section.render(root, rerender);
    } catch (error) {
      root.replaceChildren(errorNotice(error));
    }
    if (seq !== state.renderSeq) return;
    view.replaceChildren(header(section.label, section.description), root);
    view.focus({ preventScroll: true });
  }

  // ---------------------------------------------------------------------------
  // Overview
  // ---------------------------------------------------------------------------

  const overviewFeatureNodes = new Map();

  function updateOverviewFeature(id) {
    const current = overviewFeatureNodes.get(id);
    if (!current || !current.isConnected) return;
    const fresh = statusChip(state.features[id]);
    current.replaceWith(fresh);
    overviewFeatureNodes.set(id, fresh);
  }

  async function checkEndpoint(path) {
    try {
      const response = await fetch(path, { cache: "no-store" });
      return response.ok;
    } catch (_) {
      return false;
    }
  }

  async function renderOverview(root) {
    const [healthy, ready, metrics] = await Promise.all([checkEndpoint("/healthz"), checkEndpoint("/readyz"), checkEndpoint("/metrics")]);
    const user = state.user || {};
    overviewFeatureNodes.clear();
    const features = SECTIONS.filter((s) => s.probe).map((section) => {
      const statusNode = statusChip(state.features[section.id]);
      overviewFeatureNodes.set(section.id, statusNode);
      return h(
        "button",
        { type: "button", class: "card feature", onclick: () => showSection(section.id) },
        h("h3", null, section.label, statusNode),
        h("p", null, section.description),
      );
    });
    append(
      root,
      h(
        "div",
        { class: "grid-2" },
        card(
          "Server",
          h(
            "div",
            { class: "stats" },
            stat("Liveness", healthy ? "Healthy" : "Down"),
            stat("Readiness", ready ? "Ready" : "Not ready", "Database and Redis reachable"),
            stat("Metrics", metrics ? "Exposed" : "Off", "Prometheus /metrics endpoint"),
          ),
          h("p", { class: "muted small" }, "gRPC endpoint: ", h("code", null, state.endpoint)),
        ),
        card(
          "Signed in as",
          h(
            "div",
            { class: "stats" },
            stat("Name", user.display_name || "—"),
            stat("Email", user.email || "—"),
          ),
          h("p", { class: "muted small" }, "User ", h("code", null, user.user_id || "—"), " · this device ", h("code", null, shortId(state.deviceId) || "—")),
        ),
      ),
      h("h2", { class: "sr-only" }, "Features"),
      h("div", { class: "grid" }, features),
    );
  }

  // ---------------------------------------------------------------------------
  // Account & devices
  // ---------------------------------------------------------------------------

  async function renderAccount(root, rerender) {
    const user = await rpc("AuthService", "GetProfile", "Empty", {}, "UserProfile");
    state.user = user;
    const [devices, online, passkeys, pairing] = await Promise.all([
      rpc("AuthService", "ListDevices", "Empty", {}, "ListDevicesResponse").catch((e) => e),
      rpc("RemoteControlService", "ListOnlineDevices", "Empty", {}, "ListOnlineDevicesResponse").catch(() => ({ devices: [] })),
      rpc("AuthService", "ListPasskeys", "Empty", {}, "ListPasskeysResponse").catch((e) => e),
      probe({ probe: () => rpc("PairingService", "GetPairingSession", "GetPairingSessionRequest", { session_id: "" }, "Empty") }),
    ]);
    const onlineIds = new Set((online.devices || []).map((d) => d.device_id));

    const deviceRows =
      devices instanceof Error
        ? null
        : devices.devices
            .slice()
            .sort((a, b) => b.last_seen_at_unix - a.last_seen_at_unix)
            .map((device) => {
              const current = device.device_id === state.deviceId;
              const revoke = h("button", { type: "button", class: "btn btn-danger btn-sm" }, current ? "Sign out here" : "Revoke");
              revoke.addEventListener("click", () => {
                const prompt = current
                  ? "Revoke this browser's session? You will be signed out."
                  : `Revoke "${device.name || device.device_id}"? It will be signed out and must sign in again.`;
                if (!window.confirm(prompt)) return;
                busy(revoke, async () => {
                  await rpc("AuthService", "RevokeDevice", "RevokeDeviceRequest", { device_id: device.device_id }, "Empty");
                  if (current) {
                    clearSession();
                    showAuth("This device was revoked.");
                    return;
                  }
                  toast("Device revoked.", "ok");
                  rerender();
                });
              });
              return h(
                "tr",
                null,
                h("td", null, device.name || "Unnamed device", " ", current ? chip("This browser", "accent") : null, h("div", { class: "sub mono" }, device.device_id)),
                h("td", null, device.platform || "—"),
                h("td", null, onlineIds.has(device.device_id) ? chip("Online", "ok") : chip("Offline")),
                h("td", null, formatRelative(device.last_seen_at_unix * 1000)),
                h("td", null, formatTime(device.created_at_unix * 1000)),
                h("td", { class: "num" }, revoke),
              );
            });

    const passkeyRows =
      passkeys instanceof Error
        ? null
        : passkeys.passkeys.map((key) => {
            const remove = h("button", { type: "button", class: "btn btn-danger btn-sm" }, "Delete");
            remove.addEventListener("click", () => {
              if (!window.confirm(`Delete passkey "${key.name || key.id}"?`)) return;
              busy(remove, async () => {
                await rpc("AuthService", "DeletePasskey", "DeletePasskeyRequest", { passkey_id: key.id }, "Empty");
                toast("Passkey deleted.", "ok");
                rerender();
              });
            });
            return h(
              "tr",
              null,
              h("td", null, key.name || "Passkey"),
              h("td", null, formatTime(key.created_at_unix * 1000)),
              h("td", null, key.last_used_at_unix ? formatRelative(key.last_used_at_unix * 1000) : "never"),
              h("td", { class: "num" }, remove),
            );
          });

    append(
      root,
      card(
        "Profile",
        h(
          "div",
          { class: "stats" },
          stat("Display name", user.display_name || "—"),
          stat("Email", user.email || "—"),
          stat("Email verified", user.email_verified ? "Yes" : "No"),
          stat("Devices", deviceRows ? String(deviceRows.length) : "—"),
        ),
        h("p", { class: "muted small" }, "User ID ", h("code", null, user.user_id)),
      ),
      card(
        "Signed-in devices",
        deviceRows
          ? table(["Device", "Platform", "Status", "Last seen", "Added", { label: "", class: "num" }], deviceRows, "No devices.")
          : errorNotice(devices),
      ),
      card(
        "Passkeys",
        passkeyRows ? table(["Name", "Created", "Last used", { label: "", class: "num" }], passkeyRows, "No passkeys registered. Add one from a Kopuz app.") : errorNotice(passkeys),
      ),
      card(
        h("span", null, "Device pairing"),
        h("p", null, statusChip(pairing)),
        h(
          "p",
          { class: "muted" },
          "Pair a new device by scanning the QR code shown in a signed-in Kopuz app. Pairing hands the new device your end-to-end encryption key, which never reaches the server or this console, so it can only be started from an app that already holds the key. Codes expire after PAIRING_TTL_SECS, and wrong codes are rate limited per IP.",
        ),
      ),
    );
  }

  // ---------------------------------------------------------------------------
  // Sync
  // ---------------------------------------------------------------------------

  async function renderSync(root, rerender) {
    const stats = await rpc("SyncService", "GetSyncStats", "Empty", {}, "GetSyncStatsResponse");
    const nsRows = stats.namespaces
      .slice()
      .sort((a, b) => b.ciphertext_bytes - a.ciphertext_bytes)
      .map((ns) =>
        h(
          "tr",
          null,
          h("td", { class: "mono" }, ns.namespace || "(none)"),
          h("td", { class: "num" }, formatNumber(ns.op_count)),
          h("td", { class: "num" }, formatBytes(ns.ciphertext_bytes)),
        ),
      );

    const kind = h("input", { type: "text", placeholder: "library", required: true });
    const namespaces = h("input", { type: "text", placeholder: "all namespaces the snapshot covers" });
    const through = h("input", { type: "number", min: "0", placeholder: "snapshot boundary" });
    const submit = h("button", { type: "submit", class: "btn btn-danger" }, "Prune ops");
    const form = h(
      "form",
      { class: "form" },
      h(
        "div",
        { class: "form-row" },
        field("Snapshot kind", kind),
        field("Namespaces", namespaces, "Comma separated; optional"),
        field("Through server seq", through, "Optional; defaults to the snapshot's"),
      ),
      h("div", { class: "actions" }, submit),
    );
    form.addEventListener("submit", (event) => {
      event.preventDefault();
      if (!kind.value.trim()) {
        toast("Enter the snapshot kind to prune against.", "error");
        return;
      }
      if (!window.confirm("Delete ops already folded into this snapshot? Devices whose cursor is behind the pruned range must reload from the snapshot.")) return;
      busy(submit, async () => {
        const result = await rpc(
          "SyncService",
          "PruneOps",
          "PruneOpsRequest",
          {
            snapshot_kind: kind.value.trim(),
            namespaces: namespaces.value.split(",").map((s) => s.trim()).filter(Boolean),
            through_server_seq: Number(through.value) || 0,
          },
          "PruneOpsResponse",
        );
        toast(`Pruned ${formatNumber(result.deleted_count)} ops (${formatBytes(result.deleted_bytes)}). ${formatNumber(result.remaining_count)} remain.`, "ok");
        rerender();
      });
    });

    append(
      root,
      card(
        "Sync log",
        h(
          "div",
          { class: "stats" },
          stat("Ops stored", formatNumber(stats.op_count)),
          stat("Ciphertext", formatBytes(stats.total_ciphertext_bytes)),
          stat("Snapshots", formatNumber(stats.snapshot_count)),
          stat("Oldest seq", formatNumber(stats.oldest_server_seq)),
          stat("Newest seq", formatNumber(stats.newest_server_seq)),
        ),
        h("p", { class: "muted small" }, "Everything in the sync log is end-to-end encrypted; the server only sees sizes and namespaces."),
      ),
      card("Namespaces", table(["Namespace", { label: "Ops", class: "num" }, { label: "Size", class: "num" }], nsRows, "The sync log is empty.")),
      card(
        "Prune compacted ops",
        h("p", { class: "muted" }, "Kopuz apps prune automatically after writing a snapshot. Use this to reclaim space by hand: only ops at or below a snapshot's boundary, in namespaces that snapshot declares, are removed."),
        form,
      ),
    );
  }

  // ---------------------------------------------------------------------------
  // Backups
  // ---------------------------------------------------------------------------

  async function renderBackups(root, rerender) {
    const [list, devices] = await Promise.all([
      rpc("BackupService", "ListBackups", "ListBackupsRequest", {}, "ListBackupsResponse"),
      rpc("AuthService", "ListDevices", "Empty", {}, "ListDevicesResponse").catch(() => ({ devices: [] })),
    ]);
    const deviceNames = new Map(devices.devices.map((d) => [d.device_id, d.name || d.platform || d.device_id]));
    const backups = list.backups.slice().sort((a, b) => b.created_at_unix_ms - a.created_at_unix_ms);
    const total = backups.reduce((sum, b) => sum + b.size_bytes, 0);

    const rows = backups.map((backup) => {
      const download = h("button", { type: "button", class: "btn btn-sm" }, "Download");
      download.addEventListener("click", () =>
        busy(download, async () => {
          const payload = await rpc("BackupService", "GetBackup", "BackupIdRequest", { id: backup.id }, "BackupPayload");
          if (!payload.found) throw new Error("Backup no longer exists.");
          const json = JSON.stringify(
            {
              format: "kopuzer-encrypted-backup",
              meta: payload.meta,
              nonce: bytesToBase64(payload.nonce),
              ciphertext: bytesToBase64(payload.ciphertext),
            },
            null,
            2,
          );
          downloadBlob(`kopuz-backup-${backup.id}.json`, new Blob([json], { type: "application/json" }));
        }),
      );
      const remove = h("button", { type: "button", class: "btn btn-danger btn-sm" }, "Delete");
      remove.addEventListener("click", () => {
        if (!window.confirm(`Delete backup "${backup.label || backup.id}"? This cannot be undone.`)) return;
        busy(remove, async () => {
          await rpc("BackupService", "DeleteBackup", "BackupIdRequest", { id: backup.id }, "Empty");
          toast("Backup deleted.", "ok");
          rerender();
        });
      });
      return h(
        "tr",
        null,
        h("td", null, backup.label || "Untitled backup", h("div", { class: "sub mono" }, backup.id)),
        h("td", null, deviceNames.get(backup.device_id) || shortId(backup.device_id)),
        h("td", { class: "num" }, formatBytes(backup.size_bytes)),
        h("td", { class: "num" }, `v${backup.schema_version} / key ${backup.key_version}`),
        h("td", null, formatTime(backup.created_at_unix_ms)),
        h("td", { class: "num" }, h("div", { class: "actions" }, download, remove)),
      );
    });

    append(
      root,
      card(
        "Storage",
        h("div", { class: "stats" }, stat("Backups", formatNumber(backups.length)), stat("Total size", formatBytes(total))),
        h("p", { class: "muted small" }, "Backups are encrypted on your device before upload. Downloads stay encrypted and can only be restored by a Kopuz app with your key. Each device keeps its newest BACKUP_MAX_PER_DEVICE backups, up to BACKUP_MAX_PER_USER in total."),
      ),
      card("Backups", table(["Backup", "Device", { label: "Size", class: "num" }, { label: "Schema / key", class: "num" }, "Created", { label: "", class: "num" }], rows, "No backups yet. Create one from Settings in a Kopuz app.")),
    );
  }

  // ---------------------------------------------------------------------------
  // Self-host library
  // ---------------------------------------------------------------------------

  async function renderLibrary(root, rerender) {
    const stats = await rpc("LibraryService", "GetStats", "Empty", {}, "LibraryStats");
    const rescan = h("button", { type: "button", class: "btn btn-primary" }, "Rescan now");
    rescan.addEventListener("click", () =>
      busy(rescan, async () => {
        rescan.textContent = "Scanning…";
        try {
          const summary = await rpc("LibraryService", "Rescan", "Empty", {}, "LibraryScanSummary");
          toast(`Scan finished: ${summary.added} added, ${summary.updated} updated, ${summary.removed} missing, ${summary.total} total.`, "ok");
          rerender();
        } catch (error) {
          if (error.code === CODE.ABORTED) throw new Error("A scan is already running. Try again when it finishes.");
          throw error;
        } finally {
          rescan.textContent = "Rescan now";
        }
      }),
    );

    const search = h("input", { type: "search", placeholder: "Search title, artist or album" });
    const tbody = h("tbody");
    const more = h("button", { type: "button", class: "btn", hidden: true }, "Load more");
    const listStatus = h("p", { class: "muted small" });
    let pageToken = "";
    let query = "";
    let loadSeq = 0;

    async function load(reset) {
      const seq = ++loadSeq;
      if (reset) {
        pageToken = "";
        tbody.replaceChildren();
      }
      const page = await rpc("LibraryService", "ListTracks", "ListLibraryTracksRequest", { limit: 100, page_token: pageToken, query }, "ListLibraryTracksResponse");
      if (seq !== loadSeq) return;
      for (const track of page.tracks) {
        tbody.append(
          h(
            "tr",
            null,
            h("td", null, track.title || "Untitled", track.explicit ? h("span", null, " ", chip("E")) : null, h("div", { class: "sub" }, track.artist || "Unknown artist")),
            h("td", null, track.album || "—"),
            h("td", { class: "num" }, track.duration_ms ? formatDuration(track.duration_ms) : "—"),
            h("td", { class: "num" }, formatBytes(track.size_bytes)),
            h("td", { class: "mono" }, track.relative_path),
          ),
        );
      }
      pageToken = page.next_page_token;
      more.hidden = !pageToken;
      listStatus.textContent = tbody.children.length ? `${tbody.children.length} tracks shown` : query ? "No tracks match." : "No tracks indexed yet.";
    }

    let debounce = null;
    search.addEventListener("input", () => {
      clearTimeout(debounce);
      debounce = setTimeout(() => {
        query = search.value.trim();
        load(true).catch((error) => toast(describeError(error), "error"));
      }, 250);
    });
    more.addEventListener("click", () => busy(more, () => load(false)));

    append(
      root,
      card(
        h("span", null, "Library folder"),
        h(
          "div",
          { class: "stats" },
          stat("Tracks", formatNumber(stats.track_count)),
          stat("Size", formatBytes(stats.total_bytes)),
          stat("Last scan", stats.last_scanned_at_unix_ms ? formatRelative(stats.last_scanned_at_unix_ms) : "never", formatTime(stats.last_scanned_at_unix_ms)),
        ),
        h("p", { class: "muted small" }, "Root ", h("code", null, stats.root_path || "—"), ". Files that disappear are hidden but keep their IDs, so they come back intact when the drive does."),
        h("div", { class: "actions" }, rescan),
      ),
      card(
        "Tracks",
        h("div", { class: "form-row" }, field("Search", search)),
        h(
          "div",
          { class: "table-wrap" },
          h("table", null, h("thead", null, h("tr", null, h("th", null, "Track"), h("th", null, "Album"), h("th", { class: "num" }, "Length"), h("th", { class: "num" }, "Size"), h("th", null, "Path"))), tbody),
        ),
        listStatus,
        h("div", { class: "actions" }, more),
      ),
    );
    await load(true);
  }

  // ---------------------------------------------------------------------------
  // Music locker
  // ---------------------------------------------------------------------------

  function asciiHeader(value) {
    // Header values must be ISO-8859-1; replace anything else.
    return String(value || "").replace(/[^\x20-\x7e]/g, "_").slice(0, 255);
  }

  async function renderLocker(root, rerender) {
    const usage = await rpc("LockerService", "GetUsage", "Empty", {}, "LockerUsage");
    const fraction = usage.quota_bytes ? usage.used_bytes / usage.quota_bytes : 0;

    const files = h("input", { type: "file", accept: "audio/*", multiple: true });
    const explicit = checkbox("Mark as explicit", false, "Hidden from children with explicit content blocked.");
    const upload = h("button", { type: "submit", class: "btn btn-primary" }, "Upload");
    const progress = h("p", { class: "muted small", "aria-live": "polite" });
    const uploadForm = h("form", { class: "form" }, field("Audio files", files, "Uploaded through the hosted music API; duplicates are stored once."), explicit.node, h("div", { class: "actions" }, upload), progress);
    uploadForm.addEventListener("submit", (event) => {
      event.preventDefault();
      const chosen = Array.from(files.files || []);
      if (!chosen.length) {
        toast("Choose one or more audio files.", "error");
        return;
      }
      busy(upload, async () => {
        let done = 0;
        for (const file of chosen) {
          progress.textContent = `Uploading ${file.name} (${done + 1}/${chosen.length})…`;
          const headers = { "X-Track-Filename": asciiHeader(file.name) || "upload" };
          if (file.type) headers["Content-Type"] = file.type;
          if (explicit.input.checked) headers["X-Track-Explicit"] = "true";
          await hostedApi("POST", "/api/v1/hosted/tracks", { headers, body: file });
          done += 1;
        }
        progress.textContent = "";
        toast(`Uploaded ${done} track${done === 1 ? "" : "s"}.`, "ok");
        rerender();
      }).finally(() => {
        progress.textContent = "";
      });
    });

    const tbody = h("tbody");
    const more = h("button", { type: "button", class: "btn", hidden: true }, "Load more");
    const linkBox = h("div", { hidden: true });
    let pageToken = "";

    function showLink(track, link) {
      const input = h("input", { type: "text", readOnly: true, value: link.url });
      const copy = h("button", { type: "button", class: "btn" }, "Copy");
      copy.addEventListener("click", () => copyText(link.url, "Stream link copied"));
      linkBox.replaceChildren(
        h(
          "div",
          { class: "form" },
          h("p", { class: "muted small" }, `Signed stream link for “${track.title || track.filename}”, valid until ${formatTime(link.expires_at_unix_ms)}. Anyone with the link can play the track until then.`),
          h("div", { class: "form-row" }, field("Stream URL", input), copy),
        ),
      );
      linkBox.hidden = false;
      input.select();
    }

    async function load(reset) {
      if (reset) {
        pageToken = "";
        tbody.replaceChildren();
      }
      const page = await rpc("LockerService", "ListTracks", "ListTracksRequest", { limit: 100, page_token: pageToken }, "ListTracksResponse");
      for (const track of page.tracks) {
        const link = h("button", { type: "button", class: "btn btn-sm" }, "Stream link");
        link.addEventListener("click", () =>
          busy(link, async () => {
            const result = await hostedApi("POST", `/api/v1/hosted/tracks/${encodeURIComponent(track.id)}/stream-url`, {
              headers: { "Content-Type": "application/json" },
              body: JSON.stringify({ ttl_secs: 3600 }),
            });
            showLink(track, result);
          }),
        );
        const remove = h("button", { type: "button", class: "btn btn-danger btn-sm" }, "Delete");
        remove.addEventListener("click", () => {
          if (!window.confirm(`Delete “${track.title || track.filename}” from your locker?`)) return;
          busy(remove, async () => {
            await rpc("LockerService", "DeleteTrack", "TrackIdRequest", { track_id: track.id }, "Empty");
            toast("Track deleted.", "ok");
            rerender();
          });
        });
        tbody.append(
          h(
            "tr",
            null,
            h("td", null, track.title || track.filename, track.explicit ? h("span", null, " ", chip("E")) : null, h("div", { class: "sub" }, track.artist || "Unknown artist")),
            h("td", null, track.album || "—"),
            h("td", null, track.content_type || "—"),
            h("td", { class: "num" }, formatBytes(track.size_bytes)),
            h("td", null, formatTime(track.created_at_unix_ms)),
            h("td", { class: "num" }, h("div", { class: "actions" }, link, remove)),
          ),
        );
      }
      pageToken = page.next_page_token;
      more.hidden = !pageToken;
    }
    more.addEventListener("click", () => busy(more, () => load(false)));

    append(
      root,
      card(
        "Storage",
        h(
          "div",
          { class: "stats" },
          stat("Used", formatBytes(usage.used_bytes)),
          stat("Quota", usage.quota_bytes ? formatBytes(usage.quota_bytes) : "Unlimited"),
          stat("Tracks", formatNumber(usage.track_count)),
        ),
        usage.quota_bytes ? h("div", { class: "form" }, meter(fraction), h("p", { class: "muted small" }, `${(fraction * 100).toFixed(1)}% of LOCKER_QUOTA_BYTES used.`)) : null,
      ),
      card("Upload", uploadForm),
      card(
        "Tracks",
        linkBox,
        h(
          "div",
          { class: "table-wrap" },
          h(
            "table",
            null,
            h("thead", null, h("tr", null, h("th", null, "Track"), h("th", null, "Album"), h("th", null, "Format"), h("th", { class: "num" }, "Size"), h("th", null, "Added"), h("th", { class: "num" }, ""))),
            tbody,
          ),
        ),
        h("div", { class: "actions" }, more),
      ),
    );
    await load(true);
    if (!tbody.children.length) tbody.append(h("tr", null, h("td", { class: "empty", colSpan: 6 }, "Your locker is empty. Upload some music above.")));
  }

  // ---------------------------------------------------------------------------
  // Family
  // ---------------------------------------------------------------------------

  const ROLE = { OWNER: 1, ADULT: 2, CHILD: 3 };
  const ROLE_LABEL = { 1: "Owner", 2: "Adult", 3: "Child" };

  async function renderFamily(root, rerender) {
    let family;
    try {
      family = await rpc("FamilyService", "GetFamily", "Empty", {}, "Family");
    } catch (error) {
      if (error.code !== CODE.NOT_FOUND) throw error;
      renderNoFamily(root, rerender);
      return;
    }
    const me = family.members.find((m) => m.user_id === (state.user && state.user.user_id)) || { role: 0 };
    const isOwner = me.role === ROLE.OWNER;
    const canManage = me.role === ROLE.OWNER || me.role === ROLE.ADULT;
    const controlsHost = h("div");

    const memberRows = family.members.map((member) => {
      const self = member.user_id === me.user_id;
      const name = member.profile_name || member.display_name || "Member";

      let roleCell = chip(ROLE_LABEL[member.role] || "Member", member.role === ROLE.OWNER ? "accent" : "");
      if (isOwner && !self) {
        const select = h(
          "select",
          { "aria-label": `Role for ${name}` },
          h("option", { value: String(ROLE.ADULT), selected: member.role === ROLE.ADULT }, "Adult"),
          h("option", { value: String(ROLE.CHILD), selected: member.role === ROLE.CHILD }, "Child"),
          member.role === ROLE.ADULT ? h("option", { value: String(ROLE.OWNER) }, "Owner (transfer)") : null,
        );
        select.addEventListener("change", () => {
          const role = Number(select.value);
          if (role === ROLE.OWNER && !window.confirm(`Transfer ownership to ${name}? You will become an adult member.`)) {
            select.value = String(member.role);
            return;
          }
          busy(select, async () => {
            await rpc("FamilyService", "UpdateMember", "UpdateMemberRequest", { user_id: member.user_id, role, update_role: true }, "FamilyMember");
            toast("Role updated.", "ok");
            rerender();
          }).then(() => {
            select.value = String(member.role);
          });
        });
        roleCell = select;
      }

      const share = h("input", { type: "checkbox", checked: member.share_locker, disabled: !(self || isOwner), "aria-label": `Share ${name}'s locker` });
      share.addEventListener("change", () =>
        busy(share, async () => {
          await rpc("FamilyService", "UpdateMember", "UpdateMemberRequest", { user_id: member.user_id, share_locker: share.checked, update_sharing: true }, "FamilyMember");
          toast(share.checked ? "Locker shared with the family." : "Locker no longer shared.", "ok");
          return true;
        }).then((ok) => {
          if (ok === undefined) share.checked = !share.checked;
        }),
      );

      const actions = h("div", { class: "actions" });
      if (canManage && member.role === ROLE.CHILD) {
        const controls = h("button", { type: "button", class: "btn btn-sm" }, "Parental controls");
        controls.addEventListener("click", () => busy(controls, () => renderControlsEditor(controlsHost, member)));
        actions.append(controls);
      }
      if (canManage && !self && member.role !== ROLE.OWNER) {
        const remove = h("button", { type: "button", class: "btn btn-danger btn-sm" }, "Remove");
        remove.addEventListener("click", () => {
          if (!window.confirm(`Remove ${name} from the family? Their account and music stay intact.`)) return;
          busy(remove, async () => {
            await rpc("FamilyService", "RemoveMember", "UserIdRequest", { user_id: member.user_id }, "Empty");
            toast("Member removed.", "ok");
            rerender();
          });
        });
        actions.append(remove);
      }

      return h(
        "tr",
        null,
        h("td", null, name, self ? h("span", null, " ", chip("You", "accent")) : null, member.profile_name && member.display_name ? h("div", { class: "sub" }, member.display_name) : null),
        h("td", null, roleCell),
        h("td", null, h("label", { class: "check" }, share, h("span", null, member.share_locker ? "Shared" : "Private"))),
        h("td", null, formatTime(member.joined_at_unix_ms)),
        h("td", { class: "num" }, actions),
      );
    });

    // Rename, leave, delete.
    const name = h("input", { type: "text", value: family.name, maxLength: 100, disabled: !canManage });
    const rename = h("button", { type: "submit", class: "btn", disabled: !canManage }, "Rename");
    const renameForm = h("form", { class: "form-row" }, field("Family name", name), rename);
    renameForm.addEventListener("submit", (event) => {
      event.preventDefault();
      busy(rename, async () => {
        await rpc("FamilyService", "UpdateFamily", "FamilyNameRequest", { name: name.value }, "Family");
        toast("Family renamed.", "ok");
        rerender();
      });
    });
    const leave = h("button", { type: "button", class: "btn btn-danger" }, "Leave family");
    leave.addEventListener("click", () => {
      const prompt = isOwner ? "Leave and delete the family? Owners can only leave once they are the last member." : "Leave this family? Shared music from other members will no longer be available.";
      if (!window.confirm(prompt)) return;
      busy(leave, async () => {
        await rpc("FamilyService", "LeaveFamily", "Empty", {}, "Empty");
        toast("You left the family.", "ok");
        rerender();
      });
    });
    const remove = isOwner ? h("button", { type: "button", class: "btn btn-danger" }, "Delete family") : null;
    if (remove) {
      remove.addEventListener("click", () => {
        if (!window.confirm(`Delete "${family.name}" for every member? Accounts and music are kept; only the family is removed.`)) return;
        busy(remove, async () => {
          await rpc("FamilyService", "DeleteFamily", "Empty", {}, "Empty");
          toast("Family deleted.", "ok");
          rerender();
        });
      });
    }

    // Invites.
    let inviteCard = null;
    if (canManage) {
      const role = h("select", { "aria-label": "Invite role" }, h("option", { value: String(ROLE.ADULT) }, "Adult"), h("option", { value: String(ROLE.CHILD) }, "Child"));
      const create = h("button", { type: "submit", class: "btn btn-primary" }, "Create invite");
      const result = h("div");
      const form = h("form", { class: "form-row" }, field("Joins as", role), create);
      form.addEventListener("submit", (event) => {
        event.preventDefault();
        busy(create, async () => {
          const invite = await rpc("FamilyService", "CreateInvite", "CreateInviteRequest", { role: Number(role.value) }, "FamilyInvite");
          const copy = h("button", { type: "button", class: "btn" }, "Copy");
          copy.addEventListener("click", () => copyText(invite.code, "Invite code copied"));
          result.replaceChildren(
            h(
              "div",
              { class: "form" },
              h("div", { class: "secret" }, h("code", null, invite.code), copy),
              h("p", { class: "muted small" }, `Single use, joins as ${ROLE_LABEL[invite.role] || "member"}, expires ${formatRelative(invite.expires_at_unix_ms)} (${formatTime(invite.expires_at_unix_ms)}). Stops working if you leave or lose adult rights.`),
            ),
          );
        });
      });
      inviteCard = card("Invite someone", h("p", { class: "muted" }, "Each member signs in with their own Kopuz account, so their favorites and history stay private."), form, result);
    }

    // My own controls when I'm a child.
    let myControls = null;
    if (me.role === ROLE.CHILD) {
      const controls = await rpc("FamilyService", "GetParentalControls", "UserIdRequest", {}, "ParentalControls").catch(() => null);
      if (controls) myControls = card("Your parental controls", controlsSummary(controls));
    }

    // Shared library preview.
    const shared = await rpc("FamilyService", "ListFamilyTracks", "ListTracksRequest", { limit: 50 }, "ListFamilyTracksResponse").catch((e) => e);
    const sharedRows =
      shared instanceof Error
        ? null
        : shared.tracks.map((ft) =>
            h(
              "tr",
              null,
              h("td", null, (ft.track && (ft.track.title || ft.track.filename)) || "Untitled", ft.track && ft.track.explicit ? h("span", null, " ", chip("E")) : null, h("div", { class: "sub" }, (ft.track && ft.track.artist) || "")),
              h("td", null, ft.owner_display_name || shortId(ft.owner_user_id)),
              h("td", { class: "num" }, formatBytes(ft.track ? ft.track.size_bytes : 0)),
            ),
          );

    append(
      root,
      card(
        "Household",
        h("div", { class: "stats" }, stat("Members", String(family.members.length)), stat("Your role", ROLE_LABEL[me.role] || "—"), stat("Created", new Date(family.created_at_unix_ms).toLocaleDateString())),
        h("div", { class: "form" }, renameForm, h("div", { class: "actions" }, leave, remove)),
      ),
      card("Members", table(["Member", "Role", "Locker", "Joined", { label: "", class: "num" }], memberRows), controlsHost),
      inviteCard,
      myControls,
      card(
        "Shared family library",
        sharedRows ? table(["Track", "From", { label: "Size", class: "num" }], sharedRows, "Nobody is sharing their locker yet. Tick “Locker” for your row to share yours.") : errorNotice(shared),
        sharedRows && shared.next_page_token ? h("p", { class: "muted small" }, "Showing the 50 newest tracks.") : null,
      ),
    );
  }

  function controlsSummary(controls) {
    const allDay = !controls.allowed_start_minute_utc && !controls.allowed_end_minute_utc;
    return h(
      "div",
      { class: "stats" },
      stat("Explicit tracks", controls.allow_explicit ? "Allowed" : "Blocked"),
      stat("Allowed hours (UTC)", allDay ? "All day" : `${minutesToTime(controls.allowed_start_minute_utc)}–${minutesToTime(controls.allowed_end_minute_utc)}`),
      stat("Max track length", controls.max_track_duration_ms ? formatDuration(controls.max_track_duration_ms) : "No limit"),
    );
  }

  async function renderControlsEditor(host, member) {
    const controls = await rpc("FamilyService", "GetParentalControls", "UserIdRequest", { user_id: member.user_id }, "ParentalControls");
    const name = member.profile_name || member.display_name || "this child";
    const allowExplicit = checkbox("Allow explicit tracks", controls.allow_explicit, "When off, explicit tracks are hidden from the shared library and cannot be streamed.");
    const allDayOn = !controls.allowed_start_minute_utc && !controls.allowed_end_minute_utc;
    const allDay = checkbox("Allow listening at any time", allDayOn);
    const start = h("input", { type: "time", value: minutesToTime(controls.allowed_start_minute_utc || 7 * 60) });
    const end = h("input", { type: "time", value: minutesToTime(controls.allowed_end_minute_utc || 21 * 60) });
    const offset = -new Date().getTimezoneOffset();
    const localHint = h("small", { class: "muted" });
    const updateHint = () => {
      const s = minutesToTime(timeToMinutes(start.value) + offset);
      const e = minutesToTime(timeToMinutes(end.value) + offset);
      localHint.textContent = `Times are UTC. In your time zone that is ${s}–${e}; windows may cross midnight.`;
    };
    start.addEventListener("input", updateHint);
    end.addEventListener("input", updateHint);
    updateHint();
    const window_ = h("div", { class: "form-row", hidden: allDayOn }, field("From (UTC)", start), field("Until (UTC)", end));
    allDay.input.addEventListener("change", () => {
      window_.hidden = allDay.input.checked;
      localHint.hidden = allDay.input.checked;
    });
    localHint.hidden = allDayOn;
    const maxMinutes = h("input", { type: "number", min: "0", step: "1", value: controls.max_track_duration_ms ? String(Math.round(controls.max_track_duration_ms / 60000)) : "" , placeholder: "No limit" });
    const save = h("button", { type: "submit", class: "btn btn-primary" }, "Save controls");
    const close = h("button", { type: "button", class: "btn btn-ghost" }, "Close");
    close.addEventListener("click", () => host.replaceChildren());
    const form = h(
      "form",
      { class: "form card" },
      h("h2", null, `Parental controls for ${name}`),
      allowExplicit.node,
      allDay.node,
      window_,
      localHint,
      field("Maximum track length (minutes)", maxMinutes, "Stored for Kopuz apps; the server does not enforce it yet because locker tracks carry no duration."),
      h("div", { class: "actions" }, save, close),
      controls.updated_at_unix_ms ? h("p", { class: "muted small" }, `Last changed ${formatRelative(controls.updated_at_unix_ms)}.`) : null,
    );
    form.addEventListener("submit", (event) => {
      event.preventDefault();
      const startMinute = allDay.input.checked ? 0 : timeToMinutes(start.value);
      const endMinute = allDay.input.checked ? 0 : timeToMinutes(end.value);
      if (!allDay.input.checked && startMinute === endMinute) {
        toast("Start and end times must differ.", "error");
        return;
      }
      busy(save, async () => {
        await rpc(
          "FamilyService",
          "SetParentalControls",
          "SetParentalControlsRequest",
          {
            user_id: member.user_id,
            allow_explicit: allowExplicit.input.checked,
            max_track_duration_ms: (Number(maxMinutes.value) || 0) * 60000,
            allowed_start_minute_utc: startMinute,
            allowed_end_minute_utc: endMinute,
          },
          "ParentalControls",
        );
        toast(`Saved parental controls for ${name}.`, "ok");
        host.replaceChildren();
      });
    });
    host.replaceChildren(form);
    form.scrollIntoView({ behavior: "smooth", block: "nearest" });
  }

  function renderNoFamily(root, rerender) {
    const name = h("input", { type: "text", maxLength: 100, placeholder: "The Smiths", required: true });
    const create = h("button", { type: "submit", class: "btn btn-primary" }, "Create family");
    const createForm = h("form", { class: "form" }, field("Family name", name), h("div", { class: "actions" }, create));
    createForm.addEventListener("submit", (event) => {
      event.preventDefault();
      busy(create, async () => {
        await rpc("FamilyService", "CreateFamily", "FamilyNameRequest", { name: name.value }, "Family");
        toast("Family created.", "ok");
        rerender();
      });
    });
    const code = h("input", { type: "text", maxLength: 16, placeholder: "ABCD2345", autocomplete: "off", required: true });
    const profile = h("input", { type: "text", maxLength: 80, placeholder: "Optional" });
    const join = h("button", { type: "submit", class: "btn" }, "Join family");
    const joinForm = h("form", { class: "form" }, h("div", { class: "form-row" }, field("Invite code", code), field("Profile name", profile)), h("div", { class: "actions" }, join));
    joinForm.addEventListener("submit", (event) => {
      event.preventDefault();
      busy(join, async () => {
        await rpc("FamilyService", "JoinFamily", "JoinFamilyRequest", { code: code.value, profile_name: profile.value }, "Family");
        toast("Welcome to the family.", "ok");
        rerender();
      });
    });
    append(
      root,
      h("p", { class: "notice" }, "You are not in a family yet."),
      h("div", { class: "grid-2" }, card("Start a family", h("p", { class: "muted" }, "You become the owner and can invite adults and children."), createForm), card("Join with an invite", joinForm)),
    );
  }

  // ---------------------------------------------------------------------------
  // Social
  // ---------------------------------------------------------------------------

  async function renderSocial(root, rerender) {
    const [privacy, friends, requests, rooms] = await Promise.all([
      rpc("SocialService", "GetPrivacySettings", "Empty", {}, "PrivacySettings"),
      rpc("SocialService", "ListFriends", "Empty", {}, "ListFriendsResponse"),
      rpc("SocialService", "ListFriendRequests", "Empty", {}, "ListFriendRequestsResponse"),
      rpc("SocialService", "ListPublicJamRooms", "ListPublicJamRoomsRequest", { limit: 50 }, "ListPublicJamRoomsResponse").catch((e) => e),
    ]);

    const discoverable = checkbox("Discoverable", privacy.discoverable, "Others can find you by name or email in search.");
    const nowPlaying = checkbox("Share what I'm playing", privacy.share_now_playing, "Friends see your current track.");
    const allowRequests = checkbox("Allow friend requests", privacy.allow_friend_requests);
    const savePrivacy = h("button", { type: "submit", class: "btn btn-primary" }, "Save privacy");
    const privacyForm = h("form", { class: "form" }, discoverable.node, nowPlaying.node, allowRequests.node, h("div", { class: "actions" }, savePrivacy));
    privacyForm.addEventListener("submit", (event) => {
      event.preventDefault();
      busy(savePrivacy, async () => {
        await rpc(
          "SocialService",
          "UpdatePrivacySettings",
          "PrivacySettings",
          { discoverable: discoverable.input.checked, share_now_playing: nowPlaying.input.checked, allow_friend_requests: allowRequests.input.checked },
          "PrivacySettings",
        );
        toast("Privacy settings saved.", "ok");
      });
    });

    const friendRows = friends.friends.map((friend) => {
      const remove = h("button", { type: "button", class: "btn btn-danger btn-sm" }, "Remove");
      remove.addEventListener("click", () => {
        if (!window.confirm(`Remove ${friend.display_name || "this friend"}?`)) return;
        busy(remove, async () => {
          await rpc("SocialService", "RemoveFriend", "RemoveFriendRequest", { friend_user_id: friend.user_id }, "Empty");
          toast("Friend removed.", "ok");
          rerender();
        });
      });
      return h("tr", null, h("td", null, friend.display_name || shortId(friend.user_id)), h("td", null, formatTime(friend.created_at_unix_ms)), h("td", { class: "num" }, remove));
    });

    const requestRows = [
      ...requests.incoming.map((req) => {
        const accept = h("button", { type: "button", class: "btn btn-primary btn-sm" }, "Accept");
        const decline = h("button", { type: "button", class: "btn btn-sm" }, "Decline");
        const respond = (yes) =>
          busy([accept, decline], async () => {
            await rpc("SocialService", "RespondFriendRequest", "RespondFriendRequestRequest", { requester_user_id: req.user_id, accept: yes }, "Friendship");
            toast(yes ? "Friend request accepted." : "Friend request declined.", "ok");
            rerender();
          });
        accept.addEventListener("click", () => respond(true));
        decline.addEventListener("click", () => respond(false));
        return h("tr", null, h("td", null, req.display_name || shortId(req.user_id)), h("td", null, chip("Incoming", "accent")), h("td", null, formatRelative(req.created_at_unix_ms)), h("td", { class: "num" }, h("div", { class: "actions" }, accept, decline)));
      }),
      ...requests.outgoing.map((req) => {
        const cancel = h("button", { type: "button", class: "btn btn-sm" }, "Cancel");
        cancel.addEventListener("click", () =>
          busy(cancel, async () => {
            await rpc("SocialService", "RemoveFriend", "RemoveFriendRequest", { friend_user_id: req.user_id }, "Empty");
            toast("Request cancelled.", "ok");
            rerender();
          }),
        );
        return h("tr", null, h("td", null, req.display_name || shortId(req.user_id)), h("td", null, chip("Sent")), h("td", null, formatRelative(req.created_at_unix_ms)), h("td", { class: "num" }, cancel));
      }),
    ];

    const query = h("input", { type: "search", placeholder: "Name or email", minLength: 2 });
    const searchButton = h("button", { type: "submit", class: "btn" }, "Search");
    const results = h("div");
    const searchForm = h("form", { class: "form-row" }, field("Find people", query), searchButton);
    searchForm.addEventListener("submit", (event) => {
      event.preventDefault();
      if (query.value.trim().length < 2) {
        toast("Enter at least two characters.", "error");
        return;
      }
      busy(searchButton, async () => {
        const found = await rpc("SocialService", "SearchProfiles", "SearchProfilesRequest", { query: query.value.trim() }, "SearchProfilesResponse");
        results.replaceChildren(
          table(
            ["Person", "Relationship", { label: "", class: "num" }],
            found.profiles.map((profile) => {
              const canAdd = !profile.relationship || profile.relationship === "none";
              const add = canAdd ? h("button", { type: "button", class: "btn btn-sm" }, "Add friend") : null;
              if (add) {
                add.addEventListener("click", () =>
                  busy(add, async () => {
                    await rpc("SocialService", "SendFriendRequest", "SendFriendRequestRequest", { target_user_id: profile.user_id }, "Friendship");
                    toast("Friend request sent.", "ok");
                    add.replaceWith(chip("Requested"));
                  }),
                );
              }
              return h("tr", null, h("td", null, profile.display_name || shortId(profile.user_id)), h("td", null, profile.relationship || "none"), h("td", { class: "num" }, add));
            }),
            "Nobody found. People only appear when they are discoverable.",
          ),
        );
      });
    });

    const token = h("input", { type: "text", placeholder: "Share token or link", autocomplete: "off" });
    const revoke = h("button", { type: "submit", class: "btn btn-danger" }, "Revoke share");
    const revokeForm = h("form", { class: "form-row" }, field("Playlist share", token, "Paste the token or the share link you sent."), revoke);
    revokeForm.addEventListener("submit", (event) => {
      event.preventDefault();
      const value = token.value.trim().split(/[/#?]/).filter(Boolean).pop() || "";
      if (!value) {
        toast("Enter a share token.", "error");
        return;
      }
      busy(revoke, async () => {
        await rpc("SocialService", "RevokePlaylistShare", "TokenRequest", { token: value }, "Empty");
        token.value = "";
        toast("Playlist share revoked.", "ok");
      });
    });

    const roomRows =
      rooms instanceof Error
        ? null
        : rooms.rooms.map((room) =>
            h(
              "tr",
              null,
              h("td", null, room.name || "Jam", h("div", { class: "sub" }, `Hosted by ${room.host_display_name || shortId(room.host_user_id)}`)),
              h("td", { class: "num" }, String(room.member_count)),
              h("td", { class: "mono" }, room.invite_code),
              h("td", null, formatRelative(room.created_at_unix_ms)),
            ),
          );

    append(
      root,
      h("div", { class: "grid-2" }, card("Privacy", privacyForm), card("Find people", searchForm, results)),
      card(`Friends (${friendRows.length})`, table(["Friend", "Since", { label: "", class: "num" }], friendRows, "No friends yet.")),
      card("Friend requests", table(["Person", "Direction", "When", { label: "", class: "num" }], requestRows, "No pending requests.")),
      card("Playlist shares", h("p", { class: "muted" }, "Shared playlists are encrypted; the key travels in the link and never reaches the server. Active shares are capped at 100 per account."), revokeForm),
      card("Live public Jam rooms", roomRows ? table(["Room", { label: "Listening", class: "num" }, "Code", "Started"], roomRows, "No public rooms with listeners right now.") : errorNotice(rooms)),
    );
  }

  // ---------------------------------------------------------------------------
  // Scrobbling
  // ---------------------------------------------------------------------------

  async function renderScrobble(root, rerender) {
    const settings = await rpc("ScrobbleService", "GetSettings", "Empty", {}, "ScrobbleSettings");

    const enabled = checkbox("Relay my scrobbles", settings.enabled, "Kopuz apps send plays to the server, which delivers them with retries.");
    const lfmEnabled = checkbox("Last.fm", settings.lastfm_enabled);
    const lfmUser = h("input", { type: "text", value: settings.lastfm_username, autocomplete: "off" });
    const lfmKey = h("input", { type: "password", autocomplete: "off", placeholder: settings.has_lastfm_session_key ? "Stored — leave blank to keep" : "Session key" });
    const lfmClear = checkbox("Forget stored session key", false);
    const lbEnabled = checkbox("ListenBrainz", settings.listenbrainz_enabled);
    const lbUser = h("input", { type: "text", value: settings.listenbrainz_username, autocomplete: "off" });
    const lbToken = h("input", { type: "password", autocomplete: "off", placeholder: settings.has_listenbrainz_token ? "Stored — leave blank to keep" : "User token" });
    const lbClear = checkbox("Forget stored token", false);
    const save = h("button", { type: "submit", class: "btn btn-primary" }, "Save");

    const form = h(
      "form",
      { class: "form" },
      enabled.node,
      h(
        "div",
        { class: "grid-2" },
        h("div", { class: "form" }, lfmEnabled.node, field("Username", lfmUser), field("Session key", lfmKey), settings.has_lastfm_session_key ? lfmClear.node : null),
        h("div", { class: "form" }, lbEnabled.node, field("Username", lbUser), field("User token", lbToken, "From listenbrainz.org/settings"), settings.has_listenbrainz_token ? lbClear.node : null),
      ),
      h("div", { class: "actions" }, save),
    );
    form.addEventListener("submit", (event) => {
      event.preventDefault();
      busy(save, async () => {
        await rpc(
          "ScrobbleService",
          "UpdateSettings",
          "UpdateScrobbleSettingsRequest",
          {
            enabled: enabled.input.checked,
            lastfm_enabled: lfmEnabled.input.checked,
            listenbrainz_enabled: lbEnabled.input.checked,
            lastfm_username: lfmUser.value.trim(),
            listenbrainz_username: lbUser.value.trim(),
            lastfm_session_key: lfmKey.value.trim(),
            clear_lastfm_session_key: lfmClear.input.checked,
            listenbrainz_token: lbToken.value.trim(),
            clear_listenbrainz_token: lbClear.input.checked,
          },
          "ScrobbleSettings",
        );
        toast("Scrobble settings saved.", "ok");
        rerender();
      });
    });

    const filter = h(
      "select",
      { "aria-label": "Queue status" },
      h("option", { value: "" }, "All"),
      h("option", { value: "pending" }, "Pending"),
      h("option", { value: "failed" }, "Failed"),
      h("option", { value: "sent" }, "Sent"),
    );
    const retryAll = h("button", { type: "button", class: "btn", disabled: true }, "Retry failed");
    const queueBody = h("div");
    let failedIds = [];

    async function loadQueue() {
      const queue = await rpc("ScrobbleService", "ListScrobbleQueue", "ListScrobbleQueueRequest", { limit: 200, status: filter.value }, "ListScrobbleQueueResponse");
      failedIds = queue.items.filter((item) => item.status === "failed").map((item) => item.id);
      retryAll.disabled = failedIds.length === 0;
      retryAll.textContent = failedIds.length ? `Retry ${failedIds.length} failed` : "Retry failed";
      const rows = queue.items.map((item) => {
        const s = item.scrobble || {};
        const kind = item.status === "sent" ? "ok" : item.status === "failed" ? "bad" : "warn";
        const when = item.status === "sent" ? `sent ${formatRelative(item.sent_at_unix_ms)}` : item.status === "pending" ? `next try ${formatRelative(item.next_attempt_at_unix_ms)}` : `played ${formatRelative(s.played_at_unix_ms)}`;
        return h(
          "tr",
          null,
          h("td", null, s.track || "Unknown track", h("div", { class: "sub" }, s.artist || "")),
          h("td", null, item.service === "lastfm" ? "Last.fm" : item.service === "listenbrainz" ? "ListenBrainz" : item.service),
          h("td", null, chip(item.status, kind)),
          h("td", { class: "num" }, String(item.attempts)),
          h("td", null, when, item.last_error ? h("div", { class: "sub" }, item.last_error) : null),
        );
      });
      queueBody.replaceChildren(table(["Track", "Service", "Status", { label: "Attempts", class: "num" }, "Details"], rows, "The queue is empty."));
    }
    filter.addEventListener("change", () => loadQueue().catch((error) => toast(describeError(error), "error")));
    retryAll.addEventListener("click", () =>
      busy(retryAll, async () => {
        const result = await rpc("ScrobbleService", "RetryScrobbles", "RetryScrobblesRequest", { ids: failedIds }, "RetryScrobblesResponse");
        toast(`Requeued ${result.requeued_count} scrobble${result.requeued_count === 1 ? "" : "s"}.`, "ok");
        await loadQueue();
      }),
    );

    append(
      root,
      card("Accounts", h("p", { class: "muted" }, "Credentials are stored on the server and never shown again. Invalid credentials fail deliveries immediately instead of retrying. Deliveries only run when the server sets SCROBBLE_RELAY_ENABLED=true."), form),
      card("Delivery queue", h("div", { class: "form-row" }, field("Status", filter), retryAll), queueBody),
    );
    await loadQueue();
  }

  // ---------------------------------------------------------------------------
  // Listening stats
  // ---------------------------------------------------------------------------

  async function renderStats(root, rerender) {
    const settings = await rpc("StatsService", "GetSettings", "Empty", {}, "StatsSettings");
    const toggle = h("button", { type: "button", class: settings.enabled ? "btn btn-danger" : "btn btn-primary" }, settings.enabled ? "Turn off" : "Turn on");
    toggle.addEventListener("click", () => {
      let purge = false;
      if (settings.enabled) {
        if (!window.confirm("Stop recording listening history?")) return;
        purge = window.confirm("Also delete everything recorded so far? Choose Cancel to keep it.");
      }
      busy(toggle, async () => {
        await rpc("StatsService", "UpdateSettings", "UpdateStatsSettingsRequest", { enabled: !settings.enabled, purge_existing: purge }, "StatsSettings");
        toast(settings.enabled ? (purge ? "Listening stats turned off and history deleted." : "Listening stats turned off.") : "Listening stats turned on.", "ok");
        rerender();
      });
    });

    const now = new Date();
    const period = h("select", { "aria-label": "Period" }, h("option", { value: "month" }, "Month"), h("option", { value: "year" }, "Year"));
    const month = h("input", { type: "month", value: `${now.getFullYear()}-${String(now.getMonth() + 1).padStart(2, "0")}` });
    const year = h("input", { type: "number", min: "2000", max: "2100", value: String(now.getFullYear()) });
    const monthField = field("Month", month);
    const yearField = field("Year", year);
    yearField.hidden = true;
    period.addEventListener("change", () => {
      const isYear = period.value === "year";
      monthField.hidden = isYear;
      yearField.hidden = !isYear;
    });
    const show = h("button", { type: "submit", class: "btn btn-primary" }, "Show recap");
    const share = h("button", { type: "button", class: "btn", disabled: true }, "Create share card");
    const recapBody = h("div", { class: "form" });
    const recapForm = h("form", { class: "form-row" }, field("Period", period), monthField, yearField, show, share);
    const offset = -new Date().getTimezoneOffset();
    const request = () => ({ period: period.value, anchor: period.value === "year" ? year.value : month.value, utc_offset_minutes: offset });

    function topList(title, items, describe) {
      return card(
        title,
        items.length
          ? h(
              "ol",
              { class: "toplist" },
              items.map((item, index) => h("li", null, h("span", { class: "rank" }, String(index + 1)), h("span", { class: "name", title: describe(item) }, describe(item)), h("span", { class: "muted" }, `${formatNumber(item.plays)} plays`))),
            )
          : h("p", { class: "empty" }, "Nothing yet."),
      );
    }

    async function loadRecap() {
      const recap = await rpc("StatsService", "GetRecap", "RecapRequest", request(), "Recap");
      share.disabled = !recap.enabled || !recap.total_plays;
      if (!recap.enabled) {
        recapBody.replaceChildren(h("p", { class: "notice" }, "Listening stats are off, so there is nothing to show."));
        return;
      }
      recapBody.replaceChildren(
        h(
          "div",
          { class: "stats" },
          stat("Plays", formatNumber(recap.total_plays)),
          stat("Listening time", formatDuration(recap.total_ms)),
          stat("Artists", formatNumber(recap.unique_artists)),
          stat("Tracks", formatNumber(recap.unique_tracks)),
        ),
        h(
          "div",
          { class: "grid" },
          topList("Top artists", recap.top_artists, (item) => item.artist || item.title || item.key),
          topList("Top tracks", recap.top_tracks, (item) => `${item.title || item.key}${item.artist ? ` — ${item.artist}` : ""}`),
          topList("Top albums", recap.top_albums, (item) => `${item.album || item.title || item.key}${item.artist ? ` — ${item.artist}` : ""}`),
        ),
      );
    }

    recapForm.addEventListener("submit", (event) => {
      event.preventDefault();
      busy(show, loadRecap);
    });
    const shareResult = h("div");
    share.addEventListener("click", () =>
      busy(share, async () => {
        const created = await rpc("StatsService", "CreateRecapShare", "RecapRequest", request(), "RecapShare");
        const url = new URL(created.url_path, window.location.origin).toString();
        const copy = h("button", { type: "button", class: "btn" }, "Copy link");
        copy.addEventListener("click", () => copyText(url, "Share link copied"));
        const del = h("button", { type: "button", class: "btn btn-danger" }, "Delete share");
        del.addEventListener("click", () =>
          busy(del, async () => {
            await rpc("StatsService", "DeleteRecapShare", "TokenRequest", { token: created.token }, "Empty");
            shareResult.replaceChildren();
            toast("Share card deleted.", "ok");
          }),
        );
        shareResult.replaceChildren(
          h("div", { class: "form" }, h("div", { class: "secret" }, h("code", null, url), copy, del), h("p", { class: "muted small" }, `Public until ${formatTime(created.expires_at_unix_ms)}. Up to 50 active share cards per account.`)),
        );
      }),
    );

    append(
      root,
      card(
        "Recording",
        h("p", null, settings.enabled ? chip("On", "ok") : chip("Off")),
        h("p", { class: "muted" }, "When on, Kopuz apps record what you play so the server can build recaps. Nothing is recorded while this is off."),
        h("div", { class: "actions" }, toggle),
      ),
      card("Recap", recapForm, shareResult, recapBody),
    );
    if (settings.enabled) await loadRecap();
    else recapBody.replaceChildren(h("p", { class: "notice" }, "Turn on listening stats to build recaps."));
  }

  // ---------------------------------------------------------------------------
  // Metadata cache
  // ---------------------------------------------------------------------------

  function cacheChip(fromCache) {
    return fromCache ? chip("From cache", "ok") : chip("Fetched upstream", "accent");
  }

  async function renderMetadata(root) {
    const title = h("input", { type: "text", placeholder: "Song title" });
    const artist = h("input", { type: "text", placeholder: "Artist" });
    const recording = h("input", { type: "text", placeholder: "Optional MusicBrainz recording ID" });
    const metaButton = h("button", { type: "button", class: "btn btn-primary" }, "Track info");
    const lyricsButton = h("button", { type: "button", class: "btn" }, "Lyrics");
    const coverButton = h("button", { type: "button", class: "btn" }, "Cover art");
    const output = h("div", { class: "form" });
    const input = () => ({ title: title.value.trim(), artist: artist.value.trim(), recording_id: recording.value.trim() });
    const need = () => {
      const v = input();
      if (!v.recording_id && !(v.title && v.artist)) {
        toast("Enter a title and artist, or a recording ID.", "error");
        return null;
      }
      return v;
    };

    metaButton.addEventListener("click", () => {
      const v = need();
      if (!v) return;
      busy(metaButton, async () => {
        const meta = await rpc("MetadataService", "GetTrackMetadata", "GetTrackMetadataRequest", v, "TrackMetadata");
        output.replaceChildren(
          card(
            h("span", null, "Track info"),
            meta.found
              ? h(
                  "div",
                  { class: "form" },
                  h("p", null, cacheChip(meta.from_cache)),
                  h("div", { class: "stats" }, stat("Title", meta.title || "—"), stat("Artist", meta.artist || "—"), stat("Album", meta.album || "—"), stat("Length", meta.duration_ms ? formatDuration(meta.duration_ms) : "—")),
                  h("p", { class: "muted small" }, "Recording ", h("code", null, meta.recording_id || "—"), meta.isrc ? [" · ISRC ", h("code", null, meta.isrc)] : null),
                )
              : h("p", { class: "empty" }, "No match on MusicBrainz."),
          ),
        );
      });
    });

    lyricsButton.addEventListener("click", () => {
      const v = need();
      if (!v) return;
      busy(lyricsButton, async () => {
        const lyrics = await rpc("MetadataService", "GetLyrics", "GetLyricsRequest", v, "LyricsResponse");
        const text = lyrics.plain_lyrics || lyrics.lines.map((line) => line.text).join("\n");
        output.replaceChildren(
          card(
            "Lyrics",
            lyrics.found
              ? h(
                  "div",
                  { class: "form" },
                  h("p", { class: "actions" }, cacheChip(lyrics.from_cache), lyrics.synced ? chip("Synced", "accent") : chip("Plain"), lyrics.provider ? chip(lyrics.provider) : null),
                  h("pre", { class: "lyrics" }, text || "(instrumental)"),
                )
              : h("p", { class: "empty" }, "No lyrics found."),
          ),
        );
      });
    });

    coverButton.addEventListener("click", () => {
      const v = need();
      if (!v) return;
      busy(coverButton, async () => {
        const art = await rpc("MetadataService", "GetCoverArt", "GetCoverArtRequest", Object.assign({ size: "500" }, v), "CoverArtResponse");
        let image = null;
        if (art.found && art.image.length && /^image\/(png|jpeg|webp|gif)$/.test(art.content_type)) {
          image = h("img", { src: `data:${art.content_type};base64,${bytesToBase64(art.image)}`, alt: "Cover art", width: 240, height: 240 });
          image.style.borderRadius = "10px";
          image.style.objectFit = "cover";
        }
        output.replaceChildren(
          card("Cover art", art.found ? h("div", { class: "form" }, h("p", null, cacheChip(art.from_cache)), image || h("p", { class: "muted" }, `Unsupported image type ${art.content_type}.`), h("p", { class: "muted small" }, formatBytes(art.image.length))) : h("p", { class: "empty" }, "No cover art found.")),
        );
      });
    });

    append(
      root,
      card(
        "Look up a track",
        h("p", { class: "muted" }, "Lookups go through the shared server cache, so repeat requests from any user are served without hitting LRCLIB, Cover Art Archive or MusicBrainz. Expired entries are purged hourly."),
        h("div", { class: "form" }, h("div", { class: "form-row" }, field("Title", title), field("Artist", artist), field("Recording ID", recording)), h("div", { class: "actions" }, metaButton, lyricsButton, coverButton)),
      ),
      output,
    );
  }

  // ---------------------------------------------------------------------------
  // Boot
  // ---------------------------------------------------------------------------

  function init() {
    hydrateIcons(document);
    $("auth-form").addEventListener("submit", handleLogin);
    $("logout").addEventListener("click", handleLogout);
    window.addEventListener("hashchange", () => {
      const id = window.location.hash.replace(/^#/, "");
      if (!$("app").hidden && id && id !== state.section && SECTIONS.some((s) => s.id === id)) showSection(id);
    });
    restoreSession();
  }

  if (document.readyState === "loading") document.addEventListener("DOMContentLoaded", init);
  else init();
})();
