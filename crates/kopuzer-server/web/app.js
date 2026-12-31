(function () {
  "use strict";

  const STORAGE = {
    access: "kopuzer_web_access_token",
    refresh: "kopuzer_web_refresh_token",
    device: "kopuzer_web_device_id",
    oidc: "kopuzer_web_oidc_pending",
  };
  const OAUTH_PROVIDER_OIDC = 4;

  const dom = {};
  const state = {
    endpoint: resolveGrpcEndpoint(),
    accessToken: "",
    refreshToken: "",
    deviceId: "",
    user: null,
    authMode: "login",
    activeTab: "library",
    librarySource: "locker",
    tracks: { locker: [], selfhost: [] },
    libraryLoaded: { locker: false, selfhost: false },
    libraryLoading: { locker: false, selfhost: false },
    playback: {
      seq: 0,
      controller: null,
      objectUrl: null,
      chunks: [],
      contentType: "audio/mpeg",
      receivedBytes: 0,
      totalBytes: 0,
      track: null,
    },
    devices: [],
    devicesLoaded: false,
    publicRooms: [],
    jamTrackChoices: [],
    jam: {
      room: null,
      playback: null,
      members: [],
      controller: null,
      streamToken: 0,
      pendingPings: new Set(),
      pingTimer: null,
      renderTimer: null,
      membersRefreshTimer: null,
      clockRtt: null,
      clockOffset: 0,
    },
  };

  function resolveGrpcEndpoint() {
    const params = new URLSearchParams(window.location.search);
    const override = params.get("grpc");
    if (override) return override.replace(/\/+$/, "");
    if (window.location.port === "8080") {
      return `${window.location.protocol}//${window.location.hostname}:50051`;
    }
    return window.location.origin;
  }

  function el(tag, className, text) {
    const node = document.createElement(tag);
    if (className) node.className = className;
    if (text !== undefined) node.textContent = text;
    return node;
  }

  function clearNode(node) {
    while (node.firstChild) node.removeChild(node.firstChild);
  }

  function setStatus(node, text, kind) {
    if (!node) return;
    node.textContent = text || "";
    node.className = kind ? `status ${kind}` : "status";
  }

  function utf8Encode(value) {
    return new TextEncoder().encode(String(value ?? ""));
  }

  function utf8Decode(bytes) {
    return new TextDecoder().decode(bytes);
  }

  function concatBytes(chunks) {
    let total = 0;
    for (const chunk of chunks) total += chunk.length;
    const out = new Uint8Array(total);
    let offset = 0;
    for (const chunk of chunks) {
      out.set(chunk, offset);
      offset += chunk.length;
    }
    return out;
  }

  function base64ToBytes(raw) {
    const clean = String(raw || "").replace(/\s+/g, "");
    if (!clean) return new Uint8Array(0);
    const binary = atob(clean);
    const bytes = new Uint8Array(binary.length);
    for (let i = 0; i < binary.length; i += 1) {
      bytes[i] = binary.charCodeAt(i);
    }
    return bytes;
  }

  function formatDuration(ms) {
    if (!Number.isFinite(ms) || ms <= 0) return "--:--";
    const totalSeconds = Math.floor(ms / 1000);
    const hours = Math.floor(totalSeconds / 3600);
    const minutes = Math.floor((totalSeconds % 3600) / 60);
    const seconds = totalSeconds % 60;
    const ss = String(seconds).padStart(2, "0");
    if (hours > 0) return `${hours}:${String(minutes).padStart(2, "0")}:${ss}`;
    return `${minutes}:${ss}`;
  }

  function formatBytes(value) {
    if (!Number.isFinite(value) || value <= 0) return "0 B";
    const units = ["B", "KB", "MB", "GB", "TB"];
    let size = value;
    let index = 0;
    while (size >= 1024 && index < units.length - 1) {
      size /= 1024;
      index += 1;
    }
    const digits = index === 0 || size >= 100 ? 0 : 1;
    return `${size.toFixed(digits)} ${units[index]}`;
  }

  function formatAge(timestampMs) {
    if (!Number.isFinite(timestampMs) || timestampMs <= 0) return "unknown";
    const diff = Date.now() - timestampMs;
    if (diff < 0 || diff < 5000) return "just now";
    const seconds = Math.floor(diff / 1000);
    if (seconds < 60) return `${seconds}s ago`;
    const minutes = Math.floor(seconds / 60);
    if (minutes < 60) return `${minutes}m ago`;
    const hours = Math.floor(minutes / 60);
    if (hours < 24) return `${hours}h ago`;
    return `${Math.floor(hours / 24)}d ago`;
  }

  class ProtoWriter {
    constructor() {
      this.parts = [];
      this.size = 0;
    }

    push(bytes) {
      this.parts.push(bytes);
      this.size += bytes.length;
    }

    varint(value) {
      let n = typeof value === "bigint" ? value : BigInt(value || 0);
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

    tag(field, wireType) {
      this.varint((field << 3) | wireType);
    }

    uint32(field, value) {
      this.tag(field, 0);
      this.varint(Number(value || 0) >>> 0);
    }

    uint64(field, value) {
      this.tag(field, 0);
      this.varint(value || 0);
    }

    int64(field, value) {
      this.tag(field, 0);
      this.varint(value || 0);
    }

    bool(field, value) {
      this.tag(field, 0);
      this.varint(value ? 1 : 0);
    }

    enum(field, value) {
      this.uint32(field, value);
    }

    string(field, value) {
      const bytes = utf8Encode(value || "");
      this.tag(field, 2);
      this.varint(bytes.length);
      this.push(bytes);
    }

    bytes(field, value) {
      const bytes = value || new Uint8Array(0);
      this.tag(field, 2);
      this.varint(bytes.length);
      this.push(bytes);
    }

    message(field, value) {
      const bytes = value || new Uint8Array(0);
      this.tag(field, 2);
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

  class ProtoReader {
    constructor(bytes) {
      this.bytes = bytes;
      this.pos = 0;
    }

    get done() {
      return this.pos >= this.bytes.length;
    }

    ensure(length) {
      if (!Number.isFinite(length) || length < 0 || this.pos + length > this.bytes.length) {
        throw new Error("truncated protobuf field");
      }
    }

    readBigInt() {
      let result = 0n;
      let shift = 0n;
      while (true) {
        if (this.pos >= this.bytes.length) throw new Error("truncated varint");
        const b = this.bytes[this.pos];
        this.pos += 1;
        result |= BigInt(b & 0x7f) << shift;
        if ((b & 0x80) === 0) return result;
        shift += 7n;
        if (shift > 70n) throw new Error("varint too long");
      }
    }

    readNumber() {
      return Number(this.readBigInt());
    }

    readTag() {
      if (this.done) return null;
      const tag = this.readNumber();
      return { field: tag >>> 3, wireType: tag & 7 };
    }

    readBytes() {
      const length = this.readNumber();
      this.ensure(length);
      const out = this.bytes.slice(this.pos, this.pos + length);
      this.pos += length;
      return out;
    }

    readString() {
      return utf8Decode(this.readBytes());
    }

    skip(wireType) {
      switch (wireType) {
        case 0:
          this.readBigInt();
          break;
        case 1:
          this.ensure(8);
          this.pos += 8;
          break;
        case 2:
          this.readBytes();
          break;
        case 5:
          this.ensure(4);
          this.pos += 4;
          break;
        default:
          throw new Error(`unsupported protobuf wire type ${wireType}`);
      }
    }
  }

  function decodeFields(bytes, handler) {
    const reader = new ProtoReader(bytes);
    while (!reader.done) {
      const tag = reader.readTag();
      if (!tag) break;
      if (!handler(tag.field, tag.wireType, reader)) {
        reader.skip(tag.wireType);
      }
    }
  }

  class GrpcError extends Error {
    constructor(code, message, httpStatus) {
      super(message || "gRPC request failed");
      this.name = "GrpcError";
      this.code = code;
      this.httpStatus = httpStatus || 0;
    }

    get unauthenticated() {
      return this.code === 16 || this.httpStatus === 401;
    }
  }

  function normalizeGrpcStatus(raw) {
    if (raw === null || raw === undefined) return null;
    const value = String(raw).trim();
    if (/^-?\d+$/.test(value)) return Number.parseInt(value, 10);
    try {
      const decoded = atob(value).trim();
      if (/^-?\d+$/.test(decoded)) return Number.parseInt(decoded, 10);
    } catch (_) {
      // Not base64; fall through.
    }
    return null;
  }

  function decodeGrpcMessage(raw) {
    if (!raw) return "";
    try {
      return decodeURIComponent(raw);
    } catch (_) {
      return String(raw);
    }
  }

  function httpToGrpcCode(status) {
    switch (status) {
      case 400:
        return 3;
      case 401:
        return 16;
      case 403:
        return 7;
      case 404:
      case 501:
        return 12;
      case 408:
        return 4;
      case 409:
        return 6;
      case 429:
        return 8;
      default:
        return status >= 500 ? 14 : 2;
    }
  }

  function isUnavailableError(error) {
    return (
      error instanceof GrpcError &&
      (error.code === 12 || error.code === 14 || error.httpStatus === 404 || error.httpStatus === 501)
    );
  }

  function formatError(error, fallback) {
    if (error && error.name === "AbortError") return fallback;
    if (error instanceof GrpcError) {
      if (isUnavailableError(error)) {
        return `Service unavailable: ${error.message || "not implemented on this server"}`;
      }
      if (error.unauthenticated) {
        return `Sign in required: ${error.message || "session expired"}`;
      }
      return error.message || fallback;
    }
    if (error && error.message) return error.message;
    return fallback;
  }

  function encodeGrpcFrame(messageBytes) {
    const bytes = messageBytes || new Uint8Array(0);
    const out = new Uint8Array(5 + bytes.length);
    out[0] = 0;
    const view = new DataView(out.buffer, out.byteOffset, 5);
    view.setUint32(1, bytes.length, false);
    out.set(bytes, 5);
    return out;
  }

  function parseTrailers(payload) {
    const text = utf8Decode(payload);
    let status = null;
    let message = "";
    for (const line of text.split(/\r?\n/)) {
      const index = line.indexOf(":");
      if (index <= 0) continue;
      const name = line.slice(0, index).trim().toLowerCase();
      const value = line.slice(index + 1).trim();
      if (name === "grpc-status") status = normalizeGrpcStatus(value);
      else if (name === "grpc-message") message = decodeGrpcMessage(value);
    }
    return { status, message };
  }

  class GrpcFrameParser {
    constructor(callbacks) {
      this.onMessage = callbacks.onMessage;
      this.onTrailers = callbacks.onTrailers;
      this.buffer = new Uint8Array(0);
    }

    push(chunk) {
      if (!chunk || chunk.length === 0) return;
      const merged = new Uint8Array(this.buffer.length + chunk.length);
      merged.set(this.buffer, 0);
      merged.set(chunk, this.buffer.length);
      this.buffer = merged;

      while (this.buffer.length >= 5) {
        const flag = this.buffer[0];
        const view = new DataView(this.buffer.buffer, this.buffer.byteOffset, 5);
        const length = view.getUint32(1, false);
        if (this.buffer.length < 5 + length) break;
        let payload = this.buffer.slice(5, 5 + length);
        this.buffer = this.buffer.slice(5 + length);
        if (flag & 0x01) {
          payload = base64ToBytes(utf8Decode(payload));
        }
        if (flag & 0x80) {
          this.onTrailers(parseTrailers(payload));
        } else if ((flag & 0x7e) === 0) {
          this.onMessage(payload);
        } else {
          throw new GrpcError(13, `unsupported gRPC-web frame flag ${flag}`);
        }
      }
    }

    finish() {
      if (this.buffer.length !== 0) {
        throw new GrpcError(14, "truncated gRPC-web frame");
      }
    }
  }

  async function grpcCall(method, messageBytes, options) {
    const opts = options || {};
    const token = opts.token === undefined ? state.accessToken : opts.token;
    const headers = {
      "Content-Type": "application/grpc-web+proto",
      "X-Grpc-Web": "1",
      "X-User-Agent": "kopuzer-web",
    };
    if (token) headers.Authorization = `Bearer ${token}`;

    let response;
    try {
      response = await fetch(state.endpoint + method, {
        method: "POST",
        headers,
        body: encodeGrpcFrame(messageBytes || new Uint8Array(0)),
        signal: opts.signal,
        cache: "no-store",
      });
    } catch (error) {
      if (error && error.name === "AbortError") throw error;
      throw new GrpcError(14, `Kopuzer is unreachable at ${state.endpoint}`, 0);
    }

    const headerStatus = normalizeGrpcStatus(response.headers.get("grpc-status"));
    const headerMessage = decodeGrpcMessage(response.headers.get("grpc-message") || "");
    if (!response.ok && headerStatus === null) {
      throw new GrpcError(httpToGrpcCode(response.status), headerMessage || `HTTP ${response.status}`, response.status);
    }
    if (headerStatus !== null && headerStatus !== 0) {
      throw new GrpcError(headerStatus, headerMessage || `gRPC status ${headerStatus}`, response.status);
    }

    const messages = [];
    let trailerStatus = null;
    let trailerMessage = "";
    const parser = new GrpcFrameParser({
      onMessage: (payload) => {
        messages.push(payload);
        if (opts.onMessage) opts.onMessage(payload);
      },
      onTrailers: (trailers) => {
        if (trailers.status !== null) {
          trailerStatus = trailers.status;
          trailerMessage = trailers.message;
        }
      },
    });

    if (response.body && typeof response.body.getReader === "function") {
      const reader = response.body.getReader();
      try {
        while (true) {
          const { done, value } = await reader.read();
          if (done) break;
          if (value) parser.push(value);
        }
      } catch (error) {
        if (error && error.name === "AbortError") throw error;
        if (opts.signal && opts.signal.aborted) throw error;
        throw new GrpcError(14, "Connection lost while reading the gRPC-web stream", response.status);
      } finally {
        try {
          reader.releaseLock();
        } catch (_) {
          // Ignore release errors.
        }
      }
    } else {
      const body = new Uint8Array(await response.arrayBuffer());
      parser.push(body);
    }

    parser.finish();
    if (trailerStatus !== null && trailerStatus !== 0) {
      throw new GrpcError(trailerStatus, trailerMessage || `gRPC status ${trailerStatus}`, response.status);
    }
    return messages;
  }

  let refreshInFlight = null;

  async function refreshAccessToken() {
    if (!state.refreshToken) return false;
    if (refreshInFlight) return refreshInFlight;
    refreshInFlight = (async () => {
      try {
        const messages = await grpcCall(
          "/kopuzer.v1.AuthService/RefreshToken",
          encodeRefreshRequest(state.refreshToken),
          { token: null },
        );
        const auth = decodeAuthResponse(messages[0] || new Uint8Array(0));
        if (!auth.accessToken) return false;
        applyAuthResponse(auth);
        return true;
      } catch (_) {
        return false;
      } finally {
        refreshInFlight = null;
      }
    })();
    return refreshInFlight;
  }

  async function withAuthRetry(operation) {
    try {
      return await operation();
    } catch (error) {
      if (error instanceof GrpcError && error.unauthenticated && state.refreshToken) {
        const refreshed = await refreshAccessToken();
        if (refreshed) return operation();
        sessionExpired();
      }
      throw error;
    }
  }

  async function grpcUnary(method, requestBytes) {
    return withAuthRetry(async () => {
      const messages = await grpcCall(method, requestBytes, { token: state.accessToken });
      return messages.length > 0 ? messages[0] : new Uint8Array(0);
    });
  }

  async function grpcServerStream(method, requestBytes, options) {
    const opts = options || {};
    return withAuthRetry(async () =>
      grpcCall(method, requestBytes, {
        token: state.accessToken,
        signal: opts.signal,
        onMessage: opts.onMessage,
      }),
    );
  }

  function encodeLoginRequest(data) {
    const w = new ProtoWriter();
    w.string(1, data.email);
    w.string(2, data.password);
    w.string(3, data.deviceId || "");
    w.string(4, data.deviceName || "");
    w.string(5, data.platform || "web");
    return w.finish();
  }

  function encodeRegisterRequest(data) {
    const w = new ProtoWriter();
    w.string(1, data.email);
    w.string(2, data.password);
    w.string(3, data.displayName || "");
    w.string(4, data.deviceName || "");
    w.string(5, data.platform || "web");
    return w.finish();
  }

  function encodeRefreshRequest(refreshToken) {
    const w = new ProtoWriter();
    w.string(1, refreshToken);
    return w.finish();
  }

  function encodeLogoutRequest(refreshToken) {
    const w = new ProtoWriter();
    w.string(1, refreshToken);
    return w.finish();
  }

  function encodeListLockerTracks(pageToken) {
    const w = new ProtoWriter();
    w.uint32(1, 100);
    w.string(2, pageToken || "");
    return w.finish();
  }

  function encodeListLibraryTracks(pageToken) {
    const w = new ProtoWriter();
    w.uint32(1, 100);
    w.string(2, pageToken || "");
    w.string(3, "");
    return w.finish();
  }

  function encodeStreamTrack(trackId) {
    const w = new ProtoWriter();
    w.string(1, trackId);
    return w.finish();
  }

  function encodeSendCommandRequest(data) {
    const w = new ProtoWriter();
    w.string(1, data.fromDeviceId || "");
    w.string(2, data.targetDeviceId);
    w.bytes(3, data.ciphertext);
    w.bytes(4, data.nonce || new Uint8Array(0));
    return w.finish();
  }

  function encodeJamTrack(track) {
    const w = new ProtoWriter();
    w.string(1, "");
    w.string(2, track.title || "");
    w.string(3, track.artist || "");
    w.string(4, track.album || "");
    w.uint64(5, track.durationMs || 0);
    return w.finish();
  }

  function encodeJamClientFrame(kind, data) {
    const frame = new ProtoWriter();
    const inner = new ProtoWriter();
    if (kind === "hello") {
      inner.string(1, data.roomId || "");
      inner.string(2, data.deviceId || "");
      frame.message(1, inner.finish());
    } else if (kind === "clock_ping") {
      inner.int64(1, data.clientSentMs);
      frame.message(2, inner.finish());
    } else if (kind === "set_playback") {
      inner.uint32(1, data.currentIndex || 0);
      inner.bool(2, Boolean(data.playing));
      inner.uint64(3, data.positionMs || 0);
      frame.message(3, inner.finish());
    } else if (kind === "enqueue") {
      for (const track of data.tracks || []) {
        inner.message(1, encodeJamTrack(track));
      }
      inner.bool(2, Boolean(data.playNext));
      frame.message(4, inner.finish());
    } else if (kind === "remove_track") {
      inner.string(1, data.entryId || "");
      frame.message(5, inner.finish());
    } else {
      throw new Error(`unknown Jam frame kind ${kind}`);
    }
    return frame.finish();
  }

  function encodeSendJamFrameRequest(roomId, deviceId, frameBytes) {
    const w = new ProtoWriter();
    w.string(1, roomId);
    w.string(2, deviceId || "");
    w.message(3, frameBytes);
    return w.finish();
  }

  function encodeWatchJamRoomRequest(roomId, deviceId) {
    const w = new ProtoWriter();
    w.string(1, roomId);
    w.string(2, deviceId || "");
    return w.finish();
  }

  function encodeCreateRoomRequest(name, policy) {
    const w = new ProtoWriter();
    w.string(1, name || "");
    w.enum(2, policy);
    return w.finish();
  }

  function encodeJoinRoomRequest(inviteCode, deviceId) {
    const w = new ProtoWriter();
    w.string(1, inviteCode);
    w.string(2, deviceId || "");
    return w.finish();
  }

  function encodeLeaveRoomRequest(roomId) {
    const w = new ProtoWriter();
    w.string(1, roomId);
    return w.finish();
  }

  function encodeGetRoomRequest(roomId) {
    const w = new ProtoWriter();
    w.string(1, roomId);
    return w.finish();
  }

  function decodeUserProfile(bytes) {
    const out = { userId: "", email: "", emailVerified: false, displayName: "" };
    decodeFields(bytes, (field, wireType, r) => {
      if (field === 1 && wireType === 2) {
        out.userId = r.readString();
        return true;
      }
      if (field === 2 && wireType === 2) {
        out.email = r.readString();
        return true;
      }
      if (field === 3 && wireType === 0) {
        out.emailVerified = r.readBigInt() !== 0n;
        return true;
      }
      if (field === 4 && wireType === 2) {
        out.displayName = r.readString();
        return true;
      }
      return false;
    });
    return out;
  }

  function decodeDeviceInfo(bytes) {
    const out = { deviceId: "", name: "", platform: "", publicKey: new Uint8Array(0) };
    decodeFields(bytes, (field, wireType, r) => {
      if (field === 1 && wireType === 2) {
        out.deviceId = r.readString();
        return true;
      }
      if (field === 2 && wireType === 2) {
        out.name = r.readString();
        return true;
      }
      if (field === 3 && wireType === 2) {
        out.platform = r.readString();
        return true;
      }
      if (field === 4 && wireType === 2) {
        out.publicKey = r.readBytes();
        return true;
      }
      return false;
    });
    return out;
  }

  function decodeAuthResponse(bytes) {
    const out = {
      accessToken: "",
      accessExpiresAtUnix: 0,
      refreshToken: "",
      refreshExpiresAtUnix: 0,
      user: null,
      device: null,
      linkedExistingAccount: false,
    };
    decodeFields(bytes, (field, wireType, r) => {
      if (field === 1 && wireType === 2) {
        out.accessToken = r.readString();
        return true;
      }
      if (field === 2 && wireType === 0) {
        out.accessExpiresAtUnix = r.readNumber();
        return true;
      }
      if (field === 3 && wireType === 2) {
        out.refreshToken = r.readString();
        return true;
      }
      if (field === 4 && wireType === 0) {
        out.refreshExpiresAtUnix = r.readNumber();
        return true;
      }
      if (field === 5 && wireType === 2) {
        out.user = decodeUserProfile(r.readBytes());
        return true;
      }
      if (field === 6 && wireType === 2) {
        out.device = decodeDeviceInfo(r.readBytes());
        return true;
      }
      if (field === 7 && wireType === 0) {
        out.linkedExistingAccount = r.readBigInt() !== 0n;
        return true;
      }
      return false;
    });
    return out;
  }

  function decodeLockerTrack(bytes) {
    const out = {
      id: "",
      filename: "",
      title: "",
      artist: "",
      album: "",
      contentType: "",
      sizeBytes: 0,
      sha256: "",
      trackNumber: 0,
      explicit: false,
      createdAtUnixMs: 0,
    };
    decodeFields(bytes, (field, wireType, r) => {
      if (field === 1 && wireType === 2) {
        out.id = r.readString();
        return true;
      }
      if (field === 2 && wireType === 2) {
        out.filename = r.readString();
        return true;
      }
      if (field === 3 && wireType === 2) {
        out.title = r.readString();
        return true;
      }
      if (field === 4 && wireType === 2) {
        out.artist = r.readString();
        return true;
      }
      if (field === 5 && wireType === 2) {
        out.album = r.readString();
        return true;
      }
      if (field === 6 && wireType === 2) {
        out.contentType = r.readString();
        return true;
      }
      if (field === 7 && wireType === 0) {
        out.sizeBytes = r.readNumber();
        return true;
      }
      if (field === 8 && wireType === 2) {
        out.sha256 = r.readString();
        return true;
      }
      if (field === 9 && wireType === 0) {
        out.trackNumber = r.readNumber();
        return true;
      }
      if (field === 10 && wireType === 0) {
        out.explicit = r.readBigInt() !== 0n;
        return true;
      }
      if (field === 11 && wireType === 0) {
        out.createdAtUnixMs = r.readNumber();
        return true;
      }
      return false;
    });
    return out;
  }

  function decodeLibraryTrack(bytes) {
    const out = {
      id: "",
      title: "",
      artist: "",
      album: "",
      trackNumber: 0,
      durationMs: 0,
      sizeBytes: 0,
      contentType: "",
      relativePath: "",
      explicit: false,
    };
    decodeFields(bytes, (field, wireType, r) => {
      if (field === 1 && wireType === 2) {
        out.id = r.readString();
        return true;
      }
      if (field === 2 && wireType === 2) {
        out.title = r.readString();
        return true;
      }
      if (field === 3 && wireType === 2) {
        out.artist = r.readString();
        return true;
      }
      if (field === 4 && wireType === 2) {
        out.album = r.readString();
        return true;
      }
      if (field === 5 && wireType === 0) {
        out.trackNumber = r.readNumber();
        return true;
      }
      if (field === 6 && wireType === 0) {
        out.durationMs = r.readNumber();
        return true;
      }
      if (field === 7 && wireType === 0) {
        out.sizeBytes = r.readNumber();
        return true;
      }
      if (field === 8 && wireType === 2) {
        out.contentType = r.readString();
        return true;
      }
      if (field === 9 && wireType === 2) {
        out.relativePath = r.readString();
        return true;
      }
      if (field === 10 && wireType === 0) {
        out.explicit = r.readBigInt() !== 0n;
        return true;
      }
      return false;
    });
    return out;
  }

  function decodeLockerList(bytes) {
    const out = { tracks: [], nextPageToken: "" };
    decodeFields(bytes, (field, wireType, r) => {
      if (field === 1 && wireType === 2) {
        out.tracks.push(decodeLockerTrack(r.readBytes()));
        return true;
      }
      if (field === 2 && wireType === 2) {
        out.nextPageToken = r.readString();
        return true;
      }
      return false;
    });
    return out;
  }

  function decodeLibraryList(bytes) {
    const out = { tracks: [], nextPageToken: "" };
    decodeFields(bytes, (field, wireType, r) => {
      if (field === 1 && wireType === 2) {
        out.tracks.push(decodeLibraryTrack(r.readBytes()));
        return true;
      }
      if (field === 2 && wireType === 2) {
        out.nextPageToken = r.readString();
        return true;
      }
      return false;
    });
    return out;
  }

  function decodeStreamChunk(bytes, includeTranscoded) {
    const out = { data: new Uint8Array(0), contentType: "", offset: 0, totalSize: 0, transcoded: false };
    decodeFields(bytes, (field, wireType, r) => {
      if (field === 1 && wireType === 2) {
        out.data = r.readBytes();
        return true;
      }
      if (field === 2 && wireType === 2) {
        out.contentType = r.readString();
        return true;
      }
      if (field === 3 && wireType === 0) {
        out.offset = r.readNumber();
        return true;
      }
      if (field === 4 && wireType === 0) {
        out.totalSize = r.readNumber();
        return true;
      }
      if (includeTranscoded && field === 5 && wireType === 0) {
        out.transcoded = r.readBigInt() !== 0n;
        return true;
      }
      return false;
    });
    return out;
  }

  function decodeOnlineDevices(bytes) {
    const out = { devices: [] };
    decodeFields(bytes, (field, wireType, r) => {
      if (field !== 1 || wireType !== 2) return false;
      const device = { deviceId: "", name: "", platform: "", publicKey: new Uint8Array(0), lastHeartbeatUnixMs: 0 };
      decodeFields(r.readBytes(), (innerField, innerWireType, inner) => {
        if (innerField === 1 && innerWireType === 2) {
          device.deviceId = inner.readString();
          return true;
        }
        if (innerField === 2 && innerWireType === 2) {
          device.name = inner.readString();
          return true;
        }
        if (innerField === 3 && innerWireType === 2) {
          device.platform = inner.readString();
          return true;
        }
        if (innerField === 4 && innerWireType === 2) {
          device.publicKey = inner.readBytes();
          return true;
        }
        if (innerField === 5 && innerWireType === 2) {
          inner.readBytes();
          return true;
        }
        if (innerField === 6 && innerWireType === 2) {
          inner.readBytes();
          return true;
        }
        if (innerField === 7 && innerWireType === 0) {
          device.lastHeartbeatUnixMs = inner.readNumber();
          return true;
        }
        return false;
      });
      out.devices.push(device);
      return true;
    });
    return out;
  }

  function decodeSendCommandResponse(bytes) {
    const out = { commandId: "", delivered: false };
    decodeFields(bytes, (field, wireType, r) => {
      if (field === 1 && wireType === 2) {
        out.commandId = r.readString();
        return true;
      }
      if (field === 2 && wireType === 0) {
        out.delivered = r.readBigInt() !== 0n;
        return true;
      }
      return false;
    });
    return out;
  }

  function decodePublicJamRoom(bytes) {
    const out = {
      roomId: "",
      inviteCode: "",
      name: "",
      hostUserId: "",
      hostDisplayName: "",
      policy: 0,
      createdAtUnixMs: 0,
    };
    decodeFields(bytes, (field, wireType, r) => {
      if (field === 1 && wireType === 2) {
        out.roomId = r.readString();
        return true;
      }
      if (field === 2 && wireType === 2) {
        out.inviteCode = r.readString();
        return true;
      }
      if (field === 3 && wireType === 2) {
        out.name = r.readString();
        return true;
      }
      if (field === 4 && wireType === 2) {
        out.hostUserId = r.readString();
        return true;
      }
      if (field === 5 && wireType === 2) {
        out.hostDisplayName = r.readString();
        return true;
      }
      if (field === 6 && wireType === 0) {
        out.policy = r.readNumber();
        return true;
      }
      if (field === 7 && wireType === 0) {
        out.createdAtUnixMs = r.readNumber();
        return true;
      }
      return false;
    });
    return out;
  }

  function decodePublicJamRooms(bytes) {
    const out = { rooms: [] };
    decodeFields(bytes, (field, wireType, r) => {
      if (field === 1 && wireType === 2) {
        out.rooms.push(decodePublicJamRoom(r.readBytes()));
        return true;
      }
      return false;
    });
    return out;
  }

  function decodeJamTrack(bytes) {
    const out = {
      entryId: "",
      title: "",
      artist: "",
      album: "",
      durationMs: 0,
      musicbrainzRecordingId: "",
      isrc: "",
      addedByUserId: "",
      addedByName: "",
    };
    decodeFields(bytes, (field, wireType, r) => {
      if (field === 1 && wireType === 2) {
        out.entryId = r.readString();
        return true;
      }
      if (field === 2 && wireType === 2) {
        out.title = r.readString();
        return true;
      }
      if (field === 3 && wireType === 2) {
        out.artist = r.readString();
        return true;
      }
      if (field === 4 && wireType === 2) {
        out.album = r.readString();
        return true;
      }
      if (field === 5 && wireType === 0) {
        out.durationMs = r.readNumber();
        return true;
      }
      if (field === 6 && wireType === 2) {
        out.musicbrainzRecordingId = r.readString();
        return true;
      }
      if (field === 7 && wireType === 2) {
        out.isrc = r.readString();
        return true;
      }
      if (field === 9 && wireType === 2) {
        out.addedByUserId = r.readString();
        return true;
      }
      if (field === 10 && wireType === 2) {
        out.addedByName = r.readString();
        return true;
      }
      return false;
    });
    return out;
  }

  function decodeJamMember(bytes) {
    const out = { userId: "", displayName: "", deviceId: "", isHost: false, joinedAtUnixMs: 0 };
    decodeFields(bytes, (field, wireType, r) => {
      if (field === 1 && wireType === 2) {
        out.userId = r.readString();
        return true;
      }
      if (field === 2 && wireType === 2) {
        out.displayName = r.readString();
        return true;
      }
      if (field === 3 && wireType === 2) {
        out.deviceId = r.readString();
        return true;
      }
      if (field === 4 && wireType === 0) {
        out.isHost = r.readBigInt() !== 0n;
        return true;
      }
      if (field === 5 && wireType === 0) {
        out.joinedAtUnixMs = r.readNumber();
        return true;
      }
      return false;
    });
    return out;
  }

  function decodeJamPlayback(bytes) {
    const out = {
      rev: 0,
      currentIndex: 0,
      playing: false,
      anchorServerMs: 0,
      anchorPositionMs: 0,
      queue: [],
    };
    decodeFields(bytes, (field, wireType, r) => {
      if (field === 1 && wireType === 0) {
        out.rev = r.readNumber();
        return true;
      }
      if (field === 2 && wireType === 0) {
        out.currentIndex = r.readNumber();
        return true;
      }
      if (field === 3 && wireType === 0) {
        out.playing = r.readBigInt() !== 0n;
        return true;
      }
      if (field === 4 && wireType === 0) {
        out.anchorServerMs = r.readNumber();
        return true;
      }
      if (field === 5 && wireType === 0) {
        out.anchorPositionMs = r.readNumber();
        return true;
      }
      if (field === 6 && wireType === 2) {
        out.queue.push(decodeJamTrack(r.readBytes()));
        return true;
      }
      return false;
    });
    return out;
  }

  function decodeJamRoom(bytes) {
    const out = {
      roomId: "",
      inviteCode: "",
      name: "",
      hostUserId: "",
      policy: 0,
      playback: null,
      members: [],
      createdAtUnixMs: 0,
    };
    decodeFields(bytes, (field, wireType, r) => {
      if (field === 1 && wireType === 2) {
        out.roomId = r.readString();
        return true;
      }
      if (field === 2 && wireType === 2) {
        out.inviteCode = r.readString();
        return true;
      }
      if (field === 3 && wireType === 2) {
        out.name = r.readString();
        return true;
      }
      if (field === 4 && wireType === 2) {
        out.hostUserId = r.readString();
        return true;
      }
      if (field === 5 && wireType === 0) {
        out.policy = r.readNumber();
        return true;
      }
      if (field === 6 && wireType === 2) {
        out.playback = decodeJamPlayback(r.readBytes());
        return true;
      }
      if (field === 7 && wireType === 2) {
        out.members.push(decodeJamMember(r.readBytes()));
        return true;
      }
      if (field === 8 && wireType === 0) {
        out.createdAtUnixMs = r.readNumber();
        return true;
      }
      return false;
    });
    return out;
  }

  function decodeJamFrameAck(bytes) {
    const out = { accepted: false, error: "", clockPong: null };
    decodeFields(bytes, (field, wireType, r) => {
      if (field === 1 && wireType === 0) {
        out.accepted = r.readBigInt() !== 0n;
        return true;
      }
      if (field === 2 && wireType === 2) {
        out.error = r.readString();
        return true;
      }
      if (field === 3 && wireType === 2) {
        out.clockPong = decodeJamClockPong(r.readBytes());
        return true;
      }
      return false;
    });
    return out;
  }

  function decodeJamClockPong(bytes) {
    const pong = { clientSentMs: 0, serverReceivedMs: 0, serverSentMs: 0 };
    decodeFields(bytes, (field, wireType, r) => {
      if (wireType !== 0) return false;
      if (field === 1) pong.clientSentMs = r.readNumber();
      else if (field === 2) pong.serverReceivedMs = r.readNumber();
      else if (field === 3) pong.serverSentMs = r.readNumber();
      else return false;
      return true;
    });
    return pong;
  }

  function decodeJamServerFrame(bytes) {
    const out = { type: "unknown" };
    decodeFields(bytes, (field, wireType, r) => {
      if (wireType !== 2) return false;
      if (field === 1) {
        out.type = "room_snapshot";
        out.room = decodeJamRoom(r.readBytes());
        return true;
      }
      if (field === 2) {
        out.type = "playback_updated";
        out.playback = decodeJamPlayback(r.readBytes());
        return true;
      }
      if (field === 3) {
        out.type = "clock_pong";
        out.clockPong = decodeJamClockPong(r.readBytes());
        return true;
      }
      if (field === 4) {
        out.type = "member_joined";
        out.member = decodeJamMember(r.readBytes());
        return true;
      }
      if (field === 5) {
        out.type = "member_left";
        out.userId = r.readString();
        return true;
      }
      if (field === 6) {
        out.type = "error_message";
        out.message = r.readString();
        return true;
      }
      return false;
    });
    return out;
  }

  function defaultPlayback() {
    return {
      rev: 0,
      currentIndex: 0,
      playing: false,
      anchorServerMs: Date.now(),
      anchorPositionMs: 0,
      queue: [],
    };
  }

  const POLICY_LABELS = {
    0: "Default",
    1: "Host transport, shared queue",
    2: "Everyone controls",
    3: "Host only",
  };

  const POLICY_NOTES = {
    0: "Host controls playback; members can add tracks.",
    1: "Only the host controls playback; members can add tracks.",
    2: "Everyone can control playback and edit the queue.",
    3: "Only the host can change playback or the queue.",
  };

  function policyLabel(policy) {
    return POLICY_LABELS[policy] || `Unknown (${policy})`;
  }

  function policyNote(policy) {
    return POLICY_NOTES[policy] || "Policy unknown.";
  }

  function renderSession() {
    const loggedIn = Boolean(state.accessToken && state.user);
    if (dom.sessionBar) dom.sessionBar.hidden = !loggedIn;
    if (!loggedIn) return;
    const name = state.user.displayName || state.user.email || "Signed in";
    dom.profileName.textContent = name;
    dom.profileName.title = name;
    if (state.deviceId) {
      const shortId = state.deviceId.length > 12 ? `${state.deviceId.slice(0, 12)}...` : state.deviceId;
      dom.deviceLabel.textContent = `Device ${shortId}`;
      dom.deviceLabel.title = state.deviceId;
    } else {
      dom.deviceLabel.textContent = "";
      dom.deviceLabel.title = "";
    }
  }

  function saveSession() {
    try {
      if (state.accessToken) sessionStorage.setItem(STORAGE.access, state.accessToken);
      else sessionStorage.removeItem(STORAGE.access);
      if (state.refreshToken) sessionStorage.setItem(STORAGE.refresh, state.refreshToken);
      else sessionStorage.removeItem(STORAGE.refresh);
      if (state.deviceId) sessionStorage.setItem(STORAGE.device, state.deviceId);
      else sessionStorage.removeItem(STORAGE.device);
    } catch (_) {
      // Session storage can be unavailable in private modes.
    }
  }

  function loadSession() {
    try {
      state.accessToken = sessionStorage.getItem(STORAGE.access) || "";
      state.refreshToken = sessionStorage.getItem(STORAGE.refresh) || "";
      state.deviceId = sessionStorage.getItem(STORAGE.device) || "";
    } catch (_) {
      state.accessToken = "";
      state.refreshToken = "";
      state.deviceId = "";
    }
  }

  function applyAuthResponse(auth) {
    if (auth.accessToken) state.accessToken = auth.accessToken;
    if (auth.refreshToken) state.refreshToken = auth.refreshToken;
    if (auth.device && auth.device.deviceId) state.deviceId = auth.device.deviceId;
    if (auth.user) state.user = auth.user;
    saveSession();
    renderSession();
  }

  function clearSession() {
    state.accessToken = "";
    state.refreshToken = "";
    state.deviceId = "";
    state.user = null;
    state.tracks = { locker: [], selfhost: [] };
    state.libraryLoaded = { locker: false, selfhost: false };
    state.libraryLoading = { locker: false, selfhost: false };
    state.devices = [];
    state.devicesLoaded = false;
    state.publicRooms = [];
    state.jamTrackChoices = [];
    saveSession();
    renderSession();
  }

  function showAuthView(message) {
    if (dom.authView) dom.authView.hidden = false;
    if (dom.appView) dom.appView.hidden = true;
    renderSession();
    if (message) showAuthError(message);
  }

  function showAuthError(message) {
    dom.authError.textContent = message;
    dom.authError.hidden = false;
  }

  function hideAuthError() {
    dom.authError.hidden = true;
    dom.authError.textContent = "";
  }

  function sessionExpired() {
    stopPlayback();
    resetJamUi();
    clearSession();
    showAuthView("Your session expired. Sign in again.");
  }

  function setAuthMode(mode) {
    state.authMode = mode;
    const registering = mode === "register";
    dom.authTabLogin.classList.toggle("active", !registering);
    dom.authTabRegister.classList.toggle("active", registering);
    dom.displayNameField.hidden = !registering;
    dom.authPassword.autocomplete = registering ? "new-password" : "current-password";
    dom.authSubmit.textContent = registering ? "Create account" : "Sign in";
    hideAuthError();
  }

  function setAuthBusy(busy) {
    dom.authSubmit.disabled = busy;
    if (busy) {
      dom.authSubmit.textContent = "Please wait...";
    } else {
      dom.authSubmit.textContent = state.authMode === "register" ? "Create account" : "Sign in";
    }
  }

  async function handleAuthSubmit(event) {
    event.preventDefault();
    const email = dom.authEmail.value.trim();
    const password = dom.authPassword.value;
    const displayName = dom.authDisplayName.value.trim();
    const deviceName = dom.authDeviceName.value.trim() || "Web Player";
    if (!email || !password) {
      showAuthError("Enter your email and password.");
      return;
    }
    if (state.authMode === "register" && password.length < 10) {
      showAuthError("Password must be at least 10 characters.");
      return;
    }
    setAuthBusy(true);
    hideAuthError();
    try {
      let method;
      let request;
      if (state.authMode === "register") {
        method = "/kopuzer.v1.AuthService/RegisterWithPassword";
        request = encodeRegisterRequest({ email, password, displayName, deviceName, platform: "web" });
      } else {
        method = "/kopuzer.v1.AuthService/LoginWithPassword";
        request = encodeLoginRequest({
          email,
          password,
          deviceId: state.deviceId,
          deviceName,
          platform: "web",
        });
      }
      const messages = await grpcCall(method, request, { token: null });
      const auth = decodeAuthResponse(messages[0] || new Uint8Array(0));
      if (!auth.accessToken) {
        throw new GrpcError(2, "Authentication response did not include an access token");
      }
      applyAuthResponse(auth);
      dom.authPassword.value = "";
      enterApp();
    } catch (error) {
      showAuthError(formatError(error, "Authentication failed."));
    } finally {
      setAuthBusy(false);
    }
  }

  // ---------------------------------------------------------------------------
  // OIDC sign-in: authorization code + PKCE, returning to this page.
  // ---------------------------------------------------------------------------

  function base64Url(bytes) {
    return btoa(String.fromCharCode(...bytes)).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
  }

  function oidcRedirectUri() {
    return `${window.location.origin}/`;
  }

  async function showOidcButton() {
    try {
      const messages = await grpcCall("/kopuzer.v1.AuthService/GetAuthProviders", new Uint8Array(0), { token: null });
      let name = "";
      decodeFields(messages[0] || new Uint8Array(0), (field, wireType, r) => {
        if (field !== 1 || wireType !== 2) return false;
        name = r.readString();
        return true;
      });
      if (!name) return;
      dom.oidcButton.textContent = `Continue with ${name}`;
      dom.oidcLogin.hidden = false;
    } catch (_) {
      // Password sign-in stays available.
    }
  }

  async function handleOidcStart() {
    hideAuthError();
    try {
      const verifier = base64Url(crypto.getRandomValues(new Uint8Array(32)));
      const digest = await crypto.subtle.digest("SHA-256", utf8Encode(verifier));
      const w = new ProtoWriter();
      w.enum(1, OAUTH_PROVIDER_OIDC);
      w.string(2, oidcRedirectUri());
      w.string(3, base64Url(new Uint8Array(digest)));
      const messages = await grpcCall("/kopuzer.v1.AuthService/BeginOauth", w.finish(), { token: null });
      let url = "";
      let oauthState = "";
      decodeFields(messages[0] || new Uint8Array(0), (field, wireType, r) => {
        if (wireType !== 2) return false;
        if (field === 1) url = r.readString();
        else if (field === 2) oauthState = r.readString();
        else return false;
        return true;
      });
      const deviceName = dom.authDeviceName.value.trim() || "Web Player";
      sessionStorage.setItem(STORAGE.oidc, JSON.stringify({ state: oauthState, verifier, deviceName }));
      window.location.assign(url);
    } catch (error) {
      showAuthError(formatError(error, "Could not start sign-in."));
    }
  }

  /** Finishes a sign-in if the issuer just redirected back. Returns true if it did. */
  async function completeOidcRedirect() {
    const params = new URLSearchParams(window.location.search);
    const code = params.get("code");
    const returned = params.get("state");
    if (!returned || (!code && !params.get("error"))) return false;

    let pending = null;
    try {
      pending = JSON.parse(sessionStorage.getItem(STORAGE.oidc));
      sessionStorage.removeItem(STORAGE.oidc);
    } catch (_) {
      // Treated as no pending sign-in.
    }
    window.history.replaceState(null, "", window.location.pathname);
    // A state this tab did not create is not ours to complete.
    if (!pending || pending.state !== returned) return false;

    showAuthView();
    if (!code) {
      showAuthError("Sign-in was cancelled or refused.");
      return true;
    }
    setAuthBusy(true);
    try {
      const w = new ProtoWriter();
      w.enum(1, OAUTH_PROVIDER_OIDC);
      w.string(2, code);
      w.string(3, oidcRedirectUri());
      w.string(4, returned);
      w.string(5, pending.verifier);
      w.string(9, state.deviceId);
      w.string(10, pending.deviceName);
      w.string(11, "web");
      const messages = await grpcCall("/kopuzer.v1.AuthService/CompleteOauth", w.finish(), { token: null });
      const auth = decodeAuthResponse(messages[0] || new Uint8Array(0));
      if (!auth.accessToken) {
        throw new GrpcError(2, "Authentication response did not include an access token");
      }
      applyAuthResponse(auth);
      enterApp();
    } catch (error) {
      showAuthError(formatError(error, "Sign-in failed."));
    } finally {
      setAuthBusy(false);
    }
    return true;
  }

  async function handleLogout() {
    const refreshToken = state.refreshToken;
    stopPlayback();
    if (state.jam.room) {
      const roomId = state.jam.room.roomId;
      try {
        await grpcUnary("/kopuzer.v1.JamService/LeaveRoom", encodeLeaveRoomRequest(roomId));
      } catch (_) {
        // Best effort before clearing the session.
      }
      resetJamUi();
    }
    clearSession();
    showAuthView();
    if (refreshToken) {
      try {
        await grpcCall("/kopuzer.v1.AuthService/Logout", encodeLogoutRequest(refreshToken), { token: null });
      } catch (_) {
        // Best effort token revocation.
      }
    }
  }

  async function restoreSession() {
    if (!state.accessToken && state.refreshToken) {
      const refreshed = await refreshAccessToken();
      if (!refreshed) {
        clearSession();
        showAuthView();
        return;
      }
    }
    if (!state.accessToken) {
      showAuthView();
      return;
    }
    try {
      const profileBytes = await withAuthRetry(async () => {
        const messages = await grpcCall("/kopuzer.v1.AuthService/GetProfile", new Uint8Array(0), {
          token: state.accessToken,
        });
        return messages.length ? messages[0] : new Uint8Array(0);
      });
      state.user = decodeUserProfile(profileBytes);
      enterApp();
    } catch (error) {
      clearSession();
      showAuthView();
      if (!(error instanceof GrpcError && error.unauthenticated)) {
        showAuthError(formatError(error, "Could not restore your session."));
      }
    }
  }

  const LIBRARY_CONFIG = {
    locker: {
      label: "Locker",
      listPath: "/kopuzer.v1.LockerService/ListTracks",
      streamPath: "/kopuzer.v1.LockerService/StreamTrack",
      encodeList: encodeListLockerTracks,
      decodeList: decodeLockerList,
      decodeChunk: (bytes) => decodeStreamChunk(bytes, true),
    },
    selfhost: {
      label: "Self-host",
      listPath: "/kopuzer.v1.LibraryService/ListTracks",
      streamPath: "/kopuzer.v1.LibraryService/StreamTrack",
      encodeList: encodeListLibraryTracks,
      decodeList: decodeLibraryList,
      decodeChunk: (bytes) => decodeStreamChunk(bytes, false),
    },
  };

  async function fetchAllTracks(source) {
    const config = LIBRARY_CONFIG[source];
    const tracks = [];
    let pageToken = "";
    const seenTokens = new Set();
    for (let page = 0; page < 50; page += 1) {
      const request = config.encodeList(pageToken);
      const response = await withAuthRetry(async () => {
        const messages = await grpcCall(config.listPath, request, { token: state.accessToken });
        return messages.length ? messages[0] : new Uint8Array(0);
      });
      const decoded = config.decodeList(response);
      for (const track of decoded.tracks) tracks.push(track);
      const nextToken = decoded.nextPageToken || "";
      if (!nextToken || nextToken === pageToken || seenTokens.has(nextToken)) break;
      seenTokens.add(nextToken);
      pageToken = nextToken;
    }
    return tracks;
  }

  async function loadTracks(source, options) {
    const opts = options || {};
    const config = LIBRARY_CONFIG[source];
    if (state.libraryLoading[source]) return { ok: false, busy: true };
    state.libraryLoading[source] = true;
    const statusNode = opts.statusElement || dom.libraryStatus;
    if (!opts.silent) setStatus(statusNode, `Loading ${config.label} tracks...`);
    try {
      const tracks = await fetchAllTracks(source);
      state.tracks[source] = tracks;
      state.libraryLoaded[source] = true;
      if (state.librarySource === source) renderTrackList();
      refreshJamTrackSelect();
      if (!opts.silent) {
        if (tracks.length === 0) setStatus(statusNode, "No tracks found.");
        else setStatus(statusNode, "");
      }
      return { ok: true, tracks };
    } catch (error) {
      if (!opts.silent) {
        if (isUnavailableError(error)) {
          setStatus(statusNode, `${config.label} service is not available on this server yet.`, "warning");
        } else {
          setStatus(statusNode, formatError(error, `Could not load ${config.label} tracks.`), "error");
        }
      }
      return { ok: false, error };
    } finally {
      state.libraryLoading[source] = false;
    }
  }

  function renderTrackList() {
    if (!dom.libraryTracks) return;
    clearNode(dom.libraryTracks);
    const source = state.librarySource;
    const tracks = state.tracks[source] || [];
    if (tracks.length === 0) {
      const row = el("tr");
      const cell = el("td", "empty-cell", "No tracks to show.");
      cell.colSpan = 5;
      row.appendChild(cell);
      dom.libraryTracks.appendChild(row);
      return;
    }
    for (const track of tracks) {
      const row = el("tr");
      const titleCell = el("td");
      const titleWrap = el("div");
      const title = el("div", "track-title", track.title || track.filename || "Untitled");
      if (track.explicit) title.appendChild(el("span", "badge", "Explicit"));
      titleWrap.appendChild(title);
      if (track.filename && track.title && track.filename !== track.title) {
        titleWrap.appendChild(el("div", "track-sub", track.filename));
      }
      titleCell.appendChild(titleWrap);
      row.appendChild(titleCell);
      row.appendChild(el("td", "", track.artist || "-"));
      row.appendChild(el("td", "", track.album || "-"));
      row.appendChild(el("td", "", formatDuration(track.durationMs)));
      const playCell = el("td");
      const playButton = el("button", "btn btn-small btn-primary", "Play");
      playButton.type = "button";
      playButton.addEventListener("click", () => playTrack(source, track));
      playCell.appendChild(playButton);
      row.appendChild(playCell);
      dom.libraryTracks.appendChild(row);
    }
  }

  function setLibrarySource(source) {
    state.librarySource = source;
    dom.libraryTabLocker.classList.toggle("active", source === "locker");
    dom.libraryTabSelfhost.classList.toggle("active", source === "selfhost");
    renderTrackList();
    if (!state.libraryLoaded[source]) {
      loadTracks(source);
    } else {
      setStatus(dom.libraryStatus, "");
    }
  }

  function stopPlayback(options) {
    const opts = options || {};
    const hide = opts.hide !== false;
    state.playback.seq += 1;
    if (state.playback.controller) {
      try {
        state.playback.controller.abort();
      } catch (_) {
        // Ignore abort errors.
      }
      state.playback.controller = null;
    }
    if (state.playback.objectUrl) {
      URL.revokeObjectURL(state.playback.objectUrl);
      state.playback.objectUrl = null;
    }
    if (dom.audioPlayer) {
      dom.audioPlayer.pause();
      dom.audioPlayer.removeAttribute("src");
      try {
        dom.audioPlayer.load();
      } catch (_) {
        // Ignore load errors on unset sources.
      }
    }
    state.playback.chunks = [];
    state.playback.track = null;
    state.playback.receivedBytes = 0;
    state.playback.totalBytes = 0;
    if (hide && dom.playerBar) {
      dom.playerBar.hidden = true;
      dom.nowPlayingTitle.textContent = "";
      setStatus(dom.playerProgress, "");
    }
  }

  async function playTrack(source, track) {
    const config = LIBRARY_CONFIG[source];
    stopPlayback({ hide: false });
    const controller = new AbortController();
    const seq = ++state.playback.seq;
    state.playback.controller = controller;
    state.playback.track = track;
    state.playback.chunks = [];
    state.playback.contentType = track.contentType || "audio/mpeg";
    state.playback.receivedBytes = 0;
    state.playback.totalBytes = track.sizeBytes || 0;
    dom.playerBar.hidden = false;
    const displayTitle = track.title || track.filename || "Untitled";
    dom.nowPlayingTitle.textContent = track.artist ? `${displayTitle} - ${track.artist}` : displayTitle;
    setStatus(dom.playerProgress, "Connecting...");

    const request = encodeStreamTrack(track.id);
    try {
      await grpcServerStream(config.streamPath, request, {
        signal: controller.signal,
        onMessage: (payload) => {
          if (seq !== state.playback.seq) return;
          const chunk = config.decodeChunk(payload);
          if (chunk.data && chunk.data.length > 0) {
            state.playback.chunks.push(chunk.data);
            state.playback.receivedBytes += chunk.data.length;
          }
          if (chunk.contentType) state.playback.contentType = chunk.contentType;
          if (chunk.totalSize) state.playback.totalBytes = chunk.totalSize;
          const total = state.playback.totalBytes;
          const received = state.playback.receivedBytes;
          if (total > 0) {
            setStatus(dom.playerProgress, `Buffering ${formatBytes(received)} / ${formatBytes(total)}`);
          } else {
            setStatus(dom.playerProgress, `Buffering ${formatBytes(received)}`);
          }
        },
      });
      if (seq !== state.playback.seq) return;
      if (state.playback.chunks.length === 0) {
        throw new GrpcError(2, "Track stream returned no audio data");
      }
      const blob = new Blob(state.playback.chunks, {
        type: state.playback.contentType || "audio/mpeg",
      });
      const url = URL.createObjectURL(blob);
      const previousUrl = state.playback.objectUrl;
      state.playback.objectUrl = url;
      state.playback.chunks = [];
      dom.audioPlayer.src = url;
      if (previousUrl) URL.revokeObjectURL(previousUrl);
      dom.audioPlayer.load();
      setStatus(dom.playerProgress, `Ready (${formatBytes(blob.size)})`);
      const playPromise = dom.audioPlayer.play();
      if (playPromise && typeof playPromise.then === "function") {
        playPromise.catch((error) => {
          if (seq !== state.playback.seq) return;
          const reason = error && error.message ? error.message : "autoplay blocked";
          setStatus(dom.playerProgress, `Buffered. Press play to start (${reason}).`, "warning");
        });
      }
    } catch (error) {
      if (error && error.name === "AbortError") return;
      if (seq !== state.playback.seq) return;
      if (isUnavailableError(error)) {
        setStatus(dom.playerProgress, `${config.label} streaming is not available on this server yet.`, "warning");
      } else {
        setStatus(dom.playerProgress, formatError(error, "Playback failed."), "error");
      }
    }
  }

  function renderDevices() {
    clearNode(dom.devicesList);
    const devices = state.devices || [];
    if (devices.length === 0) {
      const empty = el("li", "device-item empty-item", "No devices online.");
      dom.devicesList.appendChild(empty);
    } else {
      for (const device of devices) {
        const item = el("li", "device-item");
        const info = el("div", "device-info");
        info.appendChild(el("div", "device-name", device.name || device.deviceId || "Unnamed device"));
        const metaParts = [];
        if (device.platform) metaParts.push(device.platform);
        if (device.deviceId) metaParts.push(device.deviceId);
        metaParts.push(`Last heartbeat ${formatAge(device.lastHeartbeatUnixMs)}`);
        info.appendChild(el("div", "device-meta", metaParts.join(" | ")));
        item.appendChild(info);
        dom.devicesList.appendChild(item);
      }
    }

    const previous = dom.commandTarget.value;
    clearNode(dom.commandTarget);
    if (devices.length === 0) {
      const option = document.createElement("option");
      option.value = "";
      option.textContent = "No online devices";
      dom.commandTarget.appendChild(option);
      dom.commandTarget.disabled = true;
      dom.commandSubmit.disabled = true;
    } else {
      for (const device of devices) {
        const option = document.createElement("option");
        option.value = device.deviceId;
        option.textContent = device.name ? `${device.name} (${device.deviceId})` : device.deviceId;
        dom.commandTarget.appendChild(option);
      }
      dom.commandTarget.disabled = false;
      dom.commandSubmit.disabled = false;
      if (previous && devices.some((device) => device.deviceId === previous)) {
        dom.commandTarget.value = previous;
      }
    }
  }

  async function loadDevices() {
    setStatus(dom.devicesStatus, "Loading online devices...");
    try {
      const response = await grpcUnary(
        "/kopuzer.v1.RemoteControlService/ListOnlineDevices",
        new Uint8Array(0),
      );
      const decoded = decodeOnlineDevices(response);
      state.devices = decoded.devices;
      state.devicesLoaded = true;
      renderDevices();
      if (decoded.devices.length === 0) setStatus(dom.devicesStatus, "No devices online.");
      else setStatus(dom.devicesStatus, "");
    } catch (error) {
      state.devices = [];
      state.devicesLoaded = true;
      renderDevices();
      if (isUnavailableError(error)) {
        setStatus(dom.devicesStatus, "Remote control service is not available on this server yet.", "warning");
      } else {
        setStatus(dom.devicesStatus, formatError(error, "Could not load online devices."), "error");
      }
    }
  }

  async function handleSendCommand(event) {
    event.preventDefault();
    const target = dom.commandTarget.value;
    const ciphertextRaw = dom.commandCiphertext.value.trim();
    const nonceRaw = dom.commandNonce.value.trim();
    if (!target) {
      setStatus(dom.commandResult, "Select an online device first.", "error");
      return;
    }
    if (!ciphertextRaw) {
      setStatus(dom.commandResult, "Enter the pre-encrypted command bytes as base64.", "error");
      return;
    }
    let ciphertext;
    let nonce;
    try {
      ciphertext = base64ToBytes(ciphertextRaw);
      nonce = base64ToBytes(nonceRaw);
    } catch (_) {
      setStatus(dom.commandResult, "Payload or nonce is not valid base64.", "error");
      return;
    }
    dom.commandSubmit.disabled = true;
    setStatus(dom.commandResult, "Sending command...");
    try {
      const request = encodeSendCommandRequest({
        fromDeviceId: state.deviceId,
        targetDeviceId: target,
        ciphertext,
        nonce,
      });
      const response = await grpcUnary("/kopuzer.v1.RemoteControlService/SendCommand", request);
      const decoded = decodeSendCommandResponse(response);
      if (decoded.delivered) {
        setStatus(dom.commandResult, `Command ${decoded.commandId} delivered.`, "success");
      } else {
        setStatus(
          dom.commandResult,
          `Command ${decoded.commandId} accepted but not delivered (target device is offline).`,
          "warning",
        );
      }
    } catch (error) {
      if (isUnavailableError(error)) {
        setStatus(dom.commandResult, "Remote control service is not available on this server yet.", "warning");
      } else {
        setStatus(dom.commandResult, formatError(error, "Could not send command."), "error");
      }
    } finally {
      dom.commandSubmit.disabled = state.devices.length === 0;
    }
  }

  function renderPublicRooms() {
    clearNode(dom.jamPublicRooms);
    const rooms = state.publicRooms || [];
    if (rooms.length === 0) {
      dom.jamPublicRooms.appendChild(el("li", "room-item empty-item", "No public rooms listed."));
      return;
    }
    for (const room of rooms) {
      const item = el("li", "room-item");
      const info = el("div", "room-info");
      info.appendChild(el("div", "room-name", room.name || "Untitled Jam"));
      const metaParts = [];
      if (room.hostDisplayName) metaParts.push(`Host: ${room.hostDisplayName}`);
      metaParts.push(policyLabel(room.policy));
      if (room.inviteCode) metaParts.push(`Code: ${room.inviteCode}`);
      info.appendChild(el("div", "room-meta", metaParts.join(" | ")));
      item.appendChild(info);
      if (room.inviteCode) {
        const joinButton = el("button", "btn btn-small", "Join");
        joinButton.type = "button";
        joinButton.addEventListener("click", () => joinRoomByInvite(room.inviteCode));
        item.appendChild(joinButton);
      }
      dom.jamPublicRooms.appendChild(item);
    }
  }

  async function loadPublicRooms() {
    try {
      const response = await grpcUnary(
        "/kopuzer.v1.SocialService/ListPublicJamRooms",
        new Uint8Array(0),
      );
      const decoded = decodePublicJamRooms(response);
      state.publicRooms = decoded.rooms;
    } catch (_) {
      state.publicRooms = [];
    }
    renderPublicRooms();
  }

  async function joinRoomByInvite(code) {
    const invite = String(code || "").trim().toUpperCase();
    if (!invite) {
      setStatus(dom.jamLobbyStatus, "Enter an invite code.", "error");
      return;
    }
    setStatus(dom.jamLobbyStatus, "Joining room...");
    dom.jamJoinSubmit.disabled = true;
    try {
      const response = await grpcUnary(
        "/kopuzer.v1.JamService/JoinRoom",
        encodeJoinRoomRequest(invite, state.deviceId),
      );
      const room = decodeJamRoom(response);
      enterRoom(room);
      setStatus(dom.jamLobbyStatus, "");
      dom.jamInviteCode.value = "";
    } catch (error) {
      setStatus(dom.jamLobbyStatus, formatError(error, "Could not join room."), "error");
    } finally {
      dom.jamJoinSubmit.disabled = false;
    }
  }

  async function handleCreateRoom(event) {
    event.preventDefault();
    const name = dom.jamRoomNameInput.value.trim();
    const policy = Number(dom.jamPolicySelect.value) || 1;
    setStatus(dom.jamLobbyStatus, "Creating room...");
    dom.jamCreateSubmit.disabled = true;
    try {
      const response = await grpcUnary(
        "/kopuzer.v1.JamService/CreateRoom",
        encodeCreateRoomRequest(name, policy),
      );
      const room = decodeJamRoom(response);
      enterRoom(room);
      setStatus(dom.jamLobbyStatus, "");
      dom.jamRoomNameInput.value = "";
    } catch (error) {
      setStatus(dom.jamLobbyStatus, formatError(error, "Could not create room."), "error");
    } finally {
      dom.jamCreateSubmit.disabled = false;
    }
  }

  async function handleJoinRoom(event) {
    event.preventDefault();
    await joinRoomByInvite(dom.jamInviteCode.value);
  }

  function stopJamTimers() {
    if (state.jam.pingTimer) {
      window.clearInterval(state.jam.pingTimer);
      state.jam.pingTimer = null;
    }
    if (state.jam.renderTimer) {
      window.clearInterval(state.jam.renderTimer);
      state.jam.renderTimer = null;
    }
    if (state.jam.membersRefreshTimer) {
      window.clearTimeout(state.jam.membersRefreshTimer);
      state.jam.membersRefreshTimer = null;
    }
  }

  function stopJamStream() {
    state.jam.streamToken += 1;
    if (state.jam.controller) {
      try {
        state.jam.controller.abort();
      } catch (_) {
        // Ignore abort errors.
      }
      state.jam.controller = null;
    }
    stopJamTimers();
  }

  function resetJamUi() {
    stopJamStream();
    state.jam.room = null;
    state.jam.playback = null;
    state.jam.members = [];
    state.jam.pendingPings = new Set();
    state.jam.clockRtt = null;
    state.jam.clockOffset = 0;
    if (dom.jamRoomView) dom.jamRoomView.hidden = true;
    if (dom.jamLobby) dom.jamLobby.hidden = false;
    setStatus(dom.jamStatus, "");
    setStatus(dom.jamEnqueueStatus, "");
    if (dom.jamClock) dom.jamClock.textContent = "Clock: syncing";
  }

  function startJamWatch() {
    const room = state.jam.room;
    if (!room) return;
    const controller = new AbortController();
    const token = ++state.jam.streamToken;
    state.jam.controller = controller;
    const request = encodeWatchJamRoomRequest(room.roomId, state.deviceId);
    grpcServerStream("/kopuzer.v1.JamService/WatchJamRoom", request, {
      signal: controller.signal,
      onMessage: (payload) => {
        if (token !== state.jam.streamToken) return;
        let frame;
        try {
          frame = decodeJamServerFrame(payload);
        } catch (error) {
          setStatus(dom.jamStatus, formatError(error, "Malformed Jam frame."), "error");
          return;
        }
        handleJamServerFrame(frame);
      },
    })
      .then(() => {
        if (token !== state.jam.streamToken) return;
        if (state.jam.room) setStatus(dom.jamStatus, "Room stream closed by the server.", "warning");
      })
      .catch((error) => {
        if (token !== state.jam.streamToken) return;
        if (error && error.name === "AbortError") return;
        if (isUnavailableError(error)) {
          setStatus(dom.jamStatus, "Jam stream is not available on this server yet.", "warning");
        } else {
          setStatus(dom.jamStatus, formatError(error, "Jam stream disconnected."), "error");
        }
      });
  }

  function startJamTimers() {
    stopJamTimers();
    state.jam.pingTimer = window.setInterval(() => {
      if (state.jam.room) sendClockPing();
    }, 10000);
    state.jam.renderTimer = window.setInterval(renderJamPosition, 500);
    window.setTimeout(() => {
      if (state.jam.room) sendClockPing();
    }, 600);
  }

  function enterRoom(room) {
    stopJamStream();
    state.jam.room = room;
    state.jam.playback = room.playback || defaultPlayback();
    state.jam.members = room.members || [];
    state.jam.pendingPings = new Set();
    state.jam.clockRtt = null;
    state.jam.clockOffset = 0;
    dom.jamLobby.hidden = true;
    dom.jamRoomView.hidden = false;
    dom.jamSeekMs.value = "0";
    setStatus(dom.jamStatus, "");
    setStatus(dom.jamEnqueueStatus, "");
    refreshJamTrackSelect();
    renderJamRoom();
    startJamWatch();
    startJamTimers();
  }

  async function leaveRoom() {
    const room = state.jam.room;
    if (!room) return;
    let warning = "";
    try {
      await grpcUnary("/kopuzer.v1.JamService/LeaveRoom", encodeLeaveRoomRequest(room.roomId));
    } catch (error) {
      if (!isUnavailableError(error) && !(error instanceof GrpcError && error.unauthenticated)) {
        warning = formatError(error, "Could not notify the server about leaving the room.");
      }
    }
    resetJamUi();
    if (warning) setStatus(dom.jamLobbyStatus, warning, "warning");
    loadPublicRooms();
  }

  async function sendJamFrame(frameBytes) {
    const room = state.jam.room;
    if (!room) throw new GrpcError(9, "Not in a Jam room");
    const request = encodeSendJamFrameRequest(room.roomId, state.deviceId, frameBytes);
    const response = await grpcUnary("/kopuzer.v1.JamService/SendJamFrame", request);
    return decodeJamFrameAck(response);
  }

  async function sendJamCommand(kind, data, statusNode) {
    const target = statusNode || dom.jamStatus;
    try {
      const ack = await sendJamFrame(encodeJamClientFrame(kind, data));
      if (!ack.accepted) {
        setStatus(target, ack.error || "Jam command was rejected.", "error");
        return false;
      }
      setStatus(target, "");
      return true;
    } catch (error) {
      setStatus(target, formatError(error, "Could not send Jam command."), "error");
      return false;
    }
  }

  async function sendSetPlayback(currentIndex, playing, positionMs) {
    const position = Math.max(0, Math.round(Number(positionMs) || 0));
    return sendJamCommand("set_playback", {
      currentIndex: Math.max(0, Number(currentIndex) || 0),
      playing: Boolean(playing),
      positionMs: position,
    });
  }

  function livePlaybackPositionMs(playback) {
    if (!playback) return 0;
    let position = playback.anchorPositionMs || 0;
    if (playback.playing) {
      const serverNow = Date.now() + (state.jam.clockOffset || 0);
      const anchor = playback.anchorServerMs || serverNow;
      position += Math.max(0, serverNow - anchor);
    }
    const queue = playback.queue || [];
    const track = queue[playback.currentIndex || 0];
    if (track && track.durationMs > 0) position = Math.min(position, track.durationMs);
    return Math.max(0, Math.round(position));
  }

  async function handleTogglePlayback() {
    const playback = state.jam.playback || defaultPlayback();
    const queue = playback.queue || [];
    if (queue.length === 0) {
      setStatus(dom.jamStatus, "Queue is empty.", "warning");
      return;
    }
    const playing = !playback.playing;
    const position = livePlaybackPositionMs(playback);
    const index = Math.max(0, Math.min(playback.currentIndex || 0, queue.length - 1));
    if (await sendSetPlayback(index, playing, position)) {
      setStatus(dom.jamStatus, "");
    }
  }

  async function handleSeek(event) {
    event.preventDefault();
    const raw = dom.jamSeekMs.value.trim();
    if (!raw) {
      setStatus(dom.jamStatus, "Enter a seek position in milliseconds.", "error");
      return;
    }
    const positionMs = Number(raw);
    if (!Number.isFinite(positionMs) || positionMs < 0) {
      setStatus(dom.jamStatus, "Enter a valid seek position in milliseconds.", "error");
      return;
    }
    const playback = state.jam.playback || defaultPlayback();
    if (await sendSetPlayback(playback.currentIndex || 0, Boolean(playback.playing), positionMs)) {
      setStatus(dom.jamStatus, "");
    }
  }

  async function removeJamTrack(entryId) {
    if (!entryId) {
      setStatus(dom.jamStatus, "This track has no entry id.", "error");
      return;
    }
    if (await sendJamCommand("remove_track", { entryId })) {
      setStatus(dom.jamStatus, "Track removed.");
    }
  }

  async function handleEnqueue(event) {
    event.preventDefault();
    const choiceIndex = Number(dom.jamTrackSelect.value);
    const choice = state.jamTrackChoices[choiceIndex];
    if (!choice) {
      setStatus(dom.jamEnqueueStatus, "Select a track from the library first.", "error");
      return;
    }
    const track = {
      title: choice.track.title || choice.track.filename || "Untitled",
      artist: choice.track.artist || "",
      album: choice.track.album || "",
      durationMs: choice.track.durationMs || 0,
    };
    const playNext = Boolean(dom.jamPlayNext.checked);
    if (await sendJamCommand("enqueue", { tracks: [track], playNext }, dom.jamEnqueueStatus)) {
      setStatus(dom.jamEnqueueStatus, "Track added to the queue.");
      dom.jamPlayNext.checked = false;
    }
  }

  async function reloadJamLibrary() {
    setStatus(dom.jamEnqueueStatus, "Loading library...");
    const [lockerResult, selfhostResult] = await Promise.all([
      loadTracks("locker", { silent: true }),
      loadTracks("selfhost", { silent: true }),
    ]);
    refreshJamTrackSelect();
    if (lockerResult.ok || selfhostResult.ok) {
      setStatus(dom.jamEnqueueStatus, "Library loaded.");
    } else if (
      (lockerResult.error && isUnavailableError(lockerResult.error)) ||
      (selfhostResult.error && isUnavailableError(selfhostResult.error))
    ) {
      setStatus(dom.jamEnqueueStatus, "Library services are not available on this server yet.", "warning");
    } else if (lockerResult.busy || selfhostResult.busy) {
      setStatus(dom.jamEnqueueStatus, "Library load already in progress.");
    } else {
      setStatus(dom.jamEnqueueStatus, "Could not load library tracks.", "error");
    }
  }

  async function sendClockPing() {
    if (!state.jam.room) return;
    const sent = Date.now();
    state.jam.pendingPings.add(sent);
    if (state.jam.pendingPings.size > 20) {
      const oldest = state.jam.pendingPings.values().next().value;
      state.jam.pendingPings.delete(oldest);
    }
    try {
      const ack = await sendJamFrame(encodeJamClientFrame("clock_ping", { clientSentMs: sent }));
      if (!ack.accepted) state.jam.pendingPings.delete(sent);
      else if (ack.clockPong) handleClockPong(ack.clockPong);
    } catch (_) {
      state.jam.pendingPings.delete(sent);
    }
  }

  function handleClockPong(pong) {
    if (!state.jam.pendingPings.has(pong.clientSentMs)) return;
    state.jam.pendingPings.delete(pong.clientSentMs);
    const received = Date.now();
    const rtt = Math.max(0, received - pong.clientSentMs);
    const offset = ((pong.serverReceivedMs - pong.clientSentMs) + (pong.serverSentMs - received)) / 2;
    if (state.jam.clockRtt === null || rtt <= state.jam.clockRtt) {
      state.jam.clockRtt = rtt;
      state.jam.clockOffset = offset;
    }
    renderJamClock();
  }

  function renderJamClock() {
    if (!dom.jamClock) return;
    if (!state.jam.room) {
      dom.jamClock.textContent = "Clock: syncing";
      return;
    }
    if (state.jam.clockRtt === null) {
      dom.jamClock.textContent = "Clock: syncing...";
      return;
    }
    const sign = state.jam.clockOffset >= 0 ? "+" : "";
    dom.jamClock.textContent = `Clock RTT ${Math.round(state.jam.clockRtt)} ms, offset ${sign}${state.jam.clockOffset.toFixed(1)} ms`;
  }

  function renderJamHeader() {
    const room = state.jam.room;
    if (!room) return;
    dom.jamRoomName.textContent = room.name || "Untitled Jam";
    const code = room.inviteCode || "-";
    dom.jamRoomMeta.textContent = `Invite code ${code} | ${policyLabel(room.policy)}`;
    dom.jamPolicyNote.textContent = policyNote(room.policy);
  }

  function renderJamMembers() {
    clearNode(dom.jamMembers);
    const members = state.jam.members || [];
    if (members.length === 0) {
      dom.jamMembers.appendChild(el("li", "member-item empty-item", "No members connected."));
      return;
    }
    const sorted = members.slice().sort((a, b) => (a.joinedAtUnixMs || 0) - (b.joinedAtUnixMs || 0));
    for (const member of sorted) {
      const item = el("li", "member-item");
      const info = el("div", "member-info");
      const nameLine = el("div", "member-name");
      let name = member.displayName || member.userId || "Member";
      if (state.user && member.userId && member.userId === state.user.userId) {
        name += " (you)";
      }
      nameLine.textContent = name;
      if (member.isHost) nameLine.appendChild(el("span", "badge badge-accent", "Host"));
      info.appendChild(nameLine);
      const metaParts = [];
      if (member.deviceId) metaParts.push(member.deviceId);
      if (member.joinedAtUnixMs) metaParts.push(`Joined ${formatAge(member.joinedAtUnixMs)}`);
      info.appendChild(el("div", "member-meta", metaParts.join(" | ")));
      item.appendChild(info);
      dom.jamMembers.appendChild(item);
    }
  }

  function renderJamPlayback() {
    const playback = state.jam.playback || defaultPlayback();
    const queue = playback.queue || [];
    const track = queue[playback.currentIndex || 0];
    if (queue.length === 0) {
      dom.jamNowPlaying.textContent = "Queue is empty";
    } else if (!track) {
      dom.jamNowPlaying.textContent = "No current track";
    } else {
      const title = track.title || "Untitled";
      dom.jamNowPlaying.textContent = track.artist ? `${title} - ${track.artist}` : title;
    }
    dom.jamTogglePlaying.textContent = playback.playing ? "Pause" : "Play";
    dom.jamTogglePlaying.disabled = queue.length === 0;
    const duration = track && track.durationMs ? Math.floor(track.durationMs) : 0;
    dom.jamSeekMs.max = duration > 0 ? String(duration) : "";
    renderJamPosition();
  }

  function renderJamPosition() {
    if (!dom.jamPosition || !state.jam.room) return;
    const playback = state.jam.playback;
    if (!playback) {
      dom.jamPosition.textContent = "";
      return;
    }
    const queue = playback.queue || [];
    const track = queue[playback.currentIndex || 0];
    const position = livePlaybackPositionMs(playback);
    const duration = track && track.durationMs ? track.durationMs : 0;
    const stateLabel = playback.playing ? "playing" : "paused";
    dom.jamPosition.textContent = `Position ${formatDuration(position)}${duration ? ` / ${formatDuration(duration)}` : ""} (${stateLabel})`;
  }

  function renderJamQueue() {
    clearNode(dom.jamQueue);
    const playback = state.jam.playback || defaultPlayback();
    const queue = playback.queue || [];
    const currentIndex = playback.currentIndex || 0;
    if (queue.length === 0) {
      dom.jamQueue.appendChild(el("li", "queue-item empty-item", "Queue is empty."));
      return;
    }
    queue.forEach((track, index) => {
      const isCurrent = index === currentIndex;
      const item = el("li", isCurrent ? "queue-item current" : "queue-item");
      const info = el("div", "queue-info");
      const titleLine = el("div", "queue-title");
      titleLine.appendChild(el("span", "queue-index", `${index + 1}.`));
      titleLine.appendChild(document.createTextNode(track.title || "Untitled"));
      if (isCurrent) titleLine.appendChild(el("span", "badge badge-accent", playback.playing ? "Playing" : "Current"));
      info.appendChild(titleLine);
      const metaParts = [];
      if (track.artist) metaParts.push(track.artist);
      if (track.album) metaParts.push(track.album);
      if (track.addedByName) metaParts.push(`Added by ${track.addedByName}`);
      if (track.durationMs) metaParts.push(formatDuration(track.durationMs));
      info.appendChild(el("div", "queue-meta", metaParts.join(" | ")));
      item.appendChild(info);
      const removeButton = el("button", "btn btn-small btn-ghost", "Remove");
      removeButton.type = "button";
      removeButton.addEventListener("click", () => removeJamTrack(track.entryId));
      item.appendChild(removeButton);
      dom.jamQueue.appendChild(item);
    });
  }

  function renderJamRoom() {
    if (!state.jam.room) return;
    renderJamHeader();
    renderJamMembers();
    renderJamPlayback();
    renderJamQueue();
    renderJamClock();
  }

  function refreshJamTrackSelect() {
    if (!dom.jamTrackSelect) return;
    const previous = dom.jamTrackSelect.value;
    clearNode(dom.jamTrackSelect);
    state.jamTrackChoices = [];
    for (const source of ["locker", "selfhost"]) {
      const config = LIBRARY_CONFIG[source];
      for (const track of state.tracks[source] || []) {
        const index = state.jamTrackChoices.length;
        state.jamTrackChoices.push({ source, track });
        const option = document.createElement("option");
        option.value = String(index);
        const title = track.title || track.filename || "Untitled";
        const artist = track.artist ? ` - ${track.artist}` : "";
        option.textContent = `${title}${artist} [${config.label}]`;
        dom.jamTrackSelect.appendChild(option);
      }
    }
    if (state.jamTrackChoices.length === 0) {
      const option = document.createElement("option");
      option.value = "";
      option.textContent = "No library tracks loaded";
      dom.jamTrackSelect.appendChild(option);
    } else if (previous && Number(previous) < state.jamTrackChoices.length) {
      dom.jamTrackSelect.value = previous;
    }
    dom.jamEnqueueSubmit.disabled = state.jamTrackChoices.length === 0;
  }

  function upsertMember(member) {
    const key = member.deviceId || member.userId;
    const existingIndex = state.jam.members.findIndex(
      (candidate) => (candidate.deviceId || candidate.userId) === key,
    );
    if (existingIndex >= 0) state.jam.members[existingIndex] = member;
    else state.jam.members.push(member);
  }

  function refreshJamMembersSoon() {
    if (state.jam.membersRefreshTimer) {
      window.clearTimeout(state.jam.membersRefreshTimer);
      state.jam.membersRefreshTimer = null;
    }
    const roomId = state.jam.room && state.jam.room.roomId;
    if (!roomId) return;
    state.jam.membersRefreshTimer = window.setTimeout(async () => {
      state.jam.membersRefreshTimer = null;
      if (!state.jam.room || state.jam.room.roomId !== roomId) return;
      try {
        const response = await grpcUnary("/kopuzer.v1.JamService/GetRoom", encodeGetRoomRequest(roomId));
        const room = decodeJamRoom(response);
        if (state.jam.room && state.jam.room.roomId === roomId) {
          state.jam.room = room;
          state.jam.members = room.members || [];
          if (room.playback) state.jam.playback = room.playback;
          renderJamRoom();
        }
      } catch (_) {
        // Members refresh is best effort.
      }
    }, 250);
  }

  function handleJamServerFrame(frame) {
    switch (frame.type) {
      case "room_snapshot":
        if (!state.jam.room || (frame.room.roomId && frame.room.roomId !== state.jam.room.roomId)) return;
        state.jam.room = frame.room;
        state.jam.playback = frame.room.playback || defaultPlayback();
        state.jam.members = frame.room.members || [];
        renderJamRoom();
        break;
      case "playback_updated":
        if (state.jam.playback && frame.playback.rev < state.jam.playback.rev) return;
        state.jam.playback = frame.playback;
        renderJamPlayback();
        renderJamQueue();
        break;
      case "clock_pong":
        handleClockPong(frame.clockPong);
        break;
      case "member_joined":
        upsertMember(frame.member);
        renderJamMembers();
        break;
      case "member_left":
        state.jam.members = state.jam.members.filter((member) => member.userId !== frame.userId);
        renderJamMembers();
        refreshJamMembersSoon();
        break;
      case "error_message":
        setStatus(dom.jamStatus, frame.message || "Jam error", "error");
        break;
      default:
        break;
    }
  }

  function showTab(tab) {
    state.activeTab = tab;
    const buttons = [
      [dom.tabButtonLibrary, "library"],
      [dom.tabButtonDevices, "devices"],
      [dom.tabButtonJam, "jam"],
    ];
    for (const [button, name] of buttons) {
      const active = name === tab;
      button.classList.toggle("active", active);
      button.setAttribute("aria-selected", active ? "true" : "false");
    }
    dom.tabLibrary.hidden = tab !== "library";
    dom.tabDevices.hidden = tab !== "devices";
    dom.tabJam.hidden = tab !== "jam";
    if (tab === "library") {
      if (!state.libraryLoaded[state.librarySource]) loadTracks(state.librarySource);
      else renderTrackList();
    } else if (tab === "devices") {
      if (!state.devicesLoaded) loadDevices();
    } else if (tab === "jam") {
      loadPublicRooms();
      if (
        !state.libraryLoaded.locker &&
        !state.libraryLoaded.selfhost &&
        !state.libraryLoading.locker &&
        !state.libraryLoading.selfhost
      ) {
        Promise.all([
          loadTracks("locker", { silent: true }),
          loadTracks("selfhost", { silent: true }),
        ]).then(() => refreshJamTrackSelect());
      } else {
        refreshJamTrackSelect();
      }
    }
  }

  function enterApp() {
    hideAuthError();
    dom.authView.hidden = true;
    dom.appView.hidden = false;
    renderSession();
    refreshJamTrackSelect();
    showTab(state.activeTab || "library");
  }

  function bindDom() {
    const ids = {
      sessionBar: "session-bar",
      profileName: "profile-name",
      deviceLabel: "device-label",
      logoutButton: "logout-button",
      authView: "auth-view",
      authTabLogin: "auth-tab-login",
      authTabRegister: "auth-tab-register",
      authForm: "auth-form",
      authEmail: "auth-email",
      authPassword: "auth-password",
      displayNameField: "display-name-field",
      authDisplayName: "auth-display-name",
      authDeviceName: "auth-device-name",
      authError: "auth-error",
      authSubmit: "auth-submit",
      oidcLogin: "oidc-login",
      oidcButton: "oidc-button",
      appView: "app-view",
      tabButtonLibrary: "tab-button-library",
      tabButtonDevices: "tab-button-devices",
      tabButtonJam: "tab-button-jam",
      tabLibrary: "tab-library",
      tabDevices: "tab-devices",
      tabJam: "tab-jam",
      libraryTabLocker: "library-tab-locker",
      libraryTabSelfhost: "library-tab-selfhost",
      libraryRefresh: "library-refresh",
      libraryStatus: "library-status",
      libraryTracks: "library-tracks",
      playerBar: "player-bar",
      nowPlayingTitle: "now-playing-title",
      playerProgress: "player-progress",
      audioPlayer: "audio-player",
      stopPlayback: "stop-playback",
      devicesRefresh: "devices-refresh",
      devicesStatus: "devices-status",
      devicesList: "devices-list",
      commandForm: "command-form",
      commandTarget: "command-target",
      commandCiphertext: "command-ciphertext",
      commandNonce: "command-nonce",
      commandResult: "command-result",
      commandSubmit: "command-submit",
      jamLobby: "jam-lobby",
      jamCreateForm: "jam-create-form",
      jamRoomNameInput: "jam-room-name-input",
      jamPolicySelect: "jam-policy-select",
      jamCreateSubmit: "jam-create-submit",
      jamJoinForm: "jam-join-form",
      jamInviteCode: "jam-invite-code",
      jamJoinSubmit: "jam-join-submit",
      jamLobbyStatus: "jam-lobby-status",
      jamPublicRefresh: "jam-public-refresh",
      jamPublicRooms: "jam-public-rooms",
      jamRoomView: "jam-room-view",
      jamRoomName: "jam-room-name",
      jamRoomMeta: "jam-room-meta",
      jamLeave: "jam-leave",
      jamStatus: "jam-status",
      jamClock: "jam-clock",
      jamMembers: "jam-members",
      jamNowPlaying: "jam-now-playing",
      jamPosition: "jam-position",
      jamTogglePlaying: "jam-toggle-playing",
      jamPolicyNote: "jam-policy-note",
      jamSeekForm: "jam-seek-form",
      jamSeekMs: "jam-seek-ms",
      jamQueue: "jam-queue",
      jamEnqueueForm: "jam-enqueue-form",
      jamTrackSelect: "jam-track-select",
      jamPlayNext: "jam-play-next",
      jamEnqueueStatus: "jam-enqueue-status",
      jamLibraryRefresh: "jam-library-refresh",
      jamEnqueueSubmit: "jam-enqueue-submit",
    };
    for (const [key, id] of Object.entries(ids)) {
      dom[key] = document.getElementById(id);
    }
  }

  function bindEvents() {
    dom.authTabLogin.addEventListener("click", () => setAuthMode("login"));
    dom.authTabRegister.addEventListener("click", () => setAuthMode("register"));
    dom.authForm.addEventListener("submit", handleAuthSubmit);
    dom.logoutButton.addEventListener("click", handleLogout);

    dom.tabButtonLibrary.addEventListener("click", () => showTab("library"));
    dom.tabButtonDevices.addEventListener("click", () => showTab("devices"));
    dom.tabButtonJam.addEventListener("click", () => showTab("jam"));

    dom.libraryTabLocker.addEventListener("click", () => setLibrarySource("locker"));
    dom.libraryTabSelfhost.addEventListener("click", () => setLibrarySource("selfhost"));
    dom.libraryRefresh.addEventListener("click", () => {
      loadTracks(state.librarySource);
    });
    dom.stopPlayback.addEventListener("click", () => stopPlayback());
    dom.audioPlayer.addEventListener("ended", () => {
      if (state.playback.objectUrl) setStatus(dom.playerProgress, "Finished.");
    });

    dom.oidcButton.addEventListener("click", handleOidcStart);
    dom.devicesRefresh.addEventListener("click", loadDevices);
    dom.commandForm.addEventListener("submit", handleSendCommand);

    dom.jamCreateForm.addEventListener("submit", handleCreateRoom);
    dom.jamJoinForm.addEventListener("submit", handleJoinRoom);
    dom.jamLeave.addEventListener("click", leaveRoom);
    dom.jamPublicRefresh.addEventListener("click", loadPublicRooms);
    dom.jamTogglePlaying.addEventListener("click", handleTogglePlayback);
    dom.jamSeekForm.addEventListener("submit", handleSeek);
    dom.jamEnqueueForm.addEventListener("submit", handleEnqueue);
    dom.jamLibraryRefresh.addEventListener("click", reloadJamLibrary);

    window.addEventListener("beforeunload", () => {
      stopJamStream();
      if (state.playback.controller) {
        try {
          state.playback.controller.abort();
        } catch (_) {
          // Ignore abort errors during unload.
        }
      }
    });
  }

  async function init() {
    bindDom();
    bindEvents();
    refreshJamTrackSelect();
    loadSession();
    renderSession();
    showOidcButton();
    if (await completeOidcRedirect()) return;
    if (state.accessToken || state.refreshToken) {
      await restoreSession();
    } else {
      showAuthView();
    }
  }

  document.addEventListener("DOMContentLoaded", init);
})();
