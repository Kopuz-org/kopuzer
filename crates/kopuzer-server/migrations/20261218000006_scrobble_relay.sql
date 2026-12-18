CREATE TABLE IF NOT EXISTS scrobble_settings (
    user_id UUID PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
    enabled BOOLEAN NOT NULL DEFAULT FALSE,
    lastfm_enabled BOOLEAN NOT NULL DEFAULT FALSE,
    listenbrainz_enabled BOOLEAN NOT NULL DEFAULT FALSE,
    lastfm_username TEXT NOT NULL DEFAULT '',
    lastfm_session_key TEXT NOT NULL DEFAULT '',
    listenbrainz_username TEXT NOT NULL DEFAULT '',
    listenbrainz_token TEXT NOT NULL DEFAULT '',
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS scrobble_queue (
    id UUID PRIMARY KEY,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    service TEXT NOT NULL CHECK (service IN ('lastfm', 'listenbrainz')),
    client_id TEXT NOT NULL DEFAULT '',
    artist TEXT NOT NULL,
    track TEXT NOT NULL,
    album TEXT NOT NULL DEFAULT '',
    album_artist TEXT NOT NULL DEFAULT '',
    played_at_unix_ms BIGINT NOT NULL,
    duration_ms BIGINT NOT NULL,
    musicbrainz_recording_id TEXT NOT NULL DEFAULT '',
    isrc TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'sent', 'failed')),
    attempts INTEGER NOT NULL DEFAULT 0,
    last_error TEXT NOT NULL DEFAULT '',
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    sent_at TIMESTAMPTZ
);

CREATE UNIQUE INDEX IF NOT EXISTS idx_scrobble_queue_dedup
    ON scrobble_queue (user_id, service, client_id)
    WHERE client_id <> '';

CREATE INDEX IF NOT EXISTS idx_scrobble_queue_due
    ON scrobble_queue (status, next_attempt_at);

CREATE INDEX IF NOT EXISTS idx_scrobble_queue_user_created
    ON scrobble_queue (user_id, created_at DESC);
