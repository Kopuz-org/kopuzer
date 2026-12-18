CREATE TABLE IF NOT EXISTS social_privacy_settings (
    user_id UUID PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
    discoverable BOOLEAN NOT NULL DEFAULT FALSE,
    share_now_playing BOOLEAN NOT NULL DEFAULT FALSE,
    allow_friend_requests BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_social_privacy_discoverable
    ON social_privacy_settings (user_id)
    WHERE discoverable = TRUE;

CREATE TABLE IF NOT EXISTS friendships (
    user_low UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    user_high UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    requested_by UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'accepted')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    responded_at TIMESTAMPTZ,
    PRIMARY KEY (user_low, user_high),
    CHECK (user_low < user_high)
);

CREATE INDEX IF NOT EXISTS idx_friendships_user_high
    ON friendships (user_high);

CREATE INDEX IF NOT EXISTS idx_friendships_pending_requested_by
    ON friendships (requested_by)
    WHERE status = 'pending';

CREATE TABLE IF NOT EXISTS social_now_playing (
    user_id UUID PRIMARY KEY REFERENCES users(id) ON DELETE CASCADE,
    source TEXT NOT NULL DEFAULT '',
    track_key TEXT NOT NULL DEFAULT '',
    title TEXT NOT NULL DEFAULT '',
    artist TEXT NOT NULL DEFAULT '',
    album TEXT NOT NULL DEFAULT '',
    position_ms BIGINT NOT NULL DEFAULT 0,
    playing BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_social_now_playing_updated_at
    ON social_now_playing (updated_at);

CREATE TABLE IF NOT EXISTS playlist_shares (
    token TEXT PRIMARY KEY,
    owner_user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    title TEXT NOT NULL,
    ciphertext BYTEA NOT NULL,
    nonce BYTEA NOT NULL DEFAULT '\x'::BYTEA,
    key_version INTEGER NOT NULL DEFAULT 1,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    expires_at TIMESTAMPTZ NOT NULL,
    revoked_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_playlist_shares_owner
    ON playlist_shares (owner_user_id);

CREATE INDEX IF NOT EXISTS idx_playlist_shares_expires_at
    ON playlist_shares (expires_at);

ALTER TABLE jam_rooms
    ADD COLUMN IF NOT EXISTS is_public BOOLEAN NOT NULL DEFAULT FALSE;

CREATE INDEX IF NOT EXISTS idx_jam_rooms_public_created
    ON jam_rooms (created_at DESC)
    WHERE is_public = TRUE;
