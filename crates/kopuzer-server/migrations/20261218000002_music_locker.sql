CREATE TABLE IF NOT EXISTS locker_blobs (
    hash TEXT PRIMARY KEY,
    object_key TEXT NOT NULL,
    size_bytes BIGINT NOT NULL CHECK (size_bytes >= 0),
    ref_count BIGINT NOT NULL DEFAULT 0 CHECK (ref_count >= 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS locker_tracks (
    id UUID PRIMARY KEY,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    blob_hash TEXT NOT NULL REFERENCES locker_blobs(hash),
    filename TEXT NOT NULL,
    title TEXT NOT NULL,
    artist TEXT NOT NULL DEFAULT '',
    album TEXT NOT NULL DEFAULT '',
    content_type TEXT NOT NULL,
    size_bytes BIGINT NOT NULL CHECK (size_bytes >= 0),
    sha256 TEXT NOT NULL,
    track_number INTEGER NOT NULL DEFAULT 0,
    explicit BOOLEAN NOT NULL DEFAULT FALSE,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_locker_tracks_user_created
    ON locker_tracks (user_id, created_at DESC, id DESC);

CREATE INDEX IF NOT EXISTS idx_locker_tracks_blob_hash
    ON locker_tracks (blob_hash);
