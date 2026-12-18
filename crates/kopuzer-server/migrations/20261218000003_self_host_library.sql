CREATE TABLE IF NOT EXISTS library_tracks (
    id UUID PRIMARY KEY,
    relative_path TEXT NOT NULL UNIQUE,
    title TEXT NOT NULL DEFAULT '',
    artist TEXT NOT NULL DEFAULT '',
    album TEXT NOT NULL DEFAULT '',
    track_number INTEGER NOT NULL DEFAULT 0,
    duration_ms BIGINT NOT NULL DEFAULT 0,
    size_bytes BIGINT NOT NULL,
    content_type TEXT NOT NULL,
    explicit BOOLEAN NOT NULL DEFAULT FALSE,
    mtime_unix_ms BIGINT NOT NULL,
    available BOOLEAN NOT NULL DEFAULT TRUE,
    scanned_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_library_tracks_available_title
    ON library_tracks (available, title);

CREATE INDEX IF NOT EXISTS idx_library_tracks_available_artist
    ON library_tracks (available, artist);
