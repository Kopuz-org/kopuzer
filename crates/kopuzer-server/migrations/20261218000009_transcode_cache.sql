CREATE TABLE IF NOT EXISTS transcode_cache (
    blob_hash TEXT NOT NULL REFERENCES locker_blobs(hash) ON DELETE CASCADE,
    quality SMALLINT NOT NULL,
    object_key TEXT NOT NULL,
    size_bytes BIGINT NOT NULL CHECK (size_bytes >= 0),
    content_type TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    last_accessed_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (blob_hash, quality)
);

CREATE INDEX IF NOT EXISTS idx_transcode_cache_last_accessed_at
    ON transcode_cache (last_accessed_at);
