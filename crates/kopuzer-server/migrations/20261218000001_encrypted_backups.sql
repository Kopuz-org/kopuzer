CREATE TABLE IF NOT EXISTS encrypted_backups (
    id UUID PRIMARY KEY,
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    device_id TEXT NOT NULL,
    label TEXT NOT NULL DEFAULT '',
    schema_version INTEGER NOT NULL DEFAULT 1,
    ciphertext BYTEA NOT NULL,
    nonce BYTEA NOT NULL,
    key_version INTEGER NOT NULL DEFAULT 1,
    size_bytes BIGINT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_encrypted_backups_user_device_created
    ON encrypted_backups (user_id, device_id, created_at DESC);

CREATE INDEX IF NOT EXISTS idx_encrypted_backups_user_created
    ON encrypted_backups (user_id, created_at DESC);
