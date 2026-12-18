ALTER TABLE sync_snapshots
    ADD COLUMN IF NOT EXISTS namespaces TEXT[] NOT NULL DEFAULT '{}';

CREATE INDEX IF NOT EXISTS idx_sync_ops_user_namespace_seq
    ON sync_ops (user_id, namespace, server_seq);
