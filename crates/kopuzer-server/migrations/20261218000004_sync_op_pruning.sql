ALTER TABLE sync_snapshots
    ADD COLUMN IF NOT EXISTS namespaces TEXT[] NOT NULL DEFAULT '{}';

CREATE INDEX IF NOT EXISTS idx_sync_ops_user_namespace_seq
    ON sync_ops (user_id, namespace, server_seq);

-- Highest server_seq pruned per (user, namespace). A cursor below it would
-- skip ops that no longer exist, so PullOps and WatchOps reject it.
CREATE TABLE IF NOT EXISTS sync_prune_marks (
    user_id UUID NOT NULL REFERENCES users(id) ON DELETE CASCADE,
    namespace TEXT NOT NULL,
    pruned_through BIGINT NOT NULL,
    PRIMARY KEY (user_id, namespace)
);
