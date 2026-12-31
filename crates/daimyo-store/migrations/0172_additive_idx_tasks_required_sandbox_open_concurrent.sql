-- no-transaction
-- Fast lookup of open turns holding a swarm sandbox slot for a required pod UID.
CREATE INDEX CONCURRENTLY IF NOT EXISTS tasks_required_sandbox_open_idx
    ON tasks (session_id, required_sandbox_pod_uid)
    WHERE required_sandbox_pod_uid IS NOT NULL AND ended_at IS NULL;
