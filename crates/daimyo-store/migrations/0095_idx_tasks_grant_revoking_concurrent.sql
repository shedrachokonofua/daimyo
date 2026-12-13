-- no-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_tasks_grant_revoking
    ON tasks (grant_revoked_at)
    WHERE grant_drain_state = 'revoking';
