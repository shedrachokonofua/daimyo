-- no-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_sessions_grant_revoking
    ON sessions (grant_revoked_at)
    WHERE grant_drain_state = 'revoking';
