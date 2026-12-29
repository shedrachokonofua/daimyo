-- no-transaction
-- A completed run may retain its flag or lease. Only active candidates
-- participate in the wake deadline and the ordered SKIP LOCKED claim.
CREATE INDEX CONCURRENTLY IF NOT EXISTS workflow_runs_advance_candidates
    ON workflow_runs (id)
    WHERE state IN ('pending', 'running') AND (needs_advance OR lease_expires_at IS NOT NULL);
