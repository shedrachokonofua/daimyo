-- no-transaction
-- Partial index for swarm_persistence::activity pending signal count and oldest timestamp.
CREATE INDEX CONCURRENTLY IF NOT EXISTS machine_inbox_instance_pending_signals
    ON machine_inbox (instance_id, created_at)
    WHERE status = 'pending' AND kind = 'signal';
