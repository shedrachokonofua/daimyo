-- no-transaction
-- Partial index for swarms.expires_at max(ended_at) lookup over a swarm's tasks.
CREATE INDEX CONCURRENTLY IF NOT EXISTS tasks_swarm_ended_at
    ON tasks (swarm_id, ended_at)
    WHERE swarm_id IS NOT NULL;
