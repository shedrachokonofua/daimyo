-- no-transaction
-- Partial index for supervision::health incomplete boardItems lookup per swarm/session.
CREATE INDEX CONCURRENTLY IF NOT EXISTS board_items_swarm_incomplete
    ON board_items (swarm_id, id)
    WHERE completion IS NULL;
