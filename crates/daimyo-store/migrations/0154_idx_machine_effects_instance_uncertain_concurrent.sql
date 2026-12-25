-- no-transaction
-- Partial index for swarm_persistence::activity uncertain_effects count per instance.
CREATE INDEX CONCURRENTLY IF NOT EXISTS machine_effects_instance_uncertain
    ON machine_effects (instance_id)
    WHERE uncertain;
