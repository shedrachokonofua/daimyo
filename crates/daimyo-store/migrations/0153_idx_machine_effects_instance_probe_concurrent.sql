-- no-transaction
-- Partial index for supervision::health min(probe_at) per instance.
CREATE INDEX CONCURRENTLY IF NOT EXISTS machine_effects_instance_probe
    ON machine_effects (instance_id, probe_at)
    WHERE probe_at IS NOT NULL;
