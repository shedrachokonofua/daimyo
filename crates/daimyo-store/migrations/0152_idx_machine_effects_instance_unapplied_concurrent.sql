-- no-transaction
-- Partial index for machines::unapplied_effects (status <> 'applied' ordered by id).
CREATE INDEX CONCURRENTLY IF NOT EXISTS machine_effects_instance_unapplied
    ON machine_effects (instance_id, id)
    WHERE status <> 'applied';
