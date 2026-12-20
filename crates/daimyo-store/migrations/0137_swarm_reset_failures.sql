-- Generation fences workers and spans many tenants. Only a failed reset
-- after the final workspace sync contributes to this release's budget.
ALTER TABLE swarm_sandbox_slots
    ADD COLUMN reset_failures integer NOT NULL DEFAULT 0
    CHECK (reset_failures >= 0 AND (state = 'releasing' OR reset_failures = 0));

-- Older replicas retry and finish releases without checking the budget.
-- Preserve the drain marker until pod deletion, even after a rollback.
-- Keep the threshold in sync with swarm_sandbox_slots::RESET_FAILURE_LIMIT.
CREATE FUNCTION fence_swarm_slot_reset() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.reset_failures >= 3 THEN RETURN NULL; END IF;
    IF NEW.state <> 'releasing' THEN NEW.reset_failures := 0; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER fence_swarm_slot_reset
    BEFORE UPDATE ON swarm_sandbox_slots
    FOR EACH ROW EXECUTE FUNCTION fence_swarm_slot_reset();
