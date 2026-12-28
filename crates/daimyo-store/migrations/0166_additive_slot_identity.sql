ALTER TABLE swarm_sandbox_slots ADD COLUMN marker_binding bigint;

-- Old servers do not name marker_binding. Release retries change generation
-- but keep the same holder and must still check the original binding.
CREATE FUNCTION clear_slot_identity() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NOT NEW.prepared OR NEW.session_id IS DISTINCT FROM OLD.session_id OR NEW.state = 'free' THEN
        NEW.marker_binding := NULL;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER clear_slot_identity BEFORE UPDATE ON swarm_sandbox_slots
    FOR EACH ROW EXECUTE FUNCTION clear_slot_identity();

CREATE TABLE swarm_workspace_losses (
    swarm_id text NOT NULL REFERENCES swarms(id) ON DELETE CASCADE,
    session_id text NOT NULL,
    org_id text NOT NULL,
    version uuid NOT NULL DEFAULT gen_random_uuid(),
    restored boolean,
    PRIMARY KEY (swarm_id, session_id)
);
ALTER TABLE swarm_workspace_losses ENABLE ROW LEVEL SECURITY;
CREATE POLICY swarm_workspace_losses_org ON swarm_workspace_losses
    USING (org_id = current_setting('app.org_id', true));
GRANT SELECT, INSERT, UPDATE, DELETE ON swarm_workspace_losses TO daimyo_api, daimyo_engine;
