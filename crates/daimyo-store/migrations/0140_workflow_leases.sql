-- Keep holder_instance non-null for mixed-version readers. The two kinds
-- of owner have independent cascading FKs and disjoint identities.
ALTER TABLE leases
    ADD COLUMN holder_run_id text REFERENCES workflow_runs(id) ON DELETE CASCADE,
    ADD COLUMN holder_machine_id text GENERATED ALWAYS AS
        (CASE WHEN holder_run_id IS NULL THEN holder_instance END) STORED
        REFERENCES machine_instances(id) ON DELETE CASCADE,
    ADD CONSTRAINT workflow_lease_owner CHECK (holder_run_id IS NULL OR
        (holder_instance = 'workflow:' || holder_run_id AND scope_kind = 'project'
         AND release_on = 'run' AND ttl_secs IS NULL)),
    DROP CONSTRAINT leases_holder_instance_fkey;
CREATE INDEX leases_machine_owner ON leases(holder_machine_id);
CREATE INDEX leases_workflow_owner ON leases(holder_run_id) WHERE holder_run_id IS NOT NULL;

-- A closing workflow cannot call the machine pump. Record the released
-- scopes transactionally so its waiters can be promoted after a restart.
CREATE TABLE workflow_lease_releases (
    lease_id text PRIMARY KEY,
    org_id text NOT NULL,
    project text NOT NULL
);
ALTER TABLE workflow_lease_releases ENABLE ROW LEVEL SECURITY;
CREATE POLICY workflow_lease_release_org ON workflow_lease_releases
    USING (org_id = current_setting('app.org_id', true));
GRANT SELECT, INSERT, UPDATE, DELETE ON workflow_lease_releases TO daimyo_engine;
GRANT INSERT ON workflow_lease_releases TO daimyo_api;

CREATE FUNCTION queue_workflow_lease_release() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO workflow_lease_releases VALUES (OLD.id, OLD.org_id, OLD.scope_id);
    RETURN NULL;
END $$;
CREATE TRIGGER queue_workflow_lease_release AFTER DELETE ON leases
    FOR EACH ROW WHEN (OLD.holder_run_id IS NOT NULL)
    EXECUTE FUNCTION queue_workflow_lease_release();

CREATE FUNCTION release_workflow_leases() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM leases WHERE holder_run_id = NEW.id;
    RETURN NULL;
END $$;
CREATE TRIGGER release_workflow_leases AFTER UPDATE OF state ON workflow_runs
    FOR EACH ROW WHEN (NEW.state NOT IN ('pending','running') AND OLD.state IS DISTINCT FROM NEW.state)
    EXECUTE FUNCTION release_workflow_leases();
