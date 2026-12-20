-- Keep machine and workflow release policies disjoint. Existing writers
-- continue to insert run-scoped leases with the original owner shape.
ALTER TABLE leases
    DROP CONSTRAINT leases_release_on_check,
    DROP CONSTRAINT workflow_lease_owner,
    ADD CONSTRAINT leases_release_on_check CHECK (
        CASE WHEN holder_run_id IS NULL
             THEN release_on IN ('turn', 'state', 'run')
             ELSE release_on IN ('run', 'chain') END),
    ADD CONSTRAINT workflow_lease_owner CHECK (holder_run_id IS NULL OR
        (holder_instance = 'workflow:' || holder_run_id AND scope_kind = 'project'
         AND ttl_secs IS NULL));

-- continuation::handoff inserts the successor before changing the predecessor
-- state. Transfer in that statement, even when an older replica performs it.
-- UPDATE preserves the grant and cannot fire queue_workflow_lease_release.
CREATE OR REPLACE FUNCTION release_workflow_leases() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state = 'continued' AND EXISTS (
        SELECT FROM leases WHERE holder_run_id = NEW.id AND release_on = 'chain'
    ) THEN
        PERFORM FROM workflow_runs n
        WHERE n.id = NEW.successor_run_id AND n.id <> NEW.id
          AND n.org_id = NEW.org_id AND n.project = NEW.project
          AND n.workflow = NEW.workflow AND n.principal = NEW.principal
          AND n.state = 'pending'
        FOR SHARE;
        IF NOT FOUND THEN
            RAISE EXCEPTION 'chain lease requires a live workflow successor';
        END IF;
        UPDATE leases SET holder_run_id = NEW.successor_run_id,
                          holder_instance = 'workflow:' || NEW.successor_run_id
        WHERE holder_run_id = NEW.id AND release_on = 'chain';
    END IF;
    DELETE FROM leases WHERE holder_run_id = NEW.id
        AND (NEW.state <> 'continued' OR release_on = 'run');
    RETURN NULL;
END $$;
