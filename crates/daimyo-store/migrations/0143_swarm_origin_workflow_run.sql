-- Before this migration only the current owner is known. Do not guess
-- which run in a continuation chain actually created the swarm.
ALTER TABLE swarms ADD COLUMN origin_workflow_run_id text REFERENCES workflow_runs(id);
UPDATE swarms SET origin_workflow_run_id = owner_run_id WHERE owner_run_id IS NOT NULL;

-- Both old and new servers insert the swarm and then attach ownership in
-- the same transaction. Also cover direct inserts with an owner.
CREATE FUNCTION pin_swarm_origin() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE' AND OLD.origin_workflow_run_id IS NOT NULL THEN
        IF NEW.origin_workflow_run_id IS DISTINCT FROM OLD.origin_workflow_run_id THEN
            RAISE EXCEPTION 'swarm origin is immutable' USING ERRCODE = '23514';
        END IF;
    ELSE
        IF NEW.origin_workflow_run_id IS NOT NULL
           AND NEW.origin_workflow_run_id IS DISTINCT FROM NEW.owner_run_id THEN
            RAISE EXCEPTION 'swarm origin must match the first owner' USING ERRCODE = '23514';
        END IF;
        NEW.origin_workflow_run_id := NEW.owner_run_id;
    END IF;
    RETURN NEW;
END
$$;

CREATE TRIGGER pin_swarm_origin
BEFORE INSERT OR UPDATE OF owner_run_id, origin_workflow_run_id ON swarms
FOR EACH ROW EXECUTE FUNCTION pin_swarm_origin();
