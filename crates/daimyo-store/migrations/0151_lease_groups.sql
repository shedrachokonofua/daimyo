-- Lease groups the Org owns (`Org.spec.leaseGroups`): places given out by
-- priority, fairness and age, to agent turns and to apps by their own key
-- (docs/specs/2026-12-23-lease-groups-design.md).
--
-- Additive for a server from before it: such a server never asks for a
-- `scope_kind = 'group'` row and never writes the new columns.

-- Every lock this file needs on a table the servers use, before anything
-- changes. A server holds a run's row while it reads the run's task on a second
-- connection, so a migration that held `tasks` and waited for `workflow_runs`
-- would wait for itself until its lock timeout. So a try waits at most 100 ms
-- for each of the six, 0.6 s in all, which is below the 1 s after which
-- PostgreSQL cancels a statement of a cycle; then it lets go of all of them.
DO $$
DECLARE
    give_up timestamptz := clock_timestamp() + interval '2 minutes';
    before text := current_setting('lock_timeout');
BEGIN
    PERFORM set_config('lock_timeout', '100ms', true);
    LOOP
        BEGIN
            LOCK TABLE workflow_runs IN ACCESS EXCLUSIVE MODE;
            LOCK TABLE workflow_steps IN SHARE MODE;
            LOCK TABLE swarms, machine_instances, tasks, leases IN ACCESS EXCLUSIVE MODE;
            EXIT;
        EXCEPTION WHEN lock_not_available OR deadlock_detected THEN
            IF clock_timestamp() > give_up THEN RAISE; END IF;
        END;
        PERFORM pg_sleep(0.2);
    END LOOP;
    PERFORM set_config('lock_timeout', before, true);
END $$;

ALTER TABLE leases
    DROP CONSTRAINT leases_scope_kind_check,
    ADD CONSTRAINT leases_scope_kind_check
        CHECK (scope_kind IN ('org', 'project', 'swarm', 'group')),
    -- The turn that holds or waits for the place; it goes with the turn.
    ADD COLUMN holder_task_id text REFERENCES tasks(id) ON DELETE CASCADE,
    -- Or the key by which an app of `project` asked.
    ADD COLUMN holder_key text,
    ADD COLUMN project text,
    ADD COLUMN priority smallint NOT NULL DEFAULT 3 CHECK (priority BETWEEN 1 AND 5),
    ADD COLUMN fairness_key text NOT NULL DEFAULT '',
    -- When the work began: its place in the line among equals.
    ADD COLUMN since timestamptz NOT NULL DEFAULT now(),
    -- `resting`: its app gave the place back for a while, or lost it, and may
    -- take it again at once to go on with the same work.
    DROP CONSTRAINT leases_status_check,
    ADD CONSTRAINT leases_status_check CHECK (status IN ('held', 'waiting')
        OR (status = 'resting' AND holder_key IS NOT NULL)),
    -- When the turn took up its grant. Its time limits were moved then.
    ADD COLUMN begun_at timestamptz,
    -- New with every ask and handover, so a late call about an earlier one
    -- cannot touch this one.
    ADD COLUMN number bigint,
    -- The app's place ends with this run (or its last continuation) or swarm.
    -- Without either it ends at `expires_at`.
    ADD COLUMN follows_run text,
    ADD COLUMN follows_swarm text,
    -- Why it ends at `expires_at`, when its app did not ask for that.
    ADD COLUMN ends text,
    -- The run to signal the grant to, until it was told.
    ADD COLUMN wake jsonb,
    ADD CONSTRAINT group_lease_owner CHECK (
        num_nonnulls(holder_task_id, holder_key, holder_run_id) <= 1
        AND (holder_key IS NULL) = (number IS NULL)
        AND num_nonnulls(follows_run, follows_swarm) <= 1
        AND (scope_kind = 'group') = (num_nonnulls(holder_task_id, holder_key) = 1));

-- The same column with the new kinds of owner left out of its foreign key.
ALTER TABLE leases DROP COLUMN holder_machine_id;
ALTER TABLE leases
    ADD COLUMN holder_machine_id text GENERATED ALWAYS AS
        (CASE WHEN num_nonnulls(holder_run_id, holder_task_id, holder_key) = 0
              THEN holder_instance END) STORED
        REFERENCES machine_instances(id) ON DELETE CASCADE;
CREATE INDEX leases_machine_owner ON leases(holder_machine_id);
CREATE UNIQUE INDEX leases_turn_owner ON leases(holder_task_id) WHERE holder_task_id IS NOT NULL;
CREATE INDEX leases_untold ON leases(id) WHERE wake IS NOT NULL AND status = 'held';
CREATE INDEX leases_follows_run ON leases(follows_run) WHERE follows_run IS NOT NULL;
CREATE INDEX leases_follows_swarm ON leases(follows_swarm) WHERE follows_swarm IS NOT NULL;
CREATE SEQUENCE lease_place_numbers;
GRANT USAGE ON SEQUENCE lease_place_numbers TO daimyo_engine;

-- When each fairness key last got a place, for the order between keys. The
-- filler removes rows older than the group's `overdueAfter`.
CREATE TABLE lease_group_keys (
    org_id text NOT NULL,
    group_name text NOT NULL,
    fairness_key text NOT NULL,
    last_token bigint NOT NULL,
    granted_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, group_name, fairness_key)
);
ALTER TABLE lease_group_keys ENABLE ROW LEVEL SECURITY;
CREATE POLICY lease_group_keys_org ON lease_group_keys
    USING (org_id = current_setting('app.org_id', true));
GRANT SELECT, INSERT, UPDATE, DELETE ON lease_group_keys TO daimyo_engine;

-- Null: inherited, and 3 when nothing above says otherwise.
ALTER TABLE tasks ADD COLUMN priority smallint, ADD COLUMN fairness_key text;
ALTER TABLE swarms ADD COLUMN priority smallint, ADD COLUMN fairness_key text;
ALTER TABLE workflow_runs ADD COLUMN priority smallint, ADD COLUMN fairness_key text;

-- What a swarm's turns inherit from the place that ends with it.
CREATE VIEW swarm_place_ranks WITH (security_invoker = true) AS
    SELECT DISTINCT ON (follows_swarm) follows_swarm AS swarm_id, priority,
           COALESCE(NULLIF(fairness_key, ''), holder_key) AS key
    FROM leases WHERE follows_swarm IS NOT NULL
    ORDER BY follows_swarm, number DESC;
GRANT SELECT ON swarm_place_ranks TO daimyo_engine;

-- The step a turn runs for: its timeout moves with the turn's wait.
CREATE INDEX workflow_steps_running_task ON workflow_steps(task_id)
    WHERE state = 'running' AND task_id IS NOT NULL;

-- Whichever statement frees a place, the filler hears of it on commit.
CREATE FUNCTION lease_place_freed() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM daimyo_mark_wake('w:lease-groups');
    RETURN NULL;
END $$;
CREATE TRIGGER lease_place_freed AFTER DELETE ON leases
    FOR EACH ROW WHEN (OLD.scope_kind = 'group') EXECUTE FUNCTION lease_place_freed();

-- A turn's place ends in the statement that ends the turn.
CREATE FUNCTION release_turn_place() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    DELETE FROM leases WHERE holder_task_id = NEW.id;
    RETURN NULL;
END $$;
CREATE TRIGGER release_turn_place AFTER UPDATE OF ended_at ON tasks
    FOR EACH ROW WHEN (OLD.ended_at IS NULL AND NEW.ended_at IS NOT NULL)
    EXECUTE FUNCTION release_turn_place();

-- An app's place ends with the run or swarm it follows. The filler removes it
-- and writes the event, so every end that the app did not ask for has one.
CREATE FUNCTION end_followed_place() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    successor text;
BEGIN
    IF TG_TABLE_NAME = 'workflow_runs' THEN
        IF TG_OP = 'UPDATE' AND NEW.state = 'continued' THEN
            successor := NEW.successor_run_id;
            UPDATE leases SET follows_run = successor WHERE follows_run = OLD.id;
            RETURN NULL;
        END IF;
        UPDATE leases SET follows_run = NULL, ends = 'run_ended',
            expires_at = now() + CASE WHEN status = 'resting' THEN interval '7 days'
                                      ELSE interval '0' END
        WHERE follows_run = OLD.id;
    ELSE
        UPDATE leases SET follows_swarm = NULL, ends = 'swarm_closed',
            expires_at = now() + CASE WHEN status = 'resting' THEN interval '7 days'
                                      ELSE interval '0' END
        WHERE follows_swarm = OLD.id;
    END IF;
    IF FOUND THEN
        PERFORM daimyo_mark_wake('w:lease-groups');
    END IF;
    RETURN NULL;
END $$;
CREATE TRIGGER end_followed_place AFTER UPDATE OF state ON swarms
    FOR EACH ROW WHEN (NEW.state = 'closed' AND OLD.state <> 'closed')
    EXECUTE FUNCTION end_followed_place();
CREATE TRIGGER end_followed_place AFTER UPDATE OF state ON workflow_runs
    FOR EACH ROW WHEN (NEW.state NOT IN ('pending', 'running')
                       AND OLD.state IN ('pending', 'running'))
    EXECUTE FUNCTION end_followed_place();
CREATE TRIGGER end_deleted_place AFTER DELETE ON swarms
    FOR EACH ROW EXECUTE FUNCTION end_followed_place();
CREATE TRIGGER end_deleted_place AFTER DELETE ON workflow_runs
    FOR EACH ROW EXECUTE FUNCTION end_followed_place();
