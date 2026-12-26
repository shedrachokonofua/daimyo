-- Exclude agent place queue wait from machine state deadlines, record queue
-- metadata for turnEnded, and support no_place expiry.
--
-- Additive for older servers during rolling deploys: every new column is
-- nullable or has a safe default, and older servers never read them.
-- Uses the same lock order and bounded retry loop as migrations 0151 and 0162
-- so a server holding a run row while querying tasks cannot deadlock.
DO $$
DECLARE
    give_up timestamptz := clock_timestamp() + interval '2 minutes';
    before text := current_setting('lock_timeout');
BEGIN
    PERFORM set_config('lock_timeout', '100ms', true);
    LOOP
        BEGIN
            LOCK TABLE workflow_runs, machine_instances, tasks, leases IN ACCESS EXCLUSIVE MODE;
            EXIT;
        EXCEPTION WHEN lock_not_available OR deadlock_detected THEN
            IF clock_timestamp() > give_up THEN RAISE; END IF;
        END;
        PERFORM pg_sleep(0.2);
    END LOOP;
    PERFORM set_config('lock_timeout', before, true);
END $$;

-- Queue wait metadata recorded when a turn begins in a lease group or leaves
-- the queue without starting. All NULL when the turn never waited for a place.
ALTER TABLE tasks
    ADD COLUMN queue_started boolean,
    ADD COLUMN queue_waited_secs bigint,
    ADD COLUMN queue_entered_at timestamptz,
    ADD COLUMN queue_left_at timestamptz,
    ADD COLUMN queue_wait_applied boolean NOT NULL DEFAULT false;

-- Per-visit state deadline accounting on the machine instance. Reset when
-- snapshot->'visit' changes (see machines::commit).
ALTER TABLE machine_instances
    ADD COLUMN visit_queue_wait_secs bigint NOT NULL DEFAULT 0,
    ADD COLUMN visit_turn_started boolean;

-- Record unstarted place wait on the already-locked task row before deleting
-- its lease. Updating tasks here never locks machine_instances (no cycle with
-- a pump that holds machine_instances and calls tasks::request_cancel).
-- take_due_timers holds back @timeout until queue_wait_applied becomes true.
CREATE OR REPLACE FUNCTION release_turn_place() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    entered timestamptz;
    begun timestamptz;
    waited bigint;
BEGIN
    SELECT created_at, begun_at INTO entered, begun
    FROM leases WHERE holder_task_id = NEW.id;
    IF FOUND AND begun IS NULL THEN
        waited := GREATEST(0, floor(extract(epoch FROM now() - entered))::bigint);
        UPDATE tasks
        SET queue_started = COALESCE(queue_started, false),
            queue_waited_secs = COALESCE(queue_waited_secs, waited),
            queue_entered_at = COALESCE(queue_entered_at, entered),
            queue_left_at = COALESCE(queue_left_at, now()),
            queue_wait_applied = false
        WHERE id = NEW.id;
    END IF;
    DELETE FROM leases WHERE holder_task_id = NEW.id;
    RETURN NULL;
END $$;
