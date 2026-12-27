-- Persist session-turn execution budgets independently of submission-time
-- deadlines, track credited lease wait so releasing an unusable turn place
-- never double-counts wait credit, and persist Molecule capacity wait state
-- across replica handoffs.
--
-- Additive for older servers during rolling deploys: every new column is
-- nullable or has a safe default, and older servers never read them.
-- Uses the same lock order and bounded retry loop as migrations 0151, 0162,
-- and 0163 so concurrent transactions cannot deadlock the upgrade.
DO $$
DECLARE
    give_up timestamptz := clock_timestamp() + interval '2 minutes';
    before text := current_setting('lock_timeout');
BEGIN
    PERFORM set_config('lock_timeout', '100ms', true);
    LOOP
        BEGIN
            LOCK TABLE sessions, tasks IN ACCESS EXCLUSIVE MODE;
            EXIT;
        EXCEPTION WHEN lock_not_available OR deadlock_detected THEN
            IF clock_timestamp() > give_up THEN RAISE; END IF;
        END;
        PERFORM pg_sleep(0.2);
    END LOOP;
    PERFORM set_config('lock_timeout', before, true);
END $$;

ALTER TABLE tasks
    ADD COLUMN execution_budget_secs bigint,
    ADD COLUMN queue_credited_at timestamptz;

ALTER TABLE sessions
    ADD COLUMN capacity_wait_until timestamptz,
    ADD COLUMN capacity_wait_since timestamptz,
    ADD COLUMN capacity_attempts integer NOT NULL DEFAULT 0;
