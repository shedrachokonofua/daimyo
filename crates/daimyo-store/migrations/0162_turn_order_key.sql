-- Optional business ordering within a turn priority. Existing ranks keep
-- fair sharing. Keep the same lock order and bounded retry as migration 0151
-- so a server using multiple connections cannot deadlock the upgrade.
DO $$
DECLARE
    give_up timestamptz := clock_timestamp() + interval '2 minutes';
    before text := current_setting('lock_timeout');
BEGIN
    PERFORM set_config('lock_timeout', '100ms', true);
    LOOP
        BEGIN
            LOCK TABLE workflow_runs, swarms, tasks, leases IN ACCESS EXCLUSIVE MODE;
            EXIT;
        EXCEPTION WHEN lock_not_available OR deadlock_detected THEN
            IF clock_timestamp() > give_up THEN RAISE; END IF;
        END;
        PERFORM pg_sleep(0.2);
    END LOOP;
    PERFORM set_config('lock_timeout', before, true);
END $$;

ALTER TABLE workflow_runs ADD COLUMN order_key text;
ALTER TABLE swarms ADD COLUMN order_key text;
ALTER TABLE tasks ADD COLUMN order_key text;
ALTER TABLE leases ADD COLUMN order_key text;
