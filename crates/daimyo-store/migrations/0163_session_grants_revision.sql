-- The revision whose grants a live refresh installed in the session's pod, so
-- the next supervisor keeps them. NULL means the pod revision's grants.
DO $$
DECLARE
    give_up timestamptz := clock_timestamp() + interval '2 minutes';
    before text := current_setting('lock_timeout');
BEGIN
    PERFORM set_config('lock_timeout', '100ms', true);
    LOOP
        BEGIN
            LOCK TABLE sessions IN ACCESS EXCLUSIVE MODE;
            EXIT;
        EXCEPTION WHEN lock_not_available OR deadlock_detected THEN
            IF clock_timestamp() > give_up THEN RAISE; END IF;
        END;
        PERFORM pg_sleep(0.2);
    END LOOP;
    PERFORM set_config('lock_timeout', before, true);
END $$;

ALTER TABLE sessions ADD COLUMN grants_revision text;

-- A new pod, or none, holds nothing a refresh installed. The database clears
-- it so that older servers, which do not know the column, cannot leave it.
CREATE FUNCTION daimyo_forget_grants_revision() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    NEW.grants_revision := NULL;
    RETURN NEW;
END $$;

CREATE TRIGGER sessions_forget_grants_revision
    BEFORE UPDATE OF pod_handle, pod_revision ON sessions
    FOR EACH ROW
    EXECUTE FUNCTION daimyo_forget_grants_revision();
