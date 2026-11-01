-- Wake hints leave PostgreSQL after commit instead of through NOTIFY.
--
-- A transaction that queued a NOTIFY takes a database-wide lock at commit and
-- holds it through its WAL flush, so every notifying commit waited for the one
-- before it to reach disk (2026-11-01: `Lock:object` on pg_database behind
-- `IO:WalSync`, multi-second COMMITs, engine pool timeouts).
--
-- A write now only marks its wake in a session-level setting. Session-level
-- `set_config` is transactional: a rollback (or a rolled-back savepoint)
-- drops the mark with the work, and a commit keeps it on the connection. The
-- store reads and clears the marks when the connection returns to its pool
-- (`daimyo_take_wakes`) and publishes them over NATS, which every replica
-- subscribes to. Payloads keep their `<kind>:<id>` form; ids never contain a
-- space, so the marks are one space-separated list, deduplicated per
-- connection.

BEGIN;

CREATE FUNCTION daimyo_mark_wake(payload text) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    pending text := coalesce(current_setting('daimyo.wakes', true), '');
BEGIN
    IF position(' ' || payload || ' ' IN ' ' || pending || ' ') = 0 THEN
        PERFORM set_config('daimyo.wakes', ltrim(pending || ' ' || payload), false);
    END IF;
END
$$;

-- Returns the committed marks and clears them. NULL inside a transaction
-- that has written: its marks are not committed yet, so the caller must not
-- publish them (and must not pool the connection).
CREATE FUNCTION daimyo_take_wakes() RETURNS text LANGUAGE plpgsql AS $$
DECLARE
    pending text := coalesce(current_setting('daimyo.wakes', true), '');
BEGIN
    IF pg_current_xact_id_if_assigned() IS NOT NULL THEN
        RETURN NULL;
    END IF;
    IF pending <> '' THEN
        PERFORM set_config('daimyo.wakes', '', false);
    END IF;
    RETURN pending;
END
$$;

CREATE OR REPLACE FUNCTION notify_work_topic() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM daimyo_mark_wake('w:' || TG_ARGV[0]);
    RETURN NULL;
END
$$;

COMMIT;
