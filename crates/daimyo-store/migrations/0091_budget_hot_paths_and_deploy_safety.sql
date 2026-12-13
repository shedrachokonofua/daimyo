-- Deploy-safety cap on member sessions inserted by pre-deploy replicas for
-- sentinel-expiry swarms (R3 New 3). Hot-path indexes live in 0092 so they are
-- created CONCURRENTLY outside a transaction (R3 Follow-up 4).

-- During a rolling deploy, pre-deploy replicas compute a swarm member's
-- `max_lifetime_s` and `expires_at` directly from `swarms.expires_at`. When a
-- budget-only swarm carries the far-future sentinel (`9999-12-31T23:59:59Z`),
-- an old replica would insert `max_lifetime_s = 251605151638`. Cap member
-- session lifetime at the 30-day platform maximum on insert so rolling-deploy
-- members still expire normally.
CREATE OR REPLACE FUNCTION daimyo_cap_sentinel_session_lifetime()
RETURNS TRIGGER AS $$
DECLARE
    max_secs CONSTANT BIGINT := 2592000; -- 30 days
BEGIN
    IF NEW.max_lifetime_s > max_secs THEN
        NEW.max_lifetime_s := max_secs;
    END IF;
    IF NEW.expires_at > now() + interval '30 days' THEN
        NEW.expires_at := now() + interval '30 days';
    END IF;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS trg_sessions_cap_sentinel_lifetime ON sessions;
CREATE TRIGGER trg_sessions_cap_sentinel_lifetime
    BEFORE INSERT ON sessions
    FOR EACH ROW
    EXECUTE FUNCTION daimyo_cap_sentinel_session_lifetime();
