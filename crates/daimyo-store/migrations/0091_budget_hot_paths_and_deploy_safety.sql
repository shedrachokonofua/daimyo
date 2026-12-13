-- Hot-path budget indexes (R2 §2.5) and deploy-safety cap on member sessions
-- inserted by pre-deploy replicas for sentinel-expiry swarms (R3 New 3).

-- Accelerates `sum_reserved`'s lateral lookup of open provisional cost entries
-- per `(org_id, task_id)` inside the admission lock.
CREATE INDEX IF NOT EXISTS idx_budget_cost_entries_org_task_open
    ON budget_cost_entries (org_id, task_id, version DESC)
    WHERE NOT final;

-- Accelerates `list_unsettled_terminal_tasks` driving from the tiny set of
-- unsettled reservation legs / non-final budget keys instead of scanning `tasks`.
CREATE INDEX IF NOT EXISTS idx_budget_reservation_legs_unsettled_task
    ON budget_reservation_legs (task_id)
    WHERE NOT settled;

CREATE INDEX IF NOT EXISTS idx_task_budget_keys_unfinal_task
    ON task_budget_keys (task_id)
    WHERE NOT final;

-- Accelerates background reconciliation of pending grant revocations (R3 G2 New 2).
CREATE INDEX IF NOT EXISTS idx_tasks_grant_revoking
    ON tasks (grant_revoked_at)
    WHERE grant_drain_state = 'revoking';

CREATE INDEX IF NOT EXISTS idx_sessions_grant_revoking
    ON sessions (grant_revoked_at)
    WHERE grant_drain_state = 'revoking';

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
