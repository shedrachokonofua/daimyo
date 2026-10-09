-- Sessions (M6, §11a, plan X1).
--
-- One row per long-lived agent instance. A run is a one-shot instance; a
-- session spans many turns, and every turn is a `runs` row with
-- `session_id` set, so turns reuse admission, authorization, quotas,
-- budgets, events, the ledger, the archive, and idempotency unchanged.
--
-- Queued messages are `runs` rows in state `pending` with `session_id` set,
-- ordered by `created_at`: there is deliberately no `queued` column on this
-- table, and the new `runs_session_created_idx` index below serves the
-- supervisor's oldest-pending-turn query.
--
-- This replaces the D18 placeholder table from 0001: same table name, the
-- §11a.1 columns plus `turn_operation`, `pod_handle`, `grants_expires_at`,
-- `snapshot_seq`, `last_activity_at`, and the supervision lease columns the
-- runs table already carries (X3: a supervisor holds a session lease with
-- the same mechanics as runs, §8.5).

BEGIN;

DROP TABLE sessions;

CREATE TABLE sessions (
    id               text PRIMARY KEY,
    org_id           text NOT NULL,
    project          text NOT NULL,
    agent            text NOT NULL,
    revision         text NOT NULL,
    turn_operation   text NOT NULL,
    owner            text NOT NULL,
    state            text NOT NULL,
    idle_ttl_s       bigint NOT NULL,
    max_lifetime_s   bigint NOT NULL,
    expires_at       timestamptz NOT NULL,
    workspace_ref    text,
    checkpoint       jsonb,
    snapshot_seq     int NOT NULL DEFAULT 0,
    next_turn        int NOT NULL DEFAULT 1,
    pod_handle       jsonb,
    grants_expires_at timestamptz,
    last_activity_at timestamptz NOT NULL DEFAULT now(),
    lease_owner      text,
    lease_expires_at timestamptz,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    ended_at         timestamptz
);

ALTER TABLE sessions ENABLE ROW LEVEL SECURITY;
CREATE POLICY sessions_org_isolation ON sessions
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

GRANT SELECT, INSERT, UPDATE, DELETE ON sessions TO daimyo_api, daimyo_engine;

-- The session listing and the concurrent-hot-sessions quota filter by org,
-- agent and state (§14.1, §11a.5).
CREATE INDEX sessions_org_state_idx ON sessions (org_id, state);
CREATE INDEX sessions_agent_idx ON sessions (org_id, agent, state);
-- The idle sweeper's claim scans for expiry.
CREATE INDEX sessions_lease_idx ON sessions (lease_expires_at) WHERE lease_expires_at IS NOT NULL;
-- A session's turns, oldest first: the queue is `pending` runs (§11a.3, X1).
CREATE INDEX runs_session_created_idx ON runs (session_id, created_at) WHERE session_id IS NOT NULL;

COMMIT;
