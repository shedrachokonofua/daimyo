-- Durable in-turn messages and their exactly-once fallback admission.
BEGIN;

CREATE TABLE session_steers (
    org_id text NOT NULL,
    session_id text NOT NULL REFERENCES sessions(id),
    task_id text NOT NULL,
    runner_task_id text NOT NULL,
    idempotency_key text NOT NULL,
    message_id text NOT NULL,
    input jsonb NOT NULL,
    principal jsonb NOT NULL,
    trigger jsonb NOT NULL,
    state text NOT NULL DEFAULT 'pending'
        CHECK (state IN ('pending', 'queued', 'delivered', 'fallback')),
    fallback_task_id text,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (session_id, idempotency_key),
    UNIQUE (session_id, message_id),
    CHECK ((state = 'fallback') = (fallback_task_id IS NOT NULL))
);

CREATE INDEX session_steers_turn_pending_idx
    ON session_steers (session_id, task_id, created_at, message_id)
    WHERE state IN ('pending', 'queued');

ALTER TABLE session_steers ENABLE ROW LEVEL SECURITY;
CREATE POLICY session_steers_org_isolation ON session_steers
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));
GRANT SELECT, INSERT, UPDATE, DELETE ON session_steers TO daimyo_api, daimyo_engine;

COMMIT;
