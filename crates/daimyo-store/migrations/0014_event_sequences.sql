-- Per-resource CloudEvent sequences (§12.1) and the session event log.
--
-- Every CloudEvent carries `sequence`, the per-resource event sequence. Tasks
-- already hand theirs out from `tasks.next_sequence`; sandboxes, workflow runs
-- (whose run and step events share one sequence, as a task's state and
-- progress events do), approvals and sessions get the same counter. The emitter
-- bumps it with one UPDATE in the transaction that changes the resource, so the
-- numbering is gap-free and atomic across replicas.
--
-- `session_events` is a session's append-only log, numbered by
-- `sessions.next_sequence`: its own `daimyo.session.v1` events and each
-- queued turn's `pending` event are written when they happen, and every turn
-- task's stored events are copied in (`task_id`, `task_sequence`) before the
-- next append and whenever the log is read. The log's sequence is the session
-- SSE id (§14.1); the closed session's transcript archive is the log (§15.1).
BEGIN;
ALTER TABLE sandboxes ADD COLUMN next_sequence bigint NOT NULL DEFAULT 1;
ALTER TABLE workflow_runs ADD COLUMN next_sequence bigint NOT NULL DEFAULT 1;
ALTER TABLE approvals ADD COLUMN next_sequence bigint NOT NULL DEFAULT 1;
ALTER TABLE sessions ADD COLUMN next_sequence bigint NOT NULL DEFAULT 1;

CREATE TABLE session_events (
    session_id    text NOT NULL,
    org_id        text NOT NULL,
    sequence      bigint NOT NULL,
    event         jsonb NOT NULL,
    task_id       text,
    task_sequence bigint,
    created_at    timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (session_id, sequence)
);
-- One copy per turn event: the copy step skips what is already logged.
CREATE UNIQUE INDEX session_events_task_idx ON session_events (session_id, task_id, task_sequence)
    WHERE task_id IS NOT NULL;
ALTER TABLE session_events ENABLE ROW LEVEL SECURITY;
CREATE POLICY session_events_org_isolation ON session_events
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));
GRANT SELECT, INSERT, UPDATE, DELETE ON session_events TO daimyo_api, daimyo_engine;
COMMIT;
