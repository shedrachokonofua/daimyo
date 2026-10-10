-- Cron schedules mirrored from Agent and Workflow CRs (§12.6).
--
-- The controller replaces an owner's rows on every apply and deletes them
-- with the CR. `paused` and `last_slot` survive a re-apply of the same name;
-- the schedule loop claims due rows (`next_fire_at <= now`) and advances
-- `next_fire_at` in the same transaction as the run it starts. `last_slot`
-- is the slot most recently taken, so a crash between firing and advancing
-- still fires that slot only once.

CREATE TABLE schedules (
    org_id       text        NOT NULL,
    -- `agent` or `workflow`: which CR the schedule is declared on.
    kind         text        NOT NULL,
    -- The agent or workflow name.
    owner        text        NOT NULL,
    project      text        NOT NULL,
    name         text        NOT NULL,
    cron         text        NOT NULL,
    timezone     text        NOT NULL,
    -- CEL over {scheduledAt}; NULL means an empty input object.
    input        text,
    -- The operation an agent schedule runs; NULL for a workflow schedule.
    operation    text,
    -- Endpoint the agent schedule resolves; NULL means `stable`.
    endpoint     text,
    -- `skip` or `allow`.
    overlap      text        NOT NULL,
    -- Per-slot delay bound in seconds; 0 means none.
    jitter_secs  integer     NOT NULL DEFAULT 0,
    paused       boolean     NOT NULL DEFAULT false,
    next_fire_at timestamptz NOT NULL,
    -- The slot most recently taken, UTC `YYYYMMDDTHHMMSSZ`; NULL until the
    -- first fire. A re-apply keeps it, so a slot is never repeated.
    last_slot    text,
    -- The task or workflow run the last fire started.
    last_run_id  text,
    updated_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, kind, owner, name)
);

-- The schedule loop scans for due schedules.
CREATE INDEX schedules_due_idx ON schedules (next_fire_at) WHERE NOT paused;

ALTER TABLE schedules ENABLE ROW LEVEL SECURITY;
CREATE POLICY schedules_org_isolation ON schedules
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

GRANT SELECT, INSERT, UPDATE, DELETE ON schedules TO daimyo_api, daimyo_engine;
