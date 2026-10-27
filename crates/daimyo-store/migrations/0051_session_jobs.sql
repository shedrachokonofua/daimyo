-- Session background jobs (§11a.9).
--
-- A job belongs to a session and a runtime generation. The generation is a
-- fence on the session row, written by the engine at launch; it is not part
-- of the session projection callers already read. Native identity is unique
-- inside (session, generation), so a restarted runtime cannot update the
-- previous process's job.
--
-- Reports are idempotent by (session, generation, event id). A terminal job
-- stays terminal. A completion is a separate row: pending, claimed, delivered
-- or suppressed. Cooling and eviction treat a live job or a runnable
-- completion as busy without touching last_activity_at.

BEGIN;

ALTER TABLE sessions ADD COLUMN job_generation text;

CREATE TABLE session_jobs (
    id                  text PRIMARY KEY,
    org_id              text NOT NULL,
    session_id          text NOT NULL REFERENCES sessions(id),
    generation          text NOT NULL,
    native_id           text NOT NULL,
    revision            bigint NOT NULL,
    kind                text NOT NULL,
    mode                text,
    origin_task         text NOT NULL,
    origin_turn         integer NOT NULL,
    parent_tool_call_id text NOT NULL,
    parent_job_id       text,
    label               text NOT NULL,
    state               text NOT NULL,
    created_at          timestamptz NOT NULL,
    started_at          timestamptz,
    ended_at            timestamptz,
    command             text,
    cwd                 text,
    exit_code           integer,
    summary             text,
    result              jsonb,
    output_cursor       bigint,
    delivery_error      text,
    updated_at          timestamptz NOT NULL DEFAULT now(),
    UNIQUE (session_id, generation, native_id)
);

CREATE INDEX session_jobs_session_idx ON session_jobs (session_id, id);
CREATE INDEX session_jobs_live_idx ON session_jobs (session_id)
    WHERE state IN ('running', 'stopping');

CREATE TABLE session_job_events (
    session_id  text NOT NULL,
    org_id      text NOT NULL,
    generation  text NOT NULL,
    event_id    text NOT NULL,
    job_id      text NOT NULL REFERENCES session_jobs(id),
    created_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (session_id, generation, event_id)
);

CREATE TABLE session_job_deliveries (
    id           text PRIMARY KEY,
    org_id       text NOT NULL,
    session_id   text NOT NULL REFERENCES sessions(id),
    job_id       text NOT NULL REFERENCES session_jobs(id),
    state        text NOT NULL,
    claimed_by   text,
    claimed_at   timestamptz,
    delivered_at timestamptz,
    suppressed_reason text,
    created_at   timestamptz NOT NULL DEFAULT now(),
    UNIQUE (job_id)
);

CREATE INDEX session_job_deliveries_runnable_idx ON session_job_deliveries (session_id)
    WHERE state IN ('pending', 'claimed');
CREATE INDEX session_job_deliveries_pending_idx ON session_job_deliveries (session_id, created_at)
    WHERE state = 'pending';

ALTER TABLE session_jobs ENABLE ROW LEVEL SECURITY;
ALTER TABLE session_job_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE session_job_deliveries ENABLE ROW LEVEL SECURITY;

CREATE POLICY session_jobs_org_isolation ON session_jobs
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));
CREATE POLICY session_job_events_org_isolation ON session_job_events
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));
CREATE POLICY session_job_deliveries_org_isolation ON session_job_deliveries
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

GRANT SELECT, INSERT, UPDATE, DELETE ON session_jobs TO daimyo_api, daimyo_engine;
GRANT SELECT, INSERT, UPDATE, DELETE ON session_job_events TO daimyo_api, daimyo_engine;
GRANT SELECT, INSERT, UPDATE, DELETE ON session_job_deliveries TO daimyo_api, daimyo_engine;

COMMIT;
