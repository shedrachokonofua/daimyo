-- Origin turns whose completions rewind dropped (§11a.9).
--
-- A pending delivery is suppressed immediately. A job from one of these turns
-- may still be running. When it later finishes, the delivery must not be
-- created again. The fence is the turn number, not the job, so it survives a
-- restart of the runtime.

CREATE TABLE session_job_suppressed_turns (
    session_id  text NOT NULL REFERENCES sessions(id),
    origin_turn integer NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (session_id, origin_turn)
);

ALTER TABLE session_job_suppressed_turns ENABLE ROW LEVEL SECURITY;

CREATE POLICY session_job_suppressed_turns_org_isolation
    ON session_job_suppressed_turns
    USING (
        EXISTS (
            SELECT 1 FROM sessions
            WHERE sessions.id = session_job_suppressed_turns.session_id
              AND sessions.org_id = current_setting('app.org_id', true)
        )
    )
    WITH CHECK (
        EXISTS (
            SELECT 1 FROM sessions
            WHERE sessions.id = session_job_suppressed_turns.session_id
              AND sessions.org_id = current_setting('app.org_id', true)
        )
    );

GRANT SELECT, INSERT, UPDATE, DELETE
    ON session_job_suppressed_turns TO daimyo_api, daimyo_engine;
