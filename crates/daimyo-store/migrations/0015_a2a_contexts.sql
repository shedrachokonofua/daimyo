-- A2A context ids (§14.2, D-H12).
--
-- An A2A client chooses its own `contextId` (a2a-sdk mints a uuid4), while a
-- session id is a ULID the engine owns. A context id that is not a session id
-- maps to the session the facade created for it on first use, scoped to the
-- org, the agent and the calling principal, so the same context id from
-- another principal or against another agent is another conversation. The
-- reverse lookup echoes the client's context id on `tasks/get` and
-- `tasks/resubscribe` of a turn.
CREATE TABLE a2a_contexts (
    org_id      text NOT NULL,
    agent       text NOT NULL,
    principal   text NOT NULL,
    context_id  text NOT NULL,
    session_id  text NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, agent, principal, context_id)
);
ALTER TABLE a2a_contexts ENABLE ROW LEVEL SECURITY;
CREATE POLICY a2a_contexts_org_isolation ON a2a_contexts
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));
GRANT SELECT, INSERT, UPDATE, DELETE ON a2a_contexts TO daimyo_api, daimyo_engine;
-- One session answers to one context id.
CREATE UNIQUE INDEX a2a_contexts_session_idx ON a2a_contexts (session_id);
