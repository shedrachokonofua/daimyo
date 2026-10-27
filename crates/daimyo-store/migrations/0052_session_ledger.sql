-- Shared-key spend belongs to the session, not a concurrently finishing turn.
BEGIN;

CREATE TABLE session_ledger (
    org_id text NOT NULL,
    project text NOT NULL,
    agent text NOT NULL,
    session_id text NOT NULL REFERENCES sessions(id),
    month date NOT NULL,
    usd numeric(12, 6) NOT NULL DEFAULT 0 CHECK (usd >= 0),
    provisional boolean NOT NULL DEFAULT true,
    recorded_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (session_id, month)
);
CREATE INDEX session_ledger_scope_idx ON session_ledger (org_id, month, project);
ALTER TABLE session_ledger ENABLE ROW LEVEL SECURITY;
CREATE POLICY session_ledger_org_isolation ON session_ledger
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));
GRANT SELECT, INSERT, UPDATE, DELETE ON session_ledger TO daimyo_api, daimyo_engine;

COMMIT;
