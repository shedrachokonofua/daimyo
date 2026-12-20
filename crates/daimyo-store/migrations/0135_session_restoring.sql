-- Presence means restoring. The transcript, audit and idempotency receipt
-- commit with this intent. A worker removes it in the transaction that
-- confirms the idempotent workspace operation succeeded.
CREATE TABLE session_restoring (
    session_id text PRIMARY KEY REFERENCES sessions(id) ON DELETE CASCADE,
    org_id text NOT NULL,
    work jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE session_restoring ENABLE ROW LEVEL SECURITY;
CREATE POLICY session_restoring_org ON session_restoring USING (org_id=current_setting('app.org_id',true));
GRANT SELECT, INSERT, DELETE ON session_restoring TO daimyo_engine;
