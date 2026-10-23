-- Identity only: no signed credentials. Renewals replace, rather than accumulate, rows.
BEGIN;
CREATE TABLE deskplane_cleanup (
    org_id text NOT NULL,
    task_id text NOT NULL,
    release_url text NOT NULL,
    claims jsonb NOT NULL,
    next_attempt_at timestamptz NOT NULL DEFAULT now(),
    generation bigint NOT NULL DEFAULT 1,
    attempts integer NOT NULL DEFAULT 0,
    PRIMARY KEY (task_id, release_url)
);
CREATE INDEX deskplane_cleanup_due_idx ON deskplane_cleanup(next_attempt_at);
ALTER TABLE deskplane_cleanup ENABLE ROW LEVEL SECURITY;
CREATE POLICY deskplane_cleanup_org_isolation ON deskplane_cleanup
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));
GRANT SELECT, INSERT, UPDATE, DELETE ON deskplane_cleanup TO daimyo_engine;

COMMIT;