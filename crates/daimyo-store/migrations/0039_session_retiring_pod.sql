-- Preserve the old pod until cooling cleanup succeeds, including after a crash.
BEGIN;
ALTER TABLE sessions ADD COLUMN retiring_pod_handle jsonb;
CREATE INDEX sessions_retiring_pod_idx ON sessions (lease_expires_at)
    WHERE retiring_pod_handle IS NOT NULL;
COMMIT;
