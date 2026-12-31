-- Support contract sandbox-prepare-v1: track Kubernetes pod UID on sandboxes
-- and the required pod UID on queued or running turns.
--
-- Additive for older servers during rolling deploys: every new column is
-- nullable and older servers do not read them.
BEGIN;

ALTER TABLE sandboxes
    ADD COLUMN IF NOT EXISTS pod_uid text;

ALTER TABLE tasks
    ADD COLUMN IF NOT EXISTS required_sandbox_pod_uid text;

COMMIT;
