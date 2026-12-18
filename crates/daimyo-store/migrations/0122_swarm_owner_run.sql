-- A swarm may be owned by a workflow run (INV-SWARM-OWN-1). With
-- close_policy 'cancel' it closes once its owner ends (succeeded, failed,
-- canceled, timed out; a continuation hands ownership to its successor in
-- the same transaction). 'abandon' leaves it open to its own TTL.
ALTER TABLE swarms
    ADD COLUMN owner_run_id text REFERENCES workflow_runs(id),
    ADD COLUMN close_policy text NOT NULL DEFAULT 'abandon'
        CHECK (close_policy IN ('abandon', 'cancel'));

CREATE INDEX swarms_owner_run ON swarms (owner_run_id)
    WHERE owner_run_id IS NOT NULL AND state <> 'closed';
