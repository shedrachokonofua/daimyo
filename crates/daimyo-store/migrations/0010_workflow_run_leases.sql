-- Workflow run lease adoption (§11.3). The advance loop claims flagged runs
-- and also adopts any active run whose lease expired: that advance never
-- committed, and its claim already cleared `needs_advance`. This index serves
-- the expired-lease half of the claim.
CREATE INDEX workflow_runs_lease_idx ON workflow_runs (lease_expires_at)
    WHERE lease_expires_at IS NOT NULL AND state IN ('pending', 'running');
