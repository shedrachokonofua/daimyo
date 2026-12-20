-- Generation fences workers and spans many tenants. Only a failed reset
-- after the final workspace sync contributes to this release's budget.
ALTER TABLE swarm_sandbox_slots
    ADD COLUMN reset_failures integer NOT NULL DEFAULT 0
    CHECK (reset_failures >= 0 AND (state = 'releasing' OR reset_failures = 0));
