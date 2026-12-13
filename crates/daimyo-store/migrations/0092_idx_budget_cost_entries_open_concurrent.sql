-- no-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_budget_cost_entries_org_task_open
    ON budget_cost_entries (org_id, task_id, version DESC)
    WHERE NOT final;
