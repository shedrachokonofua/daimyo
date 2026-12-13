-- no-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_task_budget_keys_unfinal_task
    ON task_budget_keys (task_id)
    WHERE NOT final;
