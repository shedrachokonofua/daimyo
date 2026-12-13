-- no-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS idx_budget_reservation_legs_unsettled_task
    ON budget_reservation_legs (task_id)
    WHERE NOT settled;
