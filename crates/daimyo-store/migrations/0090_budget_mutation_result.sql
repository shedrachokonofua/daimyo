-- Persist original applied BudgetView on budget_mutations so idempotent
-- replays of applied PUT/fund mutations return the original result (§8.4, R2 §2.1).
ALTER TABLE budget_mutations
    ADD COLUMN result_json JSONB;
