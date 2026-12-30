-- Persist session-turn execution budgets independently of submission-time
-- deadlines, track credited lease wait so releasing an unusable turn place
-- never double-counts wait credit, and persist Molecule capacity wait state
-- across replica handoffs.
--
-- Additive for older servers during rolling deploys: every new column is
-- nullable or has a safe default, and older servers never read them.
-- Uses plain BEGIN/ALTER TABLE/COMMIT statements (matching
-- 0150_additive_trigger_failures.sql) so additive_migrations_only_add passes.
BEGIN;

ALTER TABLE tasks
    ADD COLUMN IF NOT EXISTS execution_budget_secs bigint,
    ADD COLUMN IF NOT EXISTS queue_credited_at timestamptz;

ALTER TABLE sessions
    ADD COLUMN IF NOT EXISTS capacity_wait_until timestamptz,
    ADD COLUMN IF NOT EXISTS capacity_wait_since timestamptz,
    ADD COLUMN IF NOT EXISTS capacity_attempts integer NOT NULL DEFAULT 0;

COMMIT;
