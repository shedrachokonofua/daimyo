-- Allow schedules to target a keyed session or swarm and attach heartbeat policy.
-- Single-table additive migration to avoid cross-table lock deadlocks.
ALTER TABLE schedules
    ADD COLUMN target_session jsonb,
    ADD COLUMN target_swarm jsonb,
    ADD COLUMN policy jsonb;
