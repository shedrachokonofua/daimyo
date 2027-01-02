-- Extend machine_trigger_subscriptions for typed sources, policies, fencing,
-- and owner principal preservation (backwards compatible with subject rows).
-- Single-table additive migration to avoid cross-table lock deadlocks.
ALTER TABLE machine_trigger_subscriptions
    ADD COLUMN source jsonb,
    ADD COLUMN generation bigint NOT NULL DEFAULT 1,
    ADD COLUMN revision bigint NOT NULL DEFAULT 1,
    ADD COLUMN policy jsonb,
    ADD COLUMN status text NOT NULL DEFAULT 'active'
        CHECK (status IN ('active','paused','degraded','expired','deleted')),
    ADD COLUMN cursor text,
    ADD COLUMN degraded_reason text,
    ADD COLUMN expires_at timestamptz,
    ADD COLUMN owner_principal jsonb;
