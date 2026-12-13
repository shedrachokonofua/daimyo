-- Effective narrowed grants, grant epoch, and durable revocation/drain state
-- for tasks and sessions (§8.6, decision 137, decision 168, decision 175).

ALTER TABLE tasks
    ADD COLUMN effective_grants JSONB,
    ADD COLUMN effective_grant_digest TEXT,
    ADD COLUMN grant_epoch BIGINT NOT NULL DEFAULT 1,
    ADD COLUMN grant_revoked_epoch BIGINT,
    ADD COLUMN grant_drain_state TEXT NOT NULL DEFAULT 'active',
    ADD COLUMN grant_revoked_at TIMESTAMPTZ,
    ADD COLUMN grant_drained_at TIMESTAMPTZ;

ALTER TABLE sessions
    ADD COLUMN effective_grants JSONB,
    ADD COLUMN effective_grant_digest TEXT,
    ADD COLUMN grant_epoch BIGINT NOT NULL DEFAULT 1,
    ADD COLUMN grant_revoked_epoch BIGINT,
    ADD COLUMN grant_drain_state TEXT NOT NULL DEFAULT 'active',
    ADD COLUMN grant_revoked_at TIMESTAMPTZ,
    ADD COLUMN grant_drained_at TIMESTAMPTZ;
