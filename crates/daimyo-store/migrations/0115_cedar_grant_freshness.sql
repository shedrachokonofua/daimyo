-- pg_cedar grants (#21) remember the authority epoch they were issued at
-- and when they lapse, so a grant is reissued after a revocation epoch bump
-- or before its 30-day expiry instead of being reused stale.
ALTER TABLE cedar_grants
    ADD COLUMN epoch bigint NOT NULL DEFAULT 0,
    ADD COLUMN expires_at timestamptz NOT NULL DEFAULT now();
