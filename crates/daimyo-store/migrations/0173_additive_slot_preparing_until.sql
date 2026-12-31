-- Additive nullable lease holding a member's slot while prepareSandbox runs
-- commands, so the sweeper cannot park or reset it mid-preparation. Crashed
-- servers release the hold automatically once preparing_until passes.
ALTER TABLE swarm_sandbox_slots
    ADD COLUMN IF NOT EXISTS preparing_until timestamptz;
