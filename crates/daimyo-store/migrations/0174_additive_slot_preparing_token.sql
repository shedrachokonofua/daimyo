-- Additive nullable owner token fencing the swarm_sandbox_slots.preparing_until
-- lease so overlapping prepareSandbox runs for the same member cannot renew,
-- clear, or park over one another.
ALTER TABLE swarm_sandbox_slots
    ADD COLUMN IF NOT EXISTS preparing_token text;
