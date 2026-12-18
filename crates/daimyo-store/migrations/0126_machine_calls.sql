-- Machine `call` effects (INV-CALL-1) run out of band: a worker claims
-- one for the length of its timeout (no transaction is held across the
-- network), and a failed attempt waits out a backoff before the next.
ALTER TABLE machine_effects
    ADD COLUMN claimed_until timestamptz,
    ADD COLUMN not_before timestamptz;
CREATE INDEX machine_effects_calls ON machine_effects (id)
    WHERE status = 'pending' AND effect->>'effect' = 'call';

-- The agent of the swarm's project whose http and mcp grants a swarm
-- machine's `call`s use (a session machine uses its own agent's). A
-- machine never carries credentials of its own.
ALTER TABLE machine_instances ADD COLUMN call_grants_from text;
