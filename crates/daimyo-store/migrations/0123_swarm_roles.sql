-- Elastic role pools declared on the swarm itself (no machine needed):
-- reconciled like a swarm machine's roles, as the principal that declared
-- them. Role names are disjoint from the machine's.
ALTER TABLE swarms
    ADD COLUMN roles jsonb NOT NULL DEFAULT '{}'::jsonb,
    ADD COLUMN roles_principal jsonb;
