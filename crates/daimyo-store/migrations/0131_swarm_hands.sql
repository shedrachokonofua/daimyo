-- Swarm hands (roadmap #17): a swarm declares `hands: {class, roles}`; the
-- first member of a listed role to use them makes one pod for the swarm
-- with one container (slot) per member that may hold hands at once, and
-- binds a free slot. The binding is durable and fenced by `generation`:
-- every bind and every release bumps it, so an exec checked against an
-- older generation never lands in a slot that changed hands.
ALTER TABLE swarms
    ADD COLUMN hands jsonb,
    ADD COLUMN hands_principal jsonb,
    ADD COLUMN hands_sandbox text,
    ADD COLUMN hands_idle_s integer;

CREATE TABLE swarm_hands (
    sandbox_id  text NOT NULL REFERENCES sandboxes(id) ON DELETE CASCADE,
    slot        integer NOT NULL CHECK (slot >= 0),
    swarm_id    text NOT NULL REFERENCES swarms(id) ON DELETE CASCADE,
    org_id      text NOT NULL,
    state       text NOT NULL DEFAULT 'free' CHECK (state IN ('free', 'bound', 'releasing')),
    session_id  text,
    alias       text,
    generation  bigint NOT NULL DEFAULT 0,
    updated_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (sandbox_id, slot),
    -- A free slot has no holder; a bound or releasing one has exactly one.
    CONSTRAINT swarm_hands_holder CHECK ((state = 'free') = (session_id IS NULL))
);
-- One slot per member session at a time.
CREATE UNIQUE INDEX swarm_hands_session_idx
    ON swarm_hands (swarm_id, session_id) WHERE session_id IS NOT NULL;
CREATE INDEX swarm_hands_held_idx
    ON swarm_hands (state, updated_at) WHERE state <> 'free';

ALTER TABLE swarm_hands ENABLE ROW LEVEL SECURITY;
CREATE POLICY swarm_hands_org ON swarm_hands
    USING (org_id = current_setting('app.org_id', true));
GRANT SELECT, INSERT, UPDATE, DELETE ON swarm_hands TO daimyo_api, daimyo_engine;
