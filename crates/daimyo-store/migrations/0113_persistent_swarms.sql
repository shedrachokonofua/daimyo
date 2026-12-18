-- Persistent swarms (roadmap #19): indefinitely addressable teams whose
-- members sleep cold and are renewed under the same alias when their
-- session reaches its lifetime.
ALTER TABLE swarms ADD COLUMN persistent boolean NOT NULL DEFAULT false;

-- How each member was admitted, so a persistent swarm can renew it.
CREATE TABLE swarm_member_specs (
    swarm_id    text NOT NULL REFERENCES swarms(id) ON DELETE CASCADE,
    org_id      text NOT NULL,
    alias       text NOT NULL,
    spec        jsonb NOT NULL,
    principal   jsonb NOT NULL,
    renewals    integer NOT NULL DEFAULT 0,
    updated_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (swarm_id, alias)
);
ALTER TABLE swarm_member_specs ENABLE ROW LEVEL SECURITY;
CREATE POLICY swarm_member_specs_org ON swarm_member_specs
    USING (org_id = current_setting('app.org_id', true));
GRANT SELECT, INSERT, UPDATE, DELETE ON swarm_member_specs TO daimyo_api, daimyo_engine;
