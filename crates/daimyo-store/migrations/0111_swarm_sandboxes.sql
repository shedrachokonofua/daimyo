-- Swarm-attached shared sandboxes (roadmap #17): one sandbox VM attached
-- to a swarm under a name, usable by the member aliases listed (`*` for
-- every member). A sandbox is attached to at most one swarm.
CREATE TABLE swarm_sandboxes (
    sandbox_id  text PRIMARY KEY REFERENCES sandboxes(id) ON DELETE CASCADE,
    org_id      text NOT NULL,
    swarm_id    text NOT NULL REFERENCES swarms(id) ON DELETE CASCADE,
    name        text NOT NULL,
    members     text[] NOT NULL,
    attached_by text NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    UNIQUE (swarm_id, name)
);
ALTER TABLE swarm_sandboxes ENABLE ROW LEVEL SECURITY;
CREATE POLICY swarm_sandboxes_org ON swarm_sandboxes
    USING (org_id = current_setting('app.org_id', true));
GRANT SELECT, INSERT, UPDATE, DELETE ON swarm_sandboxes TO daimyo_api, daimyo_engine;
