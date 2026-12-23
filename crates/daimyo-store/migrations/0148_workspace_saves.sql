-- A member container is given back only once its workspace is safe. Failed
-- saves of the current release are counted, and past the limit the work
-- directory is kept whole as an archive in the org's bucket instead of
-- holding the container.
ALTER TABLE swarm_sandbox_slots
    ADD COLUMN save_failures integer NOT NULL DEFAULT 0 CHECK (save_failures >= 0),
    ADD COLUMN save_error text;

CREATE TABLE workspace_rescues (
    id          text PRIMARY KEY,
    org_id      text NOT NULL,
    swarm_id    text NOT NULL,
    session_id  text NOT NULL,
    alias       text,
    sandbox_id  text NOT NULL,
    -- A gzipped tar of the member's work directory in the org's bucket.
    object_key  text NOT NULL,
    bytes       bigint NOT NULL,
    -- Why the ordinary save failed.
    reason      text NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX workspace_rescues_swarm ON workspace_rescues (org_id, swarm_id, created_at);

ALTER TABLE workspace_rescues ENABLE ROW LEVEL SECURITY;
CREATE POLICY workspace_rescues_org ON workspace_rescues
    USING (org_id = current_setting('app.org_id', true));
GRANT SELECT, INSERT ON workspace_rescues TO daimyo_api, daimyo_engine;
