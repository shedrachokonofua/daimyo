-- Capability-bound fenced leases (roadmap #16) and swarm machine roles (#15).
-- A lease is held by a machine instance under a local name; grants are
-- serialized per scope, and every grant takes a new, globally monotonic
-- fencing token.

CREATE SEQUENCE lease_fencing_tokens;

CREATE TABLE leases (
    id              text PRIMARY KEY,
    org_id          text NOT NULL,
    scope_kind      text NOT NULL CHECK (scope_kind IN ('org', 'project', 'swarm')),
    scope_id        text NOT NULL,
    resource        text NOT NULL,
    mode            text NOT NULL CHECK (mode IN ('exclusive', 'shared', 'capacity')),
    capacity        integer,
    holder_instance text NOT NULL REFERENCES machine_instances (id) ON DELETE CASCADE,
    holder_name     text NOT NULL,
    release_on      text NOT NULL CHECK (release_on IN ('turn', 'state', 'run')),
    status          text NOT NULL CHECK (status IN ('held', 'waiting')),
    fencing_token   bigint,
    ttl_secs        bigint,
    expires_at      timestamptz,
    created_at      timestamptz NOT NULL DEFAULT now(),
    granted_at      timestamptz,
    UNIQUE (holder_instance, holder_name)
);
CREATE INDEX leases_scope ON leases (org_id, scope_kind, scope_id, status);
CREATE INDEX leases_expiry ON leases (expires_at) WHERE status = 'held' AND expires_at IS NOT NULL;

-- Declared role pools of a swarm machine.
ALTER TABLE machine_instances ADD COLUMN roles jsonb NOT NULL DEFAULT '{}'::jsonb;

ALTER TABLE leases ENABLE ROW LEVEL SECURITY;
CREATE POLICY leases_org ON leases USING (org_id = current_setting('app.org_id', true));
GRANT SELECT, INSERT, UPDATE, DELETE ON leases TO daimyo_api, daimyo_engine;
GRANT USAGE ON SEQUENCE lease_fencing_tokens TO daimyo_api, daimyo_engine;
