-- Daimyo schema v1.
--
-- The `daimyo_api` and `daimyo_engine` roles must already exist: they are
-- created by deploy/dev/initdb.sql for the dev stack and by the Helm chart in a
-- cluster (role creation is cluster-global, so doing it here would make
-- concurrent migrations of separate databases conflict).
--
-- Roles:
--   daimyo         schema owner, runs migrations
--   daimyo_api     row-level security enforced; transactions set app.org_id
--   daimyo_engine  BYPASSRLS; cross-org loops that always filter org_id (P6)

BEGIN;

-- ---------------------------------------------------------------------------
-- configuration mirrored from the CRDs (§6.3)
-- ---------------------------------------------------------------------------

CREATE TABLE orgs (
    org_id     text PRIMARY KEY,
    spec       jsonb NOT NULL,
    generation bigint NOT NULL DEFAULT 1,
    updated_at timestamptz NOT NULL DEFAULT now()
);

CREATE TABLE projects (
    org_id     text NOT NULL,
    name       text NOT NULL,
    spec       jsonb NOT NULL,
    generation bigint NOT NULL DEFAULT 1,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, name)
);

CREATE TABLE agents (
    org_id       text NOT NULL,
    project      text NOT NULL,
    name         text NOT NULL,
    spec         jsonb NOT NULL,
    generation   bigint NOT NULL DEFAULT 1,
    next_revision int NOT NULL DEFAULT 1,
    PRIMARY KEY (org_id, name)
);

CREATE TABLE config_bundles (
    org_id   text NOT NULL,
    name     text NOT NULL,
    version  int NOT NULL,
    contents jsonb NOT NULL,
    PRIMARY KEY (org_id, name, version)
);

CREATE TABLE revisions (
    org_id       text NOT NULL,
    agent        text NOT NULL,
    id           text NOT NULL,
    content_hash text NOT NULL,
    compiled     jsonb NOT NULL,
    ready        bool NOT NULL DEFAULT false,
    conditions   jsonb NOT NULL DEFAULT '[]'::jsonb,
    created_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, agent, id)
);

CREATE INDEX revisions_ready_idx ON revisions (org_id, agent, ready, id DESC);

CREATE TABLE agent_endpoints (
    org_id          text NOT NULL,
    agent           text NOT NULL,
    name            text NOT NULL,
    revision        text NOT NULL,
    canary_revision text,
    canary_weight   int,
    PRIMARY KEY (org_id, agent, name)
);

-- ---------------------------------------------------------------------------
-- runs and their events (§8)
-- ---------------------------------------------------------------------------

CREATE TABLE runs (
    id               text PRIMARY KEY,
    org_id           text NOT NULL,
    project          text NOT NULL,
    agent            text NOT NULL,
    operation        text NOT NULL,
    revision         text NOT NULL,
    state            text NOT NULL,
    failure_reason   text,
    input            jsonb NOT NULL,
    result           jsonb,
    blocked          jsonb,
    trigger          jsonb NOT NULL,
    principal        text NOT NULL,
    act              jsonb,
    deadline         timestamptz NOT NULL,
    lease_owner      text,
    lease_expires_at timestamptz,
    backend_handle   jsonb,
    session_id       text,
    created_at       timestamptz NOT NULL DEFAULT now(),
    updated_at       timestamptz NOT NULL DEFAULT now(),
    ended_at         timestamptz,
    next_sequence    bigint NOT NULL DEFAULT 1
);

CREATE INDEX runs_org_state_idx ON runs (org_id, state);
CREATE INDEX runs_lookup_idx ON runs (org_id, project, agent, id DESC);
CREATE INDEX runs_lease_idx ON runs (lease_expires_at) WHERE lease_expires_at IS NOT NULL;

CREATE TABLE run_events (
    run_id     text NOT NULL,
    org_id     text NOT NULL,
    sequence   bigint NOT NULL,
    event      jsonb NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (run_id, sequence)
);

-- ---------------------------------------------------------------------------
-- grants, idempotency, outbox and the v2 session table (§9, D18)
-- ---------------------------------------------------------------------------

CREATE TABLE grants_issued (
    id           text PRIMARY KEY,
    org_id       text NOT NULL,
    run_id       text NOT NULL,
    name         text NOT NULL,
    kind         text NOT NULL,
    external_ref text,
    expires_at   timestamptz NOT NULL,
    revoked_at   timestamptz
);

CREATE INDEX grants_issued_run_idx ON grants_issued (run_id) WHERE revoked_at IS NULL;

CREATE TABLE idempotency_keys (
    org_id      text NOT NULL,
    scope       text NOT NULL,
    key         text NOT NULL,
    resource_id text NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, scope, key)
);

CREATE TABLE outbox (
    id           bigserial PRIMARY KEY,
    org_id       text NOT NULL,
    subject      text NOT NULL,
    event        jsonb NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    published_at timestamptz
);

CREATE INDEX outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;

CREATE TABLE sessions (
    id         text PRIMARY KEY,
    org_id     text NOT NULL,
    agent      text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now()
);

-- ---------------------------------------------------------------------------
-- row-level security: every query is confined to app.org_id (§7.5)
-- ---------------------------------------------------------------------------

DO $$
DECLARE
    tbl text;
BEGIN
    FOREACH tbl IN ARRAY ARRAY[
        'orgs', 'projects', 'agents', 'config_bundles', 'revisions',
        'agent_endpoints', 'runs', 'run_events', 'grants_issued',
        'idempotency_keys', 'outbox', 'sessions'
    ]
    LOOP
        EXECUTE format('ALTER TABLE %I ENABLE ROW LEVEL SECURITY', tbl);
        EXECUTE format(
            'CREATE POLICY %I ON %I USING (org_id = current_setting(''app.org_id'', true)) '
            'WITH CHECK (org_id = current_setting(''app.org_id'', true))',
            tbl || '_org_isolation', tbl
        );
    END LOOP;
END
$$;

GRANT SELECT, INSERT, UPDATE, DELETE ON ALL TABLES IN SCHEMA public TO daimyo_api, daimyo_engine;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO daimyo_api, daimyo_engine;

COMMIT;
