-- Data stores (roadmap P1b #22-#26): StateStore records and DocStore
-- documents, scoped org | project | swarm | session, with the shared
-- attachment contract and reactive subscriptions. Core reads and writes run
-- on ordinary PostgreSQL; pg_cedar / pg_lattice layer on top when present.
CREATE TABLE data_stores (
    org_id          text NOT NULL,
    name            text NOT NULL,
    kind            text NOT NULL CHECK (kind IN ('state', 'doc')),
    project         text NOT NULL,
    scope_kind      text NOT NULL CHECK (scope_kind IN ('org', 'project', 'swarm', 'session')),
    scope_id        text NOT NULL,
    owner           text NOT NULL,
    spec            jsonb NOT NULL DEFAULT '{}'::jsonb,
    generation      bigint NOT NULL DEFAULT 1,
    authority_epoch bigint NOT NULL DEFAULT 1,
    record_count    bigint NOT NULL DEFAULT 0,
    live_bytes      bigint NOT NULL DEFAULT 0,
    state           text NOT NULL DEFAULT 'active' CHECK (state IN ('active', 'closed')),
    fork_of         text,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, name)
);
CREATE INDEX data_stores_scope ON data_stores (org_id, scope_kind, scope_id);

CREATE TABLE state_records (
    org_id      text NOT NULL,
    store       text NOT NULL,
    collection  text NOT NULL,
    id          text NOT NULL,
    version     bigint NOT NULL CHECK (version > 0),
    owner       text NOT NULL,
    data        jsonb,
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now(),
    expires_at  timestamptz,
    deleted_at  timestamptz,
    -- DocStore forks (#23): the parent version this key was copied at.
    base_version bigint,
    PRIMARY KEY (org_id, store, collection, id),
    FOREIGN KEY (org_id, store) REFERENCES data_stores (org_id, name) ON DELETE CASCADE
);
CREATE INDEX state_records_data ON state_records USING gin (data jsonb_path_ops);

CREATE TABLE state_versions (
    org_id      text NOT NULL,
    store       text NOT NULL,
    collection  text NOT NULL,
    id          text NOT NULL,
    version     bigint NOT NULL,
    data        jsonb,
    op          text NOT NULL CHECK (op IN ('create', 'put', 'patch', 'delete', 'restore', 'expire')),
    actor       text NOT NULL,
    task        text,
    reason      text,
    recorded_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, store, collection, id, version),
    FOREIGN KEY (org_id, store) REFERENCES data_stores (org_id, name) ON DELETE CASCADE
);

CREATE TABLE state_receipts (
    org_id       text NOT NULL,
    store        text NOT NULL,
    principal    text NOT NULL,
    request_id   text NOT NULL,
    digest       text NOT NULL,
    collection   text NOT NULL,
    id           text NOT NULL,
    version      bigint NOT NULL,
    event_id     text NOT NULL,
    completed_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, store, principal, request_id),
    FOREIGN KEY (org_id, store) REFERENCES data_stores (org_id, name) ON DELETE CASCADE
);

-- The attachment contract (#24): a revocable grant of one data store to one
-- workload. Nothing is inherited; `fields` limits disclosure to top-level
-- fields; `upkeep` opts the attachment into store upkeep.
CREATE TABLE data_attachments (
    org_id        text NOT NULL,
    -- A swarm attachment reaches the swarm's machine and member sessions; a
    -- workflow attachment (by workflow name) reaches the tasks its steps run.
    workload_kind text NOT NULL CHECK (workload_kind IN ('task', 'session', 'swarm', 'workflow')),
    workload_id   text NOT NULL,
    store         text NOT NULL,
    access        text NOT NULL CHECK (access IN ('read', 'write')),
    fields        text[],
    upkeep        boolean NOT NULL DEFAULT false,
    attached_by   text NOT NULL,
    attached_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, workload_kind, workload_id, store),
    FOREIGN KEY (org_id, store) REFERENCES data_stores (org_id, name) ON DELETE CASCADE
);
-- Per-attachment upkeep: on by default, but only a write attachment ever
-- feeds dreaming (read mounts never dream).
ALTER TABLE memory_attachments ADD COLUMN upkeep boolean NOT NULL DEFAULT true;

-- Swarm dreaming is opt-in per store, over verified outcomes only.
CREATE TABLE swarm_memory_upkeep (
    org_id     text NOT NULL,
    swarm_id   text NOT NULL REFERENCES swarms (id) ON DELETE CASCADE,
    store      text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, swarm_id, store)
);
ALTER TABLE swarm_memory_upkeep ENABLE ROW LEVEL SECURITY;
CREATE POLICY swarm_memory_upkeep_org ON swarm_memory_upkeep
    USING (org_id = current_setting('app.org_id', true));
GRANT SELECT, INSERT, UPDATE, DELETE ON swarm_memory_upkeep TO daimyo_api, daimyo_engine;

-- One view over every attachment kind (#24).
CREATE VIEW store_attachments WITH (security_invoker = true) AS
    SELECT org_id, workload_kind, workload_id, 'memory'::text AS store_kind, store, access,
           NULL::text[] AS fields, (upkeep AND access = 'write') AS upkeep, attached_at
      FROM memory_attachments
    UNION ALL
    SELECT a.org_id, a.workload_kind, a.workload_id, s.kind, a.store, a.access, a.fields,
           (a.upkeep AND a.access = 'write') AS upkeep, a.attached_at
      FROM data_attachments a JOIN data_stores s ON s.org_id = a.org_id AND s.name = a.store;

-- Reactive subscriptions (#25): a machine hears changes to a store
-- (optionally one collection or document) in the writing transaction.
CREATE TABLE store_subscriptions (
    org_id      text NOT NULL,
    store       text NOT NULL,
    collection  text NOT NULL DEFAULT '*',
    instance_id text NOT NULL REFERENCES machine_instances (id) ON DELETE CASCADE,
    created_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (instance_id, store, collection),
    FOREIGN KEY (org_id, store) REFERENCES data_stores (org_id, name) ON DELETE CASCADE
);
CREATE INDEX store_subscriptions_store ON store_subscriptions (org_id, store);

DO $$
DECLARE t text;
BEGIN
  FOREACH t IN ARRAY ARRAY['data_stores', 'state_records', 'state_versions', 'state_receipts',
                           'data_attachments', 'store_subscriptions'] LOOP
    EXECUTE format('ALTER TABLE %I ENABLE ROW LEVEL SECURITY', t);
    EXECUTE format('CREATE POLICY %I ON %I USING (org_id = current_setting(''app.org_id'', true))',
                   t || '_org', t);
    EXECUTE format('GRANT SELECT, INSERT, UPDATE, DELETE ON %I TO daimyo_api, daimyo_engine', t);
  END LOOP;
END $$;
GRANT SELECT ON store_attachments TO daimyo_api, daimyo_engine;

-- DocStore CRDT documents (#23) when pg_loro is present: one Loro envelope
-- per document. Without pg_loro a DocStore keeps per-key versions in
-- state_records instead; this table stays empty.
CREATE TABLE doc_crdt (
    org_id       text NOT NULL,
    store        text NOT NULL,
    doc          text NOT NULL,
    body         bytea NOT NULL,
    -- Commits to this document, for change events and observe cursors.
    seq          bigint NOT NULL DEFAULT 0,
    projection   jsonb,
    version_vv   bytea,
    -- A fork's base (the parent version it branched at), for merge checks.
    base_version bytea,
    updated_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, store, doc),
    FOREIGN KEY (org_id, store) REFERENCES data_stores (org_id, name) ON DELETE CASCADE
);
ALTER TABLE doc_crdt ENABLE ROW LEVEL SECURITY;
CREATE POLICY doc_crdt_org ON doc_crdt USING (org_id = current_setting('app.org_id', true));
GRANT SELECT, INSERT, UPDATE, DELETE ON doc_crdt TO daimyo_api, daimyo_engine;

-- Projection views (pg_lattice) live here. Agent database roles read only
-- these views, never the JSONB tables.
CREATE SCHEMA IF NOT EXISTS daimyo_views;
GRANT USAGE ON SCHEMA daimyo_views TO daimyo_api, daimyo_engine;

-- Extension hooks, called by the engine only when it detects the extension
-- (PG-19 aether image). Owned by the migrator so bindings need no grants.
CREATE FUNCTION daimyo_ensure_loro() RETURNS boolean
LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public AS $$
BEGIN
  IF NOT EXISTS (SELECT FROM pg_extension WHERE extname = 'pg_loro') THEN
    RETURN false;
  END IF;
  IF NOT EXISTS (SELECT FROM pg_trigger WHERE tgrelid = 'public.doc_crdt'::regclass
                  AND tgname = '_a_loro_body') THEN
    PERFORM loro.attach('public.doc_crdt'::regclass, 'body',
                        projection_column => 'projection', version_column => 'version_vv');
  END IF;
  RETURN true;
END $$;

CREATE FUNCTION daimyo_attach_projection(p_view text, p_org text, p_store text,
                                         p_collection text, p_fields jsonb)
RETURNS uuid LANGUAGE plpgsql SECURITY DEFINER SET search_path = pg_catalog, public AS $$
DECLARE
  v_id uuid;
BEGIN
  IF p_view !~ '^[a-z0-9_]{1,63}$' THEN
    RAISE EXCEPTION 'invalid projection view name %', p_view USING ERRCODE = '22023';
  END IF;
  -- observe mode: only the declared aliases are published, never discovered keys.
  v_id := lattice.attach('public.state_records', view => 'daimyo_views.' || p_view,
                         json_column => 'data',
                         scope => jsonb_build_object('org_id', p_org, 'store', p_store,
                                                     'collection', p_collection),
                         include => ARRAY['id', 'version'],
                         fields => p_fields, mode => 'observe', auto_publish => false);
  IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'daimyo_agent') THEN
    EXECUTE format('GRANT SELECT ON daimyo_views.%I TO daimyo_agent', p_view);
  END IF;
  RETURN v_id;
END $$;

DO $$
BEGIN
  IF EXISTS (SELECT FROM pg_roles WHERE rolname = 'daimyo_agent') THEN
    REVOKE ALL ON state_records, state_versions, doc_crdt FROM daimyo_agent;
    GRANT USAGE ON SCHEMA daimyo_views TO daimyo_agent;
  END IF;
END $$;
GRANT EXECUTE ON FUNCTION daimyo_ensure_loro(), daimyo_attach_projection(text, text, text, text, jsonb)
  TO daimyo_engine;

-- pg_cedar grants (#21), issued lazily once the application-level decision
-- allowed a principal on a store, and revoked with its attachment or store.
CREATE TABLE cedar_grants (
    org_id    text NOT NULL,
    store     text NOT NULL,
    recipient text NOT NULL,
    access    text NOT NULL,
    grant_id  text NOT NULL,
    revision  bigint NOT NULL,
    issued_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, store, recipient),
    FOREIGN KEY (org_id, store) REFERENCES data_stores (org_id, name) ON DELETE CASCADE
);
GRANT SELECT, INSERT, UPDATE, DELETE ON cedar_grants TO daimyo_engine;

-- The policy bundle last activated in pg_cedar per org (#21).
CREATE TABLE cedar_policy_sync (
    org_id       text PRIMARY KEY,
    epoch        bigint NOT NULL,
    digest       text NOT NULL,
    activated_at timestamptz NOT NULL DEFAULT now()
);
GRANT SELECT, INSERT, UPDATE, DELETE ON cedar_policy_sync TO daimyo_engine;
