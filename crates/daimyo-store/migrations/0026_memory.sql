-- Memory stores (M7, §11c.3).
--
-- A store is a named, versioned directory of text documents in the org
-- bucket. `memory_documents` is the store's current content — one row per
-- document, and the counter that allocates version numbers; `memory_versions`
-- is the immutable history, its bodies content-addressed under
-- `memory/.versions/<store>/<sha256>`; `memory_chunks` is the optional search
-- index; `memory_dreams` records a consolidation run and the candidate set it
-- produced.
--
-- A document's identity includes its `namespace`: empty for a `shared` mount,
-- `users/<caller sub>` for a `perUser` one (§11c.3), so one store keeps
-- several people's memories apart without a second table.
BEGIN;

CREATE TABLE memory_stores (
    org_id      text NOT NULL,
    name        text NOT NULL,
    project     text NOT NULL,
    description text,
    search      boolean NOT NULL DEFAULT false,
    created_by  text NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, name)
);

CREATE TABLE memory_documents (
    org_id          text NOT NULL,
    store           text NOT NULL,
    namespace       text NOT NULL DEFAULT '',
    path            text NOT NULL,
    -- Allocated by `current_version + 1` under the row lock, so two writers
    -- that race on one document get two versions, never one (§11c.3).
    current_version bigint NOT NULL,
    sha256          text,
    size_bytes      bigint NOT NULL DEFAULT 0,
    deleted         boolean NOT NULL DEFAULT false,
    -- The version the search index covers; the indexer loop catches up.
    indexed_version bigint NOT NULL DEFAULT 0,
    updated_at      timestamptz NOT NULL DEFAULT now(),
    created_at      timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, store, namespace, path)
);

CREATE TABLE memory_versions (
    org_id     text NOT NULL,
    store      text NOT NULL,
    namespace  text NOT NULL DEFAULT '',
    path       text NOT NULL,
    version    bigint NOT NULL,
    -- NULL on a deletion, which records a tombstone and has no body.
    sha256     text,
    size_bytes bigint NOT NULL DEFAULT 0,
    deleted    boolean NOT NULL DEFAULT false,
    task_id    text,
    session_id text,
    author     text NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, store, namespace, path, version)
);

-- No pgvector: neither the dev `postgres:17` nor the platform's
-- `cloudnative-pg/postgresql:17` image ships the extension, so the embedding
-- is a `real[]` and the cosine is computed over the candidate set the
-- full-text pass returns (§11c.3).
CREATE TABLE memory_chunks (
    org_id     text NOT NULL,
    store      text NOT NULL,
    namespace  text NOT NULL DEFAULT '',
    path       text NOT NULL,
    chunk      integer NOT NULL,
    version    bigint NOT NULL,
    content    text NOT NULL,
    embedding  real[] NOT NULL DEFAULT '{}',
    tsv        tsvector GENERATED ALWAYS AS (to_tsvector('english', content)) STORED,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, store, namespace, path, chunk)
);

CREATE TABLE memory_dreams (
    id           text NOT NULL,
    org_id       text NOT NULL,
    store        text NOT NULL,
    project      text NOT NULL,
    namespace    text NOT NULL DEFAULT '',
    -- pending | running | candidate | applied | denied | failed | canceled
    state        text NOT NULL DEFAULT 'pending',
    agent        text,
    task_id      text,
    approval_id  text,
    since        timestamptz,
    instructions text,
    -- Whether the requester approved the candidate set in advance, so it is
    -- applied without waiting on a person (§11c.3 `--apply`).
    auto_apply   boolean NOT NULL DEFAULT false,
    -- The candidate version set the dreamer returned:
    -- [{"path", "action": "write"|"delete", "sizeBytes"?, "note"?}]
    candidate    jsonb NOT NULL DEFAULT '[]'::jsonb,
    applied      bigint NOT NULL DEFAULT 0,
    error        text,
    created_by   text NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (id, org_id)
);

ALTER TABLE memory_stores ENABLE ROW LEVEL SECURITY;
ALTER TABLE memory_documents ENABLE ROW LEVEL SECURITY;
ALTER TABLE memory_versions ENABLE ROW LEVEL SECURITY;
ALTER TABLE memory_chunks ENABLE ROW LEVEL SECURITY;
ALTER TABLE memory_dreams ENABLE ROW LEVEL SECURITY;

CREATE POLICY memory_stores_org_isolation ON memory_stores
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));
CREATE POLICY memory_documents_org_isolation ON memory_documents
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));
CREATE POLICY memory_versions_org_isolation ON memory_versions
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));
CREATE POLICY memory_chunks_org_isolation ON memory_chunks
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));
CREATE POLICY memory_dreams_org_isolation ON memory_dreams
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

GRANT SELECT, INSERT, UPDATE, DELETE ON memory_stores TO daimyo_api, daimyo_engine;
GRANT SELECT, INSERT, UPDATE, DELETE ON memory_documents TO daimyo_api, daimyo_engine;
GRANT SELECT, INSERT, UPDATE, DELETE ON memory_versions TO daimyo_api, daimyo_engine;
GRANT SELECT, INSERT, UPDATE, DELETE ON memory_chunks TO daimyo_api, daimyo_engine;
GRANT SELECT, INSERT, UPDATE, DELETE ON memory_dreams TO daimyo_api, daimyo_engine;

-- A store lists by path prefix, and the mount fetch reads a whole namespace.
CREATE INDEX memory_documents_prefix_idx
    ON memory_documents (org_id, store, namespace, path text_pattern_ops);
-- The indexer loop scans for documents whose index lags, across orgs.
CREATE INDEX memory_documents_unindexed_idx
    ON memory_documents (org_id, store)
    WHERE indexed_version < current_version OR (deleted AND indexed_version > 0);
-- A store's history is read newest first, whole store or one document.
CREATE INDEX memory_versions_store_idx
    ON memory_versions (org_id, store, namespace, created_at DESC);
CREATE INDEX memory_chunks_tsv_idx ON memory_chunks USING gin (tsv);
CREATE INDEX memory_dreams_store_idx
    ON memory_dreams (org_id, store, created_at DESC);
CREATE INDEX memory_stores_project_idx ON memory_stores (org_id, project);

COMMIT;
