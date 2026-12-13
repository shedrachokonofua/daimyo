-- Verified upload handles, immutable file sets, consumer pins, and pinned task
-- input selections (§8.6, §13, §18.1, decision 150).

CREATE TABLE upload_handles (
    handle          TEXT        PRIMARY KEY,
    org_id          TEXT        NOT NULL,
    source_kind     TEXT        NOT NULL,
    producer        TEXT        NOT NULL,
    task_id         TEXT,
    assignment_id   TEXT,
    source_key      TEXT        NOT NULL,
    artifact_name   TEXT,
    project         TEXT,
    content_type    TEXT,
    version_key     TEXT        NOT NULL,
    size_bytes      BIGINT      NOT NULL,
    sha256          TEXT        NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    CHECK (source_kind IN ('task_artifact', 'org_file')),
    CHECK (size_bytes >= 0)
);

CREATE INDEX idx_upload_handles_org_task
    ON upload_handles (org_id, task_id)
    WHERE task_id IS NOT NULL;

CREATE INDEX idx_upload_handles_org_source_key
    ON upload_handles (org_id, source_key, created_at DESC);

CREATE TABLE file_sets (
    id              TEXT        PRIMARY KEY,
    org_id          TEXT        NOT NULL,
    owner           TEXT        NOT NULL,
    key_digest      TEXT        NOT NULL,
    request_hash    TEXT        NOT NULL,
    assignment_id   TEXT,
    source_kind     TEXT        NOT NULL,
    source_task_id  TEXT,
    producer        TEXT        NOT NULL,
    seal_digest     TEXT,
    index_digest    TEXT        NOT NULL,
    file_count      INTEGER     NOT NULL,
    total_bytes     BIGINT      NOT NULL,
    state           TEXT        NOT NULL DEFAULT 'active',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    released_at     TIMESTAMPTZ,
    UNIQUE (org_id, owner, key_digest),
    CHECK (source_kind IN ('task', 'import')),
    CHECK (state IN ('active', 'released')),
    CHECK (file_count >= 0),
    CHECK (total_bytes >= 0)
);

CREATE INDEX idx_file_sets_org_owner_assignment
    ON file_sets (org_id, owner, assignment_id, id)
    WHERE assignment_id IS NOT NULL;

CREATE INDEX idx_file_sets_org_owner_id
    ON file_sets (org_id, owner, id);

CREATE TABLE file_set_entries (
    org_id          TEXT        NOT NULL,
    file_set_id     TEXT        NOT NULL REFERENCES file_sets (id) ON DELETE CASCADE,
    path            TEXT        NOT NULL,
    media           TEXT        NOT NULL,
    size_bytes      BIGINT      NOT NULL,
    sha256          TEXT        NOT NULL,
    source_handle   TEXT        NOT NULL,
    storage_key     TEXT        NOT NULL,
    PRIMARY KEY (file_set_id, path),
    CHECK (size_bytes >= 0)
);

CREATE TABLE file_set_pins (
    org_id          TEXT        NOT NULL,
    file_set_id     TEXT        NOT NULL REFERENCES file_sets (id) ON DELETE CASCADE,
    task_id         TEXT        NOT NULL,
    pinned_at       TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (file_set_id, task_id)
);

CREATE INDEX idx_file_set_pins_task
    ON file_set_pins (task_id);

CREATE TABLE task_pinned_inputs (
    task_id           TEXT        PRIMARY KEY,
    org_id            TEXT        NOT NULL,
    assignment_digest TEXT        NOT NULL,
    pinned_selection  JSONB       NOT NULL,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now()
);

ALTER TABLE upload_handles ENABLE ROW LEVEL SECURITY;
ALTER TABLE file_sets ENABLE ROW LEVEL SECURITY;
ALTER TABLE file_set_entries ENABLE ROW LEVEL SECURITY;
ALTER TABLE file_set_pins ENABLE ROW LEVEL SECURITY;
ALTER TABLE task_pinned_inputs ENABLE ROW LEVEL SECURITY;

CREATE POLICY upload_handles_org_isolation ON upload_handles
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

CREATE POLICY file_sets_org_isolation ON file_sets
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

CREATE POLICY file_set_entries_org_isolation ON file_set_entries
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

CREATE POLICY file_set_pins_org_isolation ON file_set_pins
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

CREATE POLICY task_pinned_inputs_org_isolation ON task_pinned_inputs
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

GRANT SELECT, INSERT, UPDATE, DELETE ON upload_handles TO daimyo_api, daimyo_engine;
GRANT SELECT, INSERT, UPDATE, DELETE ON file_sets TO daimyo_api, daimyo_engine;
GRANT SELECT, INSERT, UPDATE, DELETE ON file_set_entries TO daimyo_api, daimyo_engine;
GRANT SELECT, INSERT, UPDATE, DELETE ON file_set_pins TO daimyo_api, daimyo_engine;
GRANT SELECT, INSERT, UPDATE, DELETE ON task_pinned_inputs TO daimyo_api, daimyo_engine;
