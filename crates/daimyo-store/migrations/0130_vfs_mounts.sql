-- Session workspaces (roadmap #42, D15): the mount table of every session and
-- the versions its mounts name. A version's bytes live in the org bucket
-- (`vfs/versions/<id>.json.zst` naming journal state archives); a row here
-- records that it exists, who made it and how big it is.
--
-- A writable mount has at most one live copy (`live_at`, `live_epoch`).
-- Epochs are drawn from `lease_fencing_tokens`, the lease fencing sequence,
-- so a new claim always outranks every earlier one and a rewind never
-- decreases them (INV-VFS-2, INV-REWIND-4). Publishing a version is the
-- fenced write (INV-VFS-3): `daimyo-store/src/vfs.rs` `commit_version`
-- checks location, epoch and base under the row lock.

CREATE TABLE vfs_versions (
    org_id       text        NOT NULL,
    id           text        NOT NULL CHECK (id ~ '^[0-9a-f]{64}$'),
    parent       text,
    backend      text        NOT NULL,
    file_count   bigint      NOT NULL CHECK (file_count >= 0),
    total_bytes  bigint      NOT NULL CHECK (total_bytes >= 0),
    created_by   text        NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, id),
    FOREIGN KEY (org_id, parent) REFERENCES vfs_versions (org_id, id)
);

CREATE TABLE vfs_mounts (
    org_id       text        NOT NULL,
    session_id   text        NOT NULL REFERENCES sessions (id) ON DELETE CASCADE,
    path         text        NOT NULL,
    source_kind  text        NOT NULL
        CHECK (source_kind IN ('repo', 'fileset', 'artifact', 'scratch', 'cache')),
    source_name  text,
    version      text,
    mode         text        NOT NULL CHECK (mode IN ('ro', 'rw')),
    exclusions   text        NOT NULL DEFAULT 'workspace'
        CHECK (exclusions IN ('workspace', 'none')),
    live_at      text,
    live_epoch   bigint,
    created_at   timestamptz NOT NULL DEFAULT now(),
    updated_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (session_id, path),
    FOREIGN KEY (org_id, version) REFERENCES vfs_versions (org_id, id),
    CHECK ((source_kind = 'scratch') = (source_name IS NULL)),
    CHECK ((live_at IS NULL) = (live_epoch IS NULL)),
    -- Only a writable mount has a live copy.
    CHECK (mode = 'rw' OR live_at IS NULL),
    -- Local-only mounts have no versions and no live copy.
    CHECK (source_kind NOT IN ('scratch', 'cache') OR (version IS NULL AND live_at IS NULL))
);
CREATE INDEX vfs_mounts_org_session ON vfs_mounts (org_id, session_id);
CREATE INDEX vfs_mounts_version ON vfs_mounts (org_id, version) WHERE version IS NOT NULL;

ALTER TABLE vfs_versions ENABLE ROW LEVEL SECURITY;
ALTER TABLE vfs_mounts ENABLE ROW LEVEL SECURITY;

CREATE POLICY vfs_versions_org_isolation ON vfs_versions
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

CREATE POLICY vfs_mounts_org_isolation ON vfs_mounts
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

GRANT SELECT, INSERT ON vfs_versions TO daimyo_api, daimyo_engine;
GRANT SELECT, INSERT, UPDATE, DELETE ON vfs_mounts TO daimyo_api, daimyo_engine;
GRANT USAGE ON SEQUENCE lease_fencing_tokens TO daimyo_api, daimyo_engine;
