-- Org files (M7, §11c.2).
--
-- One row per object a caller registered through the files API. The bytes
-- live in the org bucket under the key; this row holds the metadata the API
-- lists and authorizes against, and the expiry the sweeper deletes by.
--
-- `tasks/`, `sessions/`, `memory/` and `datasets/` prefixes are written by
-- the engine and are not registered here. A key is unique per org.
BEGIN;

CREATE TABLE files (
    org_id       text NOT NULL,
    key          text NOT NULL,
    owner        text NOT NULL,
    project      text,
    content_type text,
    size_bytes   bigint,
    expires_at   timestamptz,
    created_at   timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, key)
);

ALTER TABLE files ENABLE ROW LEVEL SECURITY;

CREATE POLICY files_org_isolation ON files
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

GRANT SELECT, INSERT, UPDATE, DELETE ON files TO daimyo_api, daimyo_engine;

-- The list route pages by prefix, and the expiry sweeper scans by expiry.
CREATE INDEX files_prefix_idx ON files (org_id, key text_pattern_ops);
CREATE INDEX files_expiry_idx ON files (expires_at) WHERE expires_at IS NOT NULL;

COMMIT;
