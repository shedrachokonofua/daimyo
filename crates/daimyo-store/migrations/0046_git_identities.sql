-- Durable GitLab identities and memberships owned by Daimyo; never credentials.
BEGIN;

CREATE TABLE git_identities (
    org_id text NOT NULL,
    agent text NOT NULL,
    gitlab_user_id bigint NOT NULL CHECK (gitlab_user_id > 0) UNIQUE,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, agent)
);

CREATE TABLE git_memberships (
    org_id text NOT NULL,
    agent text NOT NULL,
    kind text NOT NULL CHECK (kind IN ('group', 'project')),
    path text NOT NULL,
    gitlab_id bigint NOT NULL CHECK (gitlab_id > 0),
    access_level smallint NOT NULL CHECK (access_level IN (20, 30)),
    PRIMARY KEY (org_id, agent, kind, path),
    FOREIGN KEY (org_id, agent) REFERENCES git_identities (org_id, agent)
);

ALTER TABLE git_identities ENABLE ROW LEVEL SECURITY;
CREATE POLICY git_identities_org_isolation ON git_identities
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));
ALTER TABLE git_memberships ENABLE ROW LEVEL SECURITY;
CREATE POLICY git_memberships_org_isolation ON git_memberships
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

GRANT SELECT, INSERT, UPDATE, DELETE ON git_identities, git_memberships TO daimyo_engine;

COMMIT;
