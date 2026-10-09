-- Sandboxes (§10, S2).
--
-- A sandbox is a Kata pod owned by a run or by an external principal. The row
-- is created before the pod and survives the pod's deletion so a caller can
-- still read its final state.

BEGIN;
-- A sandbox class mirrored from its CRD (S1). `ready` is true only when the
-- image is pinned to a digest, which is what the sandbox service checks.
CREATE TABLE sandbox_classes (
    org_id     text NOT NULL,
    name       text NOT NULL,
    spec       jsonb NOT NULL,
    generation bigint NOT NULL DEFAULT 1,
    ready      bool NOT NULL DEFAULT false,
    updated_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, name)
);

ALTER TABLE sandbox_classes ENABLE ROW LEVEL SECURITY;
CREATE POLICY sandbox_classes_org_isolation ON sandbox_classes
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

GRANT SELECT, INSERT, UPDATE, DELETE ON sandbox_classes TO daimyo_api, daimyo_engine;


CREATE TABLE sandboxes (
    id         text PRIMARY KEY,
    org_id     text NOT NULL,
    class      text NOT NULL,
    owner_kind text NOT NULL,
    owner      text NOT NULL,
    state      text NOT NULL,
    pod        text,
    expires_at timestamptz NOT NULL,
    labels     jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);

-- Quota counts and the reaper both scan by org and state.
CREATE INDEX sandboxes_org_state_idx ON sandboxes (org_id, state);
-- Deleting a run's sandboxes looks them up by owner.
CREATE INDEX sandboxes_owner_idx ON sandboxes (owner) WHERE state <> 'deleted';
-- The reaper scans for expiry.
CREATE INDEX sandboxes_expiry_idx ON sandboxes (expires_at) WHERE state <> 'deleted';

ALTER TABLE sandboxes ENABLE ROW LEVEL SECURITY;
CREATE POLICY sandboxes_org_isolation ON sandboxes
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

GRANT SELECT, INSERT, UPDATE, DELETE ON sandboxes TO daimyo_api, daimyo_engine;

COMMIT;
