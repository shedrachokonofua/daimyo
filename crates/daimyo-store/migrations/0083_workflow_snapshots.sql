-- Immutable content-addressed workflow spec snapshots so in-flight runs
-- always finish on the exact spec they started on, even across CRD upgrades,
-- same-generation rewrites, or delete+recreate generation resets.
BEGIN;

CREATE TABLE workflow_snapshots (
    org_id      text NOT NULL,
    spec_hash   text NOT NULL,
    spec        jsonb NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, spec_hash)
);

ALTER TABLE workflow_snapshots ENABLE ROW LEVEL SECURITY;
CREATE POLICY workflow_snapshots_org_isolation ON workflow_snapshots
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

GRANT SELECT, INSERT ON workflow_snapshots TO daimyo_api, daimyo_engine;

ALTER TABLE workflows
    ADD COLUMN spec_hash text;

ALTER TABLE workflow_runs
    ADD COLUMN spec_hash text;

-- Single canonical hash helper (Postgres jsonb::text is deterministic across
-- key ordering and whitespace) used by backfill, triggers, and new writes so
-- pre-cutover replicas and new replicas produce identical hashes.
CREATE OR REPLACE FUNCTION daimyo_workflow_spec_hash(spec jsonb)
RETURNS text
LANGUAGE sql
IMMUTABLE
STRICT
AS $$
    SELECT encode(sha256(convert_to(spec::text, 'UTF8')), 'hex');
$$;

-- Backfill current mirrored workflows and their immutable snapshots.
UPDATE workflows
SET spec_hash = daimyo_workflow_spec_hash(spec)
WHERE spec_hash IS NULL;

INSERT INTO workflow_snapshots (org_id, spec_hash, spec)
SELECT org_id, spec_hash, spec
FROM workflows
WHERE spec_hash IS NOT NULL
ON CONFLICT (org_id, spec_hash) DO NOTHING;

-- Backfill active pre-migration runs ONLY where provenance proves the workflow
-- mirror has not changed since the run started (same generation AND created at
-- or after the mirror's updated_at). Older runs whose workflow changed stay
-- spec_hash = NULL and fail cleanly on their next advance.
UPDATE workflow_runs wr
SET spec_hash = w.spec_hash
FROM workflows w
WHERE wr.spec_hash IS NULL
  AND wr.state IN ('pending', 'running')
  AND w.org_id = wr.org_id
  AND w.name = wr.workflow
  AND w.generation = wr.generation
  AND wr.created_at >= w.updated_at;

-- Keep workflows.spec_hash and workflow_snapshots in sync on every insert or
-- spec update (including writes from pre-cutover replicas during rollouts).
CREATE OR REPLACE FUNCTION daimyo_workflows_snapshot_trigger()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    NEW.spec_hash := daimyo_workflow_spec_hash(NEW.spec);
    INSERT INTO workflow_snapshots (org_id, spec_hash, spec)
    VALUES (NEW.org_id, NEW.spec_hash, NEW.spec)
    ON CONFLICT (org_id, spec_hash) DO NOTHING;
    RETURN NEW;
END;
$$;

CREATE TRIGGER workflows_snapshot_sync
    BEFORE INSERT OR UPDATE OF spec ON workflows
    FOR EACH ROW
    EXECUTE FUNCTION daimyo_workflows_snapshot_trigger();

-- Pin workflow_runs.spec_hash from the admitted workflow row on insert whenever
-- the caller did not pass one explicitly (covers pre-cutover replicas during
-- rolling upgrades and direct store callers).
CREATE OR REPLACE FUNCTION daimyo_workflow_runs_pin_snapshot_trigger()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
    IF NEW.spec_hash IS NULL THEN
        SELECT w.spec_hash INTO NEW.spec_hash
        FROM workflows w
        WHERE w.org_id = NEW.org_id
          AND w.name = NEW.workflow
          AND w.generation = NEW.generation;
    END IF;
    RETURN NEW;
END;
$$;

CREATE TRIGGER workflow_runs_pin_snapshot
    BEFORE INSERT ON workflow_runs
    FOR EACH ROW
    EXECUTE FUNCTION daimyo_workflow_runs_pin_snapshot_trigger();

COMMIT;
