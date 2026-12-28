-- Standalone tables avoid DDL locks on tasks and machine_instances.
-- No rows are needed for definitions that predate item links.
CREATE TABLE machine_serving_turns (
    task_id text PRIMARY KEY,
    org_id text NOT NULL,
    swarm_id text NOT NULL,
    item_id text NOT NULL
);
CREATE INDEX machine_serving_item ON machine_serving_turns (org_id, swarm_id, item_id);
ALTER TABLE machine_serving_turns ENABLE ROW LEVEL SECURITY;
CREATE POLICY machine_serving_org ON machine_serving_turns USING (org_id = current_setting('app.org_id', true));
GRANT SELECT, INSERT, DELETE ON machine_serving_turns TO daimyo_api, daimyo_engine;

-- One union of credited intervals per visit, independent of task ownership.
CREATE TABLE machine_visit_waits (
    instance_id text PRIMARY KEY,
    org_id text NOT NULL,
    visit bigint NOT NULL,
    credited tstzmultirange NOT NULL DEFAULT '{}',
    reported text[] NOT NULL DEFAULT '{}'
);
ALTER TABLE machine_visit_waits ENABLE ROW LEVEL SECURITY;
CREATE POLICY machine_visit_waits_org ON machine_visit_waits USING (org_id = current_setting('app.org_id', true));
GRANT SELECT, INSERT, UPDATE, DELETE ON machine_visit_waits TO daimyo_api, daimyo_engine;
