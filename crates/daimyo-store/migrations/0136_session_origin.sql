-- A session may be created by a single turn or an independent task.
-- Ownership and fork ancestry do not identify the lifetime of this work.
ALTER TABLE sessions ADD COLUMN spawned_by_task text REFERENCES tasks(id) ON DELETE SET NULL;
CREATE INDEX sessions_active_origin ON sessions(spawned_by_task)
    WHERE spawned_by_task IS NOT NULL AND state <> 'closed';

-- Only effects from the decision starting a turn share its lifetime.
ALTER TABLE machine_instances ADD COLUMN turn_seq bigint;
ALTER TABLE machine_effects ADD COLUMN dispatch_canceled boolean NOT NULL DEFAULT false;

-- A worker may own the effect row and be waiting for the closing host.
-- Reference only the host so registering a cancellation never waits for it.
CREATE TABLE machine_dispatch_stops (
    effect_id bigint PRIMARY KEY,
    org_id text NOT NULL,
    instance_id text NOT NULL REFERENCES machine_instances(id) ON DELETE CASCADE
);
ALTER TABLE machine_dispatch_stops ENABLE ROW LEVEL SECURITY;
CREATE POLICY machine_dispatch_stops_org ON machine_dispatch_stops
    USING (org_id = current_setting('app.org_id', true));
GRANT SELECT, INSERT, DELETE ON machine_dispatch_stops TO daimyo_engine;
