-- Per-key trigger locks and cooldowns for event-triggered workflows.
BEGIN;

CREATE TABLE workflow_trigger_keys (
    org             text NOT NULL,
    workflow        text NOT NULL,
    trigger_key     text NOT NULL,
    active_run_id   text,
    last_started_at timestamptz NOT NULL,
    cooldown_until  timestamptz,
    PRIMARY KEY (org, workflow, trigger_key)
);

-- Fast release when a workflow run reaches a terminal state.
CREATE INDEX workflow_trigger_keys_active_run_idx
    ON workflow_trigger_keys (active_run_id)
    WHERE active_run_id IS NOT NULL;

ALTER TABLE workflow_trigger_keys ENABLE ROW LEVEL SECURITY;
CREATE POLICY workflow_trigger_keys_org_isolation ON workflow_trigger_keys
    USING (org = current_setting('app.org_id', true))
    WITH CHECK (org = current_setting('app.org_id', true));

GRANT SELECT, INSERT, UPDATE, DELETE ON workflow_trigger_keys TO daimyo_api, daimyo_engine;

COMMIT;
