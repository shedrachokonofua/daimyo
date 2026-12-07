-- Durable per-key trigger batches for debounced/batched workflows.
BEGIN;

CREATE TABLE workflow_trigger_batches (
    id            text PRIMARY KEY,
    org           text NOT NULL,
    workflow      text NOT NULL,
    project       text NOT NULL,
    trigger_index int NOT NULL,
    trigger_key   text NOT NULL,
    events        jsonb NOT NULL,
    event_count   int NOT NULL,
    flush_at      timestamptz NOT NULL,
    created_at    timestamptz NOT NULL DEFAULT now()
);

-- At most one open batch per (org, workflow, trigger_index, trigger_key).
CREATE UNIQUE INDEX workflow_trigger_batches_key_idx
    ON workflow_trigger_batches (org, workflow, trigger_index, trigger_key);

-- Fast scan of batches due to flush in each org.
CREATE INDEX workflow_trigger_batches_due_idx
    ON workflow_trigger_batches (org, flush_at);

ALTER TABLE workflow_trigger_batches ENABLE ROW LEVEL SECURITY;
CREATE POLICY workflow_trigger_batches_org_isolation ON workflow_trigger_batches
    USING (org = current_setting('app.org_id', true))
    WITH CHECK (org = current_setting('app.org_id', true));

GRANT SELECT, INSERT, UPDATE, DELETE ON workflow_trigger_batches TO daimyo_api, daimyo_engine;

COMMIT;
