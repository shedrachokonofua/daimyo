CREATE TABLE workflow_signals(
 id text PRIMARY KEY,
 seq bigint GENERATED ALWAYS AS IDENTITY,
 org_id text NOT NULL,
 run_id text NOT NULL REFERENCES workflow_runs(id),
 sender text NOT NULL,
 receipt_key text,
 name text NOT NULL,
 input jsonb NOT NULL,
 status text NOT NULL CHECK(status IN ('pending','consumed','superseded','dead_letter')),
 detail jsonb,
 created_at timestamptz NOT NULL DEFAULT now(),
 UNIQUE(run_id,sender,receipt_key)
);
CREATE INDEX workflow_inbox ON workflow_signals(run_id,name,seq) WHERE status='pending';
ALTER TABLE workflow_signals ENABLE ROW LEVEL SECURITY;
CREATE POLICY workflow_signal_org ON workflow_signals USING (org_id=current_setting('app.org_id',true));
GRANT SELECT,INSERT,UPDATE ON workflow_signals TO daimyo_api,daimyo_engine;
ALTER TABLE workflow_runs ADD COLUMN parent_run_id text REFERENCES workflow_runs(id),
 ADD COLUMN parent_close_policy text NOT NULL DEFAULT 'abandon';
CREATE INDEX child_owner ON workflow_runs(parent_run_id) WHERE parent_run_id IS NOT NULL;
