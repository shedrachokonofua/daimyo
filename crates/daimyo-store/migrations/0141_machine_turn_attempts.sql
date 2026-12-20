-- The existing machine_instances.turn_task pointer owns the only live
-- attempt. Retain previous attempts for inspection, never scan them as jobs.
CREATE TABLE machine_turn_attempts (
    task_id text PRIMARY KEY REFERENCES tasks(id) ON DELETE CASCADE,
    instance_id text NOT NULL REFERENCES machine_instances(id) ON DELETE CASCADE,
    effect_key text NOT NULL,
    attempt integer NOT NULL CHECK (attempt BETWEEN 1 AND 16),
    request jsonb NOT NULL,
    retry_after integer CHECK (retry_after BETWEEN 1 AND 86400),
    reasons text[] NOT NULL,
    retry_at timestamptz,
    canceled boolean NOT NULL DEFAULT false,
    UNIQUE (instance_id, effect_key, attempt)
);

ALTER TABLE machine_turn_attempts ENABLE ROW LEVEL SECURITY;
CREATE POLICY attempts_org ON machine_turn_attempts USING (
    EXISTS (SELECT FROM machine_instances m WHERE m.id = instance_id
            AND m.org_id = current_setting('app.org_id', true))
);
GRANT SELECT, INSERT, UPDATE ON machine_turn_attempts TO daimyo_engine, daimyo_api;
