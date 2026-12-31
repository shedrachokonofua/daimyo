-- Durable event subscriptions, native/MCP/observed-read sources, heartbeat and
-- inactivity state, keyed findings, fixed-cadence/read-only MCP probes, named
-- session alarms, schedule Session/Swarm targets, and Machine continuation links.
--
-- Schema extensions plus updated `machine_effects.retry_policy` and
-- `machine_schedule_probe()` trigger (intentionally not `_additive_`-tagged
-- because step 1 replaces a generated column and its triggers, taking a brief
-- ACCESS EXCLUSIVE lock to rebuild `retry_policy` on `machine_effects`).
-- Existing subject-only triggers, schedules, event_waits, timers, and v1/v2
-- machines continue to work unchanged.

-- 1. Reclassify explicitly readOnly MCP calls as 'safe' in machine_effects.retry_policy
--    and support fixed cadence (no backoff/jitter) in machine_schedule_probe().
DROP TRIGGER IF EXISTS fence_unrepeatable_call ON machine_effects;
DROP TRIGGER IF EXISTS schedule_probe ON machine_effects;
DROP TRIGGER IF EXISTS record_execution ON machine_effects;

ALTER TABLE machine_effects
    DROP COLUMN retry_policy,
    ADD COLUMN retry_policy text GENERATED ALWAYS AS (
        CASE WHEN effect->>'effect' IS DISTINCT FROM 'call' THEN 'idempotent'
             WHEN NOT (effect->'request' ? 'tool')
              AND upper(coalesce(effect#>>'{request,method}','GET')) IN ('GET','HEAD','OPTIONS') THEN 'safe'
             WHEN (effect->'request' ? 'tool')
              AND effect->'readOnly' = 'true'::jsonb THEN 'safe'
             WHEN effect->'idempotent' = 'true'::jsonb THEN 'idempotent'
             ELSE 'reconcile' END
    ) STORED;

CREATE TRIGGER record_execution AFTER INSERT OR UPDATE OF status,claimed_until,uncertain,attempts
    ON machine_effects FOR EACH ROW EXECUTE FUNCTION record_execution();

CREATE TRIGGER fence_unrepeatable_call
    BEFORE UPDATE OF claimed_until,attempts,status,uncertain,not_before ON machine_effects
    FOR EACH ROW WHEN (OLD.status = 'pending' AND OLD.retry_policy = 'reconcile')
    EXECUTE FUNCTION fence_unrepeatable_call();

CREATE OR REPLACE FUNCTION machine_schedule_probe() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE
    policy jsonb := NEW.effect->'every';
    delay_s double precision;
BEGIN
    IF policy->'fixed' = 'true'::jsonb THEN
        delay_s := (policy->>'after')::float8;
        NEW.probe_at := now()+make_interval(secs=>delay_s);
    ELSE
        delay_s := least((policy->>'cap')::float8, (policy->>'after')::float8 *
            power(2,least(20,coalesce((policy->>'round')::int,0))));
        NEW.probe_at := now()+make_interval(secs=>delay_s*(0.8+random()*0.2));
    END IF;
    RETURN NEW;
END $$;

CREATE TRIGGER schedule_probe BEFORE UPDATE OF status ON machine_effects
    FOR EACH ROW WHEN (OLD.status='pending' AND NEW.status<>'pending' AND NEW.effect ? 'every'
        AND OLD.retry_policy='safe' AND NOT NEW.dispatch_canceled)
    EXECUTE FUNCTION machine_schedule_probe();

-- 2. Explicit continuation lineage and carried budgets on machine_instances (P2).
ALTER TABLE machine_instances
    ADD COLUMN predecessor_id text REFERENCES machine_instances(id),
    ADD COLUMN continued_by text REFERENCES machine_instances(id),
    ADD COLUMN stopped_reason text,
    ADD COLUMN carried_transitions integer NOT NULL DEFAULT 0,
    ADD COLUMN carried_reads bigint NOT NULL DEFAULT 0,
    ADD COLUMN carried_escalations bigint NOT NULL DEFAULT 0;

CREATE UNIQUE INDEX machine_single_successor
    ON machine_instances(predecessor_id) WHERE predecessor_id IS NOT NULL;

-- 3. Extend machine_trigger_subscriptions for typed sources, policies, fencing,
--    and owner principal preservation (backwards compatible with subject rows).
ALTER TABLE machine_trigger_subscriptions
    ADD COLUMN source jsonb,
    ADD COLUMN generation bigint NOT NULL DEFAULT 1,
    ADD COLUMN revision bigint NOT NULL DEFAULT 1,
    ADD COLUMN policy jsonb,
    ADD COLUMN status text NOT NULL DEFAULT 'active'
        CHECK (status IN ('active','paused','degraded','expired','deleted')),
    ADD COLUMN cursor text,
    ADD COLUMN degraded_reason text,
    ADD COLUMN expires_at timestamptz,
    ADD COLUMN owner_principal jsonb;

-- 4. Extend event_waits for non-NATS / wildcard sources and clean cancellation.
ALTER TABLE event_waits
    ADD COLUMN source jsonb,
    ADD COLUMN subscription_id text,
    ADD COLUMN matched_event_id text;

CREATE INDEX event_waits_open_source_idx
    ON event_waits(org_id) WHERE source IS NOT NULL AND matched_at IS NULL;

-- 5. Allow schedules to target a keyed session or swarm and attach heartbeat policy.
ALTER TABLE schedules
    ADD COLUMN target_session jsonb,
    ADD COLUMN target_swarm jsonb,
    ADD COLUMN policy jsonb;

-- 6. Optional stable name on session_alarm timers for replace-by-name / cancel-by-name.
ALTER TABLE timers
    ADD COLUMN name text;

CREATE UNIQUE INDEX idx_timers_session_alarm_name
    ON timers(target_id, name)
    WHERE kind = 'session_alarm' AND name IS NOT NULL AND fired_at IS NULL AND canceled_at IS NULL;

-- 7. Shared upstream reader checkpoints across equivalent subscribers.
CREATE TABLE event_reader_states (
    reader_key text PRIMARY KEY,
    org_id text NOT NULL,
    source jsonb NOT NULL,
    cursor text,
    checkpoint_established boolean NOT NULL DEFAULT false,
    upstream_mode text,
    last_success_at timestamptz,
    last_attempt_at timestamptz,
    last_error text,
    degraded_reason text,
    lag_ms bigint,
    retry_after_at timestamptz,
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX event_reader_states_org_idx ON event_reader_states(org_id);
ALTER TABLE event_reader_states ENABLE ROW LEVEL SECURITY;
CREATE POLICY event_reader_states_org ON event_reader_states
    USING (org_id = current_setting('app.org_id', true));
GRANT SELECT, INSERT, UPDATE, DELETE ON event_reader_states TO daimyo_api, daimyo_engine;

-- 8. Scoped runtime subscriptions for both Machine and non-Machine destinations.
CREATE TABLE event_subscriptions (
    id text PRIMARY KEY,
    org_id text NOT NULL,
    project text NOT NULL,
    name text NOT NULL,
    owner_sub text NOT NULL,
    owner_principal jsonb NOT NULL,
    created_by text NOT NULL,
    generation bigint NOT NULL DEFAULT 1,
    revision bigint NOT NULL DEFAULT 1,
    target_kind text NOT NULL CHECK (target_kind IN (
        'agent_operation','session','swarm','workflow','wait_event',
        'session_machine','swarm_machine','finding_only'
    )),
    target_ref jsonb NOT NULL,
    target_ref_key text NOT NULL,
    source jsonb NOT NULL,
    reader_key text NOT NULL,
    filter text,
    input_expr text,
    policy jsonb,
    status text NOT NULL DEFAULT 'active' CHECK (status IN (
        'active','paused','degraded','expired','deleted'
    )),
    degraded_reason text,
    expires_at timestamptz,
    paused_at timestamptz,
    deleted_at timestamptz,
    cursor text,
    checkpoint_established boolean NOT NULL DEFAULT false,
    baseline jsonb,
    last_success_at timestamptz,
    last_reconciled_at timestamptz,
    last_delivered_at timestamptz,
    last_attempt_at timestamptz,
    next_check_at timestamptz,
    last_progress_at timestamptz,
    inactivity_state text NOT NULL DEFAULT 'idle' CHECK (inactivity_state IN (
        'idle','armed','escalated','terminal'
    )),
    inactivity_deadline_at timestamptz,
    active_incident_key text,
    last_disposition text,
    last_error text,
    lag_ms bigint,
    sample_seq bigint NOT NULL DEFAULT 0,
    reads_count bigint NOT NULL DEFAULT 0,
    suppressions_count bigint NOT NULL DEFAULT 0,
    deliveries_count bigint NOT NULL DEFAULT 0,
    escalations_count bigint NOT NULL DEFAULT 0,
    turns_admitted bigint NOT NULL DEFAULT 0,
    failures_count bigint NOT NULL DEFAULT 0,
    bound_agent text,
    bound_task_id text,
    lease_token bigint NOT NULL DEFAULT 0,
    in_flight_until timestamptz,
    in_flight_generation bigint,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now()
);
CREATE UNIQUE INDEX event_subscriptions_active_key
    ON event_subscriptions(org_id, project, owner_sub, target_kind, target_ref_key, name)
    WHERE status <> 'deleted';
CREATE INDEX event_subscriptions_due_idx
    ON event_subscriptions(status, next_check_at)
    WHERE status IN ('active','degraded');
CREATE INDEX event_subscriptions_inactivity_idx
    ON event_subscriptions(inactivity_deadline_at)
    WHERE status IN ('active','degraded') AND inactivity_state = 'armed' AND inactivity_deadline_at IS NOT NULL;
CREATE INDEX event_subscriptions_reader_idx
    ON event_subscriptions(reader_key)
    WHERE status IN ('active','degraded');
CREATE INDEX event_subscriptions_org_owner_idx
    ON event_subscriptions(org_id, owner_sub, status);
CREATE INDEX event_subscriptions_bound_task_idx
    ON event_subscriptions(bound_task_id)
    WHERE bound_task_id IS NOT NULL AND status IN ('active','degraded','paused');
CREATE INDEX event_subscriptions_bound_agent_idx
    ON event_subscriptions(org_id, bound_agent)
    WHERE bound_agent IS NOT NULL AND status IN ('active','degraded','paused');
ALTER TABLE event_subscriptions ENABLE ROW LEVEL SECURITY;
CREATE POLICY event_subscriptions_org ON event_subscriptions
    USING (org_id = current_setting('app.org_id', true));
GRANT SELECT, INSERT, UPDATE, DELETE ON event_subscriptions TO daimyo_api, daimyo_engine;

-- 9. Durable commit-before-advance delivery & disposition ledger.
CREATE TABLE event_subscription_deliveries (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    org_id text NOT NULL,
    subscription_id text NOT NULL REFERENCES event_subscriptions(id) ON DELETE CASCADE,
    generation bigint NOT NULL,
    source_key text NOT NULL,
    upstream_event_id text NOT NULL,
    occurrence_time timestamptz NOT NULL,
    state text NOT NULL DEFAULT 'delivered' CHECK (state IN (
        'pending','delivered','suppressed','failed'
    )),
    disposition text NOT NULL,
    reason text,
    payload jsonb,
    dispatch_ref jsonb,
    attempts integer NOT NULL DEFAULT 0,
    last_error text,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (subscription_id, source_key, upstream_event_id)
);
CREATE INDEX event_sub_deliveries_sub_idx
    ON event_subscription_deliveries(subscription_id, id DESC);
CREATE INDEX event_sub_deliveries_pending_idx
    ON event_subscription_deliveries(subscription_id, id ASC)
    WHERE state = 'pending';
CREATE INDEX event_sub_deliveries_created_idx
    ON event_subscription_deliveries(created_at);
ALTER TABLE event_subscription_deliveries ENABLE ROW LEVEL SECURITY;
CREATE POLICY event_sub_deliveries_org ON event_subscription_deliveries
    USING (org_id = current_setting('app.org_id', true));
GRANT SELECT, INSERT, UPDATE, DELETE ON event_subscription_deliveries TO daimyo_api, daimyo_engine;

-- 10. Keyed observation findings (distinct from delivery deduplication).
CREATE SEQUENCE observation_findings_change_seq;
GRANT USAGE, SELECT ON SEQUENCE observation_findings_change_seq TO daimyo_api, daimyo_engine;

CREATE TABLE observation_findings (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    change_seq bigint NOT NULL DEFAULT nextval('observation_findings_change_seq'),
    org_id text NOT NULL,
    project text NOT NULL,
    owner_sub text NOT NULL,
    subscription_id text NOT NULL REFERENCES event_subscriptions(id) ON DELETE CASCADE,
    finding_key text NOT NULL,
    subject_ref text NOT NULL,
    revision bigint NOT NULL DEFAULT 1,
    state text NOT NULL CHECK (state IN ('open','updated','resolved','withdrawn')),
    payload_digest text NOT NULL,
    result jsonb NOT NULL,
    source_refs jsonb NOT NULL DEFAULT '[]'::jsonb,
    observed_at timestamptz NOT NULL,
    created_at timestamptz NOT NULL DEFAULT now(),
    updated_at timestamptz NOT NULL DEFAULT now(),
    UNIQUE (subscription_id, finding_key)
);
CREATE INDEX observation_findings_owner_idx
    ON observation_findings(org_id, owner_sub, state, updated_at DESC);
CREATE INDEX observation_findings_sub_seq_idx
    ON observation_findings(subscription_id, id);
CREATE INDEX observation_findings_sub_change_seq_idx
    ON observation_findings(subscription_id, change_seq);
ALTER TABLE observation_findings ENABLE ROW LEVEL SECURITY;
CREATE POLICY observation_findings_org ON observation_findings
    USING (org_id = current_setting('app.org_id', true));
GRANT SELECT, INSERT, UPDATE, DELETE ON observation_findings TO daimyo_api, daimyo_engine;
