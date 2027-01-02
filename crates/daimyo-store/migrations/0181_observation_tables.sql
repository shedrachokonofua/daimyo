-- New durable observation tables (zero locks on existing tables).

-- 1. Shared upstream reader checkpoints across equivalent subscribers.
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

-- 2. Scoped runtime subscriptions for both Machine and non-Machine destinations.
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

-- 3. Durable commit-before-advance delivery & disposition ledger.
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

-- 4. Keyed observation findings (distinct from delivery deduplication).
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
