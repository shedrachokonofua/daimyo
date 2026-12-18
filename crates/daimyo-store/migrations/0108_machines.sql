-- Session and swarm machines (roadmap #2, #5, #6, #11). A machine belongs to
-- its host (a session or a swarm); there is no user-facing machine resource.

CREATE TABLE machine_instances (
    id          text PRIMARY KEY,
    org_id      text NOT NULL,
    project     text NOT NULL,
    host_kind   text NOT NULL CHECK (host_kind IN ('session', 'swarm')),
    host_id     text NOT NULL,
    -- The definition the instance is pinned to, and its hash (revision pinning, #10).
    def         jsonb NOT NULL,
    def_hash    text NOT NULL,
    revision    text,
    -- The kernel snapshot: state, data, visit, transitions, flags.
    snapshot    jsonb NOT NULL,
    state       text NOT NULL,
    status      text NOT NULL DEFAULT 'active'
                CHECK (status IN ('active', 'completed', 'failed', 'closed')),
    -- The host capability ceiling the instance was admitted under.
    ceiling     jsonb NOT NULL DEFAULT '{}'::jsonb,
    -- The principal effects act as (the host's owner, authenticated at attach).
    principal   jsonb NOT NULL,
    -- The turn the machine is waiting on, so a missed completion hook is
    -- reconciled into a turnEnded item.
    turn_task   text,
    -- Compare-and-swap version and the next inbox / journal sequence.
    version     bigint NOT NULL DEFAULT 0,
    next_seq    bigint NOT NULL DEFAULT 1,
    journal_seq bigint NOT NULL DEFAULT 0,
    needs_pump  boolean NOT NULL DEFAULT false,
    created_at  timestamptz NOT NULL DEFAULT now(),
    updated_at  timestamptz NOT NULL DEFAULT now(),
    UNIQUE (host_kind, host_id)
);
CREATE INDEX machine_instances_pump ON machine_instances (updated_at) WHERE needs_pump;
CREATE INDEX machine_instances_turn ON machine_instances (turn_task) WHERE turn_task IS NOT NULL;

-- The unified durable inbox (#5): every wake vector, with verified provenance.
CREATE TABLE machine_inbox (
    id          text PRIMARY KEY,
    instance_id text NOT NULL REFERENCES machine_instances (id) ON DELETE CASCADE,
    org_id      text NOT NULL,
    seq         bigint NOT NULL,
    kind        text NOT NULL,
    name        text,
    payload     jsonb NOT NULL DEFAULT 'null'::jsonb,
    author_kind text NOT NULL CHECK (author_kind IN ('user', 'service', 'member', 'engine', 'machine')),
    trust       text NOT NULL CHECK (trust IN ('private', 'external')),
    sender      text,
    hop         integer NOT NULL DEFAULT 0,
    dedupe_key  text,
    status      text NOT NULL DEFAULT 'pending'
                CHECK (status IN ('pending', 'consumed', 'superseded', 'dead_letter', 'rejected', 'ignored')),
    reason      text,
    journal_seq bigint,
    created_at  timestamptz NOT NULL DEFAULT now(),
    settled_at  timestamptz,
    UNIQUE (instance_id, seq),
    UNIQUE (instance_id, dedupe_key)
);
CREATE INDEX machine_inbox_pending ON machine_inbox (instance_id, seq) WHERE status = 'pending';

-- The control-plane journal (#6): one row per committed decision, written in
-- the same transaction as the snapshot, the inbox settlement and the effects.
CREATE TABLE machine_journal (
    instance_id text NOT NULL REFERENCES machine_instances (id) ON DELETE CASCADE,
    seq         bigint NOT NULL,
    org_id      text NOT NULL,
    from_state  text NOT NULL,
    to_state    text NOT NULL,
    handler     integer,
    settled     jsonb NOT NULL,
    effects     jsonb NOT NULL,
    data        jsonb NOT NULL,
    trace       jsonb NOT NULL,
    trace_dropped integer NOT NULL DEFAULT 0,
    created_at  timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (instance_id, seq)
);

-- Effects that leave the database (turns, steers, recruits, cross-host
-- signals) are applied after commit from this outbox, exactly once per
-- (instance, journal seq, ordinal).
CREATE TABLE machine_effects (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    instance_id text NOT NULL REFERENCES machine_instances (id) ON DELETE CASCADE,
    org_id      text NOT NULL,
    journal_seq bigint NOT NULL,
    ordinal     integer NOT NULL,
    effect      jsonb NOT NULL,
    status      text NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'applied', 'failed')),
    attempts    integer NOT NULL DEFAULT 0,
    error       text,
    result      jsonb,
    created_at  timestamptz NOT NULL DEFAULT now(),
    applied_at  timestamptz,
    UNIQUE (instance_id, journal_seq, ordinal)
);
CREATE INDEX machine_effects_pending ON machine_effects (id) WHERE status = 'pending';

-- Named alarms and state timeouts, scheduled in the transition's transaction.
CREATE TABLE machine_timers (
    instance_id text NOT NULL REFERENCES machine_instances (id) ON DELETE CASCADE,
    name        text NOT NULL,
    org_id      text NOT NULL,
    kind        text NOT NULL CHECK (kind IN ('alarm', 'timeout')),
    due_at      timestamptz NOT NULL,
    payload     jsonb NOT NULL DEFAULT 'null'::jsonb,
    PRIMARY KEY (instance_id, name)
);
CREATE INDEX machine_timers_due ON machine_timers (due_at);

ALTER TABLE machine_instances ENABLE ROW LEVEL SECURITY;
ALTER TABLE machine_inbox ENABLE ROW LEVEL SECURITY;
ALTER TABLE machine_journal ENABLE ROW LEVEL SECURITY;
ALTER TABLE machine_effects ENABLE ROW LEVEL SECURITY;
ALTER TABLE machine_timers ENABLE ROW LEVEL SECURITY;
CREATE POLICY machine_instances_org ON machine_instances USING (org_id = current_setting('app.org_id', true));
CREATE POLICY machine_inbox_org ON machine_inbox USING (org_id = current_setting('app.org_id', true));
CREATE POLICY machine_journal_org ON machine_journal USING (org_id = current_setting('app.org_id', true));
CREATE POLICY machine_effects_org ON machine_effects USING (org_id = current_setting('app.org_id', true));
CREATE POLICY machine_timers_org ON machine_timers USING (org_id = current_setting('app.org_id', true));
GRANT SELECT, INSERT, UPDATE, DELETE ON machine_instances, machine_inbox, machine_journal, machine_effects, machine_timers TO daimyo_api, daimyo_engine;
