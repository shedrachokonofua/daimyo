-- SPEC-0005 Stage 1B: Runtime Swarms (swarms, swarm_events, swarm_items)
-- plus session/task/approval linkage columns.

BEGIN;

CREATE TABLE swarms (
    id                      text PRIMARY KEY,
    org_id                  text NOT NULL,
    project                 text NOT NULL,
    owner                   text NOT NULL,
    state                   text NOT NULL CHECK (state IN ('open', 'closing', 'closed')),
    ttl_s                   bigint NOT NULL,
    expires_at              timestamptz NOT NULL,
    budget_usd              double precision,
    member_turn_budget_usd  double precision,
    settled_spend_usd       double precision NOT NULL DEFAULT 0,
    max_hops                integer NOT NULL DEFAULT 6,
    max_members             integer NOT NULL DEFAULT 32,
    max_concurrent_sessions integer,
    approvers               text[] NOT NULL DEFAULT '{}',
    metadata                jsonb NOT NULL DEFAULT '{}'::jsonb,
    seq                     bigint NOT NULL DEFAULT 0,
    created_at              timestamptz NOT NULL DEFAULT now(),
    updated_at              timestamptz NOT NULL DEFAULT now(),
    ended_at                timestamptz
);

CREATE INDEX idx_swarms_org_project_state
    ON swarms (org_id, project, state, id DESC);
CREATE INDEX idx_swarms_open_expires
    ON swarms (expires_at)
    WHERE state = 'open';

CREATE TABLE swarm_events (
    swarm_id    text NOT NULL REFERENCES swarms(id),
    seq         bigint NOT NULL,
    org_id      text NOT NULL,
    kind        text NOT NULL CHECK (kind IN (
                    'swarm.state',
                    'swarm.message',
                    'swarm.member',
                    'swarm.item',
                    'swarm.approval',
                    'swarm.message_dropped',
                    'swarm.idle'
                )),
    actor            text NOT NULL,
    author_kind      text NOT NULL CHECK (author_kind IN ('user', 'service', 'member', 'engine')),
    author_principal text NOT NULL,
    payload          jsonb NOT NULL DEFAULT '{}'::jsonb,
    created_at       timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (swarm_id, seq)
);

CREATE INDEX idx_swarm_events_kind
    ON swarm_events (swarm_id, kind, seq);

CREATE TABLE swarm_items (
    id              text PRIMARY KEY,
    swarm_id        text NOT NULL REFERENCES swarms(id),
    org_id          text NOT NULL,
    title           text NOT NULL,
    description     text NOT NULL DEFAULT '',
    status          text NOT NULL CHECK (status IN ('open', 'in_progress', 'blocked', 'done', 'canceled')),
    assignee        text,
    lease_expires_at timestamptz,
    created_by      text NOT NULL,
    blocked_by      text[] NOT NULL DEFAULT '{}',
    wake_on_unblock boolean NOT NULL DEFAULT true,
    result          jsonb,
    metadata        jsonb NOT NULL DEFAULT '{}'::jsonb,
    version         bigint NOT NULL DEFAULT 1,
    created_at      timestamptz NOT NULL DEFAULT now(),
    updated_at      timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX idx_swarm_items_swarm
    ON swarm_items (swarm_id, created_at, id);
CREATE INDEX idx_swarm_items_in_progress
    ON swarm_items (swarm_id)
    WHERE status = 'in_progress';
CREATE INDEX idx_swarm_items_blocked_by
    ON swarm_items USING GIN (blocked_by);

ALTER TABLE sessions
    ADD COLUMN swarm_id text REFERENCES swarms(id),
    ADD COLUMN swarm_alias text,
    ADD COLUMN swarm_reply_to text,
    ADD COLUMN swarm_turn_budget_usd double precision;

CREATE UNIQUE INDEX idx_sessions_swarm_alias_active
    ON sessions (swarm_id, swarm_alias)
    WHERE swarm_id IS NOT NULL AND state <> 'closed';

CREATE INDEX idx_sessions_swarm
    ON sessions (swarm_id)
    WHERE swarm_id IS NOT NULL;

ALTER TABLE tasks
    ADD COLUMN swarm_id text REFERENCES swarms(id),
    ADD COLUMN swarm_reserved_usd double precision,
    ADD COLUMN swarm_hop integer NOT NULL DEFAULT 0;

CREATE INDEX idx_tasks_swarm_active
    ON tasks (swarm_id)
    WHERE swarm_id IS NOT NULL
      AND state IN ('pending', 'admitted', 'starting', 'running', 'canceling');

ALTER TABLE approvals
    ADD COLUMN swarm_id text REFERENCES swarms(id);

CREATE INDEX idx_approvals_swarm_open
    ON approvals (swarm_id)
    WHERE swarm_id IS NOT NULL AND state = 'open';

ALTER TABLE swarms ENABLE ROW LEVEL SECURITY;
ALTER TABLE swarm_events ENABLE ROW LEVEL SECURITY;
ALTER TABLE swarm_items ENABLE ROW LEVEL SECURITY;

CREATE POLICY swarms_org_isolation ON swarms
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));
CREATE POLICY swarm_events_org_isolation ON swarm_events
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));
CREATE POLICY swarm_items_org_isolation ON swarm_items
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

GRANT SELECT, INSERT, UPDATE, DELETE ON swarms TO daimyo_api, daimyo_engine;
GRANT SELECT, INSERT, UPDATE, DELETE ON swarm_events TO daimyo_api, daimyo_engine;
GRANT SELECT, INSERT, UPDATE, DELETE ON swarm_items TO daimyo_api, daimyo_engine;

COMMIT;
