-- Budget as an organisation-owned runtime resource with optional parent
-- hierarchy, guarded mutation idempotency, row-locked reservations, per-turn
-- virtual key tracking, and a cursor-paged cost feed (§8.3–8.5, 00-read-first §0.2 item 9).

CREATE TABLE budgets (
    org_id                TEXT        NOT NULL,
    id                    TEXT        NOT NULL,
    parent_id             TEXT,
    period                TEXT        NOT NULL,
    period_start          TIMESTAMPTZ,
    period_end            TIMESTAMPTZ,
    limit_microusd        BIGINT      NOT NULL,
    settled_microusd      BIGINT      NOT NULL DEFAULT 0,
    enabled               BOOLEAN     NOT NULL DEFAULT true,
    version               BIGINT      NOT NULL DEFAULT 1,
    last_mutation_key     TEXT,
    provider_state        TEXT        NOT NULL DEFAULT 'synced',
    litellm_user_id       TEXT        NOT NULL,
    provider_spend_microusd BIGINT    NOT NULL DEFAULT 0,
    provider_as_of        TIMESTAMPTZ,
    created_by            TEXT        NOT NULL,
    created_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at            TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, id),
    FOREIGN KEY (org_id, parent_id) REFERENCES budgets (org_id, id),
    CHECK (period IN ('lifetime', 'utc_week', 'utc_month')),
    CHECK (limit_microusd >= 0),
    CHECK (settled_microusd >= 0),
    CHECK (provider_spend_microusd >= 0),
    CHECK (provider_state IN ('synced', 'pending', 'unavailable'))
);

CREATE INDEX idx_budgets_parent ON budgets (org_id, parent_id) WHERE parent_id IS NOT NULL;

CREATE TABLE budget_mutations (
    org_id          TEXT        NOT NULL,
    budget_id       TEXT        NOT NULL,
    key_digest      TEXT        NOT NULL,
    idempotency_key TEXT        NOT NULL,
    request_digest  TEXT        NOT NULL,
    state           TEXT        NOT NULL,
    version         BIGINT      NOT NULL,
    period_start    TIMESTAMPTZ,
    limit_microusd  BIGINT      NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, budget_id, key_digest),
    CHECK (state IN ('pending', 'applied', 'refused'))
);

-- One row per (task_id, budget_id) leg along the budget's ancestor chain so
-- active reserved spend on any parent or leaf budget is an indexed SUM.
CREATE TABLE budget_reservation_legs (
    task_id           TEXT        NOT NULL,
    org_id            TEXT        NOT NULL,
    budget_id         TEXT        NOT NULL,
    reserved_microusd BIGINT      NOT NULL,
    settled           BOOLEAN     NOT NULL DEFAULT false,
    created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (task_id, org_id, budget_id),
    FOREIGN KEY (org_id, budget_id) REFERENCES budgets (org_id, id),
    CHECK (reserved_microusd >= 0)
);

CREATE INDEX idx_budget_reservation_legs_open
    ON budget_reservation_legs (org_id, budget_id)
    WHERE NOT settled;

CREATE TABLE budget_cost_entries (
    seq             BIGSERIAL   PRIMARY KEY,
    org_id          TEXT        NOT NULL,
    budget_id       TEXT        NOT NULL,
    task_id         TEXT        NOT NULL,
    label           TEXT,
    operation       TEXT,
    version         BIGINT      NOT NULL,
    amount_microusd BIGINT      NOT NULL,
    final           BOOLEAN     NOT NULL DEFAULT false,
    period_start    TIMESTAMPTZ,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    FOREIGN KEY (org_id, budget_id) REFERENCES budgets (org_id, id),
    UNIQUE (org_id, budget_id, task_id, version)
);

CREATE INDEX idx_budget_cost_entries_feed
    ON budget_cost_entries (org_id, budget_id, seq);

CREATE TABLE task_budget_keys (
    key_id          TEXT        PRIMARY KEY,
    org_id          TEXT        NOT NULL,
    budget_id       TEXT        NOT NULL,
    task_id         TEXT        NOT NULL,
    period_start    TIMESTAMPTZ,
    litellm_user_id TEXT        NOT NULL,
    spend_microusd  BIGINT      NOT NULL DEFAULT 0,
    final           BOOLEAN     NOT NULL DEFAULT false,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    FOREIGN KEY (org_id, budget_id) REFERENCES budgets (org_id, id)
);

CREATE INDEX idx_task_budget_keys_task ON task_budget_keys (task_id);
CREATE INDEX idx_task_budget_keys_unsettled ON task_budget_keys (org_id, budget_id) WHERE NOT final;

-- Accounting bindings on workloads (tasks, sessions, swarms).
ALTER TABLE tasks
    ADD COLUMN budget_id TEXT,
    ADD COLUMN accounting_label TEXT,
    ADD COLUMN accounting_operation TEXT,
    ADD COLUMN assignment_id TEXT;

ALTER TABLE sessions
    ADD COLUMN budget_id TEXT,
    ADD COLUMN accounting_label TEXT,
    ADD COLUMN background_budget_id TEXT;

ALTER TABLE swarms
    ADD COLUMN budget_id TEXT,
    ADD COLUMN accounting_label TEXT;

ALTER TABLE budgets ENABLE ROW LEVEL SECURITY;
ALTER TABLE budget_mutations ENABLE ROW LEVEL SECURITY;
ALTER TABLE budget_reservation_legs ENABLE ROW LEVEL SECURITY;
ALTER TABLE budget_cost_entries ENABLE ROW LEVEL SECURITY;
ALTER TABLE task_budget_keys ENABLE ROW LEVEL SECURITY;

CREATE POLICY budgets_org_isolation ON budgets
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));
CREATE POLICY budget_mutations_org_isolation ON budget_mutations
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));
CREATE POLICY budget_reservation_legs_org_isolation ON budget_reservation_legs
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));
CREATE POLICY budget_cost_entries_org_isolation ON budget_cost_entries
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));
CREATE POLICY task_budget_keys_org_isolation ON task_budget_keys
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

GRANT SELECT, INSERT, UPDATE, DELETE ON budgets TO daimyo_api, daimyo_engine;
GRANT SELECT, INSERT, UPDATE, DELETE ON budget_mutations TO daimyo_api, daimyo_engine;
GRANT SELECT, INSERT, UPDATE, DELETE ON budget_reservation_legs TO daimyo_api, daimyo_engine;
GRANT SELECT, INSERT, UPDATE, DELETE ON budget_cost_entries TO daimyo_api, daimyo_engine;
GRANT SELECT, INSERT, UPDATE, DELETE ON task_budget_keys TO daimyo_api, daimyo_engine;
GRANT USAGE, SELECT ON SEQUENCE budget_cost_entries_seq_seq TO daimyo_api, daimyo_engine;
