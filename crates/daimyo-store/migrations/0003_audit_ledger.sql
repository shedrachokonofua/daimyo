-- Audit chain and spend ledger (§15.2, Q3).
--
-- `audit` is append-only and hash-chained per org (Q6); `ledger` records one
-- row per run so budgets can be checked at admission. Both follow the same
-- row-level security and role grants as the tables in 0001.

BEGIN;

CREATE TABLE audit (
    id         bigserial PRIMARY KEY,
    org_id     text NOT NULL,
    ts         timestamptz NOT NULL DEFAULT now(),
    principal  text NOT NULL,
    act        jsonb,
    action     text NOT NULL,
    resource   text NOT NULL,
    decision   text NOT NULL,
    policy_ids text[] NOT NULL DEFAULT '{}',
    request_id text,
    detail     jsonb NOT NULL DEFAULT '{}'::jsonb,
    prev_hash  text NOT NULL,
    hash       text NOT NULL
);

CREATE INDEX audit_org_day_idx ON audit (org_id, ts);

CREATE TABLE ledger (
    org_id      text NOT NULL,
    project     text NOT NULL,
    agent       text NOT NULL,
    run_id      text PRIMARY KEY,
    month       date NOT NULL,
    usd         numeric(12, 6) NOT NULL,
    provisional bool NOT NULL DEFAULT false,
    recorded_at timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX ledger_month_idx ON ledger (org_id, month, project);

ALTER TABLE audit ENABLE ROW LEVEL SECURITY;
CREATE POLICY audit_org_isolation ON audit
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

ALTER TABLE ledger ENABLE ROW LEVEL SECURITY;
CREATE POLICY ledger_org_isolation ON ledger
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

GRANT SELECT, INSERT, UPDATE, DELETE ON audit, ledger TO daimyo_api, daimyo_engine;
GRANT USAGE, SELECT ON ALL SEQUENCES IN SCHEMA public TO daimyo_api, daimyo_engine;

COMMIT;
