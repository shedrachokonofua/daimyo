-- Hierarchical and rolling swarm governance (roadmap #18).
CREATE TABLE swarm_governance (
    swarm_id    text PRIMARY KEY REFERENCES swarms(id) ON DELETE CASCADE,
    org_id      text NOT NULL,
    spec        jsonb NOT NULL,
    updated_by  text NOT NULL,
    updated_at  timestamptz NOT NULL DEFAULT now()
);
ALTER TABLE swarm_governance ENABLE ROW LEVEL SECURITY;
CREATE POLICY swarm_governance_org ON swarm_governance
    USING (org_id = current_setting('app.org_id', true));
GRANT SELECT, INSERT, UPDATE, DELETE ON swarm_governance TO daimyo_api, daimyo_engine;

-- Settled member spend, per settlement, for rolling windows and member
-- allocations. Written in the settlement transaction that rolls spend up.
CREATE TABLE swarm_spend_ledger (
    id          bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    swarm_id    text NOT NULL REFERENCES swarms(id) ON DELETE CASCADE,
    org_id      text NOT NULL,
    session_id  text NOT NULL,
    alias       text,
    usd         double precision NOT NULL CHECK (usd > 0),
    at          timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX swarm_spend_window ON swarm_spend_ledger (swarm_id, at);
CREATE INDEX swarm_spend_alias ON swarm_spend_ledger (swarm_id, alias, at);
ALTER TABLE swarm_spend_ledger ENABLE ROW LEVEL SECURITY;
CREATE POLICY swarm_spend_ledger_org ON swarm_spend_ledger
    USING (org_id = current_setting('app.org_id', true));
GRANT SELECT, INSERT, DELETE ON swarm_spend_ledger TO daimyo_api, daimyo_engine;
