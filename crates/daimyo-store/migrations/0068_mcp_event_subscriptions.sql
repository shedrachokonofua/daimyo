-- MCP SEP-3415 webhook event subscriptions and endpoint verification cache.

BEGIN;

CREATE TABLE mcp_event_subscriptions (
    id                    text PRIMARY KEY,
    org_id                text NOT NULL,
    principal_sub         text NOT NULL,
    principal_json        jsonb NOT NULL,
    callback_url          text NOT NULL,
    event_name            text NOT NULL,
    arguments             jsonb NOT NULL,
    canonical_args        text NOT NULL,
    secret                text NOT NULL,
    previous_secret       text,
    previous_secret_until timestamptz,
    cursor                text NOT NULL,
    active                boolean NOT NULL DEFAULT true,
    last_delivery_at      timestamptz,
    last_error            text,
    failed_since          timestamptz,
    expires_at            timestamptz,
    created_at            timestamptz NOT NULL DEFAULT now(),
    updated_at            timestamptz NOT NULL DEFAULT now(),
    UNIQUE (org_id, principal_sub, callback_url, event_name, canonical_args)
);

CREATE INDEX mcp_event_subscriptions_active_idx
    ON mcp_event_subscriptions (active, expires_at)
    WHERE active;

CREATE INDEX mcp_event_subscriptions_principal_idx
    ON mcp_event_subscriptions (org_id, principal_sub);

ALTER TABLE mcp_event_subscriptions ENABLE ROW LEVEL SECURITY;
CREATE POLICY mcp_event_subscriptions_org_isolation ON mcp_event_subscriptions
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

GRANT SELECT, INSERT, UPDATE, DELETE ON mcp_event_subscriptions TO daimyo_api, daimyo_engine;

CREATE TABLE mcp_webhook_verifications (
    org_id        text NOT NULL,
    principal_sub text NOT NULL,
    callback_url  text NOT NULL,
    verified_at   timestamptz NOT NULL DEFAULT now(),
    expires_at    timestamptz NOT NULL,
    PRIMARY KEY (org_id, principal_sub, callback_url)
);

ALTER TABLE mcp_webhook_verifications ENABLE ROW LEVEL SECURITY;
CREATE POLICY mcp_webhook_verifications_org_isolation ON mcp_webhook_verifications
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));

GRANT SELECT, INSERT, UPDATE, DELETE ON mcp_webhook_verifications TO daimyo_api, daimyo_engine;

-- Speeds up org-scoped prefix scans over workflow and approval outbox events.
CREATE INDEX IF NOT EXISTS outbox_org_id_idx ON outbox (org_id, id);

COMMIT;
