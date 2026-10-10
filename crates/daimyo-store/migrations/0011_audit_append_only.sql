-- Append-only audit chain and single-replica daily export (§15.2).
--
-- `chain_version` records how a row's hash was computed. Version 1 hashed
-- JSON in map insertion order, which jsonb does not preserve, so stored rows
-- could not be verified. Version 2 hashes RFC 8785-style canonical JSON (keys
-- sorted recursively). Existing rows default to 1; `Store::migrate` rehashes
-- them once to version 2 as the schema owner, and every new append writes 2.
ALTER TABLE audit ADD COLUMN chain_version smallint NOT NULL DEFAULT 1;

-- The application roles may only read and append: no role but the owner can
-- rewrite or remove a record.
REVOKE UPDATE, DELETE, TRUNCATE ON audit FROM daimyo_api, daimyo_engine;

-- The trigger refuses rewrites even from roles that hold the privilege. Only
-- the table owner can disable it (`ALTER TABLE … DISABLE TRIGGER`), which the
-- one-off rehash does inside its own transaction.
CREATE FUNCTION audit_append_only() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'audit is append-only: % is not allowed', TG_OP
        USING ERRCODE = 'insufficient_privilege';
END;
$$;
CREATE TRIGGER audit_append_only
    BEFORE UPDATE OR DELETE ON audit
    FOR EACH ROW EXECUTE FUNCTION audit_append_only();
CREATE TRIGGER audit_no_truncate
    BEFORE TRUNCATE ON audit
    FOR EACH STATEMENT EXECUTE FUNCTION audit_append_only();

-- One row per exported (org, day). Every replica runs the daily export; the
-- exporter takes a transaction-scoped advisory lock on (org, day) and skips
-- the day when a row already exists, so exactly one replica writes it.
CREATE TABLE audit_exports (
    org_id      text NOT NULL,
    day         date NOT NULL,
    records     bigint NOT NULL,
    exported_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (org_id, day)
);
ALTER TABLE audit_exports ENABLE ROW LEVEL SECURITY;
CREATE POLICY audit_exports_org_isolation ON audit_exports
    USING (org_id = current_setting('app.org_id', true))
    WITH CHECK (org_id = current_setting('app.org_id', true));
GRANT SELECT, INSERT ON audit_exports TO daimyo_api, daimyo_engine;

-- Verification and appends walk one org's chain in id order.
CREATE INDEX audit_org_id_idx ON audit (org_id, id);
