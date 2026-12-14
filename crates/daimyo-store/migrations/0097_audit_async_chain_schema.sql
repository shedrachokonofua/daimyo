-- Async audit-chain linking schema: add per-org `seq`, permit one-time linking
-- updates by `daimyo_engine`, and wake the linker on insert.
--
-- `prev_hash` and `hash` stay `NOT NULL`: new replicas write `''` with
-- `seq IS NULL` so old replicas (which decode `hash` as non-null `String`) keep
-- serving audited requests during rolling deploys and after a Helm rollback.
-- The linker overwrites `(seq, prev_hash, hash)` once when it links any
-- `seq IS NULL` row.
--
-- Metadata-only DDL runs here so `ACCESS EXCLUSIVE` is held only briefly;
-- batched `seq` backfill (0098), concurrent indexes (0099-0100), and constraint
-- validation (0101) run separately without blocking concurrent traffic.

BEGIN;

ALTER TABLE audit ADD COLUMN seq bigint;

-- A linked row must carry a positive per-org sequence and non-empty hashes.
-- Unlinked rows written by new replicas carry `seq IS NULL` with `''` hashes;
-- rows written by old replicas during a rolling deploy or after rollback carry
-- `seq IS NULL` with non-empty hashes and remain valid until linked.
ALTER TABLE audit
    ADD CONSTRAINT audit_linked_hashes_chk
    CHECK (seq IS NULL OR (seq >= 1 AND prev_hash <> '' AND hash <> ''))
    NOT VALID;

-- Keep `audit` append-only while allowing only the one-time `OLD.seq IS NULL ->
-- NEW.seq IS NOT NULL` linking transition with all immutable columns unchanged.
-- Splitting UPDATE and DELETE triggers lets valid linking updates short-circuit
-- in the C `WHEN` clause without entering plpgsql; `DISABLE TRIGGER
-- audit_append_only` in `rehash_legacy` continues to cover UPDATEs identically.
DROP TRIGGER audit_append_only ON audit;

CREATE OR REPLACE FUNCTION audit_append_only() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'audit is append-only: % is not allowed', TG_OP
        USING ERRCODE = 'insufficient_privilege';
END;
$$;

CREATE TRIGGER audit_append_only
    BEFORE UPDATE ON audit
    FOR EACH ROW
    WHEN (NOT (
        OLD.seq IS NULL
        AND NEW.seq IS NOT NULL
        AND NEW.seq >= 1
        AND NEW.prev_hash <> ''
        AND NEW.hash <> ''
        AND OLD.id = NEW.id
        AND OLD.org_id = NEW.org_id
        AND OLD.ts = NEW.ts
        AND OLD.principal = NEW.principal
        AND OLD.act IS NOT DISTINCT FROM NEW.act
        AND OLD.action = NEW.action
        AND OLD.resource = NEW.resource
        AND OLD.decision = NEW.decision
        AND OLD.policy_ids = NEW.policy_ids
        AND OLD.request_id IS NOT DISTINCT FROM NEW.request_id
        AND OLD.detail = NEW.detail
        AND OLD.chain_version = NEW.chain_version
    ))
    EXECUTE FUNCTION audit_append_only();

CREATE TRIGGER audit_append_only_delete
    BEFORE DELETE ON audit
    FOR EACH ROW
    EXECUTE FUNCTION audit_append_only();

-- Only the engine role (running the leader-elected audit linker) may set
-- linking columns; `daimyo_api` keeps SELECT + INSERT only, and payload columns
-- cannot be updated by either application role.
GRANT UPDATE (seq, prev_hash, hash) ON audit TO daimyo_engine;

-- Wake the audit linker after commit via the transactional wake bus (0058).
CREATE TRIGGER audit_work_insert AFTER INSERT ON audit
FOR EACH ROW WHEN (NEW.seq IS NULL)
EXECUTE FUNCTION notify_work_topic('audit');

COMMIT;
