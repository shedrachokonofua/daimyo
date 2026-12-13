-- Async audit-chain linking schema: add per-org `seq`, allow unlinked inserts,
-- permit one-time linking updates by `daimyo_engine`, and wake the linker on insert.
--
-- Metadata-only DDL runs in this migration so `ACCESS EXCLUSIVE` is held only
-- briefly; backfilling `seq` (0098) and building concurrent indexes (0099-0100)
-- run separately without blocking concurrent traffic.

BEGIN;

ALTER TABLE audit ADD COLUMN seq bigint;

ALTER TABLE audit
    ALTER COLUMN prev_hash DROP NOT NULL,
    ALTER COLUMN hash DROP NOT NULL;

-- A linked row must carry a positive per-org sequence and both hashes.
-- Unlinked rows written by new replicas leave all three NULL; rows written by
-- an old replica during a rolling deploy carry `seq IS NULL` with hashes and
-- remain valid until the linker links them.
ALTER TABLE audit
    ADD CONSTRAINT audit_linked_hashes_chk
    CHECK (seq IS NULL OR (seq >= 1 AND prev_hash IS NOT NULL AND hash IS NOT NULL))
    NOT VALID;

-- Allow only the one-time transition from unlinked (`OLD.seq IS NULL`) to
-- linked (`NEW.seq IS NOT NULL`), with every immutable payload column unchanged.
-- Linked rows and all deletes remain strictly forbidden.
CREATE OR REPLACE FUNCTION audit_append_only() RETURNS trigger
LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP = 'UPDATE'
       AND OLD.seq IS NULL
       AND NEW.seq IS NOT NULL
       AND NEW.seq >= 1
       AND NEW.prev_hash IS NOT NULL
       AND NEW.hash IS NOT NULL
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
    THEN
        RETURN NEW;
    END IF;
    RAISE EXCEPTION 'audit is append-only: % is not allowed', TG_OP
        USING ERRCODE = 'insufficient_privilege';
END;
$$;

-- Only the engine role (running the leader-elected audit linker) may set
-- linking columns; `daimyo_api` keeps SELECT + INSERT only, and payload columns
-- cannot be updated by either application role.
GRANT UPDATE (seq, prev_hash, hash) ON audit TO daimyo_engine;

-- Wake the audit linker after commit via the transactional wake bus (0058).
CREATE TRIGGER audit_work_insert AFTER INSERT ON audit
FOR EACH ROW WHEN (NEW.seq IS NULL)
EXECUTE FUNCTION notify_work_topic('audit');

COMMIT;
