-- Backfill per-org `seq` on pre-existing already-hashed rows in their current
-- chain order (`id`), so every existing hash verifies unchanged.
--
-- Runs separately from 0097 so `ALTER TABLE ADD COLUMN` does not hold
-- `ACCESS EXCLUSIVE` across the backfill UPDATE; `VALIDATE CONSTRAINT` takes
-- only `SHARE UPDATE EXCLUSIVE`.

BEGIN;

WITH numbered AS (
    SELECT id, row_number() OVER (PARTITION BY org_id ORDER BY id) AS seq
    FROM audit
    WHERE seq IS NULL AND prev_hash IS NOT NULL AND hash IS NOT NULL
)
UPDATE audit a
SET seq = n.seq
FROM numbered n
WHERE a.id = n.id;

ALTER TABLE audit VALIDATE CONSTRAINT audit_linked_hashes_chk;

COMMIT;
