-- Why a sandbox failed (§10.1, G2-D1).
--
-- A sandbox whose pod was lost (preempted, evicted, or gone) moves to `failed`
-- with the reason recorded here, so `GET` and the `daimyo.sandbox.v1` event
-- can say what happened. Null for every other sandbox.
BEGIN;
ALTER TABLE sandboxes ADD COLUMN failure_message text;
COMMIT;
