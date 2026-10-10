-- Task idempotency keys are scoped to the principal that sent them and bound
-- to a hash of the request they admitted (§8.2 step 4). A key is no longer
-- org-wide: another principal's key never returns a task it did not create,
-- and the same key on a different target or body is refused with
-- `idempotency-key-reused` instead of answering with an unrelated task.
-- Scopes that record keys without a principal (`sandbox`, `workflow_runs`,
-- `sessions`, session-turn tasks) keep `principal = ''`.
ALTER TABLE idempotency_keys
    ADD COLUMN principal    text NOT NULL DEFAULT '',
    ADD COLUMN request_hash text;

-- A rejected admission no longer keeps its key, so a retry is admitted once
-- capacity frees; drop the keys earlier rejections bound.
DELETE FROM idempotency_keys k
USING tasks t
WHERE k.scope = 'tasks'
  AND k.resource_id = t.id
  AND t.session_id IS NULL
  AND t.state = 'rejected';

-- Existing admission keys move under the principal of the task they created,
-- so a retry across this migration still replays. They carry no hash and
-- replay for any request of that principal, as before.
UPDATE idempotency_keys k
SET principal = t.principal
FROM tasks t
WHERE k.scope = 'tasks'
  AND k.resource_id = t.id
  AND t.session_id IS NULL;

ALTER TABLE idempotency_keys DROP CONSTRAINT idempotency_keys_pkey;
ALTER TABLE idempotency_keys ADD PRIMARY KEY (org_id, scope, principal, key);
