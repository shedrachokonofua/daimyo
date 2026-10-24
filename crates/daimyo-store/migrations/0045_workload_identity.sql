-- Workload identity: grants, Deskplane cleanups and sandboxes name a task or
-- a session explicitly, instead of storing a session id in a task column.
--
-- `workload_id` is the task id or the session id; `workload_kind` says which.
-- Existing rows are backfilled from the `sessions` table: an id that names a
-- session is a session, everything else was a task.

BEGIN;

ALTER TABLE grants_issued RENAME COLUMN task_id TO workload_id;
ALTER TABLE grants_issued ADD COLUMN workload_kind text;
UPDATE grants_issued g SET workload_kind =
    CASE WHEN EXISTS (SELECT 1 FROM sessions s WHERE s.id = g.workload_id)
         THEN 'session' ELSE 'task' END;
ALTER TABLE grants_issued ALTER COLUMN workload_kind SET NOT NULL;
ALTER TABLE grants_issued ADD CONSTRAINT grants_issued_workload_kind_check
    CHECK (workload_kind IN ('task', 'session'));
ALTER INDEX grants_issued_task_idx RENAME TO grants_issued_workload_idx;

ALTER TABLE deskplane_cleanup RENAME COLUMN task_id TO workload_id;
ALTER TABLE deskplane_cleanup ADD COLUMN workload_kind text;
UPDATE deskplane_cleanup c SET workload_kind =
    CASE WHEN EXISTS (SELECT 1 FROM sessions s WHERE s.id = c.workload_id)
         THEN 'session' ELSE 'task' END;
ALTER TABLE deskplane_cleanup ALTER COLUMN workload_kind SET NOT NULL;
ALTER TABLE deskplane_cleanup ADD CONSTRAINT deskplane_cleanup_workload_kind_check
    CHECK (workload_kind IN ('task', 'session'));

-- Release must use the subject the original grant was minted under, even for
-- rows whose workload is now classified as a session. Deskplane matched that
-- legacy task: subject as Actor.Subject; changing it would leak the lease.
UPDATE deskplane_cleanup
SET claims = (claims - 'task') || jsonb_build_object(
    'workload', jsonb_build_object('kind', 'task', 'id', claims->>'task'))
WHERE claims ? 'task' AND NOT claims ? 'workload';

-- Authorization-bearing references to a session follow its new principal.
-- Historical audit and memory author identities deliberately remain unchanged.
UPDATE sessions SET owner = 'session:' || substr(owner, 6)
WHERE owner LIKE 'task:%' AND split_part(owner, '/', 4) IN (SELECT id FROM sessions);
UPDATE tasks SET principal = 'session:' || substr(principal, 6)
WHERE principal LIKE 'task:%' AND split_part(principal, '/', 4) IN (SELECT id FROM sessions);
UPDATE a2a_contexts SET principal = 'session:' || substr(principal, 6)
WHERE principal LIKE 'task:%' AND split_part(principal, '/', 4) IN (SELECT id FROM sessions);
UPDATE workflow_runs SET principal = 'session:' || substr(principal, 6)
WHERE principal LIKE 'task:%' AND split_part(principal, '/', 4) IN (SELECT id FROM sessions);
UPDATE schedules SET owner = 'session:' || substr(owner, 6)
WHERE owner LIKE 'task:%' AND split_part(owner, '/', 4) IN (SELECT id FROM sessions);
UPDATE files SET owner = 'session:' || substr(owner, 6)
WHERE owner LIKE 'task:%' AND split_part(owner, '/', 4) IN (SELECT id FROM sessions);
UPDATE sandboxes SET owner = 'session:' || substr(owner, 6)
WHERE owner_kind = 'principal' AND owner LIKE 'task:%'
    AND split_part(owner, '/', 4) IN (SELECT id FROM sessions);

-- Sandboxes a session pod created were stored as `owner_kind = 'task'` with
-- the session id as the owner. A session principal now looks its sandboxes
-- up as `session`, so those rows move with it.
UPDATE sandboxes SET owner_kind = 'session'
    WHERE owner_kind = 'task' AND owner IN (SELECT id FROM sessions);

ALTER TABLE sandboxes ADD CONSTRAINT sandboxes_owner_kind_check
    CHECK (owner_kind IN ('task', 'session', 'principal'));

COMMIT;
