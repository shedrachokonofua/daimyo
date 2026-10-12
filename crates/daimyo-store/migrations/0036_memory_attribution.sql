-- Per-user memory namespaces (§11c.3) are `users/<person>`, the bare name
-- `users/<person>/` files use (§11c.2), not `users/user:<id>`. Rewrite the
-- stored rows to match. A row that already holds `users/<person>` for the same
-- document would violate the primary key and abort the migration rather than
-- merge two documents; a service id with no `:` is the only way that can occur.
--
-- Live S3 objects are a write-back cache and are not moved: a version body is
-- content-addressed under `memory/.versions/`, and the next write of a document
-- lands under its new key.
--
-- A document also records the attribution of its current version, so a listing
-- carries `author`, `taskId` and `sessionId` as `/versions` does.
BEGIN;
UPDATE memory_documents
SET namespace = 'users/' || substr(namespace, length('users/user:') + 1)
WHERE starts_with(namespace, 'users/user:');
UPDATE memory_versions
SET namespace = 'users/' || substr(namespace, length('users/user:') + 1)
WHERE starts_with(namespace, 'users/user:');
UPDATE memory_chunks
SET namespace = 'users/' || substr(namespace, length('users/user:') + 1)
WHERE starts_with(namespace, 'users/user:');
ALTER TABLE memory_documents
    ADD COLUMN author     text,
    ADD COLUMN task_id    text,
    ADD COLUMN session_id text;
-- Every document row is written with its current version row in one statement,
-- so each document has exactly one matching version to take attribution from.
UPDATE memory_documents AS d
SET author = v.author,
    task_id = v.task_id,
    session_id = v.session_id
FROM memory_versions AS v
WHERE v.org_id = d.org_id
  AND v.store = d.store
  AND v.namespace = d.namespace
  AND v.path = d.path
  AND v.version = d.current_version;
ALTER TABLE memory_documents ALTER COLUMN author SET NOT NULL;
COMMIT;
