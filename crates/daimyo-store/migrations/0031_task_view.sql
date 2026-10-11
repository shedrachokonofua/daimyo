-- What a task pinned (campaign 2 I-D5): the endpoint it was admitted on, the
-- bundle version its revision was compiled from, and the revision's fingerprint
-- (its content hash, §15.1). The task view returns all three.
--
-- `endpoint` stays NULL for tasks no endpoint admitted (session turns pin the
-- session's revision, and tasks admitted before this migration have no record).
-- The fingerprint and bundle version of tasks admitted before this migration are
-- read from the revision they pin.
BEGIN;
ALTER TABLE tasks ADD COLUMN endpoint text;
ALTER TABLE tasks ADD COLUMN config_version bigint NOT NULL DEFAULT 0;
ALTER TABLE tasks ADD COLUMN fingerprint text;
UPDATE tasks AS t
SET fingerprint = r.content_hash,
    config_version = COALESCE((r.compiled -> 'config' ->> 'version')::bigint, 0)
FROM revisions AS r
WHERE r.org_id = t.org_id AND r.agent = t.agent AND r.id = t.revision;
COMMIT;
