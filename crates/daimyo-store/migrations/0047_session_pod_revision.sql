-- Keep the launched revision separate from the session's upgrade pointer.
ALTER TABLE sessions ADD COLUMN pod_revision text;
UPDATE sessions SET pod_revision = revision WHERE pod_handle IS NOT NULL;
