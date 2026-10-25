-- Keep the launched revision separate from the session's upgrade pointer.
ALTER TABLE sessions ADD COLUMN pod_revision text;
-- Existing hot pods may predate an upgrade pointer; leave their revision unknown.
