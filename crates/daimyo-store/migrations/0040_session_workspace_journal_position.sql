-- Bound the recovery watermark to its immutable workspace object key.
-- Existing snapshots have no proof of journal coverage and must not bypass it.
ALTER TABLE sessions ADD COLUMN workspace_journal_position jsonb;
COMMENT ON COLUMN sessions.workspace_journal_position IS
    'Snapshot object key and committed journal position stable during packing/upload; null means unproven coverage';
