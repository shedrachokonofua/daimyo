-- A completion row counts as done only once an archive was created from, or
-- compared with, the database. Rows written before this stay NULL and are
-- compared by the next reconcile pass. Nullable, so older servers keep
-- inserting rows.
ALTER TABLE audit_exports ADD COLUMN verified_at timestamptz;

-- The exporter may set only that column: a completion row is otherwise
-- append-only.
GRANT UPDATE (verified_at) ON audit_exports TO daimyo_engine;
