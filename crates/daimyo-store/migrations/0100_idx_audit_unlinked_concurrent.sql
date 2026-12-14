-- no-transaction
CREATE INDEX CONCURRENTLY IF NOT EXISTS audit_unlinked_idx
    ON audit (org_id, id)
    WHERE seq IS NULL;
