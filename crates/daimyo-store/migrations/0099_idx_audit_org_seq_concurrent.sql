-- no-transaction
CREATE UNIQUE INDEX CONCURRENTLY IF NOT EXISTS audit_org_seq_idx
    ON audit (org_id, seq)
    WHERE seq IS NOT NULL;
