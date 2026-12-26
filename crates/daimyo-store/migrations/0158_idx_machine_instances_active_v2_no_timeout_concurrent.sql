-- no-transaction
-- Partial index for supervision::sweep active v2 instances without a state timeout.
CREATE INDEX CONCURRENTLY IF NOT EXISTS machine_instances_active_v2_no_timeout
    ON machine_instances (id)
    WHERE status = 'active'
      AND (def->>'version') = '2'
      AND NOT needs_pump
      AND (def->'states'->state->'timeout') IS NULL;
