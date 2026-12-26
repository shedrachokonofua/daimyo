-- no-transaction
-- Partial index for board::sweep delivery_failed lookup of refused deliveries.
CREATE INDEX CONCURRENTLY IF NOT EXISTS session_job_deliveries_refused
    ON session_job_deliveries (job_id, created_at)
    WHERE state = 'refused';
