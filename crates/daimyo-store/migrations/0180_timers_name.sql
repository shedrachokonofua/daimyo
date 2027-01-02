-- Optional stable name on session_alarm timers for replace-by-name / cancel-by-name.
-- Single-table additive migration to avoid cross-table lock deadlocks.
ALTER TABLE timers
    ADD COLUMN name text;

CREATE UNIQUE INDEX idx_timers_session_alarm_name
    ON timers(target_id, name)
    WHERE kind = 'session_alarm' AND name IS NOT NULL AND fired_at IS NULL AND canceled_at IS NULL;
