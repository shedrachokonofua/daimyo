-- no-transaction
-- Partial index for board::sweep member_unavailable candidate rows.
CREATE INDEX CONCURRENTLY IF NOT EXISTS board_items_sweep_assigned
    ON board_items (id)
    WHERE assignee IS NOT NULL
      AND status IN ('open', 'in_progress')
      AND (owner_run_id IS NOT NULL OR metadata ? 'machineEffect');
