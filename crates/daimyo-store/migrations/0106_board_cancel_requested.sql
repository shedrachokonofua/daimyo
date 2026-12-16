ALTER TABLE board_items
    DROP CONSTRAINT board_items_status_check,
    ADD CHECK (status IN ('open', 'blocked', 'in_progress', 'cancel_requested', 'done', 'failed', 'canceled')),
    ADD COLUMN cancel_task_id text;

CREATE INDEX board_cancel_turn ON board_items (cancel_task_id)
    WHERE status = 'cancel_requested';
