-- The task that checks a dream's candidate set for lost facts before it can
-- be applied (§11c.3). A dream gains the state `checking`, between `running`
-- and `candidate`; `state` is free text, so nothing else changes.
ALTER TABLE memory_dreams ADD COLUMN check_task_id text;
CREATE INDEX memory_dreams_check_task_idx ON memory_dreams (check_task_id) WHERE check_task_id IS NOT NULL;
