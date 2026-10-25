-- Delegation ancestry is set by admission from authenticated workload identity.
ALTER TABLE tasks ADD COLUMN parent_task_id text REFERENCES tasks(id);
-- System graders/follow-ups retain ancestry without consuming delegation budgets.
ALTER TABLE tasks ADD COLUMN agent_call boolean NOT NULL DEFAULT false;
CREATE INDEX tasks_parent_task_id_id ON tasks (parent_task_id, id DESC)
    WHERE parent_task_id IS NOT NULL;
