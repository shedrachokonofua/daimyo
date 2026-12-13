-- Durable model-free command tasks (`task_mode = 'command'`, `command_spec JSONB`, §8.6).

ALTER TABLE tasks
    ADD COLUMN task_mode TEXT NOT NULL DEFAULT 'agent',
    ADD COLUMN command_spec JSONB;

CREATE INDEX idx_tasks_mode
    ON tasks (org_id, task_mode)
    WHERE task_mode <> 'agent';
