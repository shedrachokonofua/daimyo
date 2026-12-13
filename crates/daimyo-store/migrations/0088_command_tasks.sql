-- Durable model-free command tasks (`task_mode = 'command'`, `command_spec JSONB`, §8.6).

ALTER TABLE tasks
    ADD COLUMN task_mode TEXT NOT NULL DEFAULT 'agent',
    ADD COLUMN command_spec JSONB;
