-- File inputs of a task (M7, §11c.2).
--
-- The `files: [{key | prefix, path}]` a task or session turn was started
-- with, so a restart or an adopting replica copies the same objects into
-- `/workspace/inputs` before the agent starts. The bytes stay in the org
-- bucket; this column only names them. Empty when the task has no inputs.
BEGIN;
ALTER TABLE tasks ADD COLUMN files jsonb NOT NULL DEFAULT '[]'::jsonb;
COMMIT;
