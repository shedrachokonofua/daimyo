-- Cancelling, timing out or losing a task cancels the live tasks it started
-- through a call (§7.3, §8.5). `cancel_message` says why a cancel was
-- requested, e.g. "parent task <id> ended canceled"; the task's cancel
-- records it as its failure message. NULL for a caller's own cancel.
ALTER TABLE tasks ADD COLUMN cancel_message text;

-- The call children of a task are the live tasks whose principal is the
-- task's own `task:<org>/<project>/<agent>/<id>` sub.
CREATE INDEX tasks_live_principal_idx ON tasks (principal) WHERE ended_at IS NULL;
