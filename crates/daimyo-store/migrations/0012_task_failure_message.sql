-- The human-readable cause of a task failure (§8.6, §14.1): the agent's own
-- failure message, the JSON-RPC error it answered the stream with, or the
-- launch error. NULL for every task that did not fail with a message.
ALTER TABLE tasks ADD COLUMN failure_message text;
