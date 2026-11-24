-- A dream's turns by their person (§11c.3). A dream or an observation of
-- one person's namespace reads the sessions that person owns and the tasks
-- outside a session that person started. Both are now looked up from the
-- person, so the cost follows that person's history and not every task of
-- the agents that mount the store.

BEGIN;

CREATE INDEX sessions_owner_idx ON sessions (org_id, owner);

-- `trigger` is written with the row and never changes.
CREATE INDEX tasks_starter_idx ON tasks (org_id, (trigger->>'by'))
    WHERE session_id IS NULL;

COMMIT;
