-- Turns are stored, not counted (§11a.7).
--
-- A turn task keeps the number it was handed, which is never reused, the
-- active turn it follows, and the rewind that dropped it. The transcript is
-- the chain of turns whose superseded_at is null. Existing rows are
-- backfilled from the positional order these columns replace: the nth turn
-- task of a session, in queue order, is turn n, following turn n - 1.

ALTER TABLE tasks ADD COLUMN turn integer;
ALTER TABLE tasks ADD COLUMN parent_turn integer;
ALTER TABLE tasks ADD COLUMN superseded_at timestamptz;
ALTER TABLE tasks ADD COLUMN superseded_by text;

COMMENT ON COLUMN tasks.turn IS
    'The stored turn number, handed out once from sessions.next_turn and never reused (§11a.7); null for a task that is not a session turn';
COMMENT ON COLUMN tasks.parent_turn IS
    'The active turn this one follows; null for the first turn of a session and for a task that is not a session turn';
COMMENT ON COLUMN tasks.superseded_at IS
    'When a rewind dropped this turn; null while the turn is on the active chain (§11a.7)';
COMMENT ON COLUMN tasks.superseded_by IS
    'The rewind that dropped this turn, as the session log event id; null while the turn is active';

UPDATE tasks AS t
SET turn = numbered.turn,
    parent_turn = CASE WHEN numbered.turn = 1 THEN NULL ELSE numbered.turn - 1 END
FROM (
    SELECT id,
           row_number() OVER (PARTITION BY session_id ORDER BY created_at, id)::int AS turn
    FROM tasks
    WHERE session_id IS NOT NULL
) AS numbered
WHERE t.id = numbered.id;

CREATE UNIQUE INDEX tasks_session_turn_key ON tasks (session_id, turn);
