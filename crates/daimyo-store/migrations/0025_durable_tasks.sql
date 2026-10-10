-- Durable tasks (M7, §8.7).
--
-- `tasks.resumes_used` counts the relaunches a durable task has spent. The
-- engine bumps it when it relaunches a task whose instance was lost, in the
-- transaction that records the resume; a task whose count reaches its
-- revision's `durability.maxResumes` ends `lost` instead of resuming again.
-- The journal itself lives in the org bucket under the task's archive
-- prefix (`tasks/<…>/<id>/journal/`), not here.
--
-- `sessions.forked_from` and `sessions.forked_at_turn` record the fork
-- lineage `POST /v1/sessions/{id}:fork` creates (§8.7): the session the
-- fork continues and the parent turn its context ends at. NULL for an
-- original session; a fork's turns are numbered after `forked_at_turn`.
BEGIN;
ALTER TABLE tasks ADD COLUMN resumes_used integer NOT NULL DEFAULT 0;
ALTER TABLE sessions ADD COLUMN forked_from text;
ALTER TABLE sessions ADD COLUMN forked_at_turn integer;
COMMIT;
