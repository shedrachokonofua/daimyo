-- Background agent calls (docs/specs/2026-10-30-background-agent-calls-design.md).
--
-- A background call is a child task the engine registers as a session job of
-- kind `agent_call` under the reserved generation `engine`. The task is
-- flagged so the parent's cancel cascade skips it and its terminal transition
-- settles the job. The job keeps the child's id so close, expiry and the
-- concurrent-call count can find the live children of a session.

BEGIN;

ALTER TABLE tasks ADD COLUMN background_call boolean NOT NULL DEFAULT false;

ALTER TABLE session_jobs ADD COLUMN child_task text;

CREATE INDEX session_jobs_live_agent_calls ON session_jobs (session_id)
    WHERE kind = 'agent_call' AND state IN ('running', 'stopping');
CREATE INDEX session_jobs_child_task ON session_jobs (child_task)
    WHERE child_task IS NOT NULL;

COMMIT;
