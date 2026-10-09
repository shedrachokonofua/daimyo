-- Daimyo schema v2: the engine's A2A bookkeeping columns (§8.4, §8.5).
--
-- `a2a_task_id` is the agent-side task id of the run. It is persisted the
-- moment the agent acknowledges the stream, before the run reaches `running`,
-- so a replica that adopts the run can `tasks/resubscribe` instead of opening
-- a second task (D14: a run executes at most once).
--
-- `cancel_requested` records that a caller asked for cancellation. The engine
-- replica holding the lease performs the A2A `tasks/cancel` and the
-- `canceling` transition (§8.5).

BEGIN;

ALTER TABLE runs ADD COLUMN IF NOT EXISTS a2a_task_id text;
ALTER TABLE runs ADD COLUMN IF NOT EXISTS cancel_requested boolean NOT NULL DEFAULT false;

-- Revision ids are `r-<n>`. Ordering them as text puts `r-10` before `r-2`, so
-- queries that want the newest revision order by this numeric suffix instead.
CREATE OR REPLACE FUNCTION revision_number(id text) RETURNS bigint
    LANGUAGE sql IMMUTABLE STRICT
    AS $$ SELECT substring(id FROM 3)::bigint $$;

COMMIT;
