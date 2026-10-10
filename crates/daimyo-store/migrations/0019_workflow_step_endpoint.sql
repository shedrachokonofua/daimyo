-- The endpoint an `agent` step's task was admitted on (§11.1, §15.3). With
-- the task's own revision it says what each step ran even after the
-- endpoint moves, so an evaluation run's scores group by the fingerprints
-- that produced them (`daimyoctl eval compare`).
ALTER TABLE workflow_steps ADD COLUMN endpoint text;
