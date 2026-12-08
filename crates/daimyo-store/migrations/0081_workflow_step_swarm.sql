-- SPEC-0005 Stage 3: track the runtime swarm owned or awaited by a workflow `swarm` step.
ALTER TABLE workflow_steps
    ADD COLUMN swarm_id text;

CREATE INDEX idx_workflow_steps_running_swarm
    ON workflow_steps (swarm_id)
    WHERE state = 'running' AND swarm_id IS NOT NULL;
