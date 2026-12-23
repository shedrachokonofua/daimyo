-- Waiting for a workspace instead of failing, and giving it back after a
-- turn (docs/specs/2026-12-23-workspace-queue-design.md).

-- Set while the holder is between turns: its work is saved, and its container
-- may be taken for someone who waits.
ALTER TABLE swarm_sandbox_slots ADD COLUMN parked_at timestamptz;
-- Calls the holder made. A save parks the container only if no call came
-- after the save began.
ALTER TABLE swarm_sandbox_slots ADD COLUMN calls bigint NOT NULL DEFAULT 0;

-- The start of a swarm pod, owned by whichever replica last marked `seen_at`.
CREATE TABLE swarm_pod_launches (
    sandbox_id  text PRIMARY KEY REFERENCES sandboxes(id) ON DELETE CASCADE,
    org_id      text NOT NULL,
    swarm_id    text NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now(),
    seen_at     timestamptz NOT NULL DEFAULT now(),
    waiting_for text CHECK (waiting_for IN ('node', 'quota', 'api')),
    reason      text
);

-- Members waiting for a container, in order of `since`.
CREATE TABLE swarm_sandbox_waits (
    swarm_id    text NOT NULL REFERENCES swarms(id) ON DELETE CASCADE,
    session_id  text NOT NULL,
    org_id      text NOT NULL,
    since       timestamptz NOT NULL DEFAULT now(),
    seen_at     timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (swarm_id, session_id)
);

ALTER TABLE swarm_pod_launches ENABLE ROW LEVEL SECURITY;
ALTER TABLE swarm_sandbox_waits ENABLE ROW LEVEL SECURITY;
CREATE POLICY swarm_pod_launches_org ON swarm_pod_launches
    USING (org_id = current_setting('app.org_id', true));
CREATE POLICY swarm_sandbox_waits_org ON swarm_sandbox_waits
    USING (org_id = current_setting('app.org_id', true));
GRANT SELECT, INSERT, UPDATE, DELETE ON swarm_pod_launches, swarm_sandbox_waits
    TO daimyo_api, daimyo_engine;

-- Pods that left lately, which the sweeper counts on every pass.
CREATE INDEX sandboxes_swarm_left ON sandboxes (updated_at)
    WHERE labels->>'swarmSandbox' = 'true' AND state IN ('deleting', 'deleted');
