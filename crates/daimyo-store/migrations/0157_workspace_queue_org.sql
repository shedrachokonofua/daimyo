-- Bring org concurrent_sandboxes quota waits into swarm_pod_launches so they
-- keep FIFO queue order, never count against themselves, and reclaim parked
-- idle pods from the same org.

ALTER TABLE swarm_pod_launches
    DROP CONSTRAINT IF EXISTS swarm_pod_launches_waiting_for_check;

ALTER TABLE swarm_pod_launches
    ADD CONSTRAINT swarm_pod_launches_waiting_for_check
    CHECK (waiting_for IN ('node', 'quota', 'org', 'api'));
