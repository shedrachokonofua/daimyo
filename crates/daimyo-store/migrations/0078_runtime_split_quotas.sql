-- SPEC-0005 Stage 1A: Internal runtime-split concurrency quotas.
-- Partitions VM-backed ("pod") and Wasm-backed ("molecule") hot-session and
-- active-task admission pools internally without leaking runtime details into
-- customer-facing Kubernetes CRDs or REST APIs (SPEC-0003 Goal 7).

ALTER TABLE sessions
    ADD COLUMN runtime text NOT NULL DEFAULT 'pod'
    CHECK (runtime IN ('pod', 'molecule'));

UPDATE sessions
SET runtime = 'molecule'
WHERE pod_handle ->> 'runtime' = 'molecule';

CREATE INDEX idx_sessions_org_runtime_hot
    ON sessions (org_id, runtime)
    WHERE state = 'hot' AND evict_requested_at IS NULL;

ALTER TABLE tasks
    ADD COLUMN runtime text NOT NULL DEFAULT 'pod'
    CHECK (runtime IN ('pod', 'molecule'));

CREATE INDEX idx_tasks_org_runtime_active
    ON tasks (org_id, runtime)
    WHERE state IN ('pending', 'admitted', 'starting', 'running', 'canceling');
