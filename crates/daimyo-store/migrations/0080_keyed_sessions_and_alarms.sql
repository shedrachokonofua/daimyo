-- SPEC-0005 Stage 2: Addressable keyed sessions & swarms plus durable session alarms.

BEGIN;

ALTER TABLE sessions
    ADD COLUMN session_key text;

CREATE UNIQUE INDEX idx_sessions_key_active
    ON sessions (org_id, project, agent, owner, session_key)
    WHERE session_key IS NOT NULL AND state <> 'closed';

CREATE INDEX idx_sessions_org_key
    ON sessions (org_id, session_key, id DESC)
    WHERE session_key IS NOT NULL;

ALTER TABLE swarms
    ADD COLUMN swarm_key text;

CREATE UNIQUE INDEX idx_swarms_key_active
    ON swarms (org_id, project, owner, swarm_key)
    WHERE swarm_key IS NOT NULL AND state <> 'closed';

CREATE INDEX idx_swarms_org_key
    ON swarms (org_id, swarm_key, id DESC)
    WHERE swarm_key IS NOT NULL;

ALTER TABLE timers
    ADD COLUMN payload jsonb,
    ADD COLUMN canceled_at timestamptz;

CREATE INDEX idx_timers_session_alarm_open
    ON timers (target_id, due_at)
    WHERE kind = 'session_alarm' AND fired_at IS NULL AND canceled_at IS NULL;

COMMIT;
