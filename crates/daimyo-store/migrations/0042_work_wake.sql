-- Transactional work hints share the event-stream listener. PostgreSQL
-- coalesces identical channel/payload pairs within a transaction and delivers
-- them only after commit. Payloads contain no tenant or resource data.
CREATE FUNCTION notify_work_topic() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_notify('daimyo_log', 'w:' || TG_ARGV[0]);
    RETURN NULL;
END
$$;

CREATE TRIGGER tasks_work_insert AFTER INSERT ON tasks
FOR EACH ROW WHEN (NEW.state IN ('pending', 'admitted', 'starting', 'running', 'canceling'))
EXECUTE FUNCTION notify_work_topic('tasks');

-- Claims and heartbeat extensions are not new work. A transition, cancel
-- request, or lease made available can require another replica to act.
CREATE TRIGGER tasks_work_update AFTER UPDATE ON tasks
FOR EACH ROW WHEN (
    OLD.state IS DISTINCT FROM NEW.state
    OR (NOT OLD.cancel_requested AND NEW.cancel_requested)
    OR (NEW.state IN ('pending', 'admitted', 'starting', 'running', 'canceling')
        AND (NEW.lease_expires_at IS NULL OR NEW.lease_expires_at <= now())
        AND (OLD.lease_owner IS DISTINCT FROM NEW.lease_owner
             OR OLD.lease_expires_at IS DISTINCT FROM NEW.lease_expires_at))
)
EXECUTE FUNCTION notify_work_topic('tasks');

-- Session turns are tasks: queue arrivals and completions must also wake
-- session supervisors, including supervisors already holding a live lease.
CREATE TRIGGER tasks_sessions_insert AFTER INSERT ON tasks
FOR EACH ROW WHEN (NEW.session_id IS NOT NULL)
EXECUTE FUNCTION notify_work_topic('sessions');
CREATE TRIGGER tasks_sessions_update AFTER UPDATE ON tasks
FOR EACH ROW WHEN (
    (OLD.session_id IS NOT NULL OR NEW.session_id IS NOT NULL)
    AND (OLD.state IS DISTINCT FROM NEW.state
         OR OLD.session_id IS DISTINCT FROM NEW.session_id
         OR OLD.ended_at IS DISTINCT FROM NEW.ended_at
         OR (NOT OLD.cancel_requested AND NEW.cancel_requested))
)
EXECUTE FUNCTION notify_work_topic('sessions');

CREATE TRIGGER sessions_work_insert AFTER INSERT ON sessions
FOR EACH ROW WHEN (NEW.state = 'hot' OR NEW.retiring_pod_handle IS NOT NULL)
EXECUTE FUNCTION notify_work_topic('sessions');
CREATE TRIGGER sessions_work_update AFTER UPDATE ON sessions
FOR EACH ROW WHEN (
    OLD.state IS DISTINCT FROM NEW.state
    OR (NEW.retiring_pod_handle IS NOT NULL
        AND OLD.retiring_pod_handle IS DISTINCT FROM NEW.retiring_pod_handle)
    OR (OLD.evict_requested_at IS NULL AND NEW.evict_requested_at IS NOT NULL)
    OR (OLD.warmed_at IS NULL AND NEW.warmed_at IS NOT NULL)
    OR ((NEW.state = 'hot' OR NEW.retiring_pod_handle IS NOT NULL)
        AND (NEW.lease_expires_at IS NULL OR NEW.lease_expires_at <= now())
        AND (OLD.lease_owner IS DISTINCT FROM NEW.lease_owner
             OR OLD.lease_expires_at IS DISTINCT FROM NEW.lease_expires_at))
)
EXECUTE FUNCTION notify_work_topic('sessions');

CREATE TRIGGER workflows_work_insert AFTER INSERT ON workflow_runs
FOR EACH ROW WHEN (NEW.state IN ('pending', 'running') AND NEW.needs_advance)
EXECUTE FUNCTION notify_work_topic('workflows');
-- Releasing an unflagged run is deliberately silent. A completion that
-- flags an owned run wakes once now and again when its lease is released.
CREATE TRIGGER workflows_work_update AFTER UPDATE ON workflow_runs
FOR EACH ROW WHEN (
    NEW.state IN ('pending', 'running') AND NEW.needs_advance
    AND ((NOT OLD.needs_advance)
         OR OLD.state IS DISTINCT FROM NEW.state
         OR (NEW.lease_expires_at IS NULL
             AND OLD.lease_expires_at IS NOT NULL))
)
EXECUTE FUNCTION notify_work_topic('workflows');

CREATE TRIGGER timers_work_insert AFTER INSERT ON timers
FOR EACH ROW WHEN (NEW.fired_at IS NULL)
EXECUTE FUNCTION notify_work_topic('timers');
CREATE TRIGGER timers_work_update AFTER UPDATE ON timers
FOR EACH ROW WHEN (
    NEW.fired_at IS NULL
    AND (OLD.fired_at IS NOT NULL OR NEW.due_at < OLD.due_at)
)
EXECUTE FUNCTION notify_work_topic('timers');

-- Every outbox producer (audit, task events, workflows, etc.) is covered.
-- Publishing, deleting, dead-lettering and retry backoff are silent; replay
-- and an earlier retry deadline make work available again.
CREATE TRIGGER outbox_work_insert AFTER INSERT ON outbox
FOR EACH ROW WHEN (NEW.published_at IS NULL AND NEW.dead_at IS NULL)
EXECUTE FUNCTION notify_work_topic('outbox');
CREATE TRIGGER outbox_work_update AFTER UPDATE ON outbox
FOR EACH ROW WHEN (
    NEW.published_at IS NULL AND NEW.dead_at IS NULL
    AND (OLD.published_at IS NOT NULL OR OLD.dead_at IS NOT NULL
         OR (OLD.next_attempt_at IS NOT NULL
             AND (NEW.next_attempt_at IS NULL OR NEW.next_attempt_at < OLD.next_attempt_at)))
)
EXECUTE FUNCTION notify_work_topic('outbox');

CREATE TRIGGER schedules_work_insert AFTER INSERT ON schedules
FOR EACH ROW EXECUTE FUNCTION notify_work_topic('schedules');
CREATE TRIGGER schedules_work_delete AFTER DELETE ON schedules
FOR EACH ROW EXECUTE FUNCTION notify_work_topic('schedules');
-- Ordinary slot consumption advances next_fire_at and last_slot together:
-- do not feed the scheduler its own writes. Configuration/pause edits and
-- standalone deadline changes must invalidate its current wait.
CREATE TRIGGER schedules_work_update AFTER UPDATE ON schedules
FOR EACH ROW WHEN (
    (OLD.project, OLD.cron, OLD.timezone, OLD.input, OLD.operation,
     OLD.endpoint, OLD.overlap, OLD.jitter_secs, OLD.paused)
    IS DISTINCT FROM
    (NEW.project, NEW.cron, NEW.timezone, NEW.input, NEW.operation,
     NEW.endpoint, NEW.overlap, NEW.jitter_secs, NEW.paused)
    OR (OLD.next_fire_at IS DISTINCT FROM NEW.next_fire_at
        AND OLD.last_slot IS NOT DISTINCT FROM NEW.last_slot)
)
EXECUTE FUNCTION notify_work_topic('schedules');

-- Trigger consumers cache the organization inventory used for subscriptions.
CREATE TRIGGER orgs_trigger_inventory AFTER INSERT OR UPDATE OR DELETE ON orgs
FOR EACH ROW EXECUTE FUNCTION notify_work_topic('triggers');
