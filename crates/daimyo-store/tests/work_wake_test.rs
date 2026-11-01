//! Transactional work triggers and process-wide work/event listener fan-out.
use std::time::Duration;

use daimyo_store::log_wake::{self, LogWake};
use daimyo_store::{Store, create_test_database};
use sqlx::{Connection, PgConnection};
use tokio::time::timeout;

const WAIT: Duration = Duration::from_secs(5);
const QUIET: Duration = Duration::from_millis(50);

/// The owner connection. It is not pooled, so after each statement it
/// publishes its committed wake marks the way a pooled connection does when
/// it returns to the pool.
struct Owner {
    conn: PgConnection,
    store: Store,
}

impl Owner {
    async fn connect(url: &str, store: &Store) -> Self {
        Self {
            conn: PgConnection::connect(url).await.expect("owner"),
            store: store.share(),
        }
    }

    async fn publish(&mut self) {
        self.store
            .publish_wakes(&mut self.conn)
            .await
            .expect("publish wakes");
    }
}

async fn execute(owner: &mut Owner, statement: &str) {
    sqlx::query(sqlx::AssertSqlSafe(statement))
        .execute(&mut owner.conn)
        .await
        .expect("execute fixture write");
    owner.publish().await;
}

async fn wakes(owner: &mut Owner, wake: &mut LogWake, statement: &str) {
    execute(owner, statement).await;
    timeout(WAIT, wake.changed()).await.expect("work wake");
    wake.drain();
}

async fn silent(owner: &mut Owner, wake: &mut LogWake, barrier: &mut LogWake, statement: &str) {
    execute(owner, statement).await;
    // A later wake from the same connection orders this check after dispatch.
    execute(owner, "SELECT daimyo_mark_wake('w:barrier')").await;
    timeout(WAIT, barrier.changed()).await.expect("barrier");
    assert!(
        timeout(QUIET, wake.changed()).await.is_err(),
        "unexpected work wake: {statement}"
    );
}

// Keep all hub assertions in one test: the hub is process-global, whereas each
// test database is private. No other database listener may own this hub here.
#[tokio::test]
async fn work_triggers_are_transactional_isolated_and_share_the_event_listener() {
    let base = std::env::var("DAIMYO_TEST_DATABASE_URL")
        .expect("DAIMYO_TEST_DATABASE_URL must name the dev PostgreSQL database");
    let url = create_test_database(&base).await.expect("test database");
    Store::migrate(&url).await.expect("migrate");
    let store = Store::connect(&url, &url).await.expect("store");
    let mut conn = Owner::connect(&url, &store).await;
    let mut tasks = LogWake::work(&store, "tasks");
    let mut tasks_peer = LogWake::work(&store, "tasks");
    let mut sessions = LogWake::work(&store, "sessions");
    let mut workflows = LogWake::work(&store, "workflows");
    let mut timers = LogWake::work(&store, "timers");
    let mut outbox = LogWake::work(&store, "outbox");
    let mut schedules = LogWake::work(&store, "schedules");
    let mut barrier = LogWake::work(&store, "barrier");
    let mut session_log = LogWake::session(&store, "tasks");
    let mut task_log = LogWake::task(&store, "tasks");
    timeout(WAIT, log_wake::listener_attached_for(&store))
        .await
        .expect("listener attached");
    assert_eq!(log_wake::listener_count(), 1);

    execute(&mut conn, "BEGIN").await;
    execute(&mut conn, "INSERT INTO tasks (id, org_id, project, agent, operation, revision, state, input, trigger, principal, deadline) VALUES ('task', 'org', 'project', 'agent', 'turn', 'r1', 'admitted', '{}', '{}', 'user:test', now() + interval '1 hour')").await;
    assert!(
        timeout(QUIET, tasks.changed()).await.is_err(),
        "not before commit"
    );
    execute(&mut conn, "COMMIT").await;
    timeout(WAIT, tasks.changed()).await.expect("commit wakes");
    timeout(WAIT, tasks_peer.changed())
        .await
        .expect("same-topic fanout");
    assert!(
        timeout(QUIET, sessions.changed()).await.is_err(),
        "topic isolation"
    );
    assert!(
        timeout(QUIET, task_log.changed()).await.is_err(),
        "task event isolation"
    );
    assert!(
        timeout(QUIET, session_log.changed()).await.is_err(),
        "session event isolation"
    );

    execute(&mut conn, "BEGIN").await;
    execute(
        &mut conn,
        "UPDATE tasks SET state = 'running' WHERE id = 'task'",
    )
    .await;
    execute(&mut conn, "ROLLBACK").await;
    silent(&mut conn, &mut tasks, &mut barrier, "SELECT 1").await;
    silent(&mut conn, &mut tasks_peer, &mut barrier, "SELECT 1").await;

    // A rolled-back savepoint drops its marks even though the transaction commits.
    execute(&mut conn, "BEGIN").await;
    execute(&mut conn, "SAVEPOINT undone").await;
    execute(
        &mut conn,
        "UPDATE tasks SET state = 'running' WHERE id = 'task'",
    )
    .await;
    execute(&mut conn, "ROLLBACK TO SAVEPOINT undone").await;
    execute(&mut conn, "COMMIT").await;
    silent(&mut conn, &mut tasks, &mut barrier, "SELECT 1").await;

    // Pooled connections publish when they return to the pool: a committed
    // transaction wakes, a dropped (rolled-back) one does not.
    let mut tx = store.engine_tx().await.expect("pooled transaction");
    log_wake::notify_work(&mut tx, "tasks")
        .await
        .expect("mark tasks");
    assert!(
        timeout(QUIET, tasks.changed()).await.is_err(),
        "a pooled transaction wakes nobody before commit"
    );
    tx.commit().await.expect("commit");
    timeout(WAIT, tasks.changed())
        .await
        .expect("a pooled commit wakes on release");
    tasks_peer.drain();
    let mut tx = store.engine_tx().await.expect("pooled transaction");
    log_wake::notify_work(&mut tx, "tasks")
        .await
        .expect("mark tasks");
    drop(tx);
    silent(&mut conn, &mut tasks, &mut barrier, "SELECT 1").await;

    silent(&mut conn, &mut tasks, &mut barrier, "UPDATE tasks SET lease_owner = 'worker', lease_expires_at = now() + interval '1 minute' WHERE id = 'task'").await;
    silent(
        &mut conn,
        &mut tasks,
        &mut barrier,
        "UPDATE tasks SET lease_expires_at = now() + interval '2 minutes' WHERE id = 'task'",
    )
    .await;
    wakes(
        &mut conn,
        &mut tasks,
        "UPDATE tasks SET lease_owner = NULL, lease_expires_at = now() WHERE id = 'task'",
    )
    .await;
    wakes(
        &mut conn,
        &mut tasks,
        "UPDATE tasks SET state = 'running' WHERE id = 'task'",
    )
    .await;
    wakes(
        &mut conn,
        &mut tasks,
        "UPDATE tasks SET cancel_requested = true WHERE id = 'task'",
    )
    .await;

    wakes(&mut conn, &mut sessions, "INSERT INTO sessions (id, org_id, project, agent, revision, turn_operation, owner, state, idle_ttl_s, max_lifetime_s, expires_at) VALUES ('session', 'org', 'project', 'agent', 'r1', 'turn', 'user:test', 'hot', 60, 600, now() + interval '1 hour')").await;
    silent(&mut conn, &mut sessions, &mut barrier, "UPDATE sessions SET lease_owner = 'worker', lease_expires_at = now() + interval '1 minute' WHERE id = 'session'").await;
    silent(
        &mut conn,
        &mut sessions,
        &mut barrier,
        "UPDATE sessions SET lease_expires_at = now() + interval '2 minutes' WHERE id = 'session'",
    )
    .await;
    wakes(
        &mut conn,
        &mut sessions,
        "UPDATE sessions SET lease_owner = NULL, lease_expires_at = NULL WHERE id = 'session'",
    )
    .await;
    wakes(
        &mut conn,
        &mut sessions,
        "UPDATE tasks SET session_id = 'session' WHERE id = 'task'",
    )
    .await;
    wakes(
        &mut conn,
        &mut sessions,
        "UPDATE tasks SET state = 'completed' WHERE id = 'task'",
    )
    .await;
    wakes(
        &mut conn,
        &mut sessions,
        "UPDATE sessions SET evict_requested_at = now() WHERE id = 'session'",
    )
    .await;
    wakes(
        &mut conn,
        &mut sessions,
        "UPDATE sessions SET warmed_at = now() WHERE id = 'session'",
    )
    .await;
    wakes(
        &mut conn,
        &mut sessions,
        "UPDATE sessions SET retiring_pod_handle = '{}' WHERE id = 'session'",
    )
    .await;
    wakes(
        &mut conn,
        &mut sessions,
        "UPDATE sessions SET state = 'cold' WHERE id = 'session'",
    )
    .await;
    silent(
        &mut conn,
        &mut sessions,
        &mut barrier,
        "UPDATE sessions SET retiring_pod_handle = NULL, warmed_at = NULL WHERE id = 'session'",
    )
    .await;
    wakes(&mut conn, &mut sessions, "INSERT INTO tasks (id, org_id, project, agent, operation, revision, state, input, trigger, principal, deadline, session_id) VALUES ('turn', 'org', 'project', 'agent', 'turn', 'r1', 'pending', '{}', '{}', 'user:test', now() + interval '1 hour', 'session')").await;

    wakes(&mut conn, &mut workflows, "INSERT INTO workflow_runs (id, org_id, project, workflow, generation, input, state, trigger, principal) VALUES ('workflow', 'org', 'project', 'flow', 1, '{}', 'pending', '{}', 'user:test')").await;
    silent(&mut conn, &mut workflows, &mut barrier, "UPDATE workflow_runs SET lease_owner = 'worker', lease_expires_at = now() + interval '1 minute', needs_advance = false WHERE id = 'workflow'").await;
    silent(&mut conn, &mut workflows, &mut barrier, "UPDATE workflow_runs SET lease_owner = NULL, lease_expires_at = NULL WHERE id = 'workflow'").await;
    wakes(
        &mut conn,
        &mut workflows,
        "UPDATE workflow_runs SET needs_advance = true WHERE id = 'workflow'",
    )
    .await;
    silent(&mut conn, &mut workflows, &mut barrier, "UPDATE workflow_runs SET lease_owner = 'worker', lease_expires_at = now() + interval '1 minute', needs_advance = false WHERE id = 'workflow'").await;
    wakes(
        &mut conn,
        &mut workflows,
        "UPDATE workflow_runs SET needs_advance = true WHERE id = 'workflow'",
    )
    .await;
    wakes(&mut conn, &mut workflows, "UPDATE workflow_runs SET lease_owner = NULL, lease_expires_at = NULL WHERE id = 'workflow'").await;

    wakes(&mut conn, &mut timers, "INSERT INTO timers (id, org_id, due_at, kind, target_id) VALUES ('timer', 'org', now() + interval '1 hour', 'test', 'task')").await;
    wakes(
        &mut conn,
        &mut timers,
        "UPDATE timers SET due_at = now() WHERE id = 'timer'",
    )
    .await;
    silent(
        &mut conn,
        &mut timers,
        &mut barrier,
        "UPDATE timers SET fired_at = now() WHERE id = 'timer'",
    )
    .await;
    wakes(
        &mut conn,
        &mut timers,
        "UPDATE timers SET fired_at = NULL WHERE id = 'timer'",
    )
    .await;

    wakes(
        &mut conn,
        &mut outbox,
        "INSERT INTO outbox (org_id, subject, event) VALUES ('org', 'test', '{}')",
    )
    .await;
    silent(
        &mut conn,
        &mut outbox,
        &mut barrier,
        "UPDATE outbox SET attempts = attempts + 1, next_attempt_at = now() + interval '1 minute'",
    )
    .await;
    wakes(
        &mut conn,
        &mut outbox,
        "UPDATE outbox SET next_attempt_at = now()",
    )
    .await;
    silent(
        &mut conn,
        &mut outbox,
        &mut barrier,
        "UPDATE outbox SET published_at = now()",
    )
    .await;
    wakes(
        &mut conn,
        &mut outbox,
        "UPDATE outbox SET published_at = NULL",
    )
    .await;
    silent(
        &mut conn,
        &mut outbox,
        &mut barrier,
        "UPDATE outbox SET dead_at = now()",
    )
    .await;
    wakes(&mut conn, &mut outbox, "UPDATE outbox SET dead_at = NULL").await;
    silent(&mut conn, &mut outbox, &mut barrier, "DELETE FROM outbox").await;

    wakes(&mut conn, &mut schedules, "INSERT INTO schedules (org_id, kind, owner, project, name, cron, timezone, overlap, next_fire_at) VALUES ('org', 'agent', 'agent', 'project', 'cron', '* * * * *', 'UTC', 'skip', now())").await;
    silent(&mut conn, &mut schedules, &mut barrier, "UPDATE schedules SET last_slot = 'slot1', last_run_id = 'task', next_fire_at = now() + interval '1 minute'").await;
    silent(
        &mut conn,
        &mut schedules,
        &mut barrier,
        "UPDATE schedules SET last_run_id = 'another-task'",
    )
    .await;
    wakes(
        &mut conn,
        &mut schedules,
        "UPDATE schedules SET cron = '*/5 * * * *'",
    )
    .await;
    wakes(
        &mut conn,
        &mut schedules,
        "UPDATE schedules SET paused = true",
    )
    .await;
    wakes(
        &mut conn,
        &mut schedules,
        "UPDATE schedules SET paused = false",
    )
    .await;
    wakes(
        &mut conn,
        &mut schedules,
        "UPDATE schedules SET next_fire_at = now()",
    )
    .await;
    wakes(&mut conn, &mut schedules, "DELETE FROM schedules").await;

    // Stream wakes still use that same listener, not work maps.
    log_wake::notify_session(&mut conn.conn, "tasks")
        .await
        .expect("session notify");
    conn.publish().await;
    timeout(WAIT, session_log.changed())
        .await
        .expect("session stream");
    log_wake::notify_task(&mut conn.conn, "tasks")
        .await
        .expect("task notify");
    conn.publish().await;
    timeout(WAIT, task_log.changed())
        .await
        .expect("task stream");
    assert_eq!(log_wake::listener_count(), 1);
    let mut trigger_inventory = LogWake::work(&store, "triggers");
    wakes(
        &mut conn,
        &mut trigger_inventory,
        "INSERT INTO orgs (org_id, spec) VALUES ('new-org', '{}')",
    )
    .await;
    wakes(
        &mut conn,
        &mut trigger_inventory,
        "UPDATE orgs SET generation = generation + 1 WHERE org_id = 'new-org'",
    )
    .await;
    wakes(
        &mut conn,
        &mut trigger_inventory,
        "DELETE FROM orgs WHERE org_id = 'new-org'",
    )
    .await;
    drop(trigger_inventory);
    let same_store = Store::connect(&url, &url)
        .await
        .expect("another pool, same database");
    let same_wake = LogWake::work(&same_store, "timers");
    assert_eq!(log_wake::listener_count(), 1);
    let other_url = create_test_database(&base).await.expect("second database");
    Store::migrate(&other_url).await.expect("second migration");
    let other_store = Store::connect(&other_url, &other_url)
        .await
        .expect("second store");
    let mut other_conn = Owner::connect(&other_url, &other_store).await;
    let mut other_timers = LogWake::work(&other_store, "timers");
    timeout(WAIT, log_wake::listener_attached_for(&other_store))
        .await
        .expect("second listener");
    assert_eq!(log_wake::listener_count(), 2);
    let first_dispatched = log_wake::dispatched_for(&store);
    wakes(&mut other_conn, &mut other_timers, "INSERT INTO timers (id, org_id, due_at, kind, target_id) VALUES ('timer', 'org', now(), 'test', 'task')").await;
    assert_eq!(log_wake::dispatched_for(&store), first_dispatched);
    assert!(
        timeout(
            QUIET,
            log_wake::dispatched_past_for(&store, first_dispatched)
        )
        .await
        .is_err()
    );
    assert!(
        timeout(QUIET, timers.changed()).await.is_err(),
        "database isolation"
    );
    drop(other_timers);
    assert_eq!(log_wake::listener_count(), 1);
    drop(same_wake);
    drop((
        tasks,
        tasks_peer,
        sessions,
        workflows,
        timers,
        outbox,
        schedules,
        barrier,
        session_log,
        task_log,
    ));
    assert_eq!(log_wake::listener_count(), 0);
}
