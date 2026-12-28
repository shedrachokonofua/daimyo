//! Integration tests for the store: migrations, row-level security, the task
//! transition contract and advisory locks.
//!
//! These need the dev stack: `task dev:up`, then
//! `DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo cargo test -p daimyo-store`.

use sqlx::Connection;

use chrono::{Duration as ChronoDuration, Utc};
use serde_json::{Value, json};
use sqlx::Row;
use sqlx::postgres::PgConnection;

use daimyo_types::events::{CloudEvent, TASK_STATE_V1, TaskSubjectKind, source, task_subject};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, TaskId};
use daimyo_types::task::{FailureReason, TaskState};

use daimyo_store::tasks::{self, NewTask, TaskPatch};
use daimyo_store::{LOCK_CHECK_EVERY, LockKey, Store};

/// The maintenance database URL; tests create their own database inside it.
fn base_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL").unwrap_or_else(|_| {
        panic!(
            "DAIMYO_TEST_DATABASE_URL is not set; start the dev stack with \
             `task dev:up` and export DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo"
        )
    })
}

/// Rewrites a `postgres://user:pass@host:port/db` URL for another role and database.
fn url_for(base: &str, role: &str, database: &str) -> String {
    let (scheme, rest) = base.split_once("://").expect("url with scheme");
    let (creds, tail) = rest.split_once('@').expect("url with credentials");
    let password = creds.split_once(':').map(|(_, p)| p).unwrap_or("daimyo");
    let (hostport, _) = tail.split_once('/').unwrap_or((tail, ""));
    format!("{scheme}://{role}:{password}@{hostport}/{database}")
}

#[tokio::test]
async fn fixtures_reuse_the_migrated_template_but_not_each_others_data() {
    let base = base_url();
    let mut admin = PgConnection::connect(&base).await.unwrap();
    const TEMPLATE_OID: &str =
        "SELECT oid::bigint FROM pg_database WHERE datname = 'daimyo_test_template'";
    let first = daimyo_store::TestDatabase::create(&base).await.unwrap();
    let oid: i64 = sqlx::query_scalar(TEMPLATE_OID)
        .fetch_one(&mut admin)
        .await
        .unwrap();
    let mut writer = PgConnection::connect(&first.url).await.unwrap();
    sqlx::query("CREATE TABLE fixture_probe (id int)")
        .execute(&mut writer)
        .await
        .unwrap();

    let second = daimyo_store::TestDatabase::create(&base).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>(TEMPLATE_OID)
            .fetch_one(&mut admin)
            .await
            .unwrap(),
        oid
    );
    let mut reader = PgConnection::connect(&second.url).await.unwrap();
    let isolated: bool = sqlx::query_scalar("SELECT to_regclass('fixture_probe') IS NULL")
        .fetch_one(&mut reader)
        .await
        .unwrap();
    assert!(isolated, "fixtures shared a test-created table");
}

/// Builds a task row ready to insert.
fn new_task(state: TaskState) -> NewTask {
    NewTask {
        id: TaskId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap(),
        org: OrgName::new("seven30").unwrap(),
        project: ProjectName::new("marrow").unwrap(),
        agent: AgentName::new("marrow").unwrap(),
        operation: OperationName::new("shape").unwrap(),
        revision: RevisionId::new("r-1").unwrap(),
        state,
        input: json!({"opportunity": "0550"}),
        trigger: json!({"kind": "api", "by": "user:shdrch"}),
        principal: "user:shdrch".to_owned(),
        act: None,
        deadline: Utc::now() + ChronoDuration::hours(1),
        session_id: None,
        files: serde_json::json!([]),
        outcome: None,
        endpoint: None,
        config_version: 0,
        fingerprint: None,
        turn: None,
        parent_turn: None,
        background_call: false,
        model: None,
        reasoning_effort: None,
    }
}

/// A state event for the given task.
fn state_event(task: &TaskId, sequence: i64, state: &str) -> CloudEvent {
    CloudEvent::new(
        source(
            &OrgName::new("seven30").unwrap(),
            &ProjectName::new("marrow").unwrap(),
        ),
        format!("agents/marrow/tasks/{task}"),
        TASK_STATE_V1,
        sequence,
        json!({"state": state}),
    )
}

/// The subject a task's state events are published on.
fn subject(task: &TaskId) -> String {
    task_subject(
        &OrgName::new("seven30").unwrap(),
        &ProjectName::new("marrow").unwrap(),
        &AgentName::new("marrow").unwrap(),
        task,
        TaskSubjectKind::State,
    )
}

#[tokio::test]
async fn migrations_apply_to_an_empty_database() {
    let db = daimyo_store::TestDatabase::create_empty(&base_url())
        .await
        .expect("create database");
    let owner_url = db.url.clone();
    Store::migrate(&owner_url).await.expect("migrate");

    let store = Store::connect(
        &url_for(&owner_url, "daimyo_api", &db_name(&owner_url)),
        &owner_url,
    )
    .await
    .expect("connect");
    let mut tx = store.engine_tx().await.expect("tx");
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM tasks")
        .fetch_one(&mut *tx)
        .await
        .expect("tasks table exists");
    assert_eq!(count, 0);
}

/// The way back to this image from a newer one: its migrate step accepts what
/// the newer image only added, and refuses anything else.
#[tokio::test]
async fn an_older_image_accepts_only_additive_migrations_of_a_newer_one() {
    let db = daimyo_store::TestDatabase::create_empty(&base_url())
        .await
        .expect("create database");
    Store::migrate(&db.url).await.expect("migrate");
    let mut owner = PgConnection::connect(&db.url).await.expect("connect");
    for (version, description, accepted) in [
        (9001, "additive notes", true),
        (9002, "additive more notes", true),
        (9003, "rename a column", false),
        (0, "additive but older than this image", false),
    ] {
        sqlx::query(
            "INSERT INTO _sqlx_migrations (version, description, success, checksum, execution_time)
             VALUES ($1, $2, true, '', 0)",
        )
        .bind(version)
        .bind(description)
        .execute(&mut owner)
        .await
        .unwrap();
        let result = Store::migrate(&db.url).await;
        assert_eq!(result.is_ok(), accepted, "{description}: {result:?}");
        if !accepted {
            sqlx::query("DELETE FROM _sqlx_migrations WHERE version = $1")
                .bind(version)
                .execute(&mut owner)
                .await
                .unwrap();
        }
    }
}

/// An additive migration changes nothing a server from before it relies on.
/// This catches the plain mistakes; whether an older server can really run
/// beside it stays the author's call.
#[test]
fn additive_migrations_only_add() {
    let dir = concat!(env!("CARGO_MANIFEST_DIR"), "/migrations");
    let mut checked = 0;
    for entry in std::fs::read_dir(dir).unwrap() {
        let path = entry.unwrap().path();
        let name = path.file_name().unwrap().to_string_lossy().into_owned();
        if !name.contains("_additive_") {
            continue;
        }
        checked += 1;
        let sql = std::fs::read_to_string(&path).unwrap();
        // Reviewed: older servers rewrite slots without knowing the new
        // expectation, so only a trigger can clear it for them. It writes
        // nothing that they read. Only this file may add a trigger.
        let trigger = name == "0166_additive_slot_identity.sql";
        let sql: String = sql
            .lines()
            .map(|line| line.split("--").next().unwrap_or_default())
            .collect::<Vec<_>>()
            .join(" ")
            .to_uppercase();
        let sql = match trigger {
            // The function body is between the dollar quotes.
            true => sql.split("$$").step_by(2).collect(),
            false => sql,
        };
        for statement in sql.split(';') {
            let words = statement.split_whitespace().collect::<Vec<_>>().join(" ");
            let adds = words.is_empty()
                || [
                    "BEGIN",
                    "COMMIT",
                    "CREATE TABLE ",
                    "CREATE INDEX ",
                    "CREATE POLICY ",
                    "GRANT ",
                    "COMMENT ",
                    "ALTER TABLE ",
                ]
                .iter()
                .any(|start| words.starts_with(start))
                || (trigger
                    && ["CREATE FUNCTION ", "CREATE TRIGGER "]
                        .iter()
                        .any(|start| words.starts_with(start)));
            let changes = words.starts_with("ALTER TABLE ")
                && ([
                    " DROP ",
                    " RENAME ",
                    " ALTER ",
                    " ADD CONSTRAINT ",
                    " ADD CHECK ",
                ]
                .iter()
                .any(|word| words["ALTER TABLE".len()..].contains(word))
                    || (words.contains(" NOT NULL") && !words.contains(" DEFAULT ")));
            assert!(adds && !changes, "{name} does more than add: {words}");
        }
    }
    assert!(checked > 0);
}

#[tokio::test]
async fn rls_keeps_the_api_role_inside_its_org() {
    let empty = daimyo_store::TestDatabase::create_empty(&base_url())
        .await
        .expect("create database");
    let owner_url = empty.url.clone();
    let db = db_name(&owner_url);
    Store::migrate(&owner_url).await.expect("migrate");

    // Seed two orgs as the owner, which bypasses row-level security.
    let mut owner = PgConnection::connect(&owner_url).await.expect("connect");
    for org in ["orga", "orgb"] {
        sqlx::query("INSERT INTO orgs (org_id, spec) VALUES ($1, '{}'::jsonb)")
            .bind(org)
            .execute(&mut owner)
            .await
            .expect("seed org");
    }

    let api_url = url_for(&owner_url, "daimyo_api", &db);
    let mut api = PgConnection::connect(&api_url)
        .await
        .expect("connect as api");

    // Without app.org_id set, nothing is visible.
    let rows = sqlx::query("SELECT org_id FROM orgs")
        .fetch_all(&mut api)
        .await
        .expect("select");
    assert!(rows.is_empty(), "no org_id means no rows");

    let mut tx = api.begin().await.expect("begin");
    sqlx::query("SET LOCAL app.org_id = 'orga'")
        .execute(&mut *tx)
        .await
        .expect("set org in tx");
    let visible: Vec<String> = sqlx::query_scalar("SELECT org_id FROM orgs")
        .fetch_all(&mut *tx)
        .await
        .expect("select own org");
    assert_eq!(visible, vec!["orga".to_owned()]);

    let own = sqlx::query(
        "INSERT INTO projects (org_id, name, spec) VALUES ('orga', 'marrow', '{}'::jsonb)",
    )
    .execute(&mut *tx)
    .await;
    if let Err(error) = &own {
        panic!("inserting inside the org must be allowed: {error}");
    }

    // Writing another org's row is refused by the WITH CHECK clause; the
    // savepoint keeps the rest of the transaction usable.
    sqlx::query("SAVEPOINT cross_org")
        .execute(&mut *tx)
        .await
        .expect("savepoint");
    let denied =
        sqlx::query("INSERT INTO projects (org_id, name, spec) VALUES ('orgb', 'x', '{}'::jsonb)")
            .execute(&mut *tx)
            .await;
    assert!(denied.is_err(), "cross-org insert must be denied by RLS");
    sqlx::query("ROLLBACK TO SAVEPOINT cross_org")
        .execute(&mut *tx)
        .await
        .expect("rollback to savepoint");

    tx.commit().await.expect("commit");
}

#[tokio::test]
async fn transition_rejects_stale_state_and_writes_event_and_outbox_atomically() {
    let db = daimyo_store::TestDatabase::create_empty(&base_url())
        .await
        .expect("create database");
    let owner_url = db.url.clone();
    Store::migrate(&owner_url).await.expect("migrate");
    let mut conn = PgConnection::connect(&owner_url).await.expect("connect");

    let task = new_task(TaskState::Pending);
    tasks::insert(&mut conn, &task).await.expect("insert task");

    let event = state_event(&task.id, 0, "running");
    let transitioned = tasks::transition(
        &mut conn,
        &task.id,
        TaskState::Pending,
        TaskState::Running,
        None,
        TaskPatch::default(),
        event,
        &subject(&task.id),
    )
    .await
    .expect("transition");
    assert_eq!(transitioned.sequence, 1);
    assert_eq!(transitioned.task.state, TaskState::Running);

    // A second transition from the same `from` is stale.
    let stale = tasks::transition(
        &mut conn,
        &task.id,
        TaskState::Pending,
        TaskState::Running,
        None,
        TaskPatch::default(),
        state_event(&task.id, 0, "running"),
        &subject(&task.id),
    )
    .await;
    assert!(matches!(stale, Err(daimyo_store::StoreError::StaleState)));

    // Exactly one event and one outbox row exist, and they carry the sequence.
    let events = sqlx::query("SELECT sequence, event FROM task_events")
        .fetch_all(&mut conn)
        .await
        .expect("events");
    assert_eq!(events.len(), 1);
    let event_json: Value = events[0].get("event");
    assert_eq!(events[0].get::<i64, _>("sequence"), 1);
    assert_eq!(event_json["sequence"], 1);
    assert_eq!(event_json["type"], TASK_STATE_V1);

    let outbox = sqlx::query("SELECT subject, event, published_at FROM outbox")
        .fetch_all(&mut conn)
        .await
        .expect("outbox");
    assert_eq!(outbox.len(), 1);
    assert_eq!(outbox[0].get::<String, _>("subject"), subject(&task.id));
    assert!(
        outbox[0]
            .try_get::<Option<chrono::DateTime<chrono::Utc>>, _>("published_at")
            .unwrap()
            .is_none()
    );
}

#[tokio::test]
async fn sequences_are_gapless_per_task() {
    let db = daimyo_store::TestDatabase::create_empty(&base_url())
        .await
        .expect("create database");
    let owner_url = db.url.clone();
    Store::migrate(&owner_url).await.expect("migrate");
    let mut conn = PgConnection::connect(&owner_url).await.expect("connect");

    let task = new_task(TaskState::Pending);
    tasks::insert(&mut conn, &task).await.expect("insert task");

    let steps = [
        (TaskState::Pending, TaskState::Admitted),
        (TaskState::Admitted, TaskState::Starting),
        (TaskState::Starting, TaskState::Running),
        (TaskState::Running, TaskState::Succeeded),
    ];
    for (index, (from, to)) in steps.iter().enumerate() {
        let transitioned = tasks::transition(
            &mut conn,
            &task.id,
            *from,
            *to,
            if to.is_terminal() {
                Some(FailureReason::Limits)
            } else {
                None
            },
            TaskPatch {
                ended: to.is_terminal(),
                ..TaskPatch::default()
            },
            state_event(&task.id, 0, &to.to_string()),
            &subject(&task.id),
        )
        .await
        .expect("transition");
        assert_eq!(transitioned.sequence, index as i64 + 1);
        assert_eq!(transitioned.task.state, *to);
    }

    let sequences: Vec<i64> =
        sqlx::query_scalar("SELECT sequence FROM task_events ORDER BY sequence")
            .fetch_all(&mut conn)
            .await
            .expect("sequences");
    assert_eq!(sequences, vec![1, 2, 3, 4]);
    let row = tasks::get(&mut conn, &task.id)
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row.state, TaskState::Succeeded);
    assert_eq!(row.failure_reason, Some(FailureReason::Limits));
    assert!(row.ended_at.is_some());
}

#[tokio::test]
async fn advisory_lock_is_exclusive_across_pools() {
    let db = daimyo_store::TestDatabase::create_empty(&base_url())
        .await
        .expect("create database");
    let owner_url = db.url.clone();
    Store::migrate(&owner_url).await.expect("migrate");
    let api_url = url_for(&owner_url, "daimyo_api", &db_name(&owner_url));

    let first = Store::connect(&api_url, &owner_url).await.expect("connect");
    let second = Store::connect(&api_url, &owner_url).await.expect("connect");

    let held = first
        .try_advisory_lock(LockKey::Outbox)
        .await
        .expect("lock")
        .expect("first store holds the lock");
    assert_eq!(held.key(), LockKey::Outbox);
    assert!(
        second
            .try_advisory_lock(LockKey::Outbox)
            .await
            .expect("lock")
            .is_none(),
        "the second store must not acquire the same lock"
    );
    // A different key is a different lock.
    assert!(
        second
            .try_advisory_lock(LockKey::Controller)
            .await
            .expect("lock")
            .is_some()
    );
    held.release().await.expect("release");
    assert!(
        second
            .try_advisory_lock(LockKey::Outbox)
            .await
            .expect("lock")
            .is_some(),
        "the lock is free again after release"
    );
}

#[tokio::test]
async fn failed_advisory_lock_probes_reuse_one_connection_and_close_cleanly() {
    let db = daimyo_store::TestDatabase::create_empty(&base_url())
        .await
        .expect("create database");
    let owner_url = db.url.clone();
    Store::migrate(&owner_url).await.expect("migrate");
    let api_url = url_for(&owner_url, "daimyo_api", &db_name(&owner_url));

    let holder = Store::connect(&api_url, &owner_url).await.expect("connect");
    let standby = Store::connect(&api_url, &owner_url).await.expect("connect");
    let held = holder
        .try_advisory_lock(LockKey::Outbox)
        .await
        .expect("lock")
        .expect("holder takes the lock");

    let mut admin = PgConnection::connect(&owner_url).await.expect("admin");
    let other_pids = async |admin: &mut PgConnection| -> std::collections::BTreeSet<i32> {
        // Ignore background workers (e.g., autovacuum on the freshly migrated
        // test database) so we only count client sessions opened by Store.
        sqlx::query_scalar::<_, i32>(
            "SELECT pid FROM pg_stat_activity \
             WHERE datname = current_database() \
               AND backend_type = 'client backend' \
               AND pid <> pg_backend_pid()",
        )
        .fetch_all(admin)
        .await
        .expect("activity")
        .into_iter()
        .collect()
    };

    let before = other_pids(&mut admin).await;
    assert!(
        standby
            .try_advisory_lock(LockKey::Outbox)
            .await
            .expect("probe 1")
            .is_none()
    );
    let after_first = other_pids(&mut admin).await;
    let added: Vec<i32> = after_first.difference(&before).copied().collect();
    assert_eq!(added.len(), 1, "first failed probe opens one session");
    let probe_pid = added[0];

    for _ in 0..10 {
        assert!(
            standby
                .try_advisory_lock(LockKey::Outbox)
                .await
                .expect("repeated probe")
                .is_none()
        );
    }
    let after_many = other_pids(&mut admin).await;
    assert_eq!(
        after_many, after_first,
        "repeated failed probes must reuse the single cached session"
    );

    standby.close().await;
    // Allow Postgres a moment to remove the terminated backend from pg_stat_activity.
    let deadline = tokio::time::Instant::now() + std::time::Duration::from_secs(2);
    loop {
        if !other_pids(&mut admin).await.contains(&probe_pid) {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "standby.close() must close the cached lock probe session"
        );
        tokio::time::sleep(std::time::Duration::from_millis(20)).await;
    }

    held.release().await.expect("release");
    holder.close().await;
}

/// The E2E K-D12 regression: when the session holding an advisory lock dies
/// (a Postgres blip; here `pg_terminate_backend`), the server frees the lock
/// for another replica and the guard reports it lost, so the loop it gates
/// stops instead of running beside the new holder.
#[tokio::test]
async fn a_guard_whose_session_dies_reports_the_lock_lost() {
    let db = daimyo_store::TestDatabase::create_empty(&base_url())
        .await
        .expect("create database");
    let owner_url = db.url.clone();
    Store::migrate(&owner_url).await.expect("migrate");
    let api_url = url_for(&owner_url, "daimyo_api", &db_name(&owner_url));
    let holder = Store::connect(&api_url, &owner_url).await.expect("connect");
    let other = Store::connect(&api_url, &owner_url).await.expect("connect");
    let guard = holder
        .try_advisory_lock(LockKey::Timers)
        .await
        .expect("lock")
        .expect("the holder takes the lock");
    assert!(
        tokio::time::timeout(LOCK_CHECK_EVERY * 2, guard.lost())
            .await
            .is_err(),
        "a held lock is not reported lost"
    );
    assert!(!guard.is_lost());

    let mut admin = PgConnection::connect(&owner_url).await.expect("connect");
    // The timeout makes `pg_terminate_backend` wait until the session is gone.
    let terminated: i64 = sqlx::query_scalar(
        "SELECT count(pg_terminate_backend(pid, 5000)) FROM pg_locks \
         WHERE locktype = 'advisory' AND granted AND objsubid = 1 \
         AND ((classid::bigint << 32) | objid::bigint) = $1 \
         AND database = (SELECT oid FROM pg_database WHERE datname = current_database())",
    )
    .bind(LockKey::Timers.as_i64())
    .fetch_one(&mut admin)
    .await
    .expect("terminate the holder's session");
    assert_eq!(terminated, 1, "one session held the lock");
    assert!(
        other
            .try_advisory_lock(LockKey::Timers)
            .await
            .expect("lock")
            .is_some(),
        "the server freed the lock for another replica"
    );

    tokio::time::timeout(LOCK_CHECK_EVERY * 5, guard.lost())
        .await
        .expect("the guard reports its terminated session as lost");
    assert!(guard.is_lost());
    guard
        .release()
        .await
        .expect("releasing a lost lock is a no-op");
}

/// The database name at the end of a URL.
fn db_name(url: &str) -> String {
    url.rsplit('/').next().unwrap_or("daimyo").to_owned()
}

#[tokio::test]
async fn failed_outbox_rows_back_off_without_hiding_later_rows() {
    use daimyo_store::outbox;

    let db = daimyo_store::TestDatabase::create_empty(&base_url())
        .await
        .expect("create database");
    let owner_url = db.url.clone();
    Store::migrate(&owner_url).await.expect("migrate");
    let api_url = url_for(&owner_url, "daimyo_api", &db_name(&owner_url));
    let store = Store::connect(&api_url, &owner_url).await.expect("connect");
    let mut tx = store.engine_tx().await.expect("tx");
    let event = json!({"id": "e"});
    let first = outbox::insert(&mut tx, "seven30", "daimyo.seven30.runs.x.state", &event)
        .await
        .expect("insert");
    let second = outbox::insert(&mut tx, "seven30", "daimyo.seven30.audit", &event)
        .await
        .expect("insert");
    outbox::record_failure(
        &mut tx,
        first,
        "no stream",
        std::time::Duration::from_secs(60),
    )
    .await
    .expect("record failure");

    let due = outbox::fetch_unpublished(&mut tx, 10).await.expect("fetch");
    let due: Vec<i64> = due.iter().map(|row| row.id).collect();
    assert_eq!(due, vec![second], "the backing-off row is not due");
    let failed = outbox::get(&mut tx, first)
        .await
        .expect("get")
        .expect("row");
    assert_eq!(failed.attempts, 1);
    assert_eq!(failed.last_error.as_deref(), Some("no stream"));
    assert!(
        failed.next_attempt_at.expect("next attempt") > Utc::now() + ChronoDuration::seconds(30),
        "the retry waits out the backoff"
    );
    assert_eq!(
        outbox::count_failing_by_org(&mut tx).await.expect("count"),
        vec![("seven30".to_owned(), 1)]
    );

    outbox::make_due_all(&mut tx).await.expect("make due");
    let due = outbox::fetch_unpublished(&mut tx, 10).await.expect("fetch");
    let due: Vec<i64> = due.iter().map(|row| row.id).collect();
    assert_eq!(due, vec![first, second], "a due row is retried in id order");
    outbox::delete_published(&mut tx, &due)
        .await
        .expect("delete");
    assert!(
        outbox::count_failing_by_org(&mut tx)
            .await
            .expect("count")
            .is_empty(),
        "published rows no longer count as failing"
    );
    tx.commit().await.expect("commit");
}

/// Appends a session event and returns it, as the session routes do.
async fn append_session_event(
    conn: &mut PgConnection,
    session: &daimyo_types::ids::SessionId,
    text: &str,
) -> daimyo_types::events::CloudEvent {
    let event = daimyo_types::events::CloudEvent::new(
        "/test",
        format!("agents/marrow/sessions/{session}"),
        daimyo_types::events::SESSION_V1,
        0,
        json!({"state": text}),
    );
    daimyo_store::sessions::append_event(conn, session, event, None)
        .await
        .expect("append session event")
}

/// Inserts a session row the log can append to.
async fn insert_session(conn: &mut PgConnection, id: &daimyo_types::ids::SessionId) {
    daimyo_store::sessions::insert(
        conn,
        &daimyo_store::sessions::NewSession {
            id: id.clone(),
            org: OrgName::new("seven30").unwrap(),
            project: ProjectName::new("marrow").unwrap(),
            agent: AgentName::new("marrow").unwrap(),
            revision: RevisionId::new("r-1").unwrap(),
            turn_operation: OperationName::new("shape").unwrap(),
            owner: "user:shdrch".to_owned(),
            state: daimyo_types::session::SessionState::Hot,
            idle_ttl_s: 600,
            max_lifetime_s: 86_400,
            expires_at: Utc::now() + ChronoDuration::hours(1),
        },
    )
    .await
    .expect("insert session");
}

/// A fresh owner connection, leaving behind the old one's wake marks (the
/// fixture writes made before anything subscribed).
async fn reopen(conn: PgConnection, url: &str) -> PgConnection {
    conn.close().await.expect("close");
    PgConnection::connect(url).await.expect("reopen")
}

#[tokio::test]
async fn one_listener_wakes_every_stream_of_the_named_session_only() {
    let db = daimyo_store::TestDatabase::create_empty(&base_url())
        .await
        .expect("create database");
    let owner_url = db.url.clone();
    Store::migrate(&owner_url).await.expect("migrate");
    let store = Store::connect(&owner_url, &owner_url)
        .await
        .expect("connect");
    let mut conn = PgConnection::connect(&owner_url).await.expect("connect");
    let first = daimyo_types::ids::SessionId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V1").unwrap();
    let second = daimyo_types::ids::SessionId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V2").unwrap();
    insert_session(&mut conn, &first).await;
    insert_session(&mut conn, &second).await;

    assert_eq!(daimyo_store::log_wake::listener_count_for(&store), 0);
    let mut a = daimyo_store::log_wake::LogWake::session(&store, first.as_str());
    let mut b = daimyo_store::log_wake::LogWake::session(&store, first.as_str());
    let mut other = daimyo_store::log_wake::LogWake::session(&store, second.as_str());
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        daimyo_store::log_wake::listener_attached_for(&store),
    )
    .await
    .expect("the shared listener connects");

    let seen = daimyo_store::log_wake::dispatched_for(&store);
    conn = reopen(conn, &owner_url).await;
    append_session_event(&mut conn, &second, "other").await;
    // The owner connection is not pooled, so it publishes its committed marks
    // itself, as a pooled connection does on release.
    store.publish_wakes(&mut conn).await.expect("publish wakes");
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        daimyo_store::log_wake::dispatched_past_for(&store, seen),
    )
    .await
    .expect("the other session's notification was delivered");
    // The backstop is not in this test: only a notification can resolve
    // `changed`, and the one just delivered names the other session.
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(200), a.changed())
            .await
            .is_err(),
        "a notification for another session wakes nothing here"
    );
    // That notification does wake the stream that subscribed to it.
    tokio::time::timeout(std::time::Duration::from_secs(5), other.changed())
        .await
        .expect("the other session's own stream wakes");

    append_session_event(&mut conn, &first, "mine").await;
    store.publish_wakes(&mut conn).await.expect("publish wakes");
    tokio::time::timeout(std::time::Duration::from_secs(5), a.changed())
        .await
        .expect("the named session's stream wakes");
    tokio::time::timeout(std::time::Duration::from_secs(5), b.changed())
        .await
        .expect("a second stream on the same replica wakes from the same listener");
    assert_eq!(
        daimyo_store::log_wake::listener_count_for(&store),
        1,
        "both streams share the one listener"
    );

    drop(a);
    drop(b);
    drop(other);
    let closed = tokio::time::timeout(std::time::Duration::from_secs(5), async {
        loop {
            if daimyo_store::log_wake::listener_count_for(&store) == 0 {
                break;
            }
            tokio::time::sleep(std::time::Duration::from_millis(50)).await;
        }
    })
    .await;
    assert!(
        closed.is_ok(),
        "the listener closes once no stream is subscribed"
    );
    store.close().await;
}

/// GitLab identity reconciliation holds its connection across provider
/// requests, so exhausting its dedicated pool must leave both engine work
/// and Deskplane cleanup able to run their short queries.
#[tokio::test]
async fn git_identity_pool_does_not_starve_engine_or_cleanup_queries() {
    let db = daimyo_store::TestDatabase::create_empty(&base_url())
        .await
        .expect("create database");
    let owner_url = db.url.clone();
    Store::migrate(&owner_url).await.expect("migrate");
    let store = Store::connect(&owner_url, &owner_url)
        .await
        .expect("connect");
    let shared = store.share();

    let mut held = Vec::new();
    for _ in 0..4 {
        held.push(
            shared
                .git_identity_conn()
                .await
                .expect("git identity connection"),
        );
    }

    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        let mut conn = store.engine_conn().await.expect("engine connection");
        let selected: i32 = sqlx::query_scalar("SELECT 1")
            .fetch_one(&mut *conn)
            .await
            .expect("engine query");
        assert_eq!(selected, 1);
    })
    .await
    .expect("holding every git identity connection must not block an engine query");

    tokio::time::timeout(std::time::Duration::from_secs(2), async {
        let mut conn = store.cleanup_conn().await.expect("cleanup connection");
        let selected: i32 = sqlx::query_scalar("SELECT 1")
            .fetch_one(&mut *conn)
            .await
            .expect("cleanup query");
        assert_eq!(selected, 1);
    })
    .await
    .expect("holding every git identity connection must not block a cleanup query");

    drop(held);
    shared.close().await;
    assert!(
        store.git_identity_conn().await.is_err(),
        "closing a shared handle closes the shared git identity pool"
    );
}

/// R2 §2.5 + R3 New 3 & New 4:
/// 1) `sum_reserved` has an index supporting `(org_id, task_id)` open cost lookups,
///    and `list_unsettled_terminal_tasks` has partial indexes on unsettled legs/keys.
/// 2) Inserting a `sessions` row with an old-pod sentinel lifetime (`251605151638`,
///    `9999-12-31T23:59:59Z`) is automatically capped to the 30-day platform maximum
///    by the `BEFORE INSERT` trigger (R3 New 3).
/// 3) `backfill_key_digest_batch` backfills `NULL` `key_digest` rows in small
///    non-blocking batches without locking the table (R3 New 4).
#[tokio::test]
async fn budget_hot_path_indexes_sentinel_session_cap_and_digest_backfill() {
    let db = daimyo_store::TestDatabase::create_empty(&base_url())
        .await
        .expect("create database");
    let owner_url = db.url.clone();
    Store::migrate(&owner_url).await.expect("migrate");
    let store = Store::connect(&owner_url, &owner_url)
        .await
        .expect("connect");
    let mut conn = store.engine_conn().await.expect("engine conn");

    // 1. Verify hot-path and grant-revocation CONCURRENTLY indexes exist (0092-0096).
    for (table, idx) in [
        (
            "budget_cost_entries",
            "idx_budget_cost_entries_org_task_open",
        ),
        (
            "budget_reservation_legs",
            "idx_budget_reservation_legs_unsettled_task",
        ),
        ("task_budget_keys", "idx_task_budget_keys_unfinal_task"),
        ("tasks", "idx_tasks_grant_revoking"),
        ("sessions", "idx_sessions_grant_revoking"),
    ] {
        let exists: bool = sqlx::query_scalar(
            "SELECT EXISTS (SELECT 1 FROM pg_indexes WHERE tablename = $1 AND indexname = $2)",
        )
        .bind(table)
        .bind(idx)
        .fetch_one(&mut *conn)
        .await
        .expect("pg_indexes query");
        assert!(exists, "missing hot-path index {idx} on {table}");
    }

    let rows = daimyo_store::budgets::list_unsettled_terminal_tasks(&mut conn, 100)
        .await
        .expect("list_unsettled_terminal_tasks");
    assert!(rows.is_empty());

    // 2. R3 New 3: simulate a pre-deploy pod inserting a member session derived
    //    from a budget-only swarm's sentinel `expires_at` (`9999-12-31T23:59:59Z`).
    let sid = daimyo_types::ids::SessionId::generate();
    let far_future = daimyo_store::swarms::unbounded_swarm_expires_at();
    daimyo_store::sessions::insert(
        &mut conn,
        &daimyo_store::sessions::NewSession {
            id: sid.clone(),
            org: OrgName::new("seven30").unwrap(),
            project: ProjectName::new("marrow").unwrap(),
            agent: AgentName::new("worker").unwrap(),
            revision: RevisionId::new("r-1").unwrap(),
            turn_operation: OperationName::new("say").unwrap(),
            owner: "user:alice".to_owned(),
            state: daimyo_types::session::SessionState::Cold,
            idle_ttl_s: 3600,
            max_lifetime_s: 251_605_151_638,
            expires_at: far_future,
        },
    )
    .await
    .expect("insert sentinel-derived session");
    let inserted = daimyo_store::sessions::get(&mut conn, &sid)
        .await
        .expect("get session")
        .expect("session exists");
    assert_eq!(
        inserted.max_lifetime_s,
        30 * 24 * 60 * 60,
        "sentinel-derived max_lifetime_s must be capped to 30 days"
    );
    assert!(
        inserted.expires_at <= Utc::now() + ChronoDuration::days(30) + ChronoDuration::seconds(10),
        "sentinel-derived expires_at must be capped to ~now + 30d, got {}",
        inserted.expires_at
    );

    // 3. R3 New 4: batched `key_digest` backfill updates pre-deploy NULL rows.
    for i in 0..5 {
        sqlx::query(
            "INSERT INTO idempotency_keys (org_id, scope, principal, key, resource_id, key_digest)
             VALUES ('seven30', 'tasks', 'user:alice', $1, $2, NULL)",
        )
        .bind(format!("legacy-key-{i}"))
        .bind(format!("res-{i}"))
        .execute(&mut *conn)
        .await
        .expect("insert legacy null-digest row");
    }
    let d3 = daimyo_store::idempotency::key_digest("legacy-key-3");
    let before = daimyo_store::idempotency::lookup_by_digest(
        &mut conn,
        "seven30",
        "tasks",
        "user:alice",
        &d3,
    )
    .await
    .expect("lookup before backfill")
    .expect("found before backfill");
    assert_eq!(before.resource_id, "res-3");

    let n1 = daimyo_store::idempotency::backfill_key_digest_batch(&mut conn, 2)
        .await
        .expect("batch 1");
    let n2 = daimyo_store::idempotency::backfill_key_digest_batch(&mut conn, 2)
        .await
        .expect("batch 2");
    let n3 = daimyo_store::idempotency::backfill_key_digest_batch(&mut conn, 2)
        .await
        .expect("batch 3");
    let n4 = daimyo_store::idempotency::backfill_key_digest_batch(&mut conn, 2)
        .await
        .expect("batch 4");
    assert_eq!((n1, n2, n3, n4), (2, 2, 1, 0));

    let remaining_nulls: i64 =
        sqlx::query_scalar("SELECT count(*) FROM idempotency_keys WHERE key_digest IS NULL")
            .fetch_one(&mut *conn)
            .await
            .unwrap();
    assert_eq!(remaining_nulls, 0);

    let after = daimyo_store::idempotency::lookup_by_digest(
        &mut conn,
        "seven30",
        "tasks",
        "user:alice",
        &d3,
    )
    .await
    .expect("lookup after backfill")
    .expect("found after backfill");
    assert_eq!(after.resource_id, "res-3");

    drop(conn);
    store.close().await;
}
