//! U+0000 at the PostgreSQL write boundaries ([`daimyo_store::jsonb`]).
//!
//! These need the dev stack: `task dev:up`, then `DAIMYO_TEST_DATABASE_URL`.

use std::io::Write;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use chrono::Utc;
use daimyo_store::sessions::{self, NewSession};
use daimyo_store::tasks::{self, NewTask, TaskPatch};
use daimyo_store::{Store, StoreError, TestDatabase, task_events};
use daimyo_types::events::{CloudEvent, TASK_EVENT_V1, TASK_STATE_V1};
use daimyo_types::ids::{
    AgentName, OperationName, OrgName, ProjectName, RevisionId, SessionId, TaskId,
};
use daimyo_types::session::SessionState;
use daimyo_types::task::{FailureReason, TaskState};
use serde_json::{Value, json};
use sqlx::Connection;
use sqlx::postgres::PgConnection;

const SENTINEL: &str = "sentinel-key-7f3a";
const REPLACED: &str = "replaced NUL characters in a stored task event";

#[derive(Clone, Default)]
struct Log(Arc<Mutex<Vec<u8>>>);

impl Write for Log {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().unwrap().extend_from_slice(buf);
        Ok(buf.len())
    }

    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

impl Log {
    /// The replacement lines written so far, once there are at least `count`.
    /// The store writes them as the committing connection returns to its pool.
    async fn replaced(&self, count: usize) -> Vec<String> {
        for _ in 0..100 {
            if self.lines().len() >= count {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        self.lines()
    }

    fn lines(&self) -> Vec<String> {
        String::from_utf8(self.0.lock().unwrap().clone())
            .unwrap()
            .lines()
            .filter(|line| line.contains(REPLACED))
            .map(str::to_owned)
            .collect()
    }
}

struct Fixture {
    _db: TestDatabase,
    store: Store,
    /// A connection of its own, outside the store's pools.
    reader: PgConnection,
}

async fn fixture() -> Fixture {
    let base = std::env::var("DAIMYO_TEST_DATABASE_URL")
        .expect("DAIMYO_TEST_DATABASE_URL is not set; start the dev stack with `task dev:up`");
    let db = TestDatabase::create(&base).await.expect("database");
    let url = db.url.clone();
    let store = Store::connect(&url, &url).await.expect("store");
    let db = db.with_pools(&store);
    let reader = PgConnection::connect(&url).await.expect("reader");
    Fixture {
        _db: db,
        store,
        reader,
    }
}

fn org() -> OrgName {
    OrgName::new("seven30").unwrap()
}

fn event(task: &TaskId, event_type: &str, data: Value) -> CloudEvent {
    let subject = format!("agents/notes/tasks/{task}");
    CloudEvent::new(
        "/orgs/seven30/projects/marrow",
        subject,
        event_type,
        0,
        data,
    )
}

fn new_task(input: Value) -> NewTask {
    NewTask {
        id: TaskId::generate(),
        org: org(),
        project: ProjectName::new("marrow").unwrap(),
        agent: AgentName::new("notes").unwrap(),
        operation: OperationName::new("chat").unwrap(),
        revision: RevisionId::new("r-3").unwrap(),
        state: TaskState::Pending,
        input,
        trigger: json!({"kind": "api", "note": "made\0up"}),
        principal: "user:shdrch".to_owned(),
        act: None,
        deadline: Utc::now() + chrono::Duration::hours(1),
        session_id: None,
        files: json!([]),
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

/// Moves `task` in its own transaction.
async fn transition(
    store: &Store,
    task: &TaskId,
    from: TaskState,
    to: TaskState,
    patch: TaskPatch,
) -> Result<(), StoreError> {
    let mut tx = store.engine_tx().await?;
    let state = json!({"state": to.to_string()});
    tasks::transition(
        &mut tx,
        task,
        from,
        to,
        patch.failure_reason,
        patch,
        event(task, TASK_STATE_V1, state),
        "daimyo.state.test",
    )
    .await?;
    tx.commit().await?;
    Ok(())
}

/// Appends a progress event in its own transaction, returning its sequence.
async fn progress(store: &Store, task: &TaskId, data: Value) -> Result<i64, StoreError> {
    let mut tx = store.engine_tx().await?;
    let sequence = task_events::append_progress(
        &mut tx,
        task,
        event(task, TASK_EVENT_V1, data),
        "daimyo.event.test",
    )
    .await?;
    tx.commit().await?;
    Ok(sequence)
}

async fn column(reader: &mut PgConnection, sql: &'static str, id: &str) -> Value {
    sqlx::query_scalar(sql)
        .bind(id)
        .fetch_one(reader)
        .await
        .unwrap()
}

#[tokio::test]
async fn events_results_checkpoints_and_errors_are_stored_without_nul() {
    let log = Log::default();
    let writer = log.clone();
    let _guard = tracing::subscriber::set_default(
        tracing_subscriber::fmt()
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish(),
    );
    let Fixture {
        _db,
        store,
        mut reader,
    } = fixture().await;
    let dirty = json!({"outer": [{"a\0b": "made\0up", "literal": "made\\u0000up"}]});
    let clean = json!({"outer": [{"a\u{FFFD}b": "made\u{FFFD}up", "literal": "made\\u0000up"}]});

    let task = new_task(dirty.clone());
    let id = task.id.clone();
    let session: SessionId = SessionId::generate();
    let rejected = new_task(json!({}));
    {
        let mut conn = store.engine_conn().await.unwrap();
        tasks::insert(&mut conn, &task).await.unwrap();
        tasks::insert(&mut conn, &rejected).await.unwrap();
        sessions::insert(
            &mut conn,
            &NewSession {
                id: session.clone(),
                org: org(),
                project: ProjectName::new("marrow").unwrap(),
                agent: AgentName::new("notes").unwrap(),
                revision: RevisionId::new("r-3").unwrap(),
                turn_operation: OperationName::new("chat").unwrap(),
                owner: "user:shdrch".to_owned(),
                state: SessionState::Hot,
                idle_ttl_s: 600,
                max_lifetime_s: 86_400,
                expires_at: Utc::now() + chrono::Duration::days(1),
            },
        )
        .await
        .unwrap();
        sessions::set_checkpoint(&mut conn, &session, &dirty)
            .await
            .unwrap();
        tasks::mark_rejected(
            &mut conn,
            &rejected.id,
            FailureReason::AgentError,
            "made\0up",
        )
        .await
        .unwrap();
    }

    transition(
        &store,
        &id,
        TaskState::Pending,
        TaskState::Running,
        TaskPatch {
            backend_handle: Some(dirty.clone()),
            ..Default::default()
        },
    )
    .await
    .unwrap();
    assert!(log.lines().is_empty(), "an unchanged event writes no line");

    let changed = progress(
        &store,
        &id,
        json!({"type": "tool_result", "result": {SENTINEL: "made\0up"}}),
    )
    .await
    .unwrap();
    progress(&store, &id, json!({"type": "text", "text": "plain"}))
        .await
        .unwrap();
    transition(
        &store,
        &id,
        TaskState::Running,
        TaskState::Failed,
        TaskPatch {
            failure_reason: Some(FailureReason::AgentError),
            failure_message: Some("made\0up".to_owned()),
            result: Some(dirty.clone()),
            ended: true,
            ..Default::default()
        },
    )
    .await
    .unwrap();

    let lines = log.replaced(1).await;
    assert_eq!(lines.len(), 1, "{lines:?}");
    for field in [
        format!("task_id=\"{id}\""),
        "event_type=\"tool_result\"".to_owned(),
        format!("sequence=\"{changed}\""),
    ] {
        assert!(lines[0].contains(&field), "{field} in {}", lines[0]);
    }
    assert!(!lines[0].contains(SENTINEL) && !lines[0].contains("made"));

    for sql in [
        "SELECT input FROM tasks WHERE id = $1",
        "SELECT backend_handle FROM tasks WHERE id = $1",
        "SELECT result FROM tasks WHERE id = $1",
    ] {
        assert_eq!(column(&mut reader, sql, id.as_str()).await, clean, "{sql}");
    }
    assert_eq!(
        column(
            &mut reader,
            "SELECT checkpoint FROM sessions WHERE id = $1",
            session.as_str()
        )
        .await,
        clean
    );
    for failed in [&id, &rejected.id] {
        let message: String = sqlx::query_scalar("SELECT failure_message FROM tasks WHERE id = $1")
            .bind(failed.as_str())
            .fetch_one(&mut reader)
            .await
            .unwrap();
        assert_eq!(message, "made\u{FFFD}up");
    }
    let rows = task_events::list_after(&mut reader, &id, None, 100)
        .await
        .unwrap();
    let sequences: Vec<i64> = rows.iter().map(|row| row.sequence).collect();
    assert_eq!(sequences, [1, 2, 3, 4]);
    assert_eq!(rows[1].event.data["result"][SENTINEL], "made\u{FFFD}up");
    // Replaying from a cursor neither skips nor repeats.
    let after = task_events::list_after(&mut reader, &id, Some(changed), 100)
        .await
        .unwrap();
    assert_eq!(after, rows[2..]);
}

#[tokio::test]
async fn colliding_keys_are_refused_before_anything_commits() {
    let Fixture {
        _db,
        store,
        mut reader,
    } = fixture().await;
    let task = new_task(json!({}));
    let id = task.id.clone();
    {
        let mut conn = store.engine_conn().await.unwrap();
        tasks::insert(&mut conn, &task).await.unwrap();
    }
    transition(
        &store,
        &id,
        TaskState::Pending,
        TaskState::Running,
        TaskPatch::default(),
    )
    .await
    .unwrap();

    let colliding: Value =
        serde_json::from_str(r#"{"sentinel-key-7f3a\u0000":1,"sentinel-key-7f3a\uFFFD":2}"#)
            .unwrap();
    assert!(colliding.to_string().contains(SENTINEL));
    let errors = [
        progress(&store, &id, colliding.clone()).await.unwrap_err(),
        transition(
            &store,
            &id,
            TaskState::Running,
            TaskState::Succeeded,
            TaskPatch {
                result: Some(colliding.clone()),
                ended: true,
                ..Default::default()
            },
        )
        .await
        .unwrap_err(),
    ];
    for error in errors {
        assert!(matches!(error, StoreError::JsonbKeyCollision), "{error:?}");
        let mut shown = format!("{error} {error:?}");
        let mut source = std::error::Error::source(&error);
        while let Some(cause) = source {
            shown.push_str(&format!(" {cause} {cause:?}"));
            source = cause.source();
        }
        assert!(shown.contains("object keys collide"), "{shown}");
        assert!(!shown.contains(SENTINEL), "{shown}");
    }
    let row = tasks::get(&mut reader, &id).await.unwrap().unwrap();
    assert_eq!((row.state, row.result), (TaskState::Running, None));
    let stored = task_events::list_after(&mut reader, &id, None, 100)
        .await
        .unwrap();
    assert_eq!(stored.len(), 1);

    // The refused writes took no sequence number.
    assert_eq!(progress(&store, &id, json!({"ok": "\0"})).await.unwrap(), 2);
}
