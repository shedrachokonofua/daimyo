//! Integration tests for JetStream streams, the outbox publisher and the task
//! event stream.
//!
//! These need the dev stack: `task dev:up`, then
//! `DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo`
//! `DAIMYO_TEST_NATS_URL=nats://localhost:4222 cargo test -p daimyo-events`.
//! Each test uses its own database and a unique org so streams do not collide.

use std::collections::HashMap;
use std::time::Duration;

use chrono::{Duration as ChronoDuration, Utc};
use futures::StreamExt;
use serde_json::json;
use tokio_util::sync::CancellationToken;

use daimyo_events::{
    DUPLICATE_WINDOW, LIMITS_MAX_AGE, NatsConfig, NatsConn, NatsRouter, OutboxPublisher,
    TRIGGERS_DUPLICATE_WINDOW, TRIGGERS_MAX_AGE, ensure_streams, publish_batch, task_event_stream,
    workflow_event_stream,
};
use daimyo_store::outbox::{self, OutboxRow};
use daimyo_store::task_events;
use daimyo_store::tasks::{self, NewTask, TaskPatch};
use daimyo_store::{LockKey, Store, StreamCopies};
use daimyo_types::events::{
    AUDIT_V1, CloudEvent, SANDBOX_V1, SESSION_V1, TASK_EVENT_V1, TASK_STATE_V1, TaskSubjectKind,
    WORKFLOW_RUN_V1, WORKFLOW_STEP_V1, audit_subject, sandbox_subject, session_log_subject,
    session_subject, source, task_subject,
};
use daimyo_types::ids::{
    AgentName, OperationName, OrgName, ProjectName, RevisionId, SessionId, TaskId,
};
use daimyo_types::task::TaskState;

/// Records what the publisher reports to its observer.
#[derive(Default)]
struct Recorded(
    parking_lot::Mutex<Vec<(String, Duration, String)>>,
    parking_lot::Mutex<Vec<String>>,
);

impl daimyo_events::PublishObserver for Recorded {
    fn published(&self, org: &str, lag: Duration, event: &CloudEvent) {
        self.0
            .lock()
            .push((org.to_owned(), lag, event.r#type.clone()));
    }

    fn dead_lettered(&self, org: &str) {
        self.1.lock().push(org.to_owned());
    }
}

fn base_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL").unwrap_or_else(|_| {
        panic!(
            "DAIMYO_TEST_DATABASE_URL is not set; start the dev stack with \
             `task dev:up` and export DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo"
        )
    })
}

fn nats_url() -> String {
    std::env::var("DAIMYO_TEST_NATS_URL").unwrap_or_else(|_| "nats://localhost:4222".to_owned())
}

/// Rewrites a `postgres://user:pass@host:port/db` URL for another role and database.
fn url_for(base: &str, role: &str, database: &str) -> String {
    let (scheme, rest) = base.split_once("://").expect("url with scheme");
    let (creds, tail) = rest.split_once('@').expect("url with credentials");
    let password = creds.split_once(':').map(|(_, p)| p).unwrap_or("daimyo");
    let (hostport, _) = tail.split_once('/').unwrap_or((tail, ""));
    format!("{scheme}://{role}:{password}@{hostport}/{database}")
}

fn db_name(url: &str) -> String {
    url.rsplit('/').next().unwrap_or("daimyo").to_owned()
}

/// Migrates a fresh database and returns a store plus an engine transaction.
async fn migrated_store() -> Store {
    migrated_store_with(StreamCopies::default()).await
}

async fn migrated_store_with(copies: StreamCopies) -> Store {
    let owner_url = daimyo_store::create_test_database(&base_url())
        .await
        .expect("create database");
    Store::migrate(&owner_url).await.expect("migrate");
    Store::connect_with(
        &url_for(&owner_url, "daimyo_api", &db_name(&owner_url)),
        &owner_url,
        copies,
    )
    .await
    .expect("connect")
}

/// An org name unique to this test, so its streams never collide.
fn unique_org() -> OrgName {
    let suffix = TaskId::generate().to_string().to_lowercase();
    // Org names are 2-32 chars matching ^[a-z][a-z0-9-]{1,30}$. The ULID's
    // head encodes a timestamp, so slicing `[..8]` gave every test started
    // within the same ~256ms window the same org — and the same NATS stream,
    // which `ensure_streams` leaves as-is. Parallel tests then counted each
    // other's messages. The tail is randomness, so slice there instead.
    OrgName::new(format!("o{}", &suffix[10..18])).expect("org")
}

fn nats_config() -> NatsConfig {
    NatsConfig {
        default: NatsConn {
            url: nats_url(),
            auth: daimyo_events::NatsAuth::None,
            tls: daimyo_events::NatsTls::from_test_env(),
        },
        orgs: HashMap::new(),
        streams: Default::default(),
    }
}

async fn router() -> NatsRouter {
    NatsRouter::connect(&nats_config()).await.expect("nats")
}

fn new_task(org: &OrgName, state: TaskState) -> NewTask {
    NewTask {
        id: TaskId::generate(),
        org: org.clone(),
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

fn state_event(org: &OrgName, task: &TaskId, state: &str) -> CloudEvent {
    CloudEvent::new(
        source(org, &ProjectName::new("marrow").unwrap()),
        format!("agents/marrow/tasks/{task}"),
        TASK_STATE_V1,
        0,
        json!({"state": state}),
    )
}

fn progress_event(org: &OrgName, task: &TaskId, text: &str) -> CloudEvent {
    CloudEvent::new(
        source(org, &ProjectName::new("marrow").unwrap()),
        format!("agents/marrow/tasks/{task}"),
        TASK_EVENT_V1,
        0,
        json!({"type": "text", "text": text}),
    )
}

fn subject(org: &OrgName, task: &TaskId, kind: TaskSubjectKind) -> String {
    task_subject(
        org,
        &ProjectName::new("marrow").unwrap(),
        &AgentName::new("marrow").unwrap(),
        task,
        kind,
    )
}

async fn unpublished(store: &Store) -> Vec<OutboxRow> {
    let mut tx = store.engine_tx().await.expect("tx");
    outbox::fetch_unpublished(&mut tx, 100)
        .await
        .expect("fetch")
}

#[tokio::test]
async fn ensure_streams_creates_the_spec_retention() {
    let org = unique_org();
    let nats = router().await;
    let js = nats.for_org(&org);
    ensure_streams(js, &org).await.expect("ensure");
    ensure_streams(js, &org)
        .await
        .expect("ensure is idempotent");

    let tasks = js.get_stream(format!("TASKS-{org}")).await.expect("tasks");
    let tasks = tasks.cached_info();
    assert_eq!(
        tasks.config.subjects,
        vec![
            format!("daimyo.{org}.tasks.>"),
            format!("daimyo.{org}.sessions.>"),
            format!("daimyo.{org}.sandboxes.>"),
            format!("daimyo.{org}.swarms.>"),
            format!("daimyo.{org}.costs.>"),
            format!("daimyo.{org}.machines.>"),
            format!("daimyo.{org}.stores.>"),
        ]
    );
    assert_eq!(tasks.config.max_age, LIMITS_MAX_AGE);
    assert!(tasks.config.duplicate_window >= DUPLICATE_WINDOW);
    assert_eq!(
        tasks.config.retention,
        async_nats::jetstream::stream::RetentionPolicy::Limits
    );

    let session_log = js
        .get_stream(format!("SESSIONLOG-{org}"))
        .await
        .expect("session log");
    let session_log = session_log.cached_info();
    assert_eq!(
        session_log.config.subjects,
        vec![format!("daimyo.{org}.sessionlog.>")]
    );
    assert_eq!(session_log.config.max_age, LIMITS_MAX_AGE);
    assert!(session_log.config.duplicate_window >= DUPLICATE_WINDOW);
    assert_eq!(
        session_log.config.retention,
        async_nats::jetstream::stream::RetentionPolicy::Limits
    );

    let workflows = js
        .get_stream(format!("WORKFLOWS-{org}"))
        .await
        .expect("workflows");
    let workflows = workflows.cached_info();
    assert_eq!(
        workflows.config.subjects,
        vec![
            format!("daimyo.{org}.workflows.>"),
            format!("daimyo.{org}.approvals.>"),
        ]
    );
    assert_eq!(workflows.config.max_age, LIMITS_MAX_AGE);

    let triggers = js
        .get_stream(format!("TRIGGERS-{org}"))
        .await
        .expect("triggers");
    let triggers = triggers.cached_info();
    assert_eq!(
        triggers.config.subjects,
        vec![format!("daimyo.{org}.ext.>")]
    );
    assert_eq!(
        triggers.config.retention,
        async_nats::jetstream::stream::RetentionPolicy::WorkQueue
    );
    assert_eq!(triggers.config.max_age, TRIGGERS_MAX_AGE);
    assert_eq!(triggers.config.duplicate_window, TRIGGERS_DUPLICATE_WINDOW);

    let audit = js.get_stream(format!("AUDIT-{org}")).await.expect("audit");
    let audit = audit.cached_info();
    assert_eq!(audit.config.subjects, vec![format!("daimyo.{org}.audit")]);
    assert_eq!(
        audit.config.retention,
        async_nats::jetstream::stream::RetentionPolicy::Limits
    );
    assert_eq!(audit.config.max_age, LIMITS_MAX_AGE);
    assert!(audit.config.duplicate_window >= DUPLICATE_WINDOW);
}

#[tokio::test]
async fn ensure_streams_updates_an_existing_streams_subjects() {
    let org = unique_org();
    let nats = router().await;
    let js = nats.for_org(&org);
    // TASKS as deployments before sessions and sandboxes had a stream created
    // it, with one stored message and a setting Daimyo does not own.
    js.create_stream(async_nats::jetstream::stream::Config {
        name: format!("TASKS-{org}"),
        subjects: vec![format!("daimyo.{org}.tasks.>")],
        max_age: LIMITS_MAX_AGE,
        duplicate_window: DUPLICATE_WINDOW,
        description: Some("kept across reconcile".to_owned()),
        ..Default::default()
    })
    .await
    .expect("old TASKS stream");
    js.publish(
        format!("daimyo.{org}.tasks.marrow.marrow.t.state"),
        "old".into(),
    )
    .await
    .expect("publish")
    .await
    .expect("ack");

    ensure_streams(js, &org).await.expect("ensure");

    let mut stream = js.get_stream(format!("TASKS-{org}")).await.expect("tasks");
    let info = stream.info().await.expect("info");
    assert_eq!(
        info.config.subjects,
        vec![
            format!("daimyo.{org}.tasks.>"),
            format!("daimyo.{org}.sessions.>"),
            format!("daimyo.{org}.sandboxes.>"),
            format!("daimyo.{org}.swarms.>"),
            format!("daimyo.{org}.costs.>"),
            format!("daimyo.{org}.machines.>"),
            format!("daimyo.{org}.stores.>"),
        ]
    );
    assert_eq!(
        info.config.description.as_deref(),
        Some("kept across reconcile"),
        "settings Daimyo does not own survive the update"
    );
    assert_eq!(info.state.messages, 1, "the update keeps stored messages");
}

#[tokio::test]
async fn unroutable_row_does_not_block_later_rows_and_retries_with_backoff() {
    let org = unique_org();
    let store = migrated_store().await;
    let nats = router().await;
    let task = TaskId::generate();
    // A pre-rename subject no stream captures, committed ahead of a routable row.
    let ids = insert_rows(
        &store,
        &org,
        &[
            (
                format!("daimyo.{org}.runs.marrow.marrow.{task}.state"),
                state_event(&org, &task, "running"),
            ),
            (
                subject(&org, &task, TaskSubjectKind::State),
                state_event(&org, &task, "running"),
            ),
        ],
    )
    .await;
    let stuck = ids[0];

    let observer = Recorded::default();
    let published = publish_batch(&store, &nats, Some(&observer))
        .await
        .expect("publish");
    assert_eq!(
        published, 1,
        "the routable row publishes past the stuck one"
    );
    let observed = observer.0.lock().clone();
    assert_eq!(observed.len(), 1, "only the acknowledged row is reported");
    assert_eq!(observed[0].0, org.as_str());
    assert_eq!(observed[0].2, TASK_STATE_V1);
    assert_eq!(stream_messages(&nats, &org, "TASKS").await, 1);
    assert!(
        unpublished(&store).await.is_empty(),
        "the routable row is marked and the stuck row is backing off"
    );
    let first = outbox_row(&store, stuck).await;
    assert_eq!(first.attempts, 1);
    assert!(first.last_error.is_some(), "the failure is recorded");
    let first_retry = first.next_attempt_at.expect("a retry is scheduled");
    assert!(first_retry > Utc::now(), "the retry waits out a backoff");
    {
        let mut tx = store.engine_tx().await.expect("tx");
        let failing = outbox::count_failing_by_org(&mut tx).await.expect("count");
        assert_eq!(failing, vec![(org.as_str().to_owned(), 1)]);
    }

    // Before the backoff passes, a pass leaves the row alone.
    assert_eq!(
        publish_batch(&store, &nats, None).await.expect("publish"),
        0
    );
    assert_eq!(outbox_row(&store, stuck).await.attempts, 1);

    // Once due it is retried, fails again, and backs off longer.
    {
        let mut tx = store.engine_tx().await.expect("tx");
        outbox::make_due_all(&mut tx).await.expect("make due");
        tx.commit().await.expect("commit");
    }
    assert_eq!(publish_batch(&store, &nats, None).await.expect("retry"), 0);
    let second = outbox_row(&store, stuck).await;
    assert_eq!(second.attempts, 2);
    let second_retry = second.next_attempt_at.expect("a retry is scheduled");
    assert!(
        second_retry > Utc::now() + ChronoDuration::milliseconds(1000),
        "the second backoff (2s) is longer than the first (1s): {second_retry}"
    );
    assert_eq!(stream_messages(&nats, &org, "TASKS").await, 1);
}

#[tokio::test]
async fn an_invalid_subject_is_dead_lettered_and_the_failing_gauge_returns_to_zero() {
    let org = unique_org();
    let store = migrated_store().await;
    let nats = router().await;
    let task = TaskId::generate();
    // A workflow name with a space: the subject NATS cannot publish (campaign 2 J-D3).
    let ids = insert_rows(
        &store,
        &org,
        &[
            (
                format!("daimyo.{org}.workflows.proj.Bad Name.run.state"),
                state_event(&org, &task, "running"),
            ),
            (
                subject(&org, &task, TaskSubjectKind::State),
                state_event(&org, &task, "running"),
            ),
        ],
    )
    .await;
    let dead_row = ids[0];

    let observer = Recorded::default();
    let published = publish_batch(&store, &nats, Some(&observer))
        .await
        .expect("publish");
    assert_eq!(published, 1, "the routable row publishes past the dead one");
    assert_eq!(
        observer.1.lock().clone(),
        vec![org.as_str().to_owned()],
        "the dead row is reported to the observer"
    );

    let dead = outbox_row(&store, dead_row).await;
    assert!(dead.dead_at.is_some(), "the row is dead-lettered");
    assert_eq!(
        dead.attempts, 1,
        "a permanent failure is dead on its first attempt"
    );
    assert!(
        dead.last_error
            .as_deref()
            .is_some_and(|error| error.contains("invalid subject format")),
        "the error is kept: {:?}",
        dead.last_error
    );
    {
        let mut tx = store.engine_tx().await.expect("tx");
        let failing = outbox::count_failing_by_org(&mut tx).await.expect("count");
        assert!(
            failing.is_empty(),
            "the failing gauge returns to 0: {failing:?}"
        );
    }

    // A dead row is never due again, so no later pass retries it.
    {
        let mut tx = store.engine_tx().await.expect("tx");
        outbox::make_due_all(&mut tx).await.expect("make due");
        tx.commit().await.expect("commit");
    }
    assert_eq!(publish_batch(&store, &nats, None).await.expect("again"), 0);
    assert_eq!(outbox_row(&store, dead_row).await.attempts, 1);
    assert!(unpublished(&store).await.is_empty(), "no row is due");
    assert_eq!(stream_messages(&nats, &org, "WORKFLOWS").await, 0);
}

#[tokio::test]
async fn audit_session_and_sandbox_events_publish_into_their_streams() {
    let org = unique_org();
    let store = migrated_store().await;
    let nats = router().await;
    let project = ProjectName::new("marrow").unwrap();
    let agent = AgentName::new("marrow").unwrap();
    let event =
        |event_type: &str| CloudEvent::new(source(&org, &project), "x", event_type, 0, json!({}));
    insert_rows(
        &store,
        &org,
        &[
            (audit_subject(&org), event(AUDIT_V1)),
            (
                session_subject(&org, &project, &agent, &SessionId::generate()),
                event(SESSION_V1),
            ),
            (sandbox_subject(&org, "sbx-1"), event(SANDBOX_V1)),
        ],
    )
    .await;

    let published = publish_batch(&store, &nats, None).await.expect("publish");
    assert_eq!(published, 3);
    assert!(unpublished(&store).await.is_empty());
    assert_eq!(
        stream_messages(&nats, &org, "TASKS").await,
        2,
        "session and sandbox events land in TASKS"
    );
    assert_eq!(stream_messages(&nats, &org, "AUDIT").await, 1);
}

/// Commits one outbox row per `(subject, event)` and returns their ids.
async fn insert_rows(store: &Store, org: &OrgName, rows: &[(String, CloudEvent)]) -> Vec<i64> {
    let mut tx = store.engine_tx().await.expect("tx");
    let mut ids = Vec::with_capacity(rows.len());
    for (subject, event) in rows {
        let id = outbox::insert(
            &mut tx,
            org.as_str(),
            subject,
            &serde_json::to_value(event).unwrap(),
        )
        .await
        .expect("insert outbox");
        ids.push(id);
    }
    tx.commit().await.expect("commit");
    ids
}

async fn outbox_row(store: &Store, id: i64) -> OutboxRow {
    let mut tx = store.engine_tx().await.expect("tx");
    outbox::get(&mut tx, id)
        .await
        .expect("get")
        .expect("row exists")
}

/// Messages stored in the org's `<kind>-<org>` stream.
async fn stream_messages(nats: &NatsRouter, org: &OrgName, kind: &str) -> u64 {
    let mut stream = nats
        .for_org(org)
        .get_stream(format!("{kind}-{org}"))
        .await
        .expect("stream");
    stream.info().await.expect("info").state.messages
}

#[tokio::test]
async fn outbox_row_is_published_once_across_a_crash() {
    let org = unique_org();
    let store = migrated_store().await;
    let nats = router().await;

    let event = state_event(&org, &TaskId::generate(), "running");
    let subject = format!("daimyo.{org}.tasks.marrow.marrow.test.state");
    {
        let mut tx = store.engine_tx().await.expect("tx");
        outbox::insert(
            &mut tx,
            org.as_str(),
            &subject,
            &serde_json::to_value(&event).unwrap(),
        )
        .await
        .expect("insert outbox");
        tx.commit().await.expect("commit");
    }

    // First publish acks and deletes the row. Committing the same event again
    // replays a crash between the ack and the delete: the row comes back.
    let published = publish_batch(&store, &nats, None).await.expect("publish");
    assert_eq!(published, 1);
    assert!(unpublished(&store).await.is_empty());
    {
        let mut tx = store.engine_tx().await.expect("tx");
        let left: i64 = sqlx::query_scalar("SELECT count(*) FROM outbox")
            .fetch_one(&mut *tx)
            .await
            .expect("count");
        assert_eq!(left, 0, "a published row leaves the outbox");
        outbox::insert(
            &mut tx,
            org.as_str(),
            &subject,
            &serde_json::to_value(&event).unwrap(),
        )
        .await
        .expect("insert again");
        tx.commit().await.expect("commit");
    }
    let republished = publish_batch(&store, &nats, None).await.expect("republish");
    assert_eq!(republished, 1);

    let js = nats.for_org(&org);
    let mut stream = js.get_stream(format!("TASKS-{org}")).await.expect("stream");
    let info = stream.info().await.expect("info");
    assert_eq!(
        info.state.messages, 1,
        "the republish is deduplicated by Nats-Msg-Id"
    );

    let consumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            name: Some("once".to_owned()),
            filter_subject: subject,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::Explicit,
            inactive_threshold: Duration::from_secs(30),
            ..Default::default()
        })
        .await
        .expect("consumer");
    let mut batch = consumer
        .fetch()
        .max_messages(10)
        .expires(Duration::from_secs(2))
        .messages()
        .await
        .expect("fetch");
    let mut got = Vec::new();
    while let Some(message) = batch.next().await {
        let message = message.expect("message");
        got.push(serde_json::from_slice::<CloudEvent>(&message.payload).expect("event"));
        message.ack().await.expect("ack");
    }
    assert_eq!(got.len(), 1, "exactly one message: {got:?}");
    assert_eq!(got[0].id, event.id);
}

#[tokio::test]
async fn only_one_publisher_holds_the_outbox_lock() {
    let store = migrated_store().await;
    let first = store
        .try_advisory_lock(LockKey::Outbox)
        .await
        .expect("lock");
    assert!(first.is_some(), "the first publisher takes the lock");

    let second = store
        .try_advisory_lock(LockKey::Outbox)
        .await
        .expect("lock");
    assert!(second.is_none(), "the second publisher does not");

    drop(first);
    // The dedicated connection closes asynchronously on drop; poll briefly
    // instead of relying on a new TLS handshake to hide the teardown latency.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(2);
    let third = loop {
        if let Some(guard) = store
            .try_advisory_lock(LockKey::Outbox)
            .await
            .expect("lock")
        {
            break Some(guard);
        }
        if tokio::time::Instant::now() >= deadline {
            break None;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    };
    assert!(third.is_some(), "the lock is free once the holder stops");

    let shutdown = CancellationToken::new();
    let nats = router().await;
    let publisher = OutboxPublisher::new(store.share(), nats);
    let stop = shutdown.clone();
    let handle = tokio::spawn(async move { publisher.run(stop).await });
    tokio::time::sleep(Duration::from_millis(300)).await;
    let racing = store
        .try_advisory_lock(LockKey::Outbox)
        .await
        .expect("lock");
    assert!(
        racing.is_none(),
        "OutboxPublisher::task holds LockKey::Outbox"
    );
    shutdown.cancel();
    tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("publisher stops")
        .expect("publisher task");
}

#[tokio::test]
async fn task_event_stream_replays_then_tails_without_a_gap() {
    let org = unique_org();
    let store = migrated_store().await;
    let nats = router().await;

    let task = new_task(&org, TaskState::Pending);
    let task_id = task.id.clone();
    {
        let mut tx = store.engine_tx().await.expect("tx");
        tasks::insert(&mut tx, &task).await.expect("insert");
        tasks::transition(
            &mut tx,
            &task_id,
            TaskState::Pending,
            TaskState::Running,
            None,
            TaskPatch::default(),
            state_event(&org, &task_id, "running"),
            &subject(&org, &task_id, TaskSubjectKind::State),
        )
        .await
        .expect("to running");
        tx.commit().await.expect("commit");
    }
    append_progress(
        &store,
        &org,
        &task_id,
        &progress_event(&org, &task_id, "hello"),
    )
    .await;

    let mut events = std::pin::pin!(task_event_stream(
        store.share(),
        nats.clone(),
        org.clone(),
        task_id.clone(),
        Some(1),
    ));

    let first = next_event(&mut events).await;
    assert_eq!(first.sequence, 2, "after = 1 yields from sequence 2");
    assert_eq!(first.r#type, TASK_EVENT_V1);

    // A live event committed after the replay must arrive exactly once.
    let live = progress_event(&org, &task_id, "more");
    append_progress(&store, &org, &task_id, &live).await;
    publish_batch(&store, &nats, None)
        .await
        .expect("publish live");

    let second = next_event(&mut events).await;
    assert_eq!(second.sequence, 3);
    assert_eq!(second.id, live.id);

    {
        let mut tx = store.engine_tx().await.expect("tx");
        tasks::transition(
            &mut tx,
            &task_id,
            TaskState::Running,
            TaskState::Succeeded,
            None,
            TaskPatch {
                ended: true,
                ..TaskPatch::default()
            },
            state_event(&org, &task_id, "succeeded"),
            &subject(&org, &task_id, TaskSubjectKind::State),
        )
        .await
        .expect("to succeeded");
        tx.commit().await.expect("commit");
    }
    publish_batch(&store, &nats, None)
        .await
        .expect("publish terminal");

    let last = next_event(&mut events).await;
    assert_eq!(last.sequence, 4);
    assert_eq!(last.data["state"], "succeeded");

    let ended = tokio::time::timeout(Duration::from_secs(5), events.next()).await;
    assert!(
        matches!(ended, Ok(None)),
        "the stream completes after the terminal state event, got {ended:?}"
    );
}

/// Resuming at or past the terminal event of an ended task has nothing left to
/// yield, so the stream completes at once instead of tailing forever.
#[tokio::test]
async fn task_event_stream_resumed_after_the_end_of_an_ended_task_closes() {
    let org = unique_org();
    let store = migrated_store().await;
    let nats = router().await;
    let task = new_task(&org, TaskState::Pending);
    let task_id = task.id.clone();
    {
        let mut tx = store.engine_tx().await.expect("tx");
        tasks::insert(&mut tx, &task).await.expect("insert");
        tasks::transition(
            &mut tx,
            &task_id,
            TaskState::Pending,
            TaskState::Running,
            None,
            TaskPatch::default(),
            state_event(&org, &task_id, "running"),
            &subject(&org, &task_id, TaskSubjectKind::State),
        )
        .await
        .expect("to running");
        tasks::transition(
            &mut tx,
            &task_id,
            TaskState::Running,
            TaskState::Succeeded,
            None,
            TaskPatch {
                ended: true,
                ..TaskPatch::default()
            },
            state_event(&org, &task_id, "succeeded"),
            &subject(&org, &task_id, TaskSubjectKind::State),
        )
        .await
        .expect("to succeeded");
        tx.commit().await.expect("commit");
    }
    // Sequence 2 is the terminal event: resume exactly there and beyond it.
    for after in [2, 99] {
        let mut events = std::pin::pin!(task_event_stream(
            store.share(),
            nats.clone(),
            org.clone(),
            task_id.clone(),
            Some(after),
        ));
        let ended = tokio::time::timeout(Duration::from_secs(1), events.next()).await;
        assert!(
            matches!(ended, Ok(None)),
            "after = {after} completes within 1s with no events, got {ended:?}"
        );
    }
    // A resume before the end still yields the rest, then completes.
    let mut events = std::pin::pin!(task_event_stream(
        store.share(),
        nats.clone(),
        org.clone(),
        task_id.clone(),
        Some(1),
    ));
    assert_eq!(next_event(&mut events).await.sequence, 2);
    let ended = tokio::time::timeout(Duration::from_secs(1), events.next()).await;
    assert!(matches!(ended, Ok(None)), "then completes, got {ended:?}");
}

/// Same for a workflow run: an ended run resumed at or past its last event
/// completes at once.
#[tokio::test]
async fn workflow_event_stream_resumed_after_the_end_of_an_ended_run_closes() {
    let org = unique_org();
    let nats = router().await;
    let js = nats.for_org(&org);
    ensure_streams(js, &org).await.expect("streams");
    let project = ProjectName::new("marrow").unwrap();
    let run = TaskId::generate().to_string();
    let event = CloudEvent::new(
        source(&org, &project),
        format!("workflows/attack/runs/{run}"),
        daimyo_types::events::WORKFLOW_RUN_V1,
        0,
        json!({"state": "succeeded"}),
    );
    let ack = js
        .publish(
            format!("daimyo.{org}.workflows.{project}.attack.{run}.state"),
            serde_json::to_vec(&event).unwrap().into(),
        )
        .await
        .expect("publish")
        .await
        .expect("ack");
    for after in [ack.sequence, ack.sequence + 100] {
        let mut events = std::pin::pin!(daimyo_events::workflow_event_stream(
            nats.clone(),
            org.clone(),
            project.clone(),
            "attack".to_owned(),
            run.clone(),
            Some(after),
            true,
        ));
        let ended = tokio::time::timeout(Duration::from_secs(1), events.next()).await;
        assert!(
            matches!(ended, Ok(None)),
            "after = {after} completes within 1s with no events, got {ended:?}"
        );
    }
    // A fresh stream still replays the run's events, then completes.
    let mut events = std::pin::pin!(daimyo_events::workflow_event_stream(
        nats.clone(),
        org.clone(),
        project.clone(),
        "attack".to_owned(),
        run.clone(),
        None,
        true,
    ));
    let (sequence, replayed) = tokio::time::timeout(Duration::from_secs(5), events.next())
        .await
        .expect("event arrives")
        .expect("stream open")
        .expect("event");
    assert_eq!(sequence, ack.sequence);
    assert_eq!(replayed.id, event.id);
    let ended = tokio::time::timeout(Duration::from_secs(1), events.next()).await;
    assert!(matches!(ended, Ok(None)), "then completes, got {ended:?}");
}

/// Appends a progress event and publishes nothing; the caller publishes.
async fn append_progress(store: &Store, org: &OrgName, task: &TaskId, event: &CloudEvent) {
    let mut tx = store.engine_tx().await.expect("tx");
    task_events::append_progress(
        &mut tx,
        task,
        event.clone(),
        &subject(org, task, TaskSubjectKind::Event),
    )
    .await
    .expect("append");
    tx.commit().await.expect("commit");
}

async fn next_event(
    events: &mut std::pin::Pin<&mut impl futures::Stream<Item = daimyo_events::Result<CloudEvent>>>,
) -> CloudEvent {
    tokio::time::timeout(Duration::from_secs(10), events.next())
        .await
        .expect("event arrives")
        .expect("stream open")
        .expect("event")
}

/// The consumers on `<kind>-<org>`; each SSE tail owns one while it reads.
async fn consumer_count(nats: &NatsRouter, org: &OrgName, kind: &str) -> usize {
    let mut stream = nats
        .for_org(org)
        .get_stream(format!("{kind}-{org}"))
        .await
        .expect("stream");
    stream.info().await.expect("info").state.consumer_count
}

/// Polls until `<kind>-<org>` has `want` consumers; returns whether it got there.
async fn await_consumers(nats: &NatsRouter, org: &OrgName, kind: &str, want: usize) -> bool {
    for _ in 0..50 {
        if consumer_count(nats, org, kind).await == want {
            return true;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    false
}

/// Drains a task event stream to its end, returning the sequences it yielded.
async fn task_sequences(
    events: impl futures::Stream<Item = daimyo_events::Result<CloudEvent>>,
) -> Vec<i64> {
    let events = std::pin::pin!(events);
    tokio::time::timeout(
        Duration::from_secs(20),
        events
            .map(|item| item.expect("event").sequence)
            .collect::<Vec<_>>(),
    )
    .await
    .expect("the stream ends after the terminal event")
}

/// D-H5: every SSE reader gets its own consumer. A fixed-name consumer per task
/// split the live events between concurrent readers ([1-5], [1,3,4,5], [1,4,5]).
#[tokio::test]
async fn concurrent_task_readers_each_receive_every_event() {
    let org = unique_org();
    let store = migrated_store().await;
    let nats = router().await;
    let task = new_task(&org, TaskState::Pending);
    let task_id = task.id.clone();
    {
        let mut tx = store.engine_tx().await.expect("tx");
        tasks::insert(&mut tx, &task).await.expect("insert");
        tasks::transition(
            &mut tx,
            &task_id,
            TaskState::Pending,
            TaskState::Running,
            None,
            TaskPatch::default(),
            state_event(&org, &task_id, "running"),
            &subject(&org, &task_id, TaskSubjectKind::State),
        )
        .await
        .expect("to running");
        tx.commit().await.expect("commit");
    }
    publish_batch(&store, &nats, None)
        .await
        .expect("publish running");

    let mut readers: Vec<_> = (0..3)
        .map(|_| {
            Box::pin(task_event_stream(
                store.share(),
                nats.clone(),
                org.clone(),
                task_id.clone(),
                None,
            ))
        })
        .collect();
    // Each reader replays `running` from PostgreSQL, then attaches its tail.
    for reader in &mut readers {
        assert_eq!(next_event(&mut reader.as_mut()).await.sequence, 1);
    }
    // The fixed-name consumer never reached three; proceed either way so the
    // event assertions below report what each reader actually got.
    await_consumers(&nats, &org, "TASKS", 3).await;

    // The live events reach the readers only through their JetStream tails.
    for text in ["a", "b", "c", "d"] {
        append_progress(
            &store,
            &org,
            &task_id,
            &progress_event(&org, &task_id, text),
        )
        .await;
    }
    publish_batch(&store, &nats, None)
        .await
        .expect("publish progress");
    {
        let mut tx = store.engine_tx().await.expect("tx");
        tasks::transition(
            &mut tx,
            &task_id,
            TaskState::Running,
            TaskState::Succeeded,
            None,
            TaskPatch {
                ended: true,
                ..TaskPatch::default()
            },
            state_event(&org, &task_id, "succeeded"),
            &subject(&org, &task_id, TaskSubjectKind::State),
        )
        .await
        .expect("to succeeded");
        tx.commit().await.expect("commit");
    }
    publish_batch(&store, &nats, None)
        .await
        .expect("publish terminal");

    let got = futures::future::join_all(readers.into_iter().map(task_sequences)).await;
    for (reader, sequences) in got.iter().enumerate() {
        assert_eq!(
            sequences,
            &vec![2, 3, 4, 5, 6],
            "reader {reader} gets every live event after the replayed one"
        );
    }
    assert!(
        await_consumers(&nats, &org, "TASKS", 0).await,
        "each closed stream deletes its consumer"
    );
}

/// Drains a workflow run's event stream to its end, returning the stream sequences.
async fn workflow_sequences(
    nats: &NatsRouter,
    org: &OrgName,
    run: &str,
    after: Option<u64>,
) -> Vec<u64> {
    let events = std::pin::pin!(workflow_event_stream(
        nats.clone(),
        org.clone(),
        ProjectName::new("marrow").unwrap(),
        "triage".to_owned(),
        run.to_owned(),
        after,
        false,
    ));
    tokio::time::timeout(
        Duration::from_secs(20),
        events
            .map(|item| item.expect("workflow event").0)
            .collect::<Vec<_>>(),
    )
    .await
    .expect("the stream ends after the terminal run event")
}

/// D-H5: a workflow-run read, a resume from `after`, and a plain re-read each
/// get their own consumer. The fixed-name consumer refused the resume ("deliver
/// policy can not be updated", 10012) and handed the re-read nothing.
#[tokio::test]
async fn workflow_run_read_resume_and_reread_each_get_their_events() {
    let org = unique_org();
    let nats = router().await;
    let js = nats.for_org(&org);
    ensure_streams(js, &org).await.expect("streams");
    let project = ProjectName::new("marrow").unwrap();
    let run = TaskId::generate().to_string().to_lowercase();
    let mut published = Vec::new();
    for (kind, r#type, data) in [
        ("run", WORKFLOW_RUN_V1, json!({"state": "running"})),
        (
            "step",
            WORKFLOW_STEP_V1,
            json!({"step": "fetch", "state": "succeeded"}),
        ),
        (
            "step",
            WORKFLOW_STEP_V1,
            json!({"step": "shape", "state": "succeeded"}),
        ),
        (
            "step",
            WORKFLOW_STEP_V1,
            json!({"step": "send", "state": "succeeded"}),
        ),
        ("run", WORKFLOW_RUN_V1, json!({"state": "succeeded"})),
    ] {
        let event = CloudEvent::new(
            source(&org, &project),
            format!("workflows/triage/runs/{run}"),
            r#type,
            0,
            data,
        );
        let ack = js
            .publish(
                format!("daimyo.{org}.workflows.{project}.triage.{run}.{kind}"),
                serde_json::to_vec(&event).expect("encode").into(),
            )
            .await
            .expect("publish")
            .await
            .expect("ack");
        published.push(ack.sequence);
    }

    let all = workflow_sequences(&nats, &org, &run, None).await;
    assert_eq!(all, published, "a plain read yields the whole run");
    let resumed = workflow_sequences(&nats, &org, &run, Some(published[1])).await;
    assert_eq!(
        resumed,
        &published[2..],
        "a resume yields only what follows `after`"
    );
    let again = workflow_sequences(&nats, &org, &run, None).await;
    assert_eq!(
        again, published,
        "a later plain read yields the whole run again"
    );

    let concurrent =
        futures::future::join_all((0..3).map(|_| workflow_sequences(&nats, &org, &run, None)))
            .await;
    for (reader, sequences) in concurrent.iter().enumerate() {
        assert_eq!(
            sequences, &published,
            "concurrent reader {reader} gets every event"
        );
    }
    assert!(
        await_consumers(&nats, &org, "WORKFLOWS", 0).await,
        "each closed stream deletes its consumer"
    );
}

async fn outbox_wake_case(missing_wake: bool) {
    let store = migrated_store().await;
    let nats = router().await;
    let org = unique_org();
    let observer = std::sync::Arc::new(Recorded::default());
    let shutdown = CancellationToken::new();
    let backstop = if missing_wake {
        Duration::from_millis(500)
    } else {
        Duration::from_secs(60)
    };
    let _probe = daimyo_store::log_wake::LogWake::work(&store, "outbox");
    let handle = tokio::spawn(
        OutboxPublisher::new(store.share(), nats)
            .with_observer(observer.clone())
            .with_backstop(backstop)
            .run(shutdown.clone()),
    );
    daimyo_store::log_wake::listener_attached_for(&store).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    if missing_wake {
        let mut tx = store.engine_tx().await.unwrap();
        sqlx::query("ALTER TABLE outbox DISABLE TRIGGER USER")
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    insert_rows(
        &store,
        &org,
        &[(
            format!("daimyo.{org}.tasks.marrow.marrow.test.state"),
            state_event(&org, &TaskId::generate(), "running"),
        )],
    )
    .await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while observer.0.lock().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("publisher must process the newly committed row");
    shutdown.cancel();
    handle.await.unwrap();
}

#[tokio::test]
async fn outbox_wakes_with_sixty_second_backstop() {
    outbox_wake_case(false).await;
}

#[tokio::test]
async fn outbox_backstop_covers_missing_notification() {
    outbox_wake_case(true).await;
}

#[tokio::test]
async fn outbox_retry_deadline_precedes_sixty_second_backstop() {
    let store = migrated_store().await;
    let org = unique_org();
    let ids = insert_rows(
        &store,
        &org,
        &[(
            format!("daimyo.{org}.unroutable"),
            state_event(&org, &TaskId::generate(), "running"),
        )],
    )
    .await;
    let shutdown = CancellationToken::new();
    let handle = tokio::spawn(
        OutboxPublisher::new(store.share(), router().await)
            .with_backstop(Duration::from_secs(60))
            .run(shutdown.clone()),
    );
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            if outbox_row(&store, ids[0]).await.attempts >= 2 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("row retry deadline must wake the publisher before the backstop");
    shutdown.cancel();
    handle.await.unwrap();
}

#[tokio::test]
async fn outbox_standby_ignores_work_wakes_until_backstop() {
    let store = migrated_store().await;
    let org = unique_org();
    let held = store
        .try_advisory_lock(LockKey::Outbox)
        .await
        .unwrap()
        .unwrap();
    let observer = std::sync::Arc::new(Recorded::default());
    let shutdown = CancellationToken::new();
    let _probe = daimyo_store::log_wake::LogWake::work(&store, "outbox");
    let handle = tokio::spawn(
        OutboxPublisher::new(store.share(), router().await)
            .with_observer(observer.clone())
            .with_backstop(Duration::from_secs(2))
            .run(shutdown.clone()),
    );
    daimyo_store::log_wake::listener_attached_for(&store).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    held.release().await.unwrap();
    for _ in 0..10 {
        insert_rows(
            &store,
            &org,
            &[(
                format!("daimyo.{org}.tasks.marrow.marrow.test.state"),
                state_event(&org, &TaskId::generate(), "running"),
            )],
        )
        .await;
    }
    tokio::time::sleep(Duration::from_millis(100)).await;
    assert!(
        observer.0.lock().is_empty(),
        "work hints must not drive standby lock reconnects"
    );
    tokio::time::timeout(Duration::from_secs(3), async {
        while observer.0.lock().len() < 10 {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("standby must still take over at the backstop");
    shutdown.cancel();
    handle.await.unwrap();
}

/// A hot session of `org` with one running turn; returns both ids.
async fn session_with_turn(store: &Store, org: &OrgName) -> (SessionId, TaskId) {
    let session = SessionId::generate();
    let mut turn = new_task(org, TaskState::Running);
    turn.session_id = Some(session.to_string());
    turn.turn = Some(1);
    let mut tx = store.engine_tx().await.expect("tx");
    daimyo_store::sessions::insert(
        &mut tx,
        &daimyo_store::sessions::NewSession {
            id: session.clone(),
            org: org.clone(),
            project: ProjectName::new("marrow").unwrap(),
            agent: AgentName::new("marrow").unwrap(),
            revision: RevisionId::new("r-1").unwrap(),
            turn_operation: OperationName::new("shape").unwrap(),
            owner: "user:shdrch".to_owned(),
            state: daimyo_types::session::SessionState::Hot,
            idle_ttl_s: 600,
            max_lifetime_s: 86_400,
            expires_at: Utc::now() + ChronoDuration::days(1),
        },
    )
    .await
    .expect("insert session");
    tasks::insert(&mut tx, &turn).await.expect("insert turn");
    tx.commit().await.expect("commit");
    (session, turn.id)
}

/// Appends a `daimyo.session.v1` event to the session's log.
async fn append_session_event(store: &Store, org: &OrgName, session: &SessionId, state: &str) {
    let project = ProjectName::new("marrow").unwrap();
    let agent = AgentName::new("marrow").unwrap();
    let event = CloudEvent::new(
        source(org, &project),
        format!("agents/marrow/sessions/{session}"),
        SESSION_V1,
        0,
        json!({"state": state}),
    );
    let mut tx = store.engine_tx().await.expect("tx");
    daimyo_store::sessions::append_event(
        &mut tx,
        session,
        event,
        Some(&session_subject(org, &project, &agent, session)),
    )
    .await
    .expect("append session event");
    tx.commit().await.expect("commit");
}

/// Every message on `subject` in `SESSIONLOG-<org>`, in stream order, as
/// (stream sequence, event).
async fn session_log_messages(
    nats: &NatsRouter,
    org: &OrgName,
    subject: &str,
) -> Vec<(u64, CloudEvent)> {
    let stream = nats
        .for_org(org)
        .get_stream(format!("SESSIONLOG-{org}"))
        .await
        .expect("stream");
    let consumer = stream
        .create_consumer(async_nats::jetstream::consumer::pull::Config {
            filter_subject: subject.to_owned(),
            deliver_policy: async_nats::jetstream::consumer::DeliverPolicy::All,
            ack_policy: async_nats::jetstream::consumer::AckPolicy::None,
            ..Default::default()
        })
        .await
        .expect("consumer");
    let pending = consumer.cached_info().num_pending as usize;
    let mut messages = consumer.messages().await.expect("messages");
    let mut out = Vec::with_capacity(pending);
    while out.len() < pending {
        let message = tokio::time::timeout(Duration::from_secs(5), messages.next())
            .await
            .expect("message arrives")
            .expect("open")
            .expect("message");
        let sequence = message.info().expect("info").stream_sequence;
        out.push((sequence, serde_json::from_slice(&message.payload).unwrap()));
    }
    out
}

async fn publish_all(store: &Store, nats: &NatsRouter) {
    while publish_batch(store, nats, None).await.expect("publish") > 0 {}
}

#[tokio::test]
async fn a_session_log_without_its_copy_stays_whole_in_postgres() {
    let org = unique_org();
    let store = migrated_store_with(StreamCopies {
        session_log: false,
        ..StreamCopies::default()
    })
    .await;
    let (session, turn) = session_with_turn(&store, &org).await;
    append_session_event(&store, &org, &session, "hot").await;
    append_progress(&store, &org, &turn, &progress_event(&org, &turn, "one")).await;
    append_session_event(&store, &org, &session, "cold").await;

    let mut conn = store.engine_conn().await.expect("conn");
    let logged: i64 =
        sqlx::query_scalar("SELECT count(*) FROM session_events WHERE session_id = $1")
            .bind(session.to_string())
            .fetch_one(&mut *conn)
            .await
            .expect("log");
    assert_eq!(logged, 3);
    let copies: i64 = sqlx::query_scalar("SELECT count(*) FROM outbox WHERE subject = $1")
        .bind(session_log_subject(&org, &session))
        .fetch_one(&mut *conn)
        .await
        .expect("outbox");
    assert_eq!(copies, 0);
    // The session's own subject is another stream and is not affected.
    let events: i64 = sqlx::query_scalar("SELECT count(*) FROM outbox")
        .fetch_one(&mut *conn)
        .await
        .expect("outbox");
    assert!(events >= 2, "{events}");
}

#[tokio::test]
async fn session_log_subject_carries_the_whole_log_in_log_order() {
    let org = unique_org();
    let store = migrated_store().await;
    let nats = router().await;
    let (session, turn) = session_with_turn(&store, &org).await;
    let other_turn = {
        let mut task = new_task(&org, TaskState::Running);
        task.session_id = Some(session.to_string());
        task.turn = Some(2);
        let mut tx = store.engine_tx().await.expect("tx");
        tasks::insert(&mut tx, &task).await.expect("insert");
        tx.commit().await.expect("commit");
        task.id
    };

    append_session_event(&store, &org, &session, "hot").await;
    let first = progress_event(&org, &turn, "one");
    append_progress(&store, &org, &turn, &first).await;
    append_progress(
        &store,
        &org,
        &other_turn,
        &progress_event(&org, &other_turn, "a"),
    )
    .await;
    append_progress(&store, &org, &turn, &progress_event(&org, &turn, "two")).await;
    // The next session event copies the turns' events in ahead of itself.
    append_session_event(&store, &org, &session, "cold").await;
    publish_all(&store, &nats).await;

    let log = session_log_messages(&nats, &org, &session_log_subject(&org, &session)).await;
    let sequences: Vec<i64> = log.iter().map(|(_, event)| event.sequence).collect();
    assert_eq!(sequences, [1, 2, 3, 4, 5], "gap-free log sequence from 1");
    let stream_order: Vec<u64> = log.iter().map(|(seq, _)| *seq).collect();
    assert!(
        stream_order.windows(2).all(|w| w[0] < w[1]),
        "stream order is log order"
    );
    assert_eq!(log[0].1.r#type, SESSION_V1);
    assert_eq!(log[1].1.id, first.id, "a copied turn event keeps its id");
    assert_eq!(log[4].1.r#type, SESSION_V1);

    // The log matches what the session SSE replays from PostgreSQL.
    let mut tx = store.engine_tx().await.expect("tx");
    let stored = daimyo_store::sessions::log_after(&mut tx, &session, 0, 100)
        .await
        .expect("log");
    drop(tx);
    let stored: Vec<(String, i64)> = stored.into_iter().map(|e| (e.id, e.sequence)).collect();
    let published: Vec<(String, i64)> = log.into_iter().map(|(_, e)| (e.id, e.sequence)).collect();
    assert_eq!(published, stored);

    // The originals still reach TASKS: the copies reuse their ids, but in a
    // stream of their own, so neither side is deduplicated away.
    assert_eq!(stream_messages(&nats, &org, "TASKS").await, 3 + 2);
    assert_eq!(stream_messages(&nats, &org, "SESSIONLOG").await, 5);
}

#[tokio::test]
async fn a_backing_off_session_log_row_holds_back_its_subject_only() {
    let org = unique_org();
    let store = migrated_store().await;
    let nats = router().await;
    let log = session_log_subject(&org, &SessionId::generate());
    let event = |n: i64| {
        let mut event = CloudEvent::new(
            source(&org, &ProjectName::new("marrow").unwrap()),
            "x",
            SESSION_V1,
            n,
            json!({}),
        );
        event.sequence = n;
        event
    };
    let other = session_log_subject(&org, &SessionId::generate());
    let task = TaskId::generate();
    let ids = insert_rows(
        &store,
        &org,
        &[
            (log.clone(), event(1)),
            (log.clone(), event(2)),
            (other.clone(), event(1)),
            (subject(&org, &task, TaskSubjectKind::Event), event(9)),
            (log.clone(), event(3)),
        ],
    )
    .await;
    // The first row failed once and is backing off.
    {
        let mut tx = store.engine_tx().await.expect("tx");
        outbox::record_failure(&mut tx, ids[0], "boom", Duration::from_secs(60))
            .await
            .expect("fail");
        tx.commit().await.expect("commit");
    }

    assert_eq!(
        publish_batch(&store, &nats, None).await.expect("publish"),
        2
    );
    assert!(session_log_messages(&nats, &org, &log).await.is_empty());
    assert_eq!(session_log_messages(&nats, &org, &other).await.len(), 1);
    assert_eq!(stream_messages(&nats, &org, "TASKS").await, 1);
    // Held rows are deferred to the head's retry, not failed, and not due.
    for id in [ids[1], ids[4]] {
        let row = outbox_row(&store, id).await;
        assert_eq!(row.attempts, 0);
        assert_eq!(
            row.next_attempt_at,
            outbox_row(&store, ids[0]).await.next_attempt_at
        );
    }
    assert!(unpublished(&store).await.is_empty(), "nothing else is due");

    {
        let mut tx = store.engine_tx().await.expect("tx");
        outbox::make_due_all(&mut tx).await.expect("due");
        tx.commit().await.expect("commit");
    }
    publish_all(&store, &nats).await;
    let sequences: Vec<i64> = session_log_messages(&nats, &org, &log)
        .await
        .into_iter()
        .map(|(_, e)| e.sequence)
        .collect();
    assert_eq!(sequences, [1, 2, 3], "the retry keeps the log in order");
}

#[tokio::test]
async fn the_pump_publishes_turn_events_with_no_reader() {
    let org = unique_org();
    let store = migrated_store().await;
    let nats = router().await;
    let (session, turn) = session_with_turn(&store, &org).await;
    let shutdown = CancellationToken::new();
    let pump = tokio::spawn(
        daimyo_events::SessionLogPump::new(store.share())
            .with_backstop(Duration::from_secs(600))
            .run(shutdown.clone()),
    );
    let publisher = tokio::spawn(
        OutboxPublisher::new(store.share(), nats.clone())
            .with_backstop(Duration::from_millis(200))
            .run(shutdown.clone()),
    );
    // Let the pump subscribe (it sweeps hot sessions first, finding nothing).
    tokio::time::sleep(Duration::from_millis(500)).await;

    let event = progress_event(&org, &turn, "live");
    append_progress(&store, &org, &turn, &event).await;

    let subject = session_log_subject(&org, &session);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    let log = loop {
        nats.ensure_streams(&org).await.expect("streams");
        let log = session_log_messages(&nats, &org, &subject).await;
        if !log.is_empty() || tokio::time::Instant::now() > deadline {
            break log;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    };
    shutdown.cancel();
    let _ = pump.await;
    let _ = publisher.await;
    assert_eq!(log.len(), 1, "the turn event reached the log subject");
    assert_eq!(log[0].1.id, event.id);
    assert_eq!(log[0].1.sequence, 1);
}
