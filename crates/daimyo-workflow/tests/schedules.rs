//! Integration tests for the cron schedule loop (§12.6).
//!
//! These need the dev stack:
//! `DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo
//! cargo test -p daimyo-workflow --test schedules`.
use std::sync::Arc;

use chrono::{DateTime, Utc};
use daimyo_store::schedules::{self, KIND_AGENT, NewSchedule};
use daimyo_store::{Store, tasks};
use daimyo_types::ids::OrgName;
use daimyo_types::principal::Principal;
use daimyo_types::problem::Problem;
use daimyo_types::task::{TaskState, TriggerInfo};
use daimyo_workflow::{CreateTaskRequest, ScheduleDeps, TaskLauncher, TaskRef, WorkflowAdmission};
use serde_json::Value;

const ORG: &str = "seven30";

fn base_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL").unwrap_or_else(|_| {
        panic!(
            "DAIMYO_TEST_DATABASE_URL is not set; start the dev stack and export \
             DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo"
        )
    })
}

fn url_for(base: &str, role: &str, database: &str) -> String {
    let (scheme, rest) = base.split_once("://").expect("url with scheme");
    let (creds, tail) = rest.split_once('@').expect("url with credentials");
    let password = creds.split_once(':').map(|(_, p)| p).unwrap_or("daimyo");
    let (hostport, _) = tail.split_once('/').unwrap_or((tail, ""));
    format!("{scheme}://{role}:{password}@{hostport}/{database}")
}

struct TestStore {
    _db: daimyo_store::TestDatabase,
    store: Store,
}

async fn fresh_store() -> TestStore {
    let db = daimyo_store::TestDatabase::create(&base_url())
        .await
        .expect("create test database");
    let name = db.url.rsplit('/').next().unwrap_or("daimyo").to_owned();
    let store = Store::connect(&url_for(&base_url(), "daimyo_api", &name), &db.url)
        .await
        .expect("connect pools");
    let db = db.with_pools(&store);
    TestStore { _db: db, store }
}

/// Records every start and returns the same task for a repeated key.
struct RecordingLauncher {
    starts: std::sync::Mutex<Vec<String>>,
}

impl RecordingLauncher {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            starts: std::sync::Mutex::new(Vec::new()),
        })
    }

    fn starts(&self) -> Vec<String> {
        self.starts.lock().expect("lock").clone()
    }
}

#[async_trait::async_trait]
impl TaskLauncher for RecordingLauncher {
    async fn start_task(
        &self,
        _principal: &Principal,
        req: CreateTaskRequest,
    ) -> Result<TaskRef, Problem> {
        self.starts.lock().expect("lock").push(req.idempotency_key);
        Ok(TaskRef {
            id: daimyo_types::ids::TaskId::generate(),
        })
    }

    async fn task_state(
        &self,
        _task: &daimyo_types::ids::TaskId,
    ) -> Result<(TaskState, Option<Value>), Problem> {
        Ok((TaskState::Succeeded, None))
    }

    async fn cancel_task(
        &self,
        _principal: &Principal,
        _task: &daimyo_types::ids::TaskId,
    ) -> Result<(), Problem> {
        Ok(())
    }
}

/// Authorizes nothing: these tests start agent schedules, not workflows.
struct DenyAuthz;

#[async_trait::async_trait]
impl daimyo_workflow::AuthzSource for DenyAuthz {
    async fn authorizer(&self, _org: &OrgName) -> Result<Arc<daimyo_authz::Authorizer>, Problem> {
        Ok(Arc::new(
            daimyo_authz::Authorizer::new(&[(
                "none".to_owned(),
                "permit(principal, action, resource) when { principal.org == \"\"; };".to_owned(),
            )])
            .expect("policy parses"),
        ))
    }
}

fn at(text: &str) -> DateTime<Utc> {
    DateTime::parse_from_rfc3339(text)
        .unwrap()
        .with_timezone(&Utc)
}

async fn seed(store: &Store, name: &str, cron: &str, paused: bool, next: DateTime<Utc>) {
    let mut tx = store.engine_tx().await.expect("tx");
    schedules::replace_owner(
        &mut tx,
        ORG,
        KIND_AGENT,
        "echo",
        "marrow",
        &[NewSchedule {
            name: name.to_owned(),
            cron: cron.to_owned(),
            timezone: "UTC".to_owned(),
            input: None,
            operation: Some("say".to_owned()),
            endpoint: None,
            overlap: "skip".to_owned(),
            jitter_secs: 0,
            next_fire_at: next,
        }],
    )
    .await
    .expect("seed");
    if paused {
        schedules::set_paused(&mut tx, ORG, KIND_AGENT, "echo", name, true, next)
            .await
            .expect("pause");
    }
    tx.commit().await.expect("commit");
}

fn deps(store: &Store, launcher: Arc<RecordingLauncher>) -> ScheduleDeps {
    ScheduleDeps {
        store: store.share(),
        tasks: launcher,
        metrics: None,
        workflows: WorkflowAdmission::new(
            Arc::new(daimyo_workflow::WorkflowDeps {
                store: store.share(),
                tasks: RecordingLauncher::new(),
                replica_id: "test".to_owned(),
            }),
            Arc::new(DenyAuthz),
        ),
    }
}

#[tokio::test]
async fn two_loops_fire_one_slot_once() {
    let fresh = fresh_store().await;
    seed(
        &fresh.store,
        "hourly",
        "0 * * * *",
        false,
        at("2026-01-01T01:00:00Z"),
    )
    .await;
    let launcher = RecordingLauncher::new();
    let now = at("2026-01-01T01:00:30Z");
    let one = deps(&fresh.store, launcher.clone());
    let two = deps(&fresh.store, launcher.clone());
    let (first, second) = tokio::join!(
        daimyo_workflow::fire_due(&one, now),
        daimyo_workflow::fire_due(&two, now),
    );
    let fired = first.expect("first") + second.expect("second");
    assert_eq!(fired, 1, "one slot fires once across two loops");
    assert_eq!(launcher.starts().len(), 1);
    assert!(
        launcher.starts()[0].ends_with("20260101T010000Z"),
        "the key names the slot: {}",
        launcher.starts()[0]
    );
    // A later round in the same slot starts nothing more.
    let again = daimyo_workflow::fire_due(&deps(&fresh.store, launcher.clone()), now)
        .await
        .expect("again");
    assert_eq!(again, 0);
    assert_eq!(launcher.starts().len(), 1);
}

#[tokio::test]
async fn a_paused_schedule_does_not_fire() {
    let fresh = fresh_store().await;
    seed(
        &fresh.store,
        "hourly",
        "0 * * * *",
        true,
        at("2026-01-01T01:00:00Z"),
    )
    .await;
    let launcher = RecordingLauncher::new();
    let fired = daimyo_workflow::fire_due(
        &deps(&fresh.store, launcher.clone()),
        at("2026-01-01T03:00:00Z"),
    )
    .await
    .expect("fire");
    assert_eq!(fired, 0);
    assert!(launcher.starts().is_empty());
}

#[tokio::test]
async fn an_outage_fires_only_the_newest_missed_slot() {
    let fresh = fresh_store().await;
    seed(
        &fresh.store,
        "hourly",
        "0 * * * *",
        false,
        at("2026-01-01T01:00:00Z"),
    )
    .await;
    let launcher = RecordingLauncher::new();
    let fired = daimyo_workflow::fire_due(
        &deps(&fresh.store, launcher.clone()),
        at("2026-01-01T05:10:00Z"),
    )
    .await
    .expect("fire");
    assert_eq!(fired, 1, "01:00 through 05:00 passed; only 05:00 fires");
    assert_eq!(launcher.starts().len(), 1);
    assert!(launcher.starts()[0].ends_with("20260101T050000Z"));
    let mut tx = fresh.store.engine_tx().await.expect("tx");
    let row = schedules::get(&mut tx, ORG, KIND_AGENT, "echo", "hourly")
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row.last_slot.as_deref(), Some("20260101T050000Z"));
    assert!(row.next_fire_at > at("2026-01-01T05:10:00Z"));
}

#[tokio::test]
async fn overlap_skip_holds_the_slot_without_a_second_run() {
    let fresh = fresh_store().await;
    seed(
        &fresh.store,
        "hourly",
        "0 * * * *",
        false,
        at("2026-01-01T01:00:00Z"),
    )
    .await;
    let launcher = RecordingLauncher::new();
    daimyo_workflow::fire_due(
        &deps(&fresh.store, launcher.clone()),
        at("2026-01-01T01:00:30Z"),
    )
    .await
    .expect("first fire");
    // The first fire's task is still running.
    let mut tx = fresh.store.engine_tx().await.expect("tx");
    let row = schedules::get(&mut tx, ORG, KIND_AGENT, "echo", "hourly")
        .await
        .expect("get")
        .expect("row");
    tasks::insert(
        &mut tx,
        &tasks::NewTask {
            id: row.last_run_id.clone().expect("run").parse().expect("id"),
            org: ORG.parse().expect("org"),
            project: "marrow".parse().expect("project"),
            agent: "echo".parse().expect("agent"),
            operation: "say".parse().expect("operation"),
            revision: "r-1".parse().expect("revision"),
            state: TaskState::Running,
            input: serde_json::json!({}),
            trigger: serde_json::to_value(TriggerInfo::new(
                daimyo_types::task::TriggerKind::Schedule,
                "schedule:seven30/agent/echo/hourly",
            ))
            .unwrap(),
            principal: "schedule:seven30/agent/echo/hourly".to_owned(),
            act: None,
            deadline: at("2026-01-01T02:00:00Z"),
            session_id: None,
        },
    )
    .await
    .expect("insert task");
    // Pull the next slot forward so it is due while that task runs.
    schedules::set_paused(
        &mut tx,
        ORG,
        KIND_AGENT,
        "echo",
        "hourly",
        false,
        at("2026-01-01T02:00:00Z"),
    )
    .await
    .expect("advance");
    tx.commit().await.expect("commit");
    let fired = daimyo_workflow::fire_due(
        &deps(&fresh.store, launcher.clone()),
        at("2026-01-01T02:00:30Z"),
    )
    .await
    .expect("second");
    assert_eq!(fired, 0, "overlap skip starts no second run");
    assert_eq!(launcher.starts().len(), 1);
}

#[tokio::test]
async fn a_zurich_schedule_fires_at_local_time() {
    let fresh = fresh_store().await;
    let mut tx = fresh.store.engine_tx().await.expect("tx");
    schedules::replace_owner(
        &mut tx,
        ORG,
        KIND_AGENT,
        "echo",
        "marrow",
        &[NewSchedule {
            name: "morning".to_owned(),
            cron: "30 9 * * *".to_owned(),
            timezone: "Europe/Zurich".to_owned(),
            input: Some("{\"at\": scheduledAt}".to_owned()),
            operation: Some("say".to_owned()),
            endpoint: None,
            overlap: "allow".to_owned(),
            jitter_secs: 0,
            // January: 09:30 local is 08:30 UTC.
            next_fire_at: at("2026-01-15T08:30:00Z"),
        }],
    )
    .await
    .expect("seed");
    tx.commit().await.expect("commit");
    let launcher = RecordingLauncher::new();
    let fired = daimyo_workflow::fire_due(
        &deps(&fresh.store, launcher.clone()),
        at("2026-01-15T08:30:30Z"),
    )
    .await
    .expect("fire");
    assert_eq!(fired, 1);
    assert!(launcher.starts()[0].ends_with("20260115T083000Z"));
}
