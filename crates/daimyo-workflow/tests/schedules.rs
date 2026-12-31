//! Integration tests for the cron schedule loop (§12.6).
//!
//! These need the dev stack:
//! `DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo
//! cargo test -p daimyo-workflow --test schedules`.
use std::sync::Arc;

use chrono::{DateTime, Timelike, Utc};
use daimyo_store::schedules::{self, KIND_AGENT, NewSchedule};
use daimyo_store::{Store, tasks};
use daimyo_types::ids::OrgName;
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::task::{TaskState, TriggerInfo};
use daimyo_workflow::{CreateTaskRequest, ScheduleDeps, TaskLauncher, TaskRef, WorkflowAdmission};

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
    accepted: tokio::sync::Mutex<Vec<(Principal, serde_json::Value, TriggerInfo)>>,
    /// The memory stores each start named for its task.
    memory: std::sync::Mutex<Vec<Vec<daimyo_types::memory::MemoryMount>>>,
}

impl RecordingLauncher {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            starts: std::sync::Mutex::new(Vec::new()),
            accepted: tokio::sync::Mutex::new(Vec::new()),
            memory: std::sync::Mutex::new(Vec::new()),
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
        principal: &Principal,
        req: CreateTaskRequest,
    ) -> Result<TaskRef, Problem> {
        self.accepted.lock().await.push((
            principal.clone(),
            req.input.clone(),
            req.trigger.clone(),
        ));
        self.memory.lock().expect("lock").push(req.memory);
        self.starts.lock().expect("lock").push(req.idempotency_key);
        Ok(TaskRef {
            id: daimyo_types::ids::TaskId::generate(),
        })
    }

    async fn task_state(
        &self,
        _task: &daimyo_types::ids::TaskId,
    ) -> Result<daimyo_workflow::TaskSnapshot, Problem> {
        Ok(daimyo_workflow::TaskSnapshot {
            state: TaskState::Succeeded,
            value: None,
            failure_message: None,
            failure_reason: None,
        })
    }

    async fn cancel_task(
        &self,
        _principal: &Principal,
        _task: &daimyo_types::ids::TaskId,
    ) -> Result<(), Problem> {
        Ok(())
    }
}

/// Refuses every start the way an org at its concurrent-task quota does (§8.2).
struct QuotaLauncher;

#[async_trait::async_trait]
impl TaskLauncher for QuotaLauncher {
    async fn start_task(
        &self,
        _principal: &Principal,
        _req: CreateTaskRequest,
    ) -> Result<TaskRef, Problem> {
        Err(Problem::new(ProblemKind::QuotaExceeded)
            .with_detail("2 org tasks are active, the limit is 2"))
    }

    async fn task_state(
        &self,
        _task: &daimyo_types::ids::TaskId,
    ) -> Result<daimyo_workflow::TaskSnapshot, Problem> {
        Ok(daimyo_workflow::TaskSnapshot {
            state: TaskState::Succeeded,
            value: None,
            failure_message: None,
            failure_reason: None,
        })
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

/// Counts the fires the loop reports, so the metric labels are testable.
#[derive(Default)]
struct CountingMetrics {
    results: std::sync::Mutex<Vec<String>>,
    missed: std::sync::Mutex<Vec<u64>>,
    paused: std::sync::Mutex<Vec<u64>>,
}

impl CountingMetrics {
    fn results(&self) -> Vec<String> {
        self.results.lock().expect("lock").clone()
    }

    fn missed(&self) -> u64 {
        self.missed.lock().expect("lock").iter().sum()
    }

    fn paused(&self) -> u64 {
        self.paused.lock().expect("lock").iter().sum()
    }
}

impl daimyo_workflow::ScheduleMetrics for CountingMetrics {
    fn observe(&self, _org: &str, _kind: &str, result: &str) {
        self.results.lock().expect("lock").push(result.to_owned());
    }

    fn observe_missed(&self, _org: &str, _kind: &str, count: u64) {
        self.missed.lock().expect("lock").push(count);
    }

    fn observe_paused(&self, _org: &str, _kind: &str, count: u64) {
        self.paused.lock().expect("lock").push(count);
    }
}

/// Runs one round at `now` against the counting metrics.
async fn round(
    store: &Store,
    launcher: &Arc<RecordingLauncher>,
    metrics: &Arc<CountingMetrics>,
    now: &str,
) -> usize {
    daimyo_workflow::fire_due(
        &deps_measured(store, launcher.clone(), Some(metrics.clone())),
        at(now),
    )
    .await
    .expect("round")
}

/// Pauses or resumes the hourly schedule the way the route does.
async fn set_pause(store: &Store, paused: bool, next: DateTime<Utc>) {
    let mut tx = store.engine_tx().await.expect("tx");
    schedules::set_paused(&mut tx, ORG, KIND_AGENT, "echo", "hourly", paused, next)
        .await
        .expect("set paused");
    tx.commit().await.expect("commit");
}

/// Builds the loop's services over a launcher that refuses every start at the
/// org's concurrent-task quota.
fn quota_deps(store: &Store, metrics: Arc<CountingMetrics>) -> ScheduleDeps {
    ScheduleDeps {
        store: store.share(),
        tasks: Arc::new(QuotaLauncher),
        metrics: Some(metrics as Arc<dyn daimyo_workflow::ScheduleMetrics>),
        workflows: WorkflowAdmission::new(
            Arc::new(daimyo_workflow::WorkflowDeps {
                store: store.share(),
                tasks: RecordingLauncher::new(),
                replica_id: "test".to_owned(),
                secrets: Arc::new(daimyo_broker::StaticSecrets::new()),
                http: daimyo_workflow::default_call_http_client(),
                task_issuer: None,
            }),
            Arc::new(DenyAuthz),
        ),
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
            memory: serde_json::json!([]),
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
    deps_measured(store, launcher, None)
}

fn deps_measured(
    store: &Store,
    launcher: Arc<RecordingLauncher>,
    metrics: Option<Arc<CountingMetrics>>,
) -> ScheduleDeps {
    ScheduleDeps {
        store: store.share(),
        tasks: launcher,
        metrics: metrics.map(|metrics| metrics as Arc<dyn daimyo_workflow::ScheduleMetrics>),
        workflows: WorkflowAdmission::new(
            Arc::new(daimyo_workflow::WorkflowDeps {
                store: store.share(),
                tasks: RecordingLauncher::new(),
                replica_id: "test".to_owned(),
                secrets: Arc::new(daimyo_broker::StaticSecrets::new()),
                http: daimyo_workflow::default_call_http_client(),
                task_issuer: None,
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

/// A schedule's task is created by no request, so the schedule names the
/// memory stores it holds (SPEC-0004) and every fire carries them.
#[tokio::test]
async fn a_fire_carries_the_stores_its_schedule_names() {
    let fresh = fresh_store().await;
    let mut tx = fresh.store.engine_tx().await.expect("tx");
    schedules::replace_owner(
        &mut tx,
        ORG,
        KIND_AGENT,
        "echo",
        "marrow",
        &[NewSchedule {
            memory: serde_json::json!([
                { "store": "handbook", "access": "read", "instructions": "House rules." },
            ]),
            name: "hourly".to_owned(),
            cron: "0 * * * *".to_owned(),
            timezone: "UTC".to_owned(),
            input: None,
            operation: Some("say".to_owned()),
            endpoint: None,
            overlap: "skip".to_owned(),
            jitter_secs: 0,
            next_fire_at: at("2026-01-01T01:00:00Z"),
        }],
    )
    .await
    .expect("seed");
    tx.commit().await.expect("commit");
    let launcher = RecordingLauncher::new();
    let fired = daimyo_workflow::fire_due(
        &deps(&fresh.store, launcher.clone()),
        at("2026-01-01T01:00:30Z"),
    )
    .await
    .expect("fire");
    assert_eq!(fired, 1);
    let named = launcher.memory.lock().expect("lock").clone();
    assert_eq!(named.len(), 1, "{named:?}");
    assert_eq!(named[0].len(), 1, "{named:?}");
    assert_eq!(named[0][0].store, "handbook");
    assert_eq!(named[0][0].access, daimyo_types::memory::MemoryAccess::Read);
    assert_eq!(named[0][0].guidance(), Some("House rules."));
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
    let metrics = Arc::new(CountingMetrics::default());
    let fired = daimyo_workflow::fire_due(
        &deps_measured(&fresh.store, launcher.clone(), Some(metrics.clone())),
        at("2026-01-01T05:10:00Z"),
    )
    .await
    .expect("fire");
    assert_eq!(fired, 1, "01:00 through 05:00 passed; only 05:00 fires");
    assert_eq!(launcher.starts().len(), 1);
    assert!(launcher.starts()[0].ends_with("20260101T050000Z"));
    assert_eq!(metrics.results(), vec!["fired"]);
    assert_eq!(
        metrics.missed(),
        4,
        "01:00 through 04:00 are dropped; the schedule never fired before"
    );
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
    overlap_skip_case(false).await;
}

#[tokio::test]
async fn resource_overlap_skip_holds_the_slot_without_a_second_run() {
    overlap_skip_case(true).await;
}

async fn overlap_skip_case(standalone: bool) {
    let fresh = fresh_store().await;
    seed(
        &fresh.store,
        "hourly",
        "0 * * * *",
        false,
        at("2026-01-01T01:00:00Z"),
    )
    .await;
    if standalone {
        let mut tx = fresh.store.engine_tx().await.unwrap();
        schedules::delete_owner(&mut tx, ORG, KIND_AGENT, "echo")
            .await
            .unwrap();
        let mut definition = resource("hourly", "echo", "uid-overlap", at("2026-01-01T01:00:00Z"));
        definition.project = "marrow".into();
        schedules::upsert_resource(&mut tx, ORG, &definition)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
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
    let metrics = Arc::new(CountingMetrics::default());
    let fired = daimyo_workflow::fire_due(
        &deps_measured(&fresh.store, launcher.clone(), Some(metrics.clone())),
        at("2026-01-01T02:00:30Z"),
    )
    .await
    .expect("second");
    assert_eq!(fired, 0, "overlap skip starts no second run");
    assert_eq!(launcher.starts().len(), 1);
    assert_eq!(metrics.results(), vec!["skipped_overlap"]);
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
            memory: serde_json::json!([]),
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

#[tokio::test]
async fn a_fall_back_slot_fires_once_at_the_earlier_offset() {
    // Europe/Zurich repeats 02:00-03:00 on 2026-10-25, so the civil minute
    // 02:30 exists twice: at 00:30 UTC (CEST) and at 01:30 UTC (CET).
    let fresh = fresh_store().await;
    let mut tx = fresh.store.engine_tx().await.expect("tx");
    schedules::replace_owner(
        &mut tx,
        ORG,
        KIND_AGENT,
        "echo",
        "marrow",
        &[NewSchedule {
            memory: serde_json::json!([]),
            name: "nightly".to_owned(),
            cron: "30 2 * * *".to_owned(),
            timezone: "Europe/Zurich".to_owned(),
            input: None,
            operation: Some("say".to_owned()),
            endpoint: None,
            overlap: "allow".to_owned(),
            jitter_secs: 0,
            next_fire_at: at("2026-10-25T00:30:00Z"),
        }],
    )
    .await
    .expect("seed");
    tx.commit().await.expect("commit");
    let launcher = RecordingLauncher::new();
    let fired = daimyo_workflow::fire_due(
        &deps(&fresh.store, launcher.clone()),
        at("2026-10-25T00:30:30Z"),
    )
    .await
    .expect("first fire");
    assert_eq!(fired, 1);
    assert!(launcher.starts()[0].ends_with("20261025T003000Z"));
    // The same civil minute arrives again an hour later (02:30 CET); it is
    // not a second slot, and the next fire is the next day's 02:30 CET.
    let again = daimyo_workflow::fire_due(
        &deps(&fresh.store, launcher.clone()),
        at("2026-10-25T01:30:30Z"),
    )
    .await
    .expect("second round");
    assert_eq!(
        again, 0,
        "the repeated hour fires once, at its earlier offset"
    );
    assert_eq!(launcher.starts().len(), 1);
    let mut tx = fresh.store.engine_tx().await.expect("tx");
    let row = schedules::get(&mut tx, ORG, KIND_AGENT, "echo", "nightly")
        .await
        .expect("get")
        .expect("row");
    assert_eq!(
        row.next_fire_at,
        at("2026-10-26T01:30:00Z"),
        "02:30 CET the next day"
    );
}

#[tokio::test]
async fn a_resumed_schedule_fires_the_next_future_slot_only() {
    let fresh = fresh_store().await;
    seed(
        &fresh.store,
        "hourly",
        "0 * * * *",
        false,
        at("2026-01-01T01:00:00Z"),
    )
    .await;
    // Pause at 01:00:30 the way the route does: next_fire_at stays behind.
    let mut tx = fresh.store.engine_tx().await.expect("tx");
    schedules::set_paused(
        &mut tx,
        ORG,
        KIND_AGENT,
        "echo",
        "hourly",
        true,
        at("2026-01-01T01:00:00Z"),
    )
    .await
    .expect("pause");
    tx.commit().await.expect("commit");
    let launcher = RecordingLauncher::new();
    let fired = daimyo_workflow::fire_due(
        &deps(&fresh.store, launcher.clone()),
        at("2026-01-01T05:10:00Z"),
    )
    .await
    .expect("while paused");
    assert_eq!(fired, 0);
    assert!(launcher.starts().is_empty());
    // Resume the way the route does: next_fire_at is the next future slot,
    // so the slots that passed while paused never fire.
    let cron = daimyo_cron::Schedule::parse("0 * * * *", "UTC").expect("cron");
    let next = cron.next_after(at("2026-01-01T05:10:00Z"));
    assert_eq!(next, at("2026-01-01T06:00:00Z"));
    let mut tx = fresh.store.engine_tx().await.expect("tx");
    schedules::set_paused(&mut tx, ORG, KIND_AGENT, "echo", "hourly", false, next)
        .await
        .expect("resume");
    tx.commit().await.expect("commit");
    let fired = daimyo_workflow::fire_due(
        &deps(&fresh.store, launcher.clone()),
        at("2026-01-01T05:20:00Z"),
    )
    .await
    .expect("before the next slot");
    assert_eq!(fired, 0);
    let fired = daimyo_workflow::fire_due(
        &deps(&fresh.store, launcher.clone()),
        at("2026-01-01T06:00:30Z"),
    )
    .await
    .expect("at the next slot");
    assert_eq!(fired, 1);
    assert_eq!(launcher.starts().len(), 1);
    assert!(launcher.starts()[0].ends_with("20260101T060000Z"));
}

#[tokio::test]
async fn slots_that_pass_while_paused_count_as_skipped_paused_not_missed() {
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
    let metrics = Arc::new(CountingMetrics::default());
    assert_eq!(
        round(&fresh.store, &launcher, &metrics, "2026-01-01T01:00:30Z").await,
        1
    );
    // Paused the way the route does: next_fire_at stays at the next slot.
    set_pause(&fresh.store, true, at("2026-01-01T02:00:00Z")).await;
    assert_eq!(
        round(&fresh.store, &launcher, &metrics, "2026-01-01T02:00:30Z").await,
        0
    );
    assert_eq!(metrics.paused(), 1, "the 02:00 slot is skipped_paused");
    // A later round in the same slot does not count it again.
    assert_eq!(
        round(&fresh.store, &launcher, &metrics, "2026-01-01T02:00:40Z").await,
        0
    );
    assert_eq!(metrics.paused(), 1);
    // 03:00 passes while still paused; the resume lands after it.
    assert_eq!(
        round(&fresh.store, &launcher, &metrics, "2026-01-01T03:00:30Z").await,
        0
    );
    assert_eq!(metrics.paused(), 2);
    let cron = daimyo_cron::Schedule::parse("0 * * * *", "UTC").expect("cron");
    let next = cron.next_after(at("2026-01-01T03:00:55Z"));
    assert_eq!(next, at("2026-01-01T04:00:00Z"));
    set_pause(&fresh.store, false, next).await;
    // Resuming must not report the paused 03:00 slot as missed.
    assert_eq!(
        round(&fresh.store, &launcher, &metrics, "2026-01-01T04:00:30Z").await,
        1
    );
    assert_eq!(metrics.missed(), 0, "no slot was missed");
    assert_eq!(metrics.paused(), 2);
    assert_eq!(
        metrics.results(),
        vec!["fired".to_owned(), "fired".to_owned()]
    );
    assert!(launcher.starts()[1].ends_with("20260101T040000Z"));
}

#[tokio::test]
async fn a_quota_refused_fire_counts_as_skipped_quota_and_consumes_its_slot() {
    let fresh = fresh_store().await;
    seed(
        &fresh.store,
        "hourly",
        "0 * * * *",
        false,
        at("2026-01-01T01:00:00Z"),
    )
    .await;
    let metrics = Arc::new(CountingMetrics::default());
    let fired = daimyo_workflow::fire_due(
        &quota_deps(&fresh.store, metrics.clone()),
        at("2026-01-01T01:00:30Z"),
    )
    .await
    .expect("round");
    assert_eq!(fired, 0);
    assert_eq!(metrics.results(), vec!["skipped_quota".to_owned()]);
    // The slot is consumed, so the next round does not retry it (§8.2).
    let again = daimyo_workflow::fire_due(
        &quota_deps(&fresh.store, metrics.clone()),
        at("2026-01-01T01:00:45Z"),
    )
    .await
    .expect("round");
    assert_eq!(again, 0);
    assert_eq!(metrics.results().len(), 1);
    let mut tx = fresh.store.engine_tx().await.expect("tx");
    let row = schedules::get(&mut tx, ORG, KIND_AGENT, "echo", "hourly")
        .await
        .expect("get")
        .expect("row");
    assert_eq!(row.last_slot.as_deref(), Some("20260101T010000Z"));
}

async fn schedule_wake_case(missing_wake: bool) {
    use std::time::Duration;
    let fresh = fresh_store().await;
    let launcher = RecordingLauncher::new();
    let shutdown = tokio_util::sync::CancellationToken::new();
    let backstop = if missing_wake {
        Duration::from_millis(500)
    } else {
        Duration::from_secs(60)
    };
    let _probe = daimyo_store::log_wake::LogWake::work(&fresh.store, "schedules");
    let handle = tokio::spawn(daimyo_workflow::run_schedules_with_backstop(
        Arc::new(deps(&fresh.store, launcher.clone())),
        shutdown.clone(),
        backstop,
    ));
    daimyo_store::log_wake::listener_attached_for(&fresh.store).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    if missing_wake {
        let mut tx = fresh.store.engine_tx().await.unwrap();
        sqlx::query("ALTER TABLE schedules DISABLE TRIGGER USER")
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    seed(
        &fresh.store,
        "wake",
        "* * * * *",
        false,
        Utc::now()
            .with_second(0)
            .unwrap()
            .with_nanosecond(0)
            .unwrap(),
    )
    .await;
    tokio::time::timeout(Duration::from_secs(2), async {
        while launcher.starts().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("schedule loop must process the new due slot");
    shutdown.cancel();
    handle.await.unwrap();
}

#[tokio::test]
async fn schedules_wake_with_sixty_second_backstop() {
    schedule_wake_case(false).await;
}

#[tokio::test]
async fn schedules_backstop_covers_missing_notification() {
    schedule_wake_case(true).await;
}

/// Waits until no other backend has had a statement on `schedules` running
/// for 500ms in a row: the schedule loop has finished its rounds and sleeps.
/// A loop that started a round every 200ms would never get there.
async fn schedules_go_quiet(store: &Store) {
    use std::time::Duration;
    tokio::time::timeout(Duration::from_secs(10), async {
        let mut quiet = 0;
        while quiet < 20 {
            let mut tx = store.engine_tx().await.unwrap();
            let busy: i64 = sqlx::query_scalar(
                "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND state <> 'idle' AND query LIKE '%schedules%' AND pid <> pg_backend_pid()",
            )
            .fetch_one(&mut *tx)
            .await
            .unwrap();
            tx.commit().await.unwrap();
            quiet = if busy == 0 { quiet + 1 } else { 0 };
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the schedule loop must finish its first round");
}

#[tokio::test]
async fn schedule_jitter_sleeps_and_does_not_hide_due_backlog() {
    use std::time::Duration;
    let fresh = fresh_store().await;
    let launcher = RecordingLauncher::new();
    let mut now = Utc::now();
    if now.minute() == 59 && now.second() >= 55 {
        tokio::time::sleep(Duration::from_secs(u64::from(61 - now.second()))).await;
        now = Utc::now();
    }
    let slot = now
        .date_naive()
        .and_hms_opt(now.hour(), 0, 0)
        .unwrap()
        .and_utc();
    let entries: Vec<NewSchedule> = (0..)
        .filter_map(|i| {
            let name = format!("jitter-{i}");
            let delay =
                daimyo_cron::jitter_delay(&format!("{ORG}/{KIND_AGENT}/echo/{name}"), slot, 3600);
            (slot + delay > now + chrono::Duration::seconds(5)).then_some(NewSchedule {
                memory: serde_json::json!([]),
                name,
                cron: "0 * * * *".to_owned(),
                timezone: "UTC".to_owned(),
                input: None,
                operation: Some("say".to_owned()),
                endpoint: None,
                overlap: "skip".to_owned(),
                jitter_secs: 3600,
                next_fire_at: slot,
            })
        })
        .take(32)
        .collect();
    let mut tx = fresh.store.engine_tx().await.unwrap();
    schedules::replace_owner(&mut tx, ORG, KIND_AGENT, "echo", "marrow", &entries)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let shutdown = tokio_util::sync::CancellationToken::new();
    let _probe = daimyo_store::log_wake::LogWake::work(&fresh.store, "schedules");
    let handle = tokio::spawn(daimyo_workflow::run_schedules_with_backstop(
        Arc::new(deps(&fresh.store, launcher.clone())),
        shutdown.clone(),
        Duration::from_secs(60),
    ));
    daimyo_store::log_wake::listener_attached_for(&fresh.store).await;
    // Lock only once the first round is over: a fixed sleep lost the race on
    // a loaded box, and the first round itself then counted as blocked.
    schedules_go_quiet(&fresh.store).await;
    let mut blocker = fresh.store.engine_tx().await.unwrap();
    sqlx::query("LOCK TABLE schedules IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *blocker)
        .await
        .unwrap();
    tokio::time::sleep(Duration::from_millis(650)).await;
    let mut inspect = fresh.store.engine_tx().await.unwrap();
    let blocked: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM pg_stat_activity WHERE datname = current_database() AND wait_event_type = 'Lock' AND query LIKE '%schedules%' AND pid <> pg_backend_pid()",
    ).fetch_one(&mut *inspect).await.unwrap();
    assert_eq!(
        blocked, 0,
        "jittered slots must not start another DB round every 200ms"
    );
    inspect.commit().await.unwrap();
    blocker.commit().await.unwrap();
    assert!(launcher.starts().is_empty());

    // All 32 older raw slots are still pending. A newly inserted due schedule
    // must be found behind them rather than waiting for their jitter deadlines.
    let mut tx = fresh.store.engine_tx().await.unwrap();
    schedules::replace_owner(
        &mut tx,
        ORG,
        KIND_AGENT,
        "new-agent",
        "marrow",
        &[NewSchedule {
            memory: serde_json::json!([]),
            name: "now".to_owned(),
            cron: "* * * * *".to_owned(),
            timezone: "UTC".to_owned(),
            input: None,
            operation: Some("say".to_owned()),
            endpoint: None,
            overlap: "skip".to_owned(),
            jitter_secs: 0,
            next_fire_at: Utc::now()
                .with_second(0)
                .unwrap()
                .with_nanosecond(0)
                .unwrap(),
        }],
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while launcher.starts().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("an earlier new schedule must wake and drain behind pending jitter slots");
    shutdown.cancel();
    handle.await.unwrap();
}

#[tokio::test]
async fn schedule_errors_retry_before_sixty_second_backstop() {
    use std::time::Duration;
    let fresh = fresh_store().await;
    let launcher = RecordingLauncher::new();
    seed(
        &fresh.store,
        "retry",
        "invalid-cron",
        false,
        Utc::now()
            .with_second(0)
            .unwrap()
            .with_nanosecond(0)
            .unwrap(),
    )
    .await;
    let shutdown = tokio_util::sync::CancellationToken::new();
    let _probe = daimyo_store::log_wake::LogWake::work(&fresh.store, "schedules");
    let handle = tokio::spawn(daimyo_workflow::run_schedules_with_backstop(
        Arc::new(deps(&fresh.store, launcher.clone())),
        shutdown.clone(),
        Duration::from_secs(60),
    ));
    daimyo_store::log_wake::listener_attached_for(&fresh.store).await;
    tokio::time::sleep(Duration::from_millis(200)).await;
    assert!(launcher.starts().is_empty());
    // Repair the failed row without a work hint: the per-row error retry must
    // remain prompt even when the global idle backstop is longer than a slot.
    let mut tx = fresh.store.engine_tx().await.unwrap();
    sqlx::query("ALTER TABLE schedules DISABLE TRIGGER USER")
        .execute(&mut *tx)
        .await
        .unwrap();
    sqlx::query("UPDATE schedules SET cron = '* * * * *' WHERE name = 'retry'")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        while launcher.starts().is_empty() {
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("failed slots must retry within one second, not the 60s idle backstop");
    shutdown.cancel();
    handle.await.unwrap();
}

fn resource(
    name: &str,
    agent: &str,
    uid: &str,
    next: DateTime<Utc>,
) -> schedules::ResourceSchedule {
    schedules::ResourceSchedule {
        uid: uid.into(),
        project: "core".into(),
        agent: agent.into(),
        entry: NewSchedule {
            memory: serde_json::json!([]),
            name: name.into(),
            cron: "0 * * * *".into(),
            timezone: "UTC".into(),
            input: None,
            operation: Some("say".into()),
            endpoint: None,
            overlap: "skip".into(),
            jitter_secs: 0,
            next_fire_at: next,
        },
        input: serde_json::json!({"message": "persist"}),
        target_ready: true,
    }
}

#[tokio::test]
async fn resource_rows_survive_spec_replace_and_owner_delete() {
    let fixture = fresh_store().await;
    let mut tx = fixture.store.engine_tx().await.unwrap();
    let next = Utc::now() + chrono::Duration::hours(1);
    let resource = resource("external", "echo", "uid-one", next);
    schedules::upsert_resource(&mut tx, ORG, &resource)
        .await
        .unwrap();
    schedules::replace_owner(&mut tx, ORG, KIND_AGENT, "echo", "core", &[])
        .await
        .unwrap();
    let row = schedules::get(&mut tx, ORG, KIND_AGENT, "echo", "external")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.source, "resource");
    assert_eq!(
        row.input_json,
        Some(serde_json::json!({"message": "persist"}))
    );
    assert_eq!(row.input, None);
    assert!(row.target_ready);
    schedules::delete_owner(&mut tx, ORG, KIND_AGENT, "echo")
        .await
        .unwrap();
    assert!(
        schedules::get(&mut tx, ORG, KIND_AGENT, "echo", "external")
            .await
            .unwrap()
            .is_some()
    );
    tx.commit().await.unwrap();
}

#[tokio::test]
async fn resource_rows_reject_collisions_in_both_directions() {
    let fixture = fresh_store().await;
    let next = Utc::now() + chrono::Duration::hours(1);
    let mut tx = fixture.store.engine_tx().await.unwrap();
    schedules::replace_owner(
        &mut tx,
        ORG,
        KIND_AGENT,
        "echo",
        "core",
        &[NewSchedule {
            memory: serde_json::json!([]),
            name: "shared".into(),
            cron: "0 * * * *".into(),
            timezone: "UTC".into(),
            input: Some("{}".into()),
            operation: Some("say".into()),
            endpoint: None,
            overlap: "skip".into(),
            jitter_secs: 0,
            next_fire_at: next,
        }],
    )
    .await
    .unwrap();
    let err = schedules::upsert_resource(&mut tx, ORG, &resource("shared", "echo", "uid", next))
        .await
        .unwrap_err();
    assert!(matches!(
        err,
        daimyo_store::StoreError::ScheduleConflict { .. }
    ));
    tx.rollback().await.unwrap();

    let mut tx = fixture.store.engine_tx().await.unwrap();
    schedules::upsert_resource(&mut tx, ORG, &resource("shared", "echo", "uid", next))
        .await
        .unwrap();
    let err = schedules::replace_owner(
        &mut tx,
        ORG,
        KIND_AGENT,
        "echo",
        "core",
        &[NewSchedule {
            memory: serde_json::json!([]),
            name: "shared".into(),
            cron: "0 * * * *".into(),
            timezone: "UTC".into(),
            input: None,
            operation: Some("say".into()),
            endpoint: None,
            overlap: "skip".into(),
            jitter_secs: 0,
            next_fire_at: next,
        }],
    )
    .await
    .unwrap_err();
    assert!(matches!(
        err,
        daimyo_store::StoreError::ScheduleConflict { .. }
    ));
    let still = schedules::get(&mut tx, ORG, KIND_AGENT, "echo", "shared")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(still.source, "resource");
    tx.rollback().await.unwrap();
}

#[tokio::test]
async fn resource_rows_preserve_cadence_retarget_and_ignore_stale_uid() {
    let fixture = fresh_store().await;
    let next = Utc::now() + chrono::Duration::hours(1);
    let mut tx = fixture.store.engine_tx().await.unwrap();
    let mut written = resource("moving", "echo", "uid-one", next);
    schedules::upsert_resource(&mut tx, ORG, &written)
        .await
        .unwrap();
    schedules::set_paused(&mut tx, ORG, KIND_AGENT, "echo", "moving", true, next)
        .await
        .unwrap();
    let later = next + chrono::Duration::hours(3);
    written.entry.next_fire_at = later;
    schedules::upsert_resource(&mut tx, ORG, &written)
        .await
        .unwrap();
    let kept = schedules::get(&mut tx, ORG, KIND_AGENT, "echo", "moving")
        .await
        .unwrap()
        .unwrap();
    assert!(kept.paused);
    assert_eq!(
        kept.next_fire_at.timestamp_micros(),
        next.timestamp_micros()
    );

    written.entry.cron = "15 * * * *".into();
    written.entry.next_fire_at = later;
    schedules::upsert_resource(&mut tx, ORG, &written)
        .await
        .unwrap();
    let updated = schedules::get(&mut tx, ORG, KIND_AGENT, "echo", "moving")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(updated.cron, "15 * * * *");
    assert_eq!(
        updated.next_fire_at.timestamp_micros(),
        later.timestamp_micros()
    );
    assert!(updated.paused);

    written.agent = "other".into();
    written.entry.operation = Some("ask".into());
    written.entry.endpoint = Some("canary".into());
    schedules::upsert_resource(&mut tx, ORG, &written)
        .await
        .unwrap();
    assert!(
        schedules::get(&mut tx, ORG, KIND_AGENT, "echo", "moving")
            .await
            .unwrap()
            .is_none()
    );
    let moved = schedules::get(&mut tx, ORG, KIND_AGENT, "other", "moving")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(moved.operation.as_deref(), Some("ask"));
    assert_eq!(moved.endpoint.as_deref(), Some("canary"));
    assert_eq!(moved.resource_uid.as_deref(), Some("uid-one"));
    assert!(moved.paused);

    schedules::delete_resource(&mut tx, ORG, "moving", Some("stale"))
        .await
        .unwrap();
    assert!(
        schedules::get(&mut tx, ORG, KIND_AGENT, "other", "moving")
            .await
            .unwrap()
            .is_some()
    );
    schedules::delete_resource(&mut tx, ORG, "moving", Some("uid-one"))
        .await
        .unwrap();
    assert!(
        schedules::get(&mut tx, ORG, KIND_AGENT, "other", "moving")
            .await
            .unwrap()
            .is_none()
    );
    tx.commit().await.unwrap();
}

#[tokio::test]
async fn resource_rows_not_ready_are_listed_but_not_due() {
    let fixture = fresh_store().await;
    let next = Utc::now() - chrono::Duration::minutes(1);
    let mut tx = fixture.store.engine_tx().await.unwrap();
    let mut written = resource("waiting", "echo", "uid-one", next);
    written.target_ready = false;
    schedules::upsert_resource(&mut tx, ORG, &written)
        .await
        .unwrap();
    let listed = schedules::list_page(&mut tx, ORG, None, 10).await.unwrap();
    assert!(listed.iter().any(|row| row.name == "waiting"));
    let due = schedules::claim_due(&mut tx, Utc::now(), 10).await.unwrap();
    assert!(due.iter().all(|row| row.name != "waiting"));
    let earliest = schedules::next_due_excluding(&mut tx, &[]).await.unwrap();
    assert!(earliest.is_none());
    tx.commit().await.unwrap();
}

#[tokio::test]
async fn resource_rows_backfill_existing_spec_rows() {
    let fixture = fresh_store().await;
    let next = Utc::now() + chrono::Duration::hours(1);
    let mut tx = fixture.store.engine_tx().await.unwrap();
    schedules::replace_owner(
        &mut tx,
        ORG,
        KIND_AGENT,
        "echo",
        "core",
        &[NewSchedule {
            memory: serde_json::json!([]),
            name: "legacy".into(),
            cron: "0 * * * *".into(),
            timezone: "UTC".into(),
            input: Some("{}".into()),
            operation: Some("say".into()),
            endpoint: None,
            overlap: "skip".into(),
            jitter_secs: 0,
            next_fire_at: next,
        }],
    )
    .await
    .unwrap();
    let row = schedules::get(&mut tx, ORG, KIND_AGENT, "echo", "legacy")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.source, "spec");
    assert!(row.input_json.is_none());
    assert!(row.resource_uid.is_none());
    assert!(row.target_ready);
    tx.commit().await.unwrap();
}

#[tokio::test]
async fn resource_input_preserves_static_json_and_nested_cel() {
    let fixture = fresh_store().await;
    let slot = at("2026-10-25T07:00:00Z");
    let mut tx = fixture.store.engine_tx().await.unwrap();
    let mut definition = resource("static", "echo", "uid-static", slot);
    definition.input = serde_json::json!({"message": "hello", "scheduledAt": "spoof"});
    schedules::upsert_resource(&mut tx, ORG, &definition)
        .await
        .unwrap();
    let mut row = schedules::get(&mut tx, ORG, KIND_AGENT, "echo", "static")
        .await
        .unwrap()
        .unwrap();
    let input = daimyo_workflow::schedule_input(&row, slot).unwrap();
    assert_eq!(input["message"], "hello");
    assert_eq!(at(input["scheduledAt"].as_str().unwrap()), slot);
    row.input_json = Some(serde_json::json!({}));
    assert_eq!(
        daimyo_workflow::schedule_input(&row, slot).unwrap(),
        serde_json::json!({"scheduledAt": slot.to_rfc3339()})
    );
    row.input_json = Some(serde_json::json!([]));
    assert!(daimyo_workflow::schedule_input(&row, slot).is_err());
    row.source = "spec".into();
    row.input = Some("{\"message\": \"legacy\", \"at\": scheduledAt}".into());
    assert_eq!(
        daimyo_workflow::schedule_input(&row, slot).unwrap(),
        serde_json::json!({"message": "legacy", "at": slot.to_rfc3339()})
    );
    row.input = None;
    assert_eq!(
        daimyo_workflow::schedule_input(&row, slot).unwrap(),
        serde_json::json!({})
    );
    row.source = "unknown".into();
    assert!(daimyo_workflow::schedule_input(&row, slot).is_err());
}

#[tokio::test]
async fn resource_input_two_replicas_pause_resume_and_delete() {
    let fixture = fresh_store().await;
    let slot = at("2026-10-25T07:00:00Z");
    let mut definition = resource("hourly", "echo", "uid-static", slot);
    definition.input = serde_json::json!({"message": "hello", "scheduledAt": "spoof"});
    let mut tx = fixture.store.engine_tx().await.unwrap();
    schedules::upsert_resource(&mut tx, ORG, &definition)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let launcher = RecordingLauncher::new();
    let one = deps(&fixture.store, launcher.clone());
    let two = deps(&fixture.store, launcher.clone());
    let now = slot + chrono::Duration::seconds(30);
    let (first, second) = tokio::join!(
        daimyo_workflow::fire_due(&one, now),
        daimyo_workflow::fire_due(&two, now),
    );
    assert_eq!(first.unwrap() + second.unwrap(), 1);
    let accepted = launcher.accepted.lock().await.clone();
    assert_eq!(accepted.len(), 1);
    let subject = "schedule:seven30/agent/echo/hourly";
    assert_eq!(accepted[0].0.sub(), subject);
    assert_eq!(accepted[0].1["message"], "hello");
    assert_eq!(at(accepted[0].1["scheduledAt"].as_str().unwrap()), slot);
    assert_eq!(
        serde_json::to_value(&accepted[0].2).unwrap(),
        serde_json::json!({"kind": "schedule", "by": subject})
    );
    assert!(launcher.starts()[0].ends_with("20261025T070000Z"));
    assert_eq!(daimyo_workflow::fire_due(&one, now).await.unwrap(), 0);

    set_pause(&fixture.store, true, slot + chrono::Duration::hours(1)).await;
    assert_eq!(
        daimyo_workflow::fire_due(&one, slot + chrono::Duration::hours(2))
            .await
            .unwrap(),
        0
    );
    let resumed_at = slot + chrono::Duration::hours(2) + chrono::Duration::minutes(15);
    let next = daimyo_cron::Schedule::parse("0 * * * *", "UTC")
        .unwrap()
        .next_after(resumed_at);
    set_pause(&fixture.store, false, next).await;
    assert_eq!(
        daimyo_workflow::fire_due(&one, resumed_at).await.unwrap(),
        0
    );
    assert_eq!(daimyo_workflow::fire_due(&one, next).await.unwrap(), 1);
    assert_eq!(launcher.starts().len(), 2);
    let mut tx = fixture.store.engine_tx().await.unwrap();
    schedules::delete_resource(&mut tx, ORG, "hourly", Some("uid-static"))
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(
        daimyo_workflow::fire_due(&one, next + chrono::Duration::hours(1))
            .await
            .unwrap(),
        0
    );
    assert_eq!(launcher.starts().len(), 2);
}

#[tokio::test]
async fn resource_uid_recreation_resets_runtime_and_rejects_stale_deletes() {
    let fixture = fresh_store().await;
    let slot = at("2026-10-25T07:00:00Z");
    let mut tx = fixture.store.engine_tx().await.unwrap();
    let mut definition = resource("recreated", "echo", "uid-old", slot);
    schedules::upsert_resource(&mut tx, ORG, &definition)
        .await
        .unwrap();
    schedules::record_fire(
        &mut tx,
        ORG,
        KIND_AGENT,
        "echo",
        "recreated",
        "20261025T070000Z",
        Some("old-run"),
        slot + chrono::Duration::hours(1),
    )
    .await
    .unwrap();
    schedules::set_paused(
        &mut tx,
        ORG,
        KIND_AGENT,
        "echo",
        "recreated",
        true,
        slot + chrono::Duration::hours(1),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    definition.uid = "uid-new".into();
    definition.project = "other".into();
    definition.entry.next_fire_at = slot + chrono::Duration::hours(4);
    let mut tx = fixture.store.engine_tx().await.unwrap();
    assert!(matches!(
        schedules::upsert_resource(&mut tx, ORG, &definition).await,
        Err(daimyo_store::StoreError::ScheduleConflict { .. })
    ));
    tx.rollback().await.unwrap();
    let mut tx = fixture.store.engine_tx().await.unwrap();
    schedules::upsert_resource_replacing_uid(&mut tx, ORG, &definition)
        .await
        .unwrap();
    schedules::delete_resource(&mut tx, ORG, "recreated", Some("uid-old"))
        .await
        .unwrap();
    let row = schedules::get(&mut tx, ORG, KIND_AGENT, "echo", "recreated")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.resource_uid.as_deref(), Some("uid-new"));
    assert_eq!(row.project, "other");
    assert!(!row.paused);
    assert!(row.last_slot.is_none());
    assert!(row.last_run_id.is_none());
    assert_eq!(row.next_fire_at, definition.entry.next_fire_at);
    tx.commit().await.unwrap();
}

#[tokio::test]
async fn resource_unavailable_target_does_not_fire_or_pause_and_recovers() {
    let fixture = fresh_store().await;
    let slot = at("2026-10-25T07:00:00Z");
    let mut definition = resource("waiting", "echo", "uid-waiting", slot);
    definition.target_ready = false;
    let mut tx = fixture.store.engine_tx().await.unwrap();
    schedules::upsert_resource(&mut tx, ORG, &definition)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let launcher = RecordingLauncher::new();
    let services = deps(&fixture.store, launcher.clone());
    assert_eq!(daimyo_workflow::fire_due(&services, slot).await.unwrap(), 0);
    assert!(launcher.starts().is_empty());
    let mut tx = fixture.store.engine_tx().await.unwrap();
    let row = schedules::get(&mut tx, ORG, KIND_AGENT, "echo", "waiting")
        .await
        .unwrap()
        .unwrap();
    assert!(!row.paused);
    assert!(!row.target_ready);
    assert!(row.last_slot.is_none());
    definition.target_ready = true;
    definition.entry.next_fire_at = slot + chrono::Duration::hours(1);
    schedules::upsert_resource(&mut tx, ORG, &definition)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(daimyo_workflow::fire_due(&services, slot).await.unwrap(), 0);
    assert_eq!(
        daimyo_workflow::fire_due(&services, definition.entry.next_fire_at)
            .await
            .unwrap(),
        1
    );
    assert_eq!(launcher.starts().len(), 1);
}

#[tokio::test]
async fn claimed_definitions_wait_for_config_updates_and_revalidate() {
    for change in ["unavailable", "overlap", "source"] {
        let fixture = fresh_store().await;
        let slot = at("2026-10-25T07:00:00Z");
        let mut definition = resource("hourly", "echo", "uid-race", slot);
        if change == "source" {
            seed(&fixture.store, "hourly", "0 * * * *", false, slot).await;
        } else {
            let mut tx = fixture.store.engine_tx().await.unwrap();
            schedules::upsert_resource(&mut tx, ORG, &definition)
                .await
                .unwrap();
            tx.commit().await.unwrap();
        }

        let mut update = fixture.store.engine_tx().await.unwrap();
        schedules::lock_config(&mut update, ORG).await.unwrap();
        let launcher = RecordingLauncher::new();
        let services = deps(&fixture.store, launcher.clone());
        let fire = tokio::spawn(async move { daimyo_workflow::fire_due(&services, slot).await });
        // Wait for the claim transaction to finish and the last-point check to
        // block on our config lock, rather than relying on task scheduling sleeps.
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            loop {
                let waiting: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT 1 FROM pg_locks WHERE locktype = 'advisory' AND NOT granted AND database = (SELECT oid FROM pg_database WHERE datname = current_database()) AND classid = hashtext($1)::oid AND objid = hashtext('schedule-config')::oid)",
                )
                .bind(ORG)
                .fetch_one(&mut *update)
                .await
                .unwrap();
                if waiting {
                    break;
                }
                tokio::time::sleep(std::time::Duration::from_millis(10)).await;
            }
        }).await.expect("fire waits on the org config lock after claiming");
        match change {
            "unavailable" => definition.target_ready = false,
            "overlap" => definition.entry.overlap = "allow".into(),
            "source" => {
                schedules::delete_owner(&mut update, ORG, KIND_AGENT, "echo")
                    .await
                    .unwrap();
                definition.project = "marrow".into();
            }
            _ => unreachable!(),
        }
        schedules::upsert_resource(&mut update, ORG, &definition)
            .await
            .unwrap();
        update.commit().await.unwrap();
        assert_eq!(
            fire.await.unwrap().unwrap(),
            0,
            "stale {change} claim must not fire"
        );
        assert!(launcher.starts().is_empty());
        let mut tx = fixture.store.engine_tx().await.unwrap();
        let row = schedules::get(&mut tx, ORG, KIND_AGENT, "echo", "hourly")
            .await
            .unwrap()
            .unwrap();
        assert!(
            row.last_slot.is_none(),
            "stale {change} claim must not consume a slot"
        );
    }
}
