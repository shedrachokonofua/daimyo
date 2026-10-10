//! Integration tests for the workflow engine (§11).
//!
//! These need the dev stack:
//! `DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo
//! cargo test -p daimyo-workflow`. Each test migrates its own database.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use daimyo_authz::Authorizer;
use daimyo_store::workflow_runs::WorkflowRunState;
use daimyo_store::workflow_steps::WorkflowStepState;
use daimyo_store::{Store, outbox, workflow_runs, workflow_steps, workflows};
use daimyo_types::crd::WorkflowSpec;
use daimyo_types::events::CloudEvent;
use daimyo_types::ids::{OrgName, TaskId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::task::{TaskState, TriggerInfo, TriggerKind};
use daimyo_workflow::{
    ApprovalQuery, Approvals, CreateTaskRequest, Resolution, StartWorkflow, TaskLauncher, TaskRef,
    WorkflowAdmission, WorkflowDeps, WorkflowEngine,
};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;

const ORG: &str = "seven30";
const PROJECT: &str = "siege";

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

/// One test's store: the guard drops the database when the test ends, so
/// acceptance loops never leak hundreds of databases.
struct TestStore {
    _db: daimyo_store::TestDatabase,
    store: Store,
}

async fn fresh_store() -> TestStore {
    // Copied from the migrated template (`TestDatabase::create`), not
    // created+migrated from scratch: full migration costs 2+ s under load and
    // storms the server when every test sets up at once.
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

/// An in-memory launcher. `start_task` is idempotent on the key and, unless
/// `hold` is set, completes the task with the scripted output immediately.
struct FakeLauncher {
    inner: Mutex<FakeInner>,
}

struct FakeInner {
    /// Outputs keyed by `agent/operation`.
    scripts: HashMap<String, Value>,
    /// Tasks that stay non-terminal until [`FakeLauncher::complete`].
    held: HashMap<String, bool>,
    tasks: HashMap<String, FakeTask>,
    by_key: HashMap<String, String>,
    starts: Vec<String>,
}

struct FakeTask {
    state: TaskState,
    output: Value,
}

impl FakeLauncher {
    fn new(scripts: &[(&str, Value)]) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(FakeInner {
                scripts: scripts
                    .iter()
                    .map(|(key, value)| ((*key).to_owned(), value.clone()))
                    .collect(),
                held: HashMap::new(),
                tasks: HashMap::new(),
                by_key: HashMap::new(),
                starts: Vec::new(),
            }),
        })
    }

    fn hold(&self, key: &str) {
        self.inner
            .lock()
            .expect("lock")
            .held
            .insert(key.to_owned(), true);
    }

    fn complete(&self, task: &str, output: Value) {
        let mut inner = self.inner.lock().expect("lock");
        if let Some(existing) = inner.tasks.get_mut(task) {
            existing.state = TaskState::Succeeded;
            existing.output = output;
        }
    }

    fn fail(&self, task: &str) {
        let mut inner = self.inner.lock().expect("lock");
        if let Some(existing) = inner.tasks.get_mut(task) {
            existing.state = TaskState::Failed;
        }
    }

    /// Stops holding an operation, so later starts of it complete immediately.
    fn release(&self, key: &str) {
        self.inner
            .lock()
            .expect("lock")
            .held
            .insert(key.to_owned(), false);
    }

    fn starts(&self) -> Vec<String> {
        self.inner.lock().expect("lock").starts.clone()
    }
}

#[async_trait]
impl TaskLauncher for FakeLauncher {
    async fn start_task(
        &self,
        _principal: &Principal,
        req: CreateTaskRequest,
    ) -> Result<TaskRef, Problem> {
        let mut inner = self.inner.lock().expect("lock");
        if let Some(existing) = inner.by_key.get(&req.idempotency_key) {
            return Ok(TaskRef {
                id: existing.parse().expect("task id"),
            });
        }
        let id = TaskId::generate();
        let key = format!("{}/{}", req.agent, req.operation);
        let output = inner.scripts.get(&key).cloned().unwrap_or(Value::Null);
        let held = inner.held.get(&key).copied().unwrap_or(false);
        inner.tasks.insert(
            id.to_string(),
            FakeTask {
                state: if held {
                    TaskState::Running
                } else {
                    TaskState::Succeeded
                },
                output,
            },
        );
        inner
            .by_key
            .insert(req.idempotency_key.clone(), id.to_string());
        inner
            .starts
            .push(format!("{} {}", req.operation, req.idempotency_key));
        Ok(TaskRef { id })
    }

    async fn task_state(&self, task: &TaskId) -> Result<(TaskState, Option<Value>), Problem> {
        let inner = self.inner.lock().expect("lock");
        let existing = inner
            .tasks
            .get(task.as_str())
            .ok_or_else(|| Problem::new(ProblemKind::NotFound))?;
        let value = existing
            .state
            .is_terminal()
            .then(|| existing.output.clone());
        Ok((existing.state, value))
    }
}

struct BaselineAuthz;

#[async_trait]
impl daimyo_workflow::AuthzSource for BaselineAuthz {
    async fn authorizer(&self, _org: &OrgName) -> Result<Arc<Authorizer>, Problem> {
        Ok(Arc::new(permit_workflows()))
    }
}
fn permit_workflows() -> Authorizer {
    let permits = [
        (
            "org-workflow-start",
            r#"permit(principal, action == Action::"workflow::start", resource is Workflow);"#,
        ),
        (
            "org-workflow-read",
            r#"permit(principal, action == Action::"workflow::read", resource is WorkflowRun);"#,
        ),
        (
            "org-workflow-cancel",
            r#"permit(principal, action == Action::"workflow::cancel", resource is WorkflowRun);"#,
        ),
        (
            "org-approval-read",
            r#"permit(principal, action == Action::"approval::read", resource is Approval);"#,
        ),
        (
            "org-approval-resolve",
            r#"permit(principal, action == Action::"approval::resolve", resource is Approval);"#,
        ),
    ];
    let owned: Vec<(String, String)> = permits
        .into_iter()
        .map(|(id, text)| (id.to_owned(), text.to_owned()))
        .collect();
    Authorizer::new(&owned).expect("policies validate")
}

fn user() -> Principal {
    Principal::User {
        org: ORG.parse().unwrap(),
        id: "shdrch".to_owned(),
        groups: vec!["group:seven30-developer".to_owned()],
    }
}

struct World {
    _db: daimyo_store::TestDatabase,
    store: Store,
    launcher: Arc<FakeLauncher>,
    deps: Arc<WorkflowDeps>,
}

impl World {
    async fn new(scripts: &[(&str, Value)]) -> Self {
        let fresh = fresh_store().await;
        let store = fresh.store;
        let launcher = FakeLauncher::new(scripts);
        let deps = Arc::new(WorkflowDeps {
            store: store.share(),
            tasks: launcher.clone(),
            replica_id: "test".to_owned(),
        });
        Self {
            _db: fresh._db,
            store,
            launcher,
            deps,
        }
    }

    async fn mirror(&self, name: &str, spec: Value) {
        let mut tx = self.store.engine_tx().await.expect("tx");
        workflows::upsert(&mut tx, ORG, PROJECT, name, &spec, 1)
            .await
            .expect("upsert");
        tx.commit().await.expect("commit");
    }

    fn admission(&self) -> WorkflowAdmission {
        WorkflowAdmission::new(self.deps.clone(), Arc::new(BaselineAuthz))
    }

    fn approvals(&self) -> Approvals {
        Approvals::new(self.deps.clone(), Arc::new(BaselineAuthz))
    }

    fn engine(&self) -> WorkflowEngine {
        WorkflowEngine::new(self.deps.clone())
    }

    async fn start(&self, name: &str, input: Value) -> String {
        let view = self
            .admission()
            .start(
                &user(),
                StartWorkflow {
                    org: ORG.parse().unwrap(),
                    project: PROJECT.parse().unwrap(),
                    workflow: name.to_owned(),
                    input,
                    idempotency_key: Some(ulid::Ulid::generate().to_string()),
                    trigger: TriggerInfo::new(TriggerKind::Api, "user:shdrch"),
                },
            )
            .await
            .expect("start");
        view.id
    }

    /// Advances until the workflow run is terminal or `limit` rounds pass.
    async fn drain(&self, id: &str, limit: usize) -> WorkflowRunState {
        for _ in 0..limit {
            daimyo_workflow::advance_until_idle(&self.deps, id)
                .await
                .expect("advance");
            let mut tx = self.store.engine_tx().await.expect("tx");
            let row = workflow_runs::get(&mut tx, id)
                .await
                .expect("get")
                .expect("row");
            if row.state.is_terminal() {
                return row.state;
            }
        }
        let mut tx = self.store.engine_tx().await.expect("tx");
        workflow_runs::get(&mut tx, id)
            .await
            .expect("get")
            .expect("row")
            .state
    }

    async fn run_row(&self, id: &str) -> workflow_runs::WorkflowRunRow {
        let mut tx = self.store.engine_tx().await.expect("tx");
        workflow_runs::get(&mut tx, id)
            .await
            .expect("get")
            .expect("row")
    }

    /// Runs the real engine loops (claim, timers, reconcile) until dropped.
    fn spawn_engine(&self) -> EngineGuard {
        let shutdown = CancellationToken::new();
        tokio::spawn(self.engine().run(shutdown.clone()));
        EngineGuard(shutdown)
    }

    /// Polls until the run is terminal or `within` passes.
    async fn settle(&self, id: &str, within: Duration) -> WorkflowRunState {
        let deadline = Instant::now() + within;
        loop {
            let state = self.run_row(id).await.state;
            if state.is_terminal() || Instant::now() >= deadline {
                return state;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Polls until the latest attempt at `path` has a task, or panics.
    async fn task_of(&self, id: &str, path: &str, within: Duration) -> String {
        self.running_step(id, path, within, |row| row.task_id.clone())
            .await
    }

    /// Polls until the latest attempt at `path` has an approval, or panics.
    async fn approval_of(&self, id: &str, path: &str, within: Duration) -> String {
        self.running_step(id, path, within, |row| row.approval_id.clone())
            .await
    }

    async fn running_step(
        &self,
        id: &str,
        path: &str,
        within: Duration,
        link: fn(&workflow_steps::WorkflowStepRow) -> Option<String>,
    ) -> String {
        let deadline = Instant::now() + within;
        loop {
            let mut tx = self.store.engine_tx().await.expect("tx");
            let rows = workflow_steps::list_by_run(&mut tx, id)
                .await
                .expect("steps");
            drop(tx);
            if let Some(linked) = rows
                .into_iter()
                .filter(|row| row.step_path == path && row.state == WorkflowStepState::Running)
                .max_by_key(|row| row.attempt)
                .and_then(|row| link(&row))
            {
                return linked;
            }
            assert!(Instant::now() < deadline, "{path} never started");
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }
}

/// Stops the spawned engine loops when the test ends.
struct EngineGuard(CancellationToken);

impl Drop for EngineGuard {
    fn drop(&mut self) {
        self.0.cancel();
    }
}

fn spec(steps: Value) -> Value {
    json!({
        "project": PROJECT,
        "input": {"schema": {"type": "object"}},
        "steps": steps,
    })
}

fn agent(id: &str, operation: &str, input: &str) -> Value {
    json!({
        "id": id,
        "agent": {"agent": "siege", "operation": operation, "input": input}
    })
}

async fn step_state(store: &Store, wfrun: &str, path: &str) -> Option<WorkflowStepState> {
    let mut tx = store.engine_tx().await.expect("tx");
    let rows = workflow_steps::list_by_run(&mut tx, wfrun)
        .await
        .expect("steps");
    rows.into_iter()
        .filter(|row| row.step_path == path)
        .max_by_key(|row| row.attempt)
        .map(|row| row.state)
}

async fn step_output(store: &Store, wfrun: &str, path: &str) -> Option<Value> {
    let mut tx = store.engine_tx().await.expect("tx");
    let rows = workflow_steps::list_by_run(&mut tx, wfrun)
        .await
        .expect("steps");
    rows.into_iter()
        .filter(|row| row.step_path == path)
        .max_by_key(|row| row.attempt)
        .and_then(|row| row.output)
}

#[tokio::test]
async fn each_step_type_runs() {
    let world = World::new(&[
        ("siege/attack", json!({"findings": [{"title": "xss"}]})),
        ("siege/file-issue", json!({"filed": true})),
    ])
    .await;
    world
        .mirror(
            "kinds",
            spec(json!([
                agent("attack", "attack", "{\"url\": input.url}"),
                {"id": "pause", "timer": {"until": "\"2000-01-01T00:00:00Z\""}},
                {"id": "gate", "condition": "true", "then": [agent("file", "file-issue", "{\"ok\": true}")]},
            ])),
        )
        .await;
    let id = world
        .start("kinds", json!({"url": "https://staging"}))
        .await;
    let state = world.drain(&id, 12).await;
    assert_eq!(state, WorkflowRunState::Succeeded);
    assert_eq!(
        step_state(&world.store, &id, "steps.attack").await,
        Some(WorkflowStepState::Succeeded)
    );
    assert_eq!(
        step_output(&world.store, &id, "steps.attack").await,
        Some(json!({"findings": [{"title": "xss"}]}))
    );
    assert_eq!(
        step_state(&world.store, &id, "steps.gate.then.file").await,
        Some(WorkflowStepState::Succeeded)
    );
}

#[tokio::test]
async fn retry_backs_off_then_succeeds() {
    let world = World::new(&[("siege/flaky", json!({"ok": true}))]).await;
    world.launcher.hold("siege/flaky");
    world
        .mirror(
            "retrying",
            spec(json!([{
                "id": "work",
                "agent": {"agent": "siege", "operation": "flaky", "input": "{}"},
                "retry": {"maxAttempts": 3, "backoff": {"initial": "1s", "max": "8s"}}
            }])),
        )
        .await;
    let id = world.start("retrying", json!({})).await;
    daimyo_workflow::advance_until_idle(&world.deps, &id)
        .await
        .expect("first");
    let task_id = {
        let mut tx = world.store.engine_tx().await.expect("tx");
        let rows = workflow_steps::list_by_run(&mut tx, &id)
            .await
            .expect("steps");
        rows[0].task_id.clone().expect("task")
    };
    world.launcher.fail(&task_id);
    daimyo_workflow::advance_until_idle(&world.deps, &id)
        .await
        .expect("failed attempt");
    // The backoff has not elapsed, so no second attempt exists yet.
    let mut tx = world.store.engine_tx().await.expect("tx");
    let rows = workflow_steps::list_by_run(&mut tx, &id)
        .await
        .expect("steps");
    drop(tx);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].state, WorkflowStepState::Failed);

    // Pretend the backoff elapsed by rewinding the attempt's end.
    let mut tx = world.store.engine_tx().await.expect("tx");
    sqlx::query(
        "UPDATE workflow_steps SET ended_at = now() - interval '1 hour' WHERE workflow_run_id = $1",
    )
    .bind(&id)
    .execute(&mut *tx)
    .await
    .expect("rewind");
    workflow_runs::flag_for_advance(&mut tx, &id)
        .await
        .expect("flag");
    tx.commit().await.expect("commit");
    world.launcher.release("siege/flaky");
    let state = world.drain(&id, 6).await;
    if state != WorkflowRunState::Succeeded {
        let mut tx = world.store.engine_tx().await.expect("tx");
        let rows = workflow_steps::list_by_run(&mut tx, &id)
            .await
            .expect("steps");
        panic!(
            "state {state:?} steps {rows:?} starts {:?}",
            world.launcher.starts()
        );
    }
    assert_eq!(world.launcher.starts().len(), 2);
    assert!(world.launcher.starts()[1].ends_with("/2"));
}

#[tokio::test]
async fn on_failure_runs_compensation() {
    let world = World::new(&[("siege/cleanup", json!({"cleaned": true}))]).await;
    world.launcher.hold("siege/boom");
    world
        .mirror(
            "compensated",
            spec(json!([{
                "id": "work",
                "agent": {"agent": "siege", "operation": "boom", "input": "{}"},
                "onFailure": {"id": "undo", "agent": {"agent": "siege", "operation": "cleanup", "input": "{}"}}
            }])),
        )
        .await;
    let id = world.start("compensated", json!({})).await;
    daimyo_workflow::advance_until_idle(&world.deps, &id)
        .await
        .expect("start");
    let task_id = {
        let mut tx = world.store.engine_tx().await.expect("tx");
        workflow_steps::list_by_run(&mut tx, &id)
            .await
            .expect("steps")[0]
            .task_id
            .clone()
            .expect("task")
    };
    world.launcher.fail(&task_id);
    let state = world.drain(&id, 8).await;
    assert_eq!(state, WorkflowRunState::Succeeded);
    assert_eq!(
        step_state(&world.store, &id, "steps.work.onFailure.undo").await,
        Some(WorkflowStepState::Succeeded)
    );
}

#[tokio::test]
async fn workflow_timeout_fails_the_run() {
    let world = World::new(&[]).await;
    let mut body = spec(json!([{"id": "pause", "timer": {"duration": "1h"}}]));
    body["timeout"] = json!("1s");
    world.mirror("slow", body).await;
    let id = world.start("slow", json!({})).await;
    let mut tx = world.store.engine_tx().await.expect("tx");
    sqlx::query("UPDATE workflow_runs SET deadline = now() - interval '1 second' WHERE id = $1")
        .bind(&id)
        .execute(&mut *tx)
        .await
        .expect("expire");
    tx.commit().await.expect("commit");
    let state = world.drain(&id, 4).await;
    assert_eq!(state, WorkflowRunState::TimedOut);
}

#[tokio::test]
async fn step_timeout_fails_the_step() {
    let world = World::new(&[]).await;
    world.launcher.hold("siege/slow");
    world
        .mirror(
            "step-timeout",
            spec(json!([{
                "id": "work",
                "timeout": "1s",
                "agent": {"agent": "siege", "operation": "slow", "input": "{}"}
            }])),
        )
        .await;
    let id = world.start("step-timeout", json!({})).await;
    daimyo_workflow::advance_until_idle(&world.deps, &id)
        .await
        .expect("start");
    let mut tx = world.store.engine_tx().await.expect("tx");
    sqlx::query(
        "UPDATE workflow_steps SET started_at = now() - interval '1 hour' WHERE workflow_run_id = $1",
    )
    .bind(&id)
    .execute(&mut *tx)
    .await
    .expect("age");
    workflow_runs::flag_for_advance(&mut tx, &id)
        .await
        .expect("flag");
    tx.commit().await.expect("commit");
    let state = world.drain(&id, 4).await;
    assert_eq!(state, WorkflowRunState::Failed);
}

#[tokio::test]
async fn crash_between_start_and_commit_does_not_duplicate_the_task() {
    let world = World::new(&[("siege/attack", json!({"ok": true}))]).await;
    world.launcher.hold("siege/attack");
    world
        .mirror("once", spec(json!([agent("attack", "attack", "{}")])))
        .await;
    let id = world.start("once", json!({})).await;
    daimyo_workflow::advance_until_idle(&world.deps, &id)
        .await
        .expect("start");
    assert_eq!(world.launcher.starts().len(), 1);
    let key = world.launcher.starts()[0].clone();
    assert_eq!(key, format!("attack {id}/steps.attack/1"));
    // Simulate the crash: the agent task exists (idempotency key recorded by
    // the launcher) but the step row was rolled back.
    let mut tx = world.store.engine_tx().await.expect("tx");
    sqlx::query("DELETE FROM workflow_steps WHERE workflow_run_id = $1")
        .bind(&id)
        .execute(&mut *tx)
        .await
        .expect("drop step");
    workflow_runs::flag_for_advance(&mut tx, &id)
        .await
        .expect("flag");
    tx.commit().await.expect("commit");
    daimyo_workflow::advance_until_idle(&world.deps, &id)
        .await
        .expect("resume");
    assert_eq!(
        world.launcher.starts().len(),
        1,
        "resume reused the idempotency key"
    );
    let mut tx = world.store.engine_tx().await.expect("tx");
    let rows = workflow_steps::list_by_run(&mut tx, &id)
        .await
        .expect("steps");
    assert_eq!(rows.len(), 1);
    assert!(rows[0].task_id.is_some());
}

#[tokio::test]
async fn an_expired_lease_is_adopted_even_though_its_claim_cleared_the_flag() {
    let world = World::new(&[("siege/attack", json!({"ok": true}))]).await;
    world
        .mirror(
            "adopted",
            spec(json!([
                agent("attack", "attack", "{}"),
                agent("again", "attack", "{}")
            ])),
        )
        .await;
    let orphan = world.start("adopted", json!({})).await;
    let leased = world.start("adopted", json!({})).await;
    // A replica claimed `orphan` and died before its advance committed: the
    // claim cleared the flag and left a lease that has since expired.
    // `leased` is held by a replica that is still alive.
    let now = chrono::Utc::now();
    let mut tx = world.store.engine_tx().await.expect("tx");
    for (id, owner, expires) in [
        (&orphan, "dead-pod", now - chrono::Duration::minutes(1)),
        (&leased, "live-pod", now + chrono::Duration::hours(1)),
    ] {
        sqlx::query(
            "UPDATE workflow_runs SET needs_advance = false, lease_owner = $2, \
             lease_expires_at = $3 WHERE id = $1",
        )
        .bind(id)
        .bind(owner)
        .bind(expires)
        .execute(&mut *tx)
        .await
        .expect("simulate claim");
    }
    tx.commit().await.expect("commit");
    let _engine = world.spawn_engine();
    let state = world.settle(&orphan, Duration::from_secs(10)).await;
    assert_eq!(state, WorkflowRunState::Succeeded, "the orphan is adopted");
    assert_eq!(
        step_state(&world.store, &orphan, "steps.again").await,
        Some(WorkflowStepState::Succeeded)
    );
    let adopted = world.run_row(&orphan).await;
    assert_ne!(adopted.lease_owner.as_deref(), Some("dead-pod"));
    let live = world.run_row(&leased).await;
    assert_eq!(
        live.state,
        WorkflowRunState::Pending,
        "a live lease is kept"
    );
    assert_eq!(live.lease_owner.as_deref(), Some("live-pod"));
}

#[tokio::test]
async fn consecutive_steps_advance_without_waiting_out_the_lease() {
    let world = World::new(&[
        ("siege/slow", json!({"done": true})),
        ("siege/attack", json!({"ok": true})),
    ])
    .await;
    world.launcher.hold("siege/slow");
    world
        .mirror(
            "prompt",
            spec(json!([
                {"id": "pause", "timer": {"duration": "1s"}},
                {"id": "review", "approval": {
                    "title": "\"go?\"",
                    "assignees": ["user:shdrch"],
                    "form": {"type": "object"},
                    "decisions": ["accept"]
                }},
                agent("first", "slow", "{}"),
                agent("second", "attack", "{}"),
                agent("third", "attack", "{}")
            ])),
        )
        .await;
    let id = world.start("prompt", json!({})).await;
    let _engine = world.spawn_engine();
    let started = Instant::now();
    // The 1 s timer fires and the approval opens well inside one 30 s lease.
    let approval = world
        .approval_of(&id, "steps.review", Duration::from_secs(5))
        .await;
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "the timer step took {:?}",
        started.elapsed()
    );
    world
        .approvals()
        .resolve(
            &user(),
            &approval,
            Resolution {
                decision: "accept".to_owned(),
                values: json!({}),
            },
        )
        .await
        .expect("resolve");
    let resolved = Instant::now();
    let task = world
        .task_of(&id, "steps.first", Duration::from_secs(3))
        .await;
    assert!(
        resolved.elapsed() < Duration::from_secs(3),
        "the resolved approval took {:?} to start the next step",
        resolved.elapsed()
    );
    world.launcher.complete(&task, json!({"done": true}));
    world.engine().on_task_terminal(&task).await.expect("flag");
    let finished = Instant::now();
    let state = world.settle(&id, Duration::from_secs(5)).await;
    assert_eq!(
        state,
        WorkflowRunState::Succeeded,
        "the run reacts to the terminal task and runs two more steps in {:?}",
        finished.elapsed()
    );
}

#[tokio::test]
async fn a_retry_starts_when_its_backoff_elapses() {
    let world = World::new(&[("siege/flaky", json!({"ok": true}))]).await;
    world.launcher.hold("siege/flaky");
    world
        .mirror(
            "backoff",
            spec(json!([{
                "id": "work",
                "agent": {"agent": "siege", "operation": "flaky", "input": "{}"},
                "retry": {"maxAttempts": 2, "backoff": {"initial": "1s", "max": "1s"}}
            }])),
        )
        .await;
    let id = world.start("backoff", json!({})).await;
    let _engine = world.spawn_engine();
    let task = world
        .task_of(&id, "steps.work", Duration::from_secs(5))
        .await;
    world.launcher.release("siege/flaky");
    world.launcher.fail(&task);
    world.engine().on_task_terminal(&task).await.expect("flag");
    let failed = Instant::now();
    let state = world.settle(&id, Duration::from_secs(6)).await;
    assert_eq!(
        state,
        WorkflowRunState::Succeeded,
        "attempt 2 after a 1 s backoff, {:?} after the failure",
        failed.elapsed()
    );
    assert!(
        failed.elapsed() >= Duration::from_secs(1),
        "the backoff held"
    );
    assert_eq!(world.launcher.starts().len(), 2);
}

#[tokio::test]
async fn container_steps_run_until_their_children_settle() {
    let world = World::new(&[("siege/item", json!({"seen": true}))]).await;
    world.launcher.hold("siege/item");
    world
        .mirror(
            "containers",
            spec(json!([
                {
                    "id": "each",
                    "map": {
                        "items": "input.items",
                        "maxConcurrency": 2,
                        "steps": [agent("item", "item", "{\"item\": item}")]
                    }
                },
                {"id": "gate", "condition": "true", "then": [agent("file", "item", "{}")]}
            ])),
        )
        .await;
    let id = world
        .start("containers", json!({"items": ["a", "b"]}))
        .await;
    daimyo_workflow::advance_until_idle(&world.deps, &id)
        .await
        .expect("elements started");
    assert_eq!(
        step_state(&world.store, &id, "steps.each").await,
        Some(WorkflowStepState::Running),
        "the map runs while its elements do"
    );
    for index in 0..2 {
        let path = format!("steps.each.map[{index}].item");
        let task = world.task_of(&id, &path, Duration::from_secs(1)).await;
        world.launcher.complete(&task, json!({"seen": index}));
    }
    daimyo_workflow::advance_until_idle(&world.deps, &id)
        .await
        .expect("map settles, branch starts");
    assert_eq!(
        step_state(&world.store, &id, "steps.each").await,
        Some(WorkflowStepState::Succeeded)
    );
    assert_eq!(
        step_output(&world.store, &id, "steps.each").await,
        Some(json!([
            {"item": {"output": {"seen": 0}, "state": "succeeded"}},
            {"item": {"output": {"seen": 1}, "state": "succeeded"}}
        ])),
        "the map output is its element outputs"
    );
    assert_eq!(
        step_state(&world.store, &id, "steps.gate").await,
        Some(WorkflowStepState::Running),
        "the condition runs while its branch does"
    );
    let task = world
        .task_of(&id, "steps.gate.then.file", Duration::from_secs(1))
        .await;
    world.launcher.complete(&task, json!({"filed": true}));
    assert_eq!(world.drain(&id, 4).await, WorkflowRunState::Succeeded);
    assert_eq!(
        step_state(&world.store, &id, "steps.gate").await,
        Some(WorkflowStepState::Succeeded)
    );

    // An element that fails for good fails the map, then the run.
    let failing = world
        .start("containers", json!({"items": ["a", "b"]}))
        .await;
    daimyo_workflow::advance_until_idle(&world.deps, &failing)
        .await
        .expect("elements started");
    let task = world
        .task_of(&failing, "steps.each.map[0].item", Duration::from_secs(1))
        .await;
    world.launcher.fail(&task);
    assert_eq!(world.drain(&failing, 4).await, WorkflowRunState::Failed);
    assert_eq!(
        step_state(&world.store, &failing, "steps.each").await,
        Some(WorkflowStepState::Failed)
    );
}

#[tokio::test]
async fn approval_resolve_checks_authz_validation_and_expiry() {
    let world = World::new(&[]).await;
    world
        .mirror(
            "triage",
            spec(json!([{
                "id": "review",
                "timeout": "72h",
                "approval": {
                    "title": "\"review\"",
                    "assignees": ["user:shdrch"],
                    "form": {"type": "object", "required": ["notes"], "properties": {"notes": {"type": "string"}}},
                    "decisions": ["accept", "reject"]
                }
            }])),
        )
        .await;
    let id = world.start("triage", json!({})).await;
    daimyo_workflow::advance_until_idle(&world.deps, &id)
        .await
        .expect("approval created");
    let approval_id = {
        let page = world
            .approvals()
            .list(
                &user(),
                ApprovalQuery {
                    assignee: Some("me".to_owned()),
                    limit: 10,
                    ..ApprovalQuery::default()
                },
            )
            .await
            .expect("list");
        assert_eq!(page.items.len(), 1);
        page.items[0].id.clone()
    };
    let stranger = Principal::User {
        org: ORG.parse().unwrap(),
        id: "other".to_owned(),
        groups: Vec::new(),
    };
    let denied = world
        .approvals()
        .resolve(
            &stranger,
            &approval_id,
            Resolution {
                decision: "accept".to_owned(),
                values: json!({"notes": "ok"}),
            },
        )
        .await
        .expect_err("stranger");
    assert_eq!(denied.kind, ProblemKind::PolicyDenied);

    // Each failed resolve drops its transaction without committing; under load
    // the executor delay before the server processes the ROLLBACK lets the
    // next resolve's `claim_open ... FOR UPDATE SKIP LOCKED` skip the
    // still-locked row and report transient `Conflict` ("being resolved")
    // instead of reaching validation. Retry those: the validation verdict is
    // the steady state, the Conflict is not.
    let invalid = resolve_settled(
        &world,
        &user(),
        &approval_id,
        Resolution {
            decision: "accept".to_owned(),
            values: json!({}),
        },
    )
    .await
    .expect_err("schema");
    assert_eq!(invalid.kind, ProblemKind::InvalidInput);

    let bad_decision = resolve_settled(
        &world,
        &user(),
        &approval_id,
        Resolution {
            decision: "defer".to_owned(),
            values: json!({"notes": "later"}),
        },
    )
    .await
    .expect_err("decision");
    assert_eq!(bad_decision.kind, ProblemKind::InvalidInput);

    // The final resolve takes the same transient-`Conflict` retry as the
    // validation probes above: the "being resolved" window belongs to the
    // previous attempt's ROLLBACK, not to this call.
    let resolved = resolve_settled(
        &world,
        &user(),
        &approval_id,
        Resolution {
            decision: "accept".to_owned(),
            values: json!({"notes": "real"}),
        },
    )
    .await
    .expect("resolve");
    assert_eq!(resolved.state, "resolved");
    assert_eq!(resolved.decision.as_deref(), Some("accept"));
    let state = world.drain(&id, 4).await;
    assert_eq!(state, WorkflowRunState::Succeeded);

    // Expiry: a second approval past its deadline becomes `expired` and the step fails.
    world
        .mirror(
            "expiring",
            spec(json!([{
                "id": "review",
                "timeout": "1s",
                "approval": {
                    "title": "\"review\"",
                    "assignees": ["user:shdrch"],
                    "form": {"type": "object"},
                    "decisions": ["accept"]
                }
            }])),
        )
        .await;
    let id = world.start("expiring", json!({})).await;
    daimyo_workflow::advance_until_idle(&world.deps, &id)
        .await
        .expect("created");
    let mut tx = world.store.engine_tx().await.expect("tx");
    sqlx::query(
        "UPDATE approvals SET expires_at = now() - interval '1 second' WHERE workflow_run_id = $1",
    )
    .bind(&id)
    .execute(&mut *tx)
    .await
    .expect("expire");
    workflow_runs::flag_for_advance(&mut tx, &id)
        .await
        .expect("flag");
    tx.commit().await.expect("commit");
    let state = world.drain(&id, 4).await;
    assert_eq!(state, WorkflowRunState::Failed);
}

/// Resolves `approval_id`, retrying the transient `Conflict` a contended
/// `claim_open` (`FOR UPDATE SKIP LOCKED`) reports while a previous attempt's
/// ROLLBACK is still in flight. Deterministic verdicts (deny, invalid input,
/// success) return at once; only the lock-skipped transient is retried.
async fn resolve_settled(
    world: &World,
    principal: &Principal,
    approval_id: &str,
    resolution: Resolution,
) -> Result<daimyo_workflow::ApprovalView, Problem> {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    loop {
        match world
            .approvals()
            .resolve(principal, approval_id, resolution.clone())
            .await
        {
            Err(problem) if problem.kind == ProblemKind::Conflict => {
                assert!(
                    std::time::Instant::now() < deadline,
                    "resolve kept reporting Conflict: {}",
                    problem.detail.unwrap_or_default()
                );
                tokio::time::sleep(std::time::Duration::from_millis(25)).await;
            }
            settled => return settled,
        }
    }
}

#[tokio::test]
async fn parallel_and_map_converge_across_completion_orders() {
    let world = World::new(&[
        ("siege/left", json!({"n": 1})),
        ("siege/right", json!({"n": 2})),
        ("siege/item", json!({"seen": true})),
    ])
    .await;
    world.launcher.hold("siege/left");
    world.launcher.hold("siege/right");
    world.launcher.hold("siege/item");
    world
        .mirror(
            "fanout",
            spec(json!([
                {
                    "id": "both",
                    "parallel": {"branches": [
                        [agent("left", "left", "{}")],
                        [agent("right", "right", "{}")]
                    ]}
                },
                {
                    "id": "each",
                    "map": {
                        "items": "input.items",
                        "maxConcurrency": 2,
                        "steps": [agent("item", "item", "{\"item\": item}")]
                    }
                }
            ])),
        )
        .await;
    let id = world.start("fanout", json!({"items": ["a", "b"]})).await;
    daimyo_workflow::advance_until_idle(&world.deps, &id)
        .await
        .expect("started");
    let mut tx = world.store.engine_tx().await.expect("tx");
    let rows = workflow_steps::list_by_run(&mut tx, &id)
        .await
        .expect("steps");
    drop(tx);
    let mut pending: Vec<String> = rows.iter().filter_map(|row| row.task_id.clone()).collect();
    // Complete in reverse order of creation; the final state must not depend on it.
    pending.reverse();
    world.launcher.release("siege/left");
    world.launcher.release("siege/right");
    world.launcher.release("siege/item");
    for task in &pending {
        world.launcher.complete(task, json!({"n": 1, "seen": true}));
        world.engine().on_task_terminal(task).await.expect("flag");
        daimyo_workflow::advance_until_idle(&world.deps, &id)
            .await
            .expect("advance");
    }
    // Branches and map elements start as earlier ones complete, so finish
    // whatever is still running once every operation has been released.
    for _ in 0..8 {
        let mut tx = world.store.engine_tx().await.expect("tx");
        let rows = workflow_steps::list_by_run(&mut tx, &id)
            .await
            .expect("steps");
        drop(tx);
        let running: Vec<String> = rows
            .iter()
            .filter(|row| row.state == WorkflowStepState::Running)
            .filter_map(|row| row.task_id.clone())
            .collect();
        if running.is_empty() {
            break;
        }
        for task in &running {
            world.launcher.complete(task, json!({"n": 1, "seen": true}));
            world.engine().on_task_terminal(task).await.expect("flag");
        }
        daimyo_workflow::advance_until_idle(&world.deps, &id)
            .await
            .expect("advance");
    }
    let state = world.drain(&id, 8).await;
    if state != WorkflowRunState::Succeeded {
        let mut tx = world.store.engine_tx().await.expect("tx");
        let rows = workflow_steps::list_by_run(&mut tx, &id)
            .await
            .expect("steps");
        let summary: Vec<_> = rows
            .iter()
            .map(|row| format!("{} {:?} a{}", row.step_path, row.state, row.attempt))
            .collect();
        panic!("state {state:?} steps {summary:?}");
    }
}

#[tokio::test]
async fn staging_attack_files_one_issue() {
    let findings = json!({"findings": [
        {"title": "xss"},
        {"title": "sqli"}
    ]});
    let world = World::new(&[
        ("siege/attack", findings),
        ("siege/file-issue", json!({"filed": true})),
    ])
    .await;
    let document = serde_json::to_value(
        serde_json::from_str::<WorkflowSpec>(
            r#"{
                "project": "siege",
                "input": {"schema": {"type": "object"}},
                "timeout": "6h",
                "steps": [
                    {"id": "attack", "timeout": "2h",
                     "agent": {"agent": "siege", "operation": "attack",
                               "input": "{\"stagingUrl\": input.stagingUrl}"}},
                    {"id": "triage",
                     "map": {"items": "steps.attack.output.findings", "maxConcurrency": 5,
                             "steps": [
                                 {"id": "review", "timeout": "72h",
                                  "approval": {"title": "\"Siege finding: \" + item.title",
                                                "assignees": ["user:shdrch"],
                                                "form": {"type": "object", "properties": {"notes": {"type": "string"}}},
                                                "decisions": ["accept", "reject"]}},
                                 {"id": "file", "condition": "steps.review.output.decision == \"accept\"",
                                  "then": [
                                      {"id": "issue",
                                       "agent": {"agent": "siege", "operation": "file-issue",
                                                 "input": "{\"finding\": item}"}}
                                  ]}
                             ]}}
                ]
            }"#,
        )
        .expect("spec"),
    )
    .expect("value");
    world.mirror("staging-attack", document).await;
    let id = world
        .start(
            "staging-attack",
            json!({"product": "marrow", "stagingUrl": "https://staging", "sha": "abc"}),
        )
        .await;
    daimyo_workflow::advance_until_idle(&world.deps, &id)
        .await
        .expect("attack and approvals");
    let page = world
        .approvals()
        .list(
            &user(),
            ApprovalQuery {
                assignee: Some("me".to_owned()),
                limit: 10,
                ..ApprovalQuery::default()
            },
        )
        .await
        .expect("approvals");
    let mut tx = world.store.engine_tx().await.expect("tx");
    let rows = workflow_steps::list_by_run(&mut tx, &id)
        .await
        .expect("steps");
    let summary: Vec<_> = rows
        .iter()
        .map(|row| format!("{} {:?}", row.step_path, row.input))
        .collect();
    assert_eq!(page.items.len(), 2, "steps {summary:?}");
    let accept = &page.items[0].id;
    let reject = &page.items[1].id;
    world
        .approvals()
        .resolve(
            &user(),
            accept,
            Resolution {
                decision: "accept".to_owned(),
                values: json!({"notes": "real"}),
            },
        )
        .await
        .expect("accept");
    world
        .approvals()
        .resolve(
            &user(),
            reject,
            Resolution {
                decision: "reject".to_owned(),
                values: json!({"notes": "noise"}),
            },
        )
        .await
        .expect("reject");
    let state = world.drain(&id, 12).await;
    if state != WorkflowRunState::Succeeded {
        let mut tx = world.store.engine_tx().await.expect("tx");
        let rows = workflow_steps::list_by_run(&mut tx, &id)
            .await
            .expect("steps");
        let summary: Vec<_> = rows
            .iter()
            .map(|row| {
                format!(
                    "{} {:?} approval={:?}",
                    row.step_path, row.state, row.approval_id
                )
            })
            .collect();
        panic!("state {state:?} steps {summary:?}");
    }
    let filed = world
        .launcher
        .starts()
        .into_iter()
        .filter(|key| key.starts_with("file-issue "))
        .count();
    assert_eq!(filed, 1, "exactly one file-issue task");
}

#[tokio::test]
async fn wait_event_completes_on_a_matching_event() {
    let world = World::new(&[]).await;
    world
        .mirror(
            "waiting",
            spec(json!([{
                "id": "deployed",
                "waitEvent": {"subject": "daimyo.seven30.ext.ci", "filter": "event.data.status == \"ok\""}
            }])),
        )
        .await;
    let id = world.start("waiting", json!({})).await;
    daimyo_workflow::advance_until_idle(&world.deps, &id)
        .await
        .expect("waiting");
    let event = CloudEvent::new(
        "/orgs/seven30/projects/siege",
        "daimyo.seven30.ext.ci",
        "daimyo.ext.v1",
        1,
        json!({"status": "ok"}),
    );
    let matched = world
        .engine()
        .on_event(&ORG.parse().unwrap(), "daimyo.seven30.ext.ci", &event)
        .await
        .expect("match");
    assert_eq!(matched, 1);
    let state = world.drain(&id, 4).await;
    assert_eq!(state, WorkflowRunState::Succeeded);
}

#[tokio::test]
async fn state_changes_land_in_the_outbox() {
    let world = World::new(&[("siege/attack", json!({"ok": true}))]).await;
    world
        .mirror("events", spec(json!([agent("attack", "attack", "{}")])))
        .await;
    let id = world.start("events", json!({})).await;
    world.drain(&id, 6).await;
    let mut tx = world.store.engine_tx().await.expect("tx");
    let rows = outbox::fetch_unpublished(&mut tx, 100)
        .await
        .expect("outbox");
    let types: Vec<String> = rows
        .iter()
        .filter_map(|row| {
            row.event
                .get("type")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .collect();
    assert!(types.iter().any(|t| t == "daimyo.workflow.run.v1"));
    assert!(types.iter().any(|t| t == "daimyo.workflow.step.v1"));
}
