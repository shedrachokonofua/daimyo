//! Script workflow tests (§11.5).
#![allow(dead_code)]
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
use daimyo_types::ids::{AgentName, OrgName, RevisionId, TaskId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::task::{TaskState, TriggerInfo, TriggerKind};
use daimyo_workflow::{
    Approvals, CreateTaskRequest, RunScript, StartWorkflow, TaskLauncher, TaskRef,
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

struct DispatchHook {
    entered: Arc<tokio::sync::Notify>,
    proceed: Arc<tokio::sync::Notify>,
    armed: bool,
}

struct FakeInner {
    /// Outputs keyed by `agent/operation`.
    scripts: HashMap<String, Value>,
    /// Tasks that stay non-terminal until [`FakeLauncher::complete`].
    held: HashMap<String, bool>,
    tasks: HashMap<String, FakeTask>,
    by_key: HashMap<String, String>,
    /// Recorded request deadlines keyed by idempotency key when `strict_hash` is set.
    by_key_deadline: HashMap<String, Option<std::time::Duration>>,
    strict_hash: bool,
    starts: Vec<String>,
    /// Operations task admission refuses with `invalid-input`.
    refused: Vec<String>,
    /// Operations task admission refuses with `budget-exceeded`.
    budget_refused: Vec<String>,
    /// Tasks canceled through [`TaskLauncher::cancel_task`].
    canceled: Vec<String>,
    /// While set, task admission refuses every new start as over the org's quota (429).
    quota_full: bool,
    /// How many starts quota admission refused.
    quota_refusals: usize,
    /// One-shot transient `Unavailable` injected into `task_state` to simulate a
    /// crash/failure between admission and Phase C.
    fail_next_task_state: bool,
    /// Optional barrier triggered once inside `start_task`.
    dispatch_hook: Option<DispatchHook>,
}

struct FakeTask {
    state: TaskState,
    output: Value,
    /// The failure message a failed task carries (§14.1).
    failure: Option<String>,
    failure_reason: Option<daimyo_types::task::FailureReason>,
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
                by_key_deadline: HashMap::new(),
                strict_hash: false,
                starts: Vec::new(),
                refused: Vec::new(),
                budget_refused: Vec::new(),
                canceled: Vec::new(),
                quota_full: false,
                quota_refusals: 0,
                fail_next_task_state: false,
                dispatch_hook: None,
            }),
        })
    }

    fn set_strict_hash(&self, strict: bool) {
        self.inner.lock().expect("lock").strict_hash = strict;
    }

    fn fail_next_task_state_once(&self) {
        self.inner.lock().expect("lock").fail_next_task_state = true;
    }

    fn refuse_budget(&self, key: &str) {
        self.inner
            .lock()
            .expect("lock")
            .budget_refused
            .push(key.to_owned());
    }

    fn clear_budget_refusal(&self, key: &str) {
        self.inner
            .lock()
            .expect("lock")
            .budget_refused
            .retain(|k| k != key);
    }

    fn arm_dispatch_hook(&self) -> (Arc<tokio::sync::Notify>, Arc<tokio::sync::Notify>) {
        let entered = Arc::new(tokio::sync::Notify::new());
        let proceed = Arc::new(tokio::sync::Notify::new());
        self.inner.lock().expect("lock").dispatch_hook = Some(DispatchHook {
            entered: entered.clone(),
            proceed: proceed.clone(),
            armed: true,
        });
        (entered, proceed)
    }

    fn fail_with_reason(&self, task: &str, reason: daimyo_types::task::FailureReason, msg: &str) {
        let mut inner = self.inner.lock().expect("lock");
        if let Some(existing) = inner.tasks.get_mut(task) {
            existing.state = TaskState::Failed;
            existing.failure = Some(msg.to_owned());
            existing.failure_reason = Some(reason);
        }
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

    /// Fails the task with `message` as its failure message (§14.1).
    fn fail_with(&self, task: &str, message: &str) {
        let mut inner = self.inner.lock().expect("lock");
        if let Some(existing) = inner.tasks.get_mut(task) {
            existing.state = TaskState::Failed;
            existing.failure = Some(message.to_owned());
        }
    }

    /// Kills the task's VM: the task ends Lost with no result (§8.5).
    fn lose(&self, task: &str) {
        let mut inner = self.inner.lock().expect("lock");
        if let Some(existing) = inner.tasks.get_mut(task) {
            existing.state = TaskState::Lost;
            existing.output = Value::Null;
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

    /// Makes task admission refuse every new start as over the org's quota.
    fn set_quota_full(&self, full: bool) {
        self.inner.lock().expect("lock").quota_full = full;
    }

    /// How many starts quota admission has refused.
    fn quota_refusals(&self) -> usize {
        self.inner.lock().expect("lock").quota_refusals
    }

    fn starts(&self) -> Vec<String> {
        self.inner.lock().expect("lock").starts.clone()
    }

    /// Makes task admission refuse every start of an operation, as a 422.
    fn refuse(&self, key: &str) {
        self.inner
            .lock()
            .expect("lock")
            .refused
            .push(key.to_owned());
    }

    fn state(&self, task: &str) -> TaskState {
        self.inner.lock().expect("lock").tasks[task].state
    }

    fn canceled(&self) -> Vec<String> {
        self.inner.lock().expect("lock").canceled.clone()
    }
}

#[async_trait]
impl TaskLauncher for FakeLauncher {
    async fn start_task(
        &self,
        _principal: &Principal,
        req: CreateTaskRequest,
    ) -> Result<TaskRef, Problem> {
        let wait_hook = {
            let mut inner = self.inner.lock().expect("lock");
            if let Some(hook) = inner.dispatch_hook.as_mut()
                && hook.armed
            {
                hook.armed = false;
                Some((hook.entered.clone(), hook.proceed.clone()))
            } else {
                None
            }
        };
        if let Some((entered, proceed)) = wait_hook {
            entered.notify_waiters();
            proceed.notified().await;
        }
        let mut inner = self.inner.lock().expect("lock");
        if let Some(existing) = inner.by_key.get(&req.idempotency_key) {
            if inner.strict_hash
                && inner
                    .by_key_deadline
                    .get(&req.idempotency_key)
                    .copied()
                    .flatten()
                    != req.deadline
            {
                return Err(Problem::new(ProblemKind::IdempotencyKeyReused)
                    .with_detail("deadline changed on replay"));
            }
            return Ok(TaskRef {
                id: existing.parse().expect("task id"),
            });
        }
        let id = TaskId::generate();
        let key = format!("{}/{}", req.agent, req.operation);
        if inner.quota_full {
            inner.quota_refusals += 1;
            return Err(Problem::new(ProblemKind::QuotaExceeded)
                .with_detail("10 org tasks are active, the limit is 10")
                .with_extra("limit", json!(10))
                .with_extra("scope", json!("org"))
                .with_extra("retry_after", json!(30)));
        }
        if inner.budget_refused.contains(&key) {
            return Err(Problem::new(ProblemKind::BudgetExceeded)
                .with_detail("the project budget remainder is 0.00 USD"));
        }
        if inner.refused.contains(&key) {
            return Err(Problem::new(ProblemKind::InvalidInput).with_detail(format!(
                "input does not match the schema of {}",
                req.operation
            )));
        }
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
                failure: None,
                failure_reason: None,
            },
        );
        inner
            .by_key
            .insert(req.idempotency_key.clone(), id.to_string());
        inner
            .by_key_deadline
            .insert(req.idempotency_key.clone(), req.deadline);
        inner
            .starts
            .push(format!("{} {}", req.operation, req.idempotency_key));
        Ok(TaskRef { id })
    }

    async fn task_state(&self, task: &TaskId) -> Result<daimyo_workflow::TaskSnapshot, Problem> {
        let mut inner = self.inner.lock().expect("lock");
        if inner.fail_next_task_state {
            inner.fail_next_task_state = false;
            return Err(Problem::new(ProblemKind::Unavailable).with_detail("simulated crash"));
        }
        let existing = inner
            .tasks
            .get(task.as_str())
            .ok_or_else(|| Problem::new(ProblemKind::NotFound))?;
        let value = existing
            .state
            .is_terminal()
            .then(|| existing.output.clone());
        Ok(daimyo_workflow::TaskSnapshot {
            state: existing.state,
            value,
            failure_message: existing.failure.clone(),
            failure_reason: existing.failure_reason,
        })
    }

    async fn cancel_task(&self, _principal: &Principal, task: &TaskId) -> Result<(), Problem> {
        let mut inner = self.inner.lock().expect("lock");
        let existing = inner
            .tasks
            .get_mut(task.as_str())
            .ok_or_else(|| Problem::new(ProblemKind::NotFound))?;
        if !existing.state.is_terminal() {
            existing.state = TaskState::Canceled;
            inner.canceled.push(task.to_string());
        }
        Ok(())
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
            secrets: Arc::new(daimyo_broker::StaticSecrets::new()),
            http: daimyo_workflow::default_call_http_client(),
            task_issuer: None,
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

async fn elapse(store: &Store, wfrun: &str) {
    let mut tx = store.engine_tx().await.expect("tx");
    for statement in [
        "UPDATE workflow_steps SET started_at = now() - interval '1 hour' \
         WHERE workflow_run_id = $1 AND state = 'running'",
        "UPDATE timers SET due_at = now() - interval '1 second' \
         WHERE target_id LIKE $1 || '/%' AND fired_at IS NULL",
        "UPDATE workflow_runs SET needs_advance = false WHERE id = $1",
    ] {
        sqlx::query(statement)
            .bind(wfrun)
            .execute(&mut *tx)
            .await
            .expect("elapse");
    }
    tx.commit().await.expect("commit");
}

use daimyo_workflow::{ScriptCall, ScriptCallSite, poll_call, report_call};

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

/// The runner task's principal: the only caller allowed to report calls.
fn runner(task: &str) -> Principal {
    Principal::Workload {
        trust: Default::default(),
        org: ORG.parse().unwrap(),
        project: PROJECT.parse().unwrap(),
        agent: AgentName::new("workflow-runner").unwrap(),
        workload: daimyo_types::workload::Workload::Task(task.parse().unwrap()),
        revision: RevisionId::new("r-1").unwrap(),
        act: None,
        swarm: None,
    }
}

/// A script workflow spec whose body is `source`.
fn script_spec(source: &str) -> serde_json::Value {
    json!({
        "project": PROJECT,
        "input": {"schema": {"type": "object"}},
        "script": {"source": {"code": source}}
    })
}

/// Reports `call` at `phase`/`index` as the runner of `run`.
async fn report(
    world: &World,
    run: &str,
    phase: &str,
    index: u32,
    key: Option<&str>,
    call: ScriptCall,
) -> daimyo_workflow::ScriptCallOutcome {
    let task = world.task_of(run, "script", Duration::from_secs(5)).await;
    report_call(
        &world.deps,
        &runner(&task),
        run,
        &ScriptCallSite {
            phase: phase.to_owned(),
            index,
            key: key.map(str::to_owned),
        },
        &call,
    )
    .await
    .expect("report")
}

#[tokio::test]
async fn replay_after_a_crash_does_not_repeat_a_completed_step() {
    let world = World::new(&[("siege/echo", json!({"echoed": true}))]).await;
    world.launcher.hold("workflow-runner/job");
    world
        .mirror("audit", script_spec("await agent('siege/echo', {})"))
        .await;
    let run = world.start("audit", json!({})).await;
    world.drain(&run, 4).await;

    let first = report(
        &world,
        &run,
        ".",
        0,
        None,
        ScriptCall::Agent {
            agent: "siege".to_owned(),
            operation: "echo".to_owned(),
            input: json!({"n": 1}),
            endpoint: None,
            timeout: None,
            model: None,
            reasoning_effort: None,
            retry: None,
        },
    )
    .await;
    assert!(first.done, "a finished call returns its output");
    assert_eq!(first.output, Some(json!({"echoed": true})));
    assert!(
        first.completed_at.is_some(),
        "a finished call says when the engine recorded its completion"
    );
    assert_eq!(world.launcher.starts().len(), 2, "runner plus one call");

    // The runner died and the engine restarted it. Re-reporting the same
    // call replays the stored output and starts nothing.
    let again = report(
        &world,
        &run,
        ".",
        0,
        None,
        ScriptCall::Agent {
            agent: "siege".to_owned(),
            operation: "echo".to_owned(),
            input: json!({"n": 1}),
            endpoint: None,
            timeout: None,
            model: None,
            reasoning_effort: None,
            retry: None,
        },
    )
    .await;
    assert_eq!(again, first);
    assert_eq!(world.launcher.starts().len(), 2, "replay started no task");
    assert_eq!(
        step_state(&world.store, &run, "./0").await,
        Some(WorkflowStepState::Succeeded)
    );
}

#[tokio::test]
async fn an_approval_inside_a_script_resolves_to_its_decision() {
    let world = World::new(&[]).await;
    world.launcher.hold("workflow-runner/job");
    world.mirror("gate", script_spec("await approval()")).await;
    let run = world.start("gate", json!({})).await;
    world.drain(&run, 4).await;

    let pending = report(
        &world,
        &run,
        "review",
        0,
        None,
        ScriptCall::Approval {
            title: "Ship it?".to_owned(),
            description: None,
            assignees: vec!["user:shdrch".to_owned()],
            form: json!({}),
            decisions: vec!["approve".to_owned(), "reject".to_owned()],
        },
    )
    .await;
    assert!(!pending.done);
    let approval = pending.approval_id.expect("the call created an approval");

    world
        .approvals()
        .resolve(
            &user(),
            &approval,
            daimyo_workflow::Resolution {
                decision: "approve".to_owned(),
                values: json!({}),
            },
        )
        .await
        .expect("resolve");

    let task = world.task_of(&run, "script", Duration::from_secs(5)).await;
    let done = poll_call(&world.deps, &runner(&task), &run, "review/0")
        .await
        .expect("poll");
    assert!(done.done);
    assert_eq!(done.output.unwrap()["decision"], json!("approve"));
}

#[tokio::test]
async fn a_script_event_wait_timeout_fails_the_call() {
    let world = World::new(&[]).await;
    world.launcher.hold("workflow-runner/job");
    world.mirror("event-timeout", script_spec("...")).await;
    let run = world.start("event-timeout", json!({})).await;
    world.drain(&run, 4).await;
    let call = serde_json::from_value(
        json!({"kind": "waitEvent", "type": "deploy", "subject": "deploy", "timeout": "0s"}),
    )
    .unwrap();
    let pending = report(&world, &run, ".", 0, None, call).await;
    let task = world.task_of(&run, "script", Duration::from_secs(5)).await;
    let error = poll_call(&world.deps, &runner(&task), &run, &pending.step_path)
        .await
        .expect_err("timeout");
    assert!(error.detail.unwrap().contains("event wait call failed"));
    assert!(
        poll_call(&world.deps, &runner(&task), &run, &pending.step_path)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn a_script_event_wait_timeout_fails_without_runner_polling() {
    let world = World::new(&[]).await;
    world.launcher.hold("workflow-runner/job");
    world
        .mirror("event-timeout-no-poll", script_spec("..."))
        .await;
    let run = world.start("event-timeout-no-poll", json!({})).await;
    world.drain(&run, 4).await;
    let call = serde_json::from_value(json!({
        "kind": "waitEvent", "type": "deploy", "subject": "deploy", "timeout": "0s"
    }))
    .unwrap();
    let pending = report(&world, &run, ".", 0, None, call).await;
    assert_eq!(
        daimyo_workflow::fire_due_timers(&world.deps)
            .await
            .expect("fire deadline"),
        1
    );
    assert_eq!(world.drain(&run, 4).await, WorkflowRunState::Failed);
    assert_eq!(
        step_state(&world.store, &run, &pending.step_path).await,
        Some(WorkflowStepState::Failed)
    );
    assert_eq!(
        world.run_row(&run).await.failure.as_deref(),
        Some("step timeout")
    );
}

#[tokio::test]
async fn a_script_event_wait_returns_the_matching_event_and_replays() {
    let world = World::new(&[]).await;
    world.launcher.hold("workflow-runner/job");
    world
        .mirror(
            "event-wait",
            script_spec("await waitEvent({type: 'deploy', subject: 'deploy'})"),
        )
        .await;
    let run = world.start("event-wait", json!({})).await;
    world.drain(&run, 4).await;
    let call: ScriptCall = serde_json::from_value(json!({
        "kind": "waitEvent", "type": "deploy", "subject": "deploy",
        "filter": "event.data.ready == true", "timeout": "1m"
    }))
    .expect("script event wait call kind");
    let pending = report(&world, &run, ".", 0, Some("deployed"), call.clone()).await;
    assert!(!pending.done);
    assert_eq!(pending.step_path, "./deployed");
    let task = world.task_of(&run, "script", Duration::from_secs(5)).await;
    assert!(
        !poll_call(&world.deps, &runner(&task), &run, "./deployed")
            .await
            .expect("pending poll")
            .done
    );
    let wrong_type =
        daimyo_types::events::CloudEvent::new("test", "deploy", "other", 1, json!({"ready": true}));
    let wrong_data = daimyo_types::events::CloudEvent::new(
        "test",
        "deploy",
        "deploy",
        2,
        json!({"ready": false}),
    );
    for event in [wrong_type, wrong_data] {
        assert_eq!(
            world
                .engine()
                .on_event(&ORG.parse().unwrap(), "deploy", &event)
                .await
                .expect("no match"),
            0
        );
    }
    let event = daimyo_types::events::CloudEvent::new(
        "test",
        "deploy",
        "deploy",
        3,
        json!({"ready": true}),
    );
    assert_eq!(
        world
            .engine()
            .on_event(&ORG.parse().unwrap(), "deploy", &event)
            .await
            .expect("match"),
        1
    );
    let done = poll_call(&world.deps, &runner(&task), &run, "./deployed")
        .await
        .expect("poll");
    assert!(done.done);
    assert_eq!(done.output, Some(serde_json::to_value(&event).unwrap()));
    let replay = report(&world, &run, ".", 0, Some("deployed"), call).await;
    assert_eq!(replay, done);
}

#[tokio::test]
async fn a_timer_inside_a_script_waits_until_it_is_due() {
    let world = World::new(&[]).await;
    world.launcher.hold("workflow-runner/job");
    world
        .mirror("pause", script_spec("await sleep('1s')"))
        .await;
    let run = world.start("pause", json!({})).await;
    world.drain(&run, 4).await;

    let pending = report(
        &world,
        &run,
        ".",
        0,
        None,
        ScriptCall::Sleep {
            duration: "1s".to_owned(),
        },
    )
    .await;
    assert!(!pending.done, "a future timer is not done");
    assert!(pending.due_at.is_some());

    elapse(&world.store, &run).await;
    let task = world.task_of(&run, "script", Duration::from_secs(5)).await;
    let done = poll_call(&world.deps, &runner(&task), &run, "./0")
        .await
        .expect("poll");
    assert!(done.done, "a due timer completes the call");
    assert!(
        done.completed_at.is_some(),
        "a due timer says when the engine recorded its completion"
    );
    assert!(done.output.unwrap().get("firedAt").is_some());
}

#[tokio::test]
async fn a_deterministic_key_collision_is_an_error() {
    let world = World::new(&[("siege/echo", json!({"echoed": true}))]).await;
    world.launcher.hold("workflow-runner/job");
    world.mirror("clash", script_spec("...")).await;
    let run = world.start("clash", json!({})).await;
    world.drain(&run, 4).await;

    report(
        &world,
        &run,
        ".",
        0,
        Some("same"),
        ScriptCall::Agent {
            agent: "siege".to_owned(),
            operation: "echo".to_owned(),
            input: json!({"n": 1}),
            endpoint: None,
            timeout: None,
            model: None,
            reasoning_effort: None,
            retry: None,
        },
    )
    .await;

    // A different call (the next index) reusing the key aliases two calls
    // onto one step, which a deterministic script must not do.
    let task = world.task_of(&run, "script", Duration::from_secs(5)).await;
    let err = report_call(
        &world.deps,
        &runner(&task),
        &run,
        &ScriptCallSite {
            phase: ".".to_owned(),
            index: 1,
            key: Some("same".to_owned()),
        },
        &ScriptCall::Agent {
            agent: "siege".to_owned(),
            operation: "echo".to_owned(),
            input: json!({"n": 2}),
            endpoint: None,
            timeout: None,
            model: None,
            reasoning_effort: None,
            retry: None,
        },
    )
    .await
    .expect_err("the reused key is an error");
    assert_eq!(err.kind, ProblemKind::InvalidInput);

    assert_eq!(
        err.extra.get("errors"),
        Some(&json!(["script-key-reused: ./same"])),
        "the reason rides with the class"
    );
    let replay = report(
        &world,
        &run,
        ".",
        0,
        Some("same"),
        ScriptCall::Agent {
            agent: "siege".to_owned(),
            operation: "echo".to_owned(),
            input: json!({"n": 1}),
            endpoint: None,
            timeout: None,
            model: None,
            reasoning_effort: None,
            retry: None,
        },
    )
    .await;
    assert!(replay.done);
    assert_eq!(
        world.launcher.starts().len(),
        2,
        "no task for the collision"
    );
}

#[tokio::test]
async fn a_lost_runner_is_restarted_and_replays_without_duplicate_calls() {
    let world = World::new(&[("siege/echo", json!({"echoed": true}))]).await;
    world.launcher.hold("workflow-runner/job");
    world
        .mirror(
            "audit",
            script_spec(
                "const first = await agent('siege/echo', {n: 1});
             const second = await agent('siege/echo', {n: 2});
             return {first, second};",
            ),
        )
        .await;
    let run = world.start("audit", json!({})).await;
    world.drain(&run, 4).await;

    let first_task = world.task_of(&run, "script", Duration::from_secs(5)).await;
    let first = report(&world, &run, ".", 0, None, echo_call(1)).await;
    assert!(first.done, "the first call finished");
    assert_eq!(world.launcher.starts().len(), 2, "runner plus one call");

    // The runner VM dies: its task is lost without a result, and the engine
    // restarts the script as the next attempt (§11.5 Durability).
    world.launcher.lose(&first_task);
    world.drain(&run, 4).await;
    let second_task = world.task_of(&run, "script", Duration::from_secs(5)).await;
    assert_ne!(second_task, first_task, "the engine started a new runner");

    // The restarted runner replays the finished call from its stored step and
    // does not start a second echo task for it.
    let again = report(&world, &run, ".", 0, None, echo_call(1)).await;
    assert_eq!(again, first, "the replay returned the stored output");
    assert_eq!(
        world.launcher.starts().len(),
        3,
        "the replay started nothing"
    );

    // The script continues past the replay: the second call runs fresh and
    // the new runner's result becomes the run's output.
    let second = report(&world, &run, ".", 1, None, echo_call(2)).await;
    assert!(second.done, "the second call finished");
    assert_eq!(world.launcher.starts().len(), 4, "one echo per call");
    world.launcher.complete(
        &second_task,
        json!({"first": {"echoed": true}, "second": {"echoed": true}}),
    );
    let state = world.drain(&run, 4).await;
    assert_eq!(state, WorkflowRunState::Succeeded);

    // The lost attempt is recorded failed and the restart succeeded.
    let mut tx = world.store.engine_tx().await.expect("tx");
    let rows = workflow_steps::list_by_run(&mut tx, &run)
        .await
        .expect("steps");
    drop(tx);
    let attempts: Vec<(i32, WorkflowStepState)> = rows
        .iter()
        .filter(|row| row.step_path == "script")
        .map(|row| (row.attempt, row.state))
        .collect();
    assert_eq!(
        attempts,
        vec![
            (1, WorkflowStepState::Failed),
            (2, WorkflowStepState::Succeeded)
        ],
        "the lost attempt failed and the restart succeeded"
    );
}

fn echo_call(n: i64) -> ScriptCall {
    ScriptCall::Agent {
        agent: "siege".to_owned(),
        operation: "echo".to_owned(),
        input: json!({"n": n}),
        endpoint: None,
        timeout: None,
        model: None,
        reasoning_effort: None,
        retry: None,
    }
}

#[tokio::test]
async fn a_runner_the_engine_cannot_start_fails_the_run() {
    let world = World::new(&[]).await;
    world.launcher.refuse("workflow-runner/job");
    world
        .mirror("audit", script_spec("await agent('siege/echo', {})"))
        .await;
    let run = world.start("audit", json!({})).await;
    assert_eq!(world.drain(&run, 4).await, WorkflowRunState::Failed);
    let mut tx = world.store.engine_tx().await.expect("tx");
    let row = workflow_runs::get(&mut tx, &run)
        .await
        .expect("get")
        .expect("row");
    assert_eq!(
        row.failure.as_deref(),
        Some("input does not match the schema of job")
    );
}

#[tokio::test]
async fn a_failed_script_run_carries_the_script_reason() {
    let world = World::new(&[]).await;
    world.launcher.hold("workflow-runner/job");
    world.mirror("audit", script_spec("fail('h2 boom')")).await;
    let run = world.start("audit", json!({})).await;
    world.drain(&run, 4).await;
    let task = world.task_of(&run, "script", Duration::from_secs(5)).await;
    world.launcher.fail_with(&task, "h2 boom");
    assert_eq!(world.drain(&run, 4).await, WorkflowRunState::Failed);
    assert_eq!(
        world.run_row(&run).await.failure.as_deref(),
        Some("h2 boom"),
        "the run fails with the script's reason, not a generic one"
    );
    let mut tx = world.store.engine_tx().await.expect("tx");
    let rows = outbox::fetch_unpublished(&mut tx, 1000)
        .await
        .expect("outbox");
    let reasons: Vec<Value> = rows
        .iter()
        .filter(|row| {
            row.event["type"] == "daimyo.workflow.run.v1" && row.event["data"]["state"] == "failed"
        })
        .map(|row| row.event["data"]["failure"].clone())
        .collect();
    assert_eq!(
        reasons,
        vec![json!("h2 boom")],
        "the run event names it too"
    );
}

#[tokio::test]
async fn reconcile_settles_terminal_runners_without_a_task_event() {
    for state in [
        TaskState::Failed,
        TaskState::TimedOut,
        TaskState::Canceled,
        TaskState::Lost,
        TaskState::Running,
    ] {
        let world = World::new(&[]).await;
        world.launcher.hold("workflow-runner/job");
        world
            .mirror("audit", script_spec("fail('runner boom')"))
            .await;
        let run = world.start("audit", json!({})).await;
        world.drain(&run, 2).await;
        let task = world.task_of(&run, "script", Duration::from_secs(5)).await;
        // The production claim loop consumes this flag before advancing;
        // the direct test helper deliberately does not claim a lease.
        let mut tx = world.store.engine_tx().await.expect("tx");
        sqlx::query("UPDATE workflow_runs SET needs_advance = false WHERE id = $1")
            .bind(&run)
            .execute(&mut *tx)
            .await
            .expect("consume advance flag");
        tx.commit().await.expect("commit");
        assert!(!world.run_row(&run).await.needs_advance);
        // Simulate a committed task transition whose terminal hook was lost
        // during a restart. No task event or manual run flag follows it.
        {
            let mut inner = world.launcher.inner.lock().expect("lock");
            let runner = inner.tasks.get_mut(&task).expect("runner task");
            runner.state = state;
            runner.failure = Some("runner boom".to_owned());
        }
        assert_eq!(
            daimyo_workflow::reconcile_terminal_tasks(&world.deps)
                .await
                .expect("reconcile"),
            usize::from(state.is_terminal()),
            "reconcile must flag terminal runner {state:?} only"
        );
        assert_eq!(world.run_row(&run).await.needs_advance, state.is_terminal());
        daimyo_workflow::advance_until_idle(&world.deps, &run)
            .await
            .expect("one advance round");
        let row = world.run_row(&run).await;
        let mut tx = world.store.engine_tx().await.expect("tx");
        let steps = workflow_steps::list_by_run(&mut tx, &run)
            .await
            .expect("steps");
        let latest = steps
            .iter()
            .filter(|step| step.step_path == "script")
            .max_by_key(|step| step.attempt)
            .expect("runner row");
        if state == TaskState::Lost {
            assert_eq!(row.state, WorkflowRunState::Running);
            assert_eq!(latest.attempt, 2);
            assert_ne!(latest.task_id.as_deref(), Some(task.as_str()));
            assert_eq!(world.launcher.starts().len(), 2);
        } else if state == TaskState::Running {
            assert_eq!(row.state, WorkflowRunState::Running);
            assert_eq!(latest.state, WorkflowStepState::Running);
            assert_eq!(world.launcher.starts().len(), 1);
        } else {
            assert_eq!(row.state, WorkflowRunState::Failed, "runner {state:?}");
            assert_eq!(row.failure.as_deref(), Some("runner boom"));
            assert_eq!(latest.state, WorkflowStepState::Failed);
            assert_eq!(latest.error.as_deref(), Some("runner boom"));
            assert_eq!(world.launcher.starts().len(), 1);
        }
    }
}

#[tokio::test]
async fn a_runner_refused_for_quota_starts_when_capacity_frees() {
    let world = World::new(&[("workflow-runner/job", json!({"done": true}))]).await;
    world.launcher.set_quota_full(true);
    world
        .mirror("quota-run", script_spec("await agent('siege/echo', {})"))
        .await;
    let run = world.start("quota-run", json!({})).await;
    daimyo_workflow::advance_until_idle(&world.deps, &run)
        .await
        .expect("first advance");
    // The refused runner waits as a pending step; the run keeps running.
    assert_eq!(
        step_state(&world.store, &run, "script").await,
        Some(WorkflowStepState::Pending)
    );
    assert_eq!(world.launcher.quota_refusals(), 1);
    let mut tx = world.store.engine_tx().await.expect("tx");
    let row = workflow_runs::get(&mut tx, &run)
        .await
        .expect("get")
        .expect("row");
    drop(tx);
    assert_eq!(row.state, WorkflowRunState::Running);

    // Capacity frees and the backoff passes: the runner starts and the script finishes.
    world.launcher.set_quota_full(false);
    elapse(&world.store, &run).await;
    assert_eq!(world.drain(&run, 6).await, WorkflowRunState::Succeeded);
    assert_eq!(world.launcher.starts().len(), 1);
}

/// The request `:run` builds from a script named `name` (§11.5).
fn run_request(name: &str, source: &str) -> RunScript {
    RunScript {
        org: ORG.parse().unwrap(),
        project: PROJECT.parse().unwrap(),
        name: Some(name.to_owned()),
        source: source.to_owned(),
        language: None,
        input: json!({}),
        idempotency_key: None,
        trigger: TriggerInfo::new(TriggerKind::Api, "user:shdrch"),
    }
}

/// Same as `a_runner_refused_for_quota_starts_when_capacity_frees`, through the
/// `workflow-scripts:run` path (`WorkflowAdmission::run_script`), which is what
/// the route calls.
#[tokio::test]
async fn a_script_run_refused_for_quota_at_start_waits_then_starts() {
    let world = World::new(&[("workflow-runner/job", json!({"done": true}))]).await;
    world.launcher.set_quota_full(true);
    let run = world
        .admission()
        .run_script(
            &user(),
            run_request("quota-start", "await agent('siege/echo', {})"),
        )
        .await
        .expect("run_script")
        .id;
    daimyo_workflow::advance_until_idle(&world.deps, &run)
        .await
        .expect("first advance");
    assert_eq!(
        step_state(&world.store, &run, "script").await,
        Some(WorkflowStepState::Pending)
    );
    assert_eq!(world.launcher.quota_refusals(), 1);
    world.launcher.set_quota_full(false);
    elapse(&world.store, &run).await;
    assert_eq!(world.drain(&run, 6).await, WorkflowRunState::Succeeded);
    assert_eq!(world.launcher.starts().len(), 1);
}

/// A runner refused at run start for a reason other than quota must end the
/// run with that reason. Before the fix the first advance's refusal was
/// finished against the pre-transition (`pending`) run state, matched no row,
/// and left the run `running` forever with no step.
#[tokio::test]
async fn a_runner_refused_at_start_fails_the_run_with_its_reason() {
    let world = World::new(&[]).await;
    world.launcher.refuse("workflow-runner/job");
    let run = world
        .admission()
        .run_script(
            &user(),
            run_request("refused-start", "await agent('siege/echo', {})"),
        )
        .await
        .expect("run_script")
        .id;
    // One advance, as the engine loop gives a claimed run: it is not re-flagged
    // when it leaves the run with no work, so the advance must end the run.
    daimyo_workflow::advance_one(&world.deps, &run)
        .await
        .expect("advance");
    let row = world.run_row(&run).await;
    assert_eq!(row.state, WorkflowRunState::Failed);
    assert_eq!(
        row.failure.as_deref(),
        Some("input does not match the schema of job")
    );
}

async fn backdate_retry_due(store: &Store, run: &str, path: &str, attempt: i32) {
    let mut tx = store.engine_tx().await.expect("tx");
    let row = workflow_steps::get(&mut tx, run, path, attempt)
        .await
        .expect("get step")
        .expect("step exists");
    let mut input = row.input.expect("step input");
    let past = (chrono::Utc::now() - chrono::Duration::seconds(10)).to_rfc3339();
    let due = input
        .get_mut("settlement")
        .and_then(|s| s.get_mut("retry_due_at"))
        .expect("settlement.retry_due_at exists");
    *due = json!(past);
    workflow_steps::set_input(&mut tx, run, path, attempt, &input)
        .await
        .expect("set input");
    sqlx::query(
        "UPDATE workflow_steps SET ended_at = now() - interval '10 seconds' \
         WHERE workflow_run_id = $1 AND step_path = $2 AND attempt = $3",
    )
    .bind(run)
    .bind(path)
    .bind(attempt)
    .execute(&mut *tx)
    .await
    .expect("backdate ended_at");
    tx.commit().await.expect("commit");
}

#[tokio::test]
async fn crash_between_admission_and_phase_c_reattaches_on_attempts_1_and_2() {
    let world = World::new(&[
        ("workflow-runner/job", json!({"ok": true})),
        ("siege/echo", json!({"echoed": true})),
    ])
    .await;
    world.launcher.set_strict_hash(true);
    world.launcher.hold("workflow-runner/job");
    world.launcher.hold("siege/echo");
    world
        .mirror("audit", script_spec("await agent('siege/echo', {})"))
        .await;
    let run = world.start("audit", json!({})).await;
    world.drain(&run, 4).await;
    let runner_task = world.task_of(&run, "script", Duration::from_secs(5)).await;
    let call = ScriptCall::Agent {
        agent: "siege".to_owned(),
        operation: "echo".to_owned(),
        input: json!({"n": 1}),
        endpoint: None,
        timeout: Some("5m".to_owned()),
        model: None,
        reasoning_effort: None,
        retry: Some(daimyo_workflow::ScriptAgentRetry {
            max_attempts: 2,
            backoff: Some(daimyo_types::crd::StepBackoff {
                initial: daimyo_types::crd::Duration::from_secs(1),
                max: daimyo_types::crd::Duration::from_secs(5),
            }),
            retry_on: None,
        }),
    };
    let site = ScriptCallSite {
        phase: ".".to_owned(),
        index: 0,
        key: Some("k".to_owned()),
    };

    // Attempt 1 crashes between start_task commit and Phase C admit.
    world.launcher.fail_next_task_state_once();
    let err = report_call(&world.deps, &runner(&runner_task), &run, &site, &call)
        .await
        .expect_err("simulated crash after admission");
    assert_eq!(err.kind, ProblemKind::Unavailable);
    assert_eq!(
        step_state(&world.store, &run, "./k").await,
        Some(WorkflowStepState::Pending)
    );

    // Replay re-attaches to the same attempt-1 task without duplicating or conflicting on deadline.
    let first = report_call(&world.deps, &runner(&runner_task), &run, &site, &call)
        .await
        .expect("replay attempt 1");
    let task1 = first.task_id.expect("attempt 1 task id");
    assert_eq!(
        world.launcher.starts().len(),
        2,
        "runner + single attempt 1"
    );

    // Verify `running` step event was emitted on admit.
    let mut tx = world.store.engine_tx().await.expect("tx");
    let running_events: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM outbox \
         WHERE event #>> '{data,workflowRunId}' = $1 \
           AND event #>> '{data,stepPath}' = './k' \
           AND event #>> '{data,state}' = 'running'",
    )
    .bind(&run)
    .fetch_one(&mut *tx)
    .await
    .expect("outbox count");
    tx.commit().await.expect("commit");
    assert_eq!(running_events, 1, "admit must emit running step event");

    // Fail attempt 1 with retryable `Start`, then backdate ended_at past backoff.
    world
        .launcher
        .fail_with_reason(&task1, daimyo_types::task::FailureReason::Start, "boom");
    let waiting = poll_call(&world.deps, &runner(&runner_task), &run, "./k")
        .await
        .expect("retryable failure schedules backoff");
    assert!(!waiting.done);
    assert!(waiting.due_at.is_some());
    backdate_retry_due(&world.store, &run, "./k", 1).await;

    // Attempt 2 crashes between start_task commit and Phase C admit, then re-attaches cleanly.
    world.launcher.fail_next_task_state_once();
    let err2 = poll_call(&world.deps, &runner(&runner_task), &run, "./k")
        .await
        .expect_err("simulated crash on attempt 2");
    assert_eq!(err2.kind, ProblemKind::Unavailable);
    let second = poll_call(&world.deps, &runner(&runner_task), &run, "./k")
        .await
        .expect("replay attempt 2");
    let task2 = second.task_id.expect("attempt 2 task id");
    assert_ne!(task1, task2);
    assert_eq!(
        world.launcher.starts().len(),
        3,
        "runner + attempt 1 + single attempt 2"
    );

    world.launcher.complete(&task2, json!({"ok": 2}));
    let finished = poll_call(&world.deps, &runner(&runner_task), &run, "./k")
        .await
        .expect("attempt 2 completes");
    assert!(finished.done);
    assert_eq!(finished.output, Some(json!({"ok": 2})));
}

#[tokio::test]
async fn cancel_during_dispatch_cancels_child_and_reconcile_sweeps_escaped_task() {
    let world = World::new(&[("workflow-runner/job", json!({"ok": true}))]).await;
    world.launcher.hold("workflow-runner/job");
    world.launcher.hold("siege/echo");
    world
        .mirror("audit", script_spec("await agent('siege/echo', {})"))
        .await;
    let run = world.start("audit", json!({})).await;
    world.drain(&run, 4).await;
    let runner_task = world.task_of(&run, "script", Duration::from_secs(5)).await;
    let (entered, proceed) = world.launcher.arm_dispatch_hook();

    let deps = world.deps.clone();
    let principal = runner(&runner_task);
    let run_id = run.clone();
    let report_fut = tokio::spawn(async move {
        report_call(
            &deps,
            &principal,
            &run_id,
            &ScriptCallSite {
                phase: ".".to_owned(),
                index: 0,
                key: Some("c".to_owned()),
            },
            &echo_call(1),
        )
        .await
    });

    entered.notified().await;
    world
        .admission()
        .cancel(&user(), &run)
        .await
        .expect("cancel run while dispatch is in flight");
    proceed.notify_waiters();

    let err = report_fut
        .await
        .expect("join")
        .expect_err("canceled run refuses dispatch");
    assert_eq!(err.kind, ProblemKind::Conflict);
    assert_eq!(err.extra.get("code"), Some(&json!("run-terminal")));
    let admitted_task = world
        .launcher
        .inner
        .lock()
        .expect("lock")
        .by_key
        .get(&format!("{run}/./c/1"))
        .cloned()
        .expect("child was admitted");
    assert!(
        world.launcher.canceled().contains(&admitted_task),
        "Phase C must cancel task admitted during run cancellation"
    );

    // Also verify reconcile_terminal_tasks sweeps an unlinked active task whose
    // trigger.workflow_run_id names the terminal run.
    let escaped = TaskId::generate();
    let mut tx = world.store.engine_tx().await.expect("tx");
    sqlx::query(
        "INSERT INTO tasks (id, org_id, project, agent, operation, revision, state, input, \
             trigger, principal, deadline) \
         VALUES ($1, $2, $3, 'siege', 'echo', 'r1', 'running', '{}', $4, 'user:shdrch', \
             now() + interval '1 hour')",
    )
    .bind(escaped.as_str())
    .bind(ORG)
    .bind(PROJECT)
    .bind(json!({"kind": "workflow", "by": "user:shdrch", "workflow_run_id": run}))
    .execute(&mut *tx)
    .await
    .expect("insert escaped task");
    tx.commit().await.expect("commit");
    world.launcher.inner.lock().expect("lock").tasks.insert(
        escaped.to_string(),
        FakeTask {
            state: TaskState::Running,
            output: Value::Null,
            failure: None,
            failure_reason: None,
        },
    );

    daimyo_workflow::reconcile_terminal_tasks(&world.deps)
        .await
        .expect("reconcile");
    assert!(
        world.launcher.canceled().contains(&escaped.to_string()),
        "reconcile_terminal_tasks must cancel escaped workflow child"
    );
}

#[tokio::test]
async fn two_concurrent_due_polls_admit_only_one_retry_attempt() {
    let world = World::new(&[("workflow-runner/job", json!({"ok": true}))]).await;
    world.launcher.hold("workflow-runner/job");
    world.launcher.hold("siege/echo");
    world
        .mirror("audit", script_spec("await agent('siege/echo', {})"))
        .await;
    let run = world.start("audit", json!({})).await;
    world.drain(&run, 4).await;
    let runner_task = world.task_of(&run, "script", Duration::from_secs(5)).await;
    let call = ScriptCall::Agent {
        agent: "siege".to_owned(),
        operation: "echo".to_owned(),
        input: json!({"n": 1}),
        endpoint: None,
        timeout: None,
        model: None,
        reasoning_effort: None,
        retry: Some(daimyo_workflow::ScriptAgentRetry {
            max_attempts: 2,
            backoff: Some(daimyo_types::crd::StepBackoff {
                initial: daimyo_types::crd::Duration::from_secs(1),
                max: daimyo_types::crd::Duration::from_secs(5),
            }),
            retry_on: None,
        }),
    };
    let first = report_call(
        &world.deps,
        &runner(&runner_task),
        &run,
        &ScriptCallSite {
            phase: ".".to_owned(),
            index: 0,
            key: Some("r".to_owned()),
        },
        &call,
    )
    .await
    .expect("attempt 1");
    let task1 = first.task_id.expect("task 1");
    world
        .launcher
        .fail_with_reason(&task1, daimyo_types::task::FailureReason::Start, "boom");
    let waiting = poll_call(&world.deps, &runner(&runner_task), &run, "./r")
        .await
        .expect("schedule retry");
    assert!(waiting.due_at.is_some());
    backdate_retry_due(&world.store, &run, "./r", 1).await;

    let runner_principal = runner(&runner_task);
    let (a, b) = tokio::join!(
        poll_call(&world.deps, &runner_principal, &run, "./r"),
        poll_call(&world.deps, &runner_principal, &run, "./r"),
    );
    let a = a.expect("poll a");
    let b = b.expect("poll b");
    assert_eq!(a.task_id, b.task_id);
    assert_eq!(
        world.launcher.starts().len(),
        3,
        "runner + attempt 1 + single attempt 2"
    );
}

#[tokio::test]
async fn sleep_poll_leaves_timer_unfired_for_fire_due_timers() {
    let world = World::new(&[("workflow-runner/job", json!({"ok": true}))]).await;
    world.launcher.hold("workflow-runner/job");
    world
        .mirror("audit", script_spec("await sleep('10s')"))
        .await;
    let run = world.start("audit", json!({})).await;
    world.drain(&run, 4).await;
    let runner_task = world.task_of(&run, "script", Duration::from_secs(5)).await;
    let started = report_call(
        &world.deps,
        &runner(&runner_task),
        &run,
        &ScriptCallSite {
            phase: ".".to_owned(),
            index: 0,
            key: None,
        },
        &ScriptCall::Sleep {
            duration: "10s".to_owned(),
        },
    )
    .await
    .expect("start sleep");
    assert!(!started.done);

    elapse(&world.store, &run).await;
    let polled = poll_call(&world.deps, &runner(&runner_task), &run, "./0")
        .await
        .expect("poll due sleep");
    assert!(polled.done);

    let mut tx = world.store.engine_tx().await.expect("tx");
    let fired_at: Option<chrono::DateTime<chrono::Utc>> =
        sqlx::query_scalar("SELECT fired_at FROM timers WHERE target_id = $1")
            .bind(format!("{run}/./0"))
            .fetch_one(&mut *tx)
            .await
            .expect("timer row");
    tx.commit().await.expect("commit");
    assert!(
        fired_at.is_none(),
        "settle_timer must not lock or update timers row"
    );

    let fired = daimyo_workflow::fire_due_timers(&world.deps)
        .await
        .expect("fire due timers");
    assert!(fired >= 1);
}

#[tokio::test]
async fn admission_refusal_is_persisted_and_emits_failed_event() {
    let world = World::new(&[("workflow-runner/job", json!({"ok": true}))]).await;
    world.launcher.hold("workflow-runner/job");
    world.launcher.refuse_budget("siege/echo");
    world
        .mirror("audit", script_spec("await agent('siege/echo', {})"))
        .await;
    let run = world.start("audit", json!({})).await;
    world.drain(&run, 4).await;
    let runner_task = world.task_of(&run, "script", Duration::from_secs(5)).await;
    let site = ScriptCallSite {
        phase: ".".to_owned(),
        index: 0,
        key: Some("b".to_owned()),
    };
    let err1 = report_call(
        &world.deps,
        &runner(&runner_task),
        &run,
        &site,
        &echo_call(1),
    )
    .await
    .expect_err("budget refusal");
    assert_eq!(err1.kind, ProblemKind::BudgetExceeded);
    assert_eq!(
        step_state(&world.store, &run, "./b").await,
        Some(WorkflowStepState::Failed)
    );

    let mut tx = world.store.engine_tx().await.expect("tx");
    let failed_events: i64 = sqlx::query_scalar(
        "SELECT count(*)::bigint FROM outbox \
         WHERE event #>> '{data,workflowRunId}' = $1 \
           AND event #>> '{data,stepPath}' = './b' \
           AND event #>> '{data,state}' = 'failed'",
    )
    .bind(&run)
    .fetch_one(&mut *tx)
    .await
    .expect("outbox count");
    tx.commit().await.expect("commit");
    assert_eq!(failed_events, 1, "persisted refusal must emit failed event");

    // Replenishing budget must not re-execute a previously refused call on replay.
    world.launcher.clear_budget_refusal("siege/echo");
    let err2 = report_call(
        &world.deps,
        &runner(&runner_task),
        &run,
        &site,
        &echo_call(1),
    )
    .await
    .expect_err("replay returns persisted refusal");
    assert_eq!(err2.kind, ProblemKind::BudgetExceeded);
    assert_eq!(
        world.launcher.starts().len(),
        1,
        "runner only; child never started"
    );
}
