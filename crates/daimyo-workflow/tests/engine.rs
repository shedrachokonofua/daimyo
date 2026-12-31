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
use daimyo_events::{NatsConfig, NatsConn, NatsRouter, publish_batch};
use daimyo_store::workflow_runs::WorkflowRunState;
use daimyo_store::workflow_steps::{WorkflowStepRow, WorkflowStepState};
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
use futures::StreamExt;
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
    /// Recorded task starts with full inputs: `(agent, operation, input)`.
    start_inputs: Vec<(String, String, Value)>,
    /// Operations task admission refuses with `invalid-input`.
    refused: Vec<String>,
    /// Tasks canceled through [`TaskLauncher::cancel_task`].
    canceled: Vec<String>,
    /// While set, task admission refuses every new start as over the org's quota (429).
    quota_full: bool,
    /// How many starts quota admission refused.
    quota_refusals: usize,
    /// Recorded keyed session turns: `(principal_sub, key, on_missing, on_closed)`.
    session_turns: Vec<(
        String,
        String,
        daimyo_types::session::SessionMissingPolicy,
        daimyo_types::session::SessionClosedPolicy,
    )>,
    /// Keys that `start_session_turn` should treat as missing.
    missing_session_keys: std::collections::HashSet<String>,
    /// In-memory swarms started by workflow `swarm` steps (SPEC-0005 Stage 3).
    swarms: HashMap<String, FakeSwarm>,
    /// Active keyed swarms: `key -> swarm_id`.
    swarm_by_key: HashMap<String, String>,
    /// Swarm step starts keyed by idempotency key -> `(swarm_id, kickoff_seq)`.
    swarm_by_idem: HashMap<String, (String, i64)>,
    /// Recorded swarm step starts: `(principal_sub, key, prompt, to)`.
    swarm_starts: Vec<(String, Option<String>, String, Vec<String>)>,
    /// Closed swarm keys (for `onClosed: drop` testing).
    closed_swarm_keys: std::collections::HashSet<String>,
    /// Missing swarm keys (for `onMissing: drop` testing).
    missing_swarm_keys: std::collections::HashSet<String>,
    /// Swarm ids closed via `close_swarm_step`.
    closed_swarms: Vec<String>,
    /// Runs whose end asked the engine to close their owned swarms.
    owners_ended: Vec<String>,
}

struct FakeSwarm {
    state: daimyo_types::swarm::SwarmState,
    quiescent: bool,
    seq: i64,
    owner_messages: Vec<Value>,
    items: Vec<Value>,
    settled_spend_usd: f64,
}

struct FakeTask {
    state: TaskState,
    output: Value,
    failure_message: Option<String>,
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
                start_inputs: Vec::new(),
                refused: Vec::new(),
                canceled: Vec::new(),
                quota_full: false,
                quota_refusals: 0,
                session_turns: Vec::new(),
                missing_session_keys: std::collections::HashSet::new(),
                swarms: HashMap::new(),
                swarm_by_key: HashMap::new(),
                swarm_by_idem: HashMap::new(),
                swarm_starts: Vec::new(),
                closed_swarm_keys: std::collections::HashSet::new(),
                missing_swarm_keys: std::collections::HashSet::new(),
                closed_swarms: Vec::new(),
                owners_ended: Vec::new(),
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

    /// Fails a task with the reason its runner recorded.
    fn fail_with(&self, task: &str, message: &str) {
        self.fail(task);
        let mut inner = self.inner.lock().expect("lock");
        if let Some(existing) = inner.tasks.get_mut(task) {
            existing.failure_message = Some(message.to_owned());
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

    fn start_inputs(&self) -> Vec<(String, String, Value)> {
        self.inner.lock().expect("lock").start_inputs.clone()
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

    /// Makes task admission refuse every new start as over the org's quota.
    fn set_quota_full(&self, full: bool) {
        self.inner.lock().expect("lock").quota_full = full;
    }

    /// How many starts quota admission has refused.
    fn quota_refusals(&self) -> usize {
        self.inner.lock().expect("lock").quota_refusals
    }

    fn mark_session_missing(&self, key: &str) {
        self.inner
            .lock()
            .expect("lock")
            .missing_session_keys
            .insert(key.to_owned());
    }

    fn session_turns(
        &self,
    ) -> Vec<(
        String,
        String,
        daimyo_types::session::SessionMissingPolicy,
        daimyo_types::session::SessionClosedPolicy,
    )> {
        self.inner.lock().expect("lock").session_turns.clone()
    }

    fn settle_swarm(
        &self,
        swarm_id: &str,
        owner_messages: Vec<Value>,
        items: Vec<Value>,
        settled_spend_usd: f64,
    ) {
        let mut inner = self.inner.lock().expect("lock");
        if let Some(swarm) = inner.swarms.get_mut(swarm_id) {
            swarm.quiescent = true;
            swarm.owner_messages = owner_messages;
            swarm.items = items;
            swarm.settled_spend_usd = settled_spend_usd;
        }
    }

    fn mark_swarm_key_closed(&self, key: &str) {
        self.inner
            .lock()
            .expect("lock")
            .closed_swarm_keys
            .insert(key.to_owned());
    }

    fn mark_swarm_key_missing(&self, key: &str) {
        self.inner
            .lock()
            .expect("lock")
            .missing_swarm_keys
            .insert(key.to_owned());
    }

    fn swarm_starts(&self) -> Vec<(String, Option<String>, String, Vec<String>)> {
        self.inner.lock().expect("lock").swarm_starts.clone()
    }

    fn closed_swarms(&self) -> Vec<String> {
        self.inner.lock().expect("lock").closed_swarms.clone()
    }
}

#[async_trait]
impl TaskLauncher for FakeLauncher {
    async fn authorize_workflow_lease(
        &self,
        principal: &Principal,
        project: &daimyo_types::ids::ProjectName,
        workflow: &str,
    ) -> Result<(), Problem> {
        if principal.org().as_str() == ORG && project.as_str() == PROJECT && workflow != "forbidden"
        {
            Ok(())
        } else {
            Err(Problem::new(ProblemKind::PolicyDenied))
        }
    }

    async fn authorize_workflow_signal(
        &self,
        principal: &Principal,
        org: &OrgName,
        project: &daimyo_types::ids::ProjectName,
        workflow: &str,
        run_id: &str,
        owner: &str,
    ) -> Result<(), Problem> {
        let decision = permit_workflows().evaluate(&daimyo_authz::AuthzRequest {
            principal: principal.clone(),
            action: daimyo_authz::Action::WorkflowSignal,
            resource: daimyo_authz::Resource::WorkflowRun {
                org: org.clone(),
                project: project.clone(),
                workflow: workflow.into(),
                id: run_id.into(),
                owner: owner.into(),
            },
            context: Default::default(),
        });
        if decision.allowed {
            Ok(())
        } else {
            Err(Problem::new(ProblemKind::PolicyDenied))
        }
    }

    async fn authorize_board(
        &self,
        _principal: &Principal,
        _id: &daimyo_types::ids::SwarmId,
        _write: bool,
    ) -> Result<(), Problem> {
        Ok(())
    }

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
        if inner.quota_full {
            inner.quota_refusals += 1;
            return Err(Problem::new(ProblemKind::QuotaExceeded)
                .with_detail("10 org tasks are active, the limit is 10")
                .with_extra("limit", json!(10))
                .with_extra("scope", json!("org"))
                .with_extra("retry_after", json!(30)));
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
                failure_message: None,
            },
        );
        inner
            .by_key
            .insert(req.idempotency_key.clone(), id.to_string());
        inner
            .starts
            .push(format!("{} {}", req.operation, req.idempotency_key));
        inner.start_inputs.push((
            req.agent.to_string(),
            req.operation.to_string(),
            req.input.clone(),
        ));
        Ok(TaskRef { id })
    }

    async fn start_session_turn(
        &self,
        principal: &Principal,
        req: daimyo_workflow::SessionTurnRequest,
    ) -> Result<daimyo_workflow::SessionTurnOutcome, Problem> {
        let mut inner = self.inner.lock().expect("lock");
        inner.session_turns.push((
            principal.sub(),
            req.key.clone(),
            req.on_missing,
            req.on_closed,
        ));
        if req.on_missing == daimyo_types::session::SessionMissingPolicy::Drop
            && inner.missing_session_keys.contains(&req.key)
        {
            return Ok(daimyo_workflow::SessionTurnOutcome::Dropped {
                reason: "missing".to_owned(),
            });
        }
        let id = TaskId::generate();
        let script_key = format!("{}/{}", req.agent, req.operation);
        let output = inner
            .scripts
            .get(&script_key)
            .cloned()
            .unwrap_or_else(|| json!({"ok": true}));
        inner.tasks.insert(
            id.to_string(),
            FakeTask {
                state: TaskState::Succeeded,
                output,
                failure_message: None,
            },
        );
        inner
            .starts
            .push(format!("session:{} {}", req.key, req.idempotency_key));
        Ok(daimyo_workflow::SessionTurnOutcome::Started(TaskRef { id }))
    }

    async fn task_state(&self, task: &TaskId) -> Result<daimyo_workflow::TaskSnapshot, Problem> {
        let inner = self.inner.lock().expect("lock");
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
            failure_message: existing.failure_message.clone(),
            failure_reason: None,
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

    async fn start_swarm_step(
        &self,
        principal: &Principal,
        req: daimyo_workflow::StartSwarmStepRequest,
    ) -> Result<daimyo_workflow::SwarmStepStartOutcome, Problem> {
        let mut inner = self.inner.lock().expect("lock");
        if let Some((existing_id, seq)) = inner.swarm_by_idem.get(&req.idempotency_key) {
            return Ok(daimyo_workflow::SwarmStepStartOutcome::Started(
                daimyo_workflow::SwarmStepRef {
                    swarm_id: existing_id.parse().expect("swarm id"),
                    kickoff_seq: *seq,
                },
            ));
        }
        inner.swarm_starts.push((
            principal.sub(),
            req.key.clone(),
            req.prompt.clone(),
            req.to.clone(),
        ));
        if let Some(key) = &req.key {
            if req.on_closed == daimyo_types::session::SessionClosedPolicy::Drop
                && inner.closed_swarm_keys.contains(key)
            {
                return Ok(daimyo_workflow::SwarmStepStartOutcome::Dropped {
                    reason: "closed".to_owned(),
                });
            }
            if req.on_missing == daimyo_types::session::SessionMissingPolicy::Drop
                && inner.missing_swarm_keys.contains(key)
            {
                return Ok(daimyo_workflow::SwarmStepStartOutcome::Dropped {
                    reason: "missing".to_owned(),
                });
            }
            if let Some(existing_id) = inner.swarm_by_key.get(key).cloned()
                && let Some(existing) = inner.swarms.get_mut(&existing_id)
                && existing.state == daimyo_types::swarm::SwarmState::Open
            {
                if !existing.quiescent {
                    match req.on_busy {
                        daimyo_types::session::SwarmBusyPolicy::Queue => {
                            return Ok(daimyo_workflow::SwarmStepStartOutcome::Busy {
                                swarm_id: existing_id.parse().expect("swarm id"),
                            });
                        }
                        daimyo_types::session::SwarmBusyPolicy::Drop => {
                            return Ok(daimyo_workflow::SwarmStepStartOutcome::Dropped {
                                reason: "busy".to_owned(),
                            });
                        }
                        daimyo_types::session::SwarmBusyPolicy::Inject => {}
                    }
                }
                existing.quiescent = false;
                existing.seq += 1;
                let kickoff_seq = existing.seq;
                inner
                    .swarm_by_idem
                    .insert(req.idempotency_key, (existing_id.clone(), kickoff_seq));
                return Ok(daimyo_workflow::SwarmStepStartOutcome::Started(
                    daimyo_workflow::SwarmStepRef {
                        swarm_id: existing_id.parse().expect("swarm id"),
                        kickoff_seq,
                    },
                ));
            }
        }
        let swarm_id = daimyo_types::ids::SwarmId::generate();
        let kickoff_seq = 2;
        if let Some(key) = &req.key {
            inner.swarm_by_key.insert(key.clone(), swarm_id.to_string());
        }
        inner.swarms.insert(
            swarm_id.to_string(),
            FakeSwarm {
                state: daimyo_types::swarm::SwarmState::Open,
                quiescent: false,
                seq: kickoff_seq,
                owner_messages: Vec::new(),
                items: Vec::new(),
                settled_spend_usd: 0.0,
            },
        );
        inner
            .swarm_by_idem
            .insert(req.idempotency_key, (swarm_id.to_string(), kickoff_seq));
        Ok(daimyo_workflow::SwarmStepStartOutcome::Started(
            daimyo_workflow::SwarmStepRef {
                swarm_id,
                kickoff_seq,
            },
        ))
    }

    async fn swarm_step_state(
        &self,
        swarm: &daimyo_types::ids::SwarmId,
        kickoff_seq: i64,
    ) -> Result<daimyo_workflow::SwarmStepSnapshot, Problem> {
        let inner = self.inner.lock().expect("lock");
        let existing = inner
            .swarms
            .get(swarm.as_str())
            .ok_or_else(|| Problem::new(ProblemKind::NotFound))?;
        let owner_messages = existing
            .owner_messages
            .iter()
            .filter(|msg| {
                msg.get("seq")
                    .and_then(Value::as_i64)
                    .is_none_or(|seq| seq > kickoff_seq)
            })
            .cloned()
            .collect();
        Ok(daimyo_workflow::SwarmStepSnapshot {
            state: existing.state,
            quiescent: existing.quiescent,
            owner_messages,
            items: existing.items.clone(),
            settled_spend_usd: existing.settled_spend_usd,
        })
    }

    async fn close_swarm_step(
        &self,
        _principal: &Principal,
        swarm: &daimyo_types::ids::SwarmId,
    ) -> Result<(), Problem> {
        let mut inner = self.inner.lock().expect("lock");
        if let Some(existing) = inner.swarms.get_mut(swarm.as_str()) {
            existing.state = daimyo_types::swarm::SwarmState::Closed;
        }
        inner.closed_swarms.push(swarm.to_string());
        Ok(())
    }

    async fn close_owned_swarms(&self, run: &str) -> Result<(), Problem> {
        self.inner
            .lock()
            .expect("lock")
            .owners_ended
            .push(run.to_owned());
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
            "gitlab-signal",
            r#"permit(principal is Service, action == Action::"workflow::signal",
            resource in Workflow::"cicada-intent") when { principal.sub like "trigger:ext.gitlab.*" };"#,
        ),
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

fn spec(steps: Value) -> Value {
    json!({
        "project": PROJECT,
        "input": {"schema": {"type": "object"}},
        "steps": steps,
    })
}

#[tokio::test]
async fn start_refuses_not_ready_generation_and_accepts_ready_generation() {
    let world = World::new(&[]).await;
    let workflow = spec(json!([agent("first", "plan", "input")]));
    let reason = "workflow shape is invalid: script source is empty";
    let mut tx = world.store.engine_tx().await.unwrap();
    workflows::upsert_with_readiness(
        &mut tx,
        ORG,
        PROJECT,
        "not-ready",
        &workflow,
        2,
        Some(reason),
    )
    .await
    .unwrap();
    // A late reconciliation of the old valid generation must not reopen admission.
    assert!(
        !workflows::upsert(&mut tx, ORG, PROJECT, "not-ready", &workflow, 1)
            .await
            .unwrap()
    );
    tx.commit().await.unwrap();
    let request = || StartWorkflow {
        org: ORG.parse().unwrap(),
        project: PROJECT.parse().unwrap(),
        workflow: "not-ready".to_owned(),
        input: json!({}),
        idempotency_key: None,
        trigger: TriggerInfo::new(TriggerKind::Api, "user:shdrch"),
    };
    let problem = world
        .admission()
        .start(&user(), request())
        .await
        .unwrap_err();
    assert_eq!(problem.status(), 409);
    assert_eq!(
        problem.detail.as_deref(),
        Some(format!("workflow not-ready is not ready: {reason}").as_str())
    );
    let mut tx = world.store.engine_tx().await.unwrap();
    workflows::upsert(&mut tx, ORG, PROJECT, "not-ready", &workflow, 3)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let run = world.admission().start(&user(), request()).await.unwrap();
    assert_eq!(run.state, "pending");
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

/// The latest attempt of the step at `path`.
async fn step_row(store: &Store, wfrun: &str, path: &str) -> WorkflowStepRow {
    let mut tx = store.engine_tx().await.expect("tx");
    workflow_steps::list_by_run(&mut tx, wfrun)
        .await
        .expect("steps")
        .into_iter()
        .filter(|row| row.step_path == path)
        .max_by_key(|row| row.attempt)
        .unwrap_or_else(|| panic!("no step {path}"))
}

async fn run_row(store: &Store, id: &str) -> workflow_runs::WorkflowRunRow {
    let mut tx = store.engine_tx().await.expect("tx");
    workflow_runs::get(&mut tx, id)
        .await
        .expect("get")
        .expect("row")
}

/// Step paths of `wfrun` that have a timer due exactly `seconds` after the
/// step started: the durable form of a step `timeout`.
async fn timeout_timers(store: &Store, wfrun: &str, seconds: f64) -> Vec<String> {
    let mut tx = store.engine_tx().await.expect("tx");
    sqlx::query_scalar(
        "SELECT s.step_path FROM timers t JOIN workflow_steps s \
           ON t.target_id = s.workflow_run_id || '/' || s.step_path \
         WHERE s.workflow_run_id = $1 AND t.fired_at IS NULL \
           AND t.due_at = s.started_at + make_interval(secs => $2) \
         ORDER BY s.step_path",
    )
    .bind(wfrun)
    .bind(seconds)
    .fetch_all(&mut *tx)
    .await
    .expect("timers")
}

/// Lets a run's step timeouts pass: running steps started an hour ago and
/// its timers are due. The advance flag is cleared, so only a fired timer
/// can wake the run again.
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

async fn open_waits(store: &Store, wfrun: &str) -> i64 {
    let mut tx = store.engine_tx().await.expect("tx");
    sqlx::query_scalar(
        "SELECT count(*) FROM event_waits WHERE workflow_run_id = $1 AND matched_at IS NULL",
    )
    .bind(wfrun)
    .fetch_one(&mut *tx)
    .await
    .expect("waits")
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
async fn approval_resolve_audit_records_decision_note_and_resolver() {
    let world = World::new(&[]).await;
    world
        .mirror(
            "triage",
            spec(json!([{
                "id": "review",
                "approval": {
                    "title": "'review'",
                    "assignees": ["user:shdrch"],
                    "form": {"type": "object"},
                    "decisions": ["accept", "reject"]
                }
            }])),
        )
        .await;
    for note in ["refused".to_owned(), "\u{00e9}".repeat(300)] {
        let id = world.start("triage", json!({})).await;
        daimyo_workflow::advance_until_idle(&world.deps, &id)
            .await
            .unwrap();
        let approval_id = step_row(&world.store, &id, "steps.review")
            .await
            .approval_id
            .unwrap();
        world
            .approvals()
            .resolve_with_note(
                &user(),
                &approval_id,
                Resolution {
                    decision: "reject".to_owned(),
                    values: json!({}),
                },
                Some(note.clone()),
            )
            .await
            .unwrap();
        let mut conn = world.store.engine_conn().await.unwrap();
        let detail: Value = sqlx::query_scalar(
            "SELECT detail FROM audit WHERE action = 'approval::resolve' AND resource LIKE $1 ORDER BY id DESC LIMIT 1"
        ).bind(format!("%{approval_id}")).fetch_one(&mut *conn).await.unwrap();
        assert_eq!(detail["decision"], "reject");
        assert_eq!(detail["resolver"], user().sub());
        assert_eq!(detail["note"], note.chars().take(256).collect::<String>());
    }
}

#[tokio::test]
async fn workflow_approval_expiry_and_owner_cancel_are_audited_once() {
    let world = World::new(&[]).await;
    world
        .mirror(
            "audit-review",
            spec(json!([{
                "id": "review",
                "approval": {
                    "title": "'review'",
                    "assignees": ["user:shdrch"],
                    "form": {"type": "object"},
                    "decisions": ["accept"]
                }
            }])),
        )
        .await;
    for (cause, action) in [
        ("expired", "approval::expire"),
        ("canceled", "approval::cancel"),
    ] {
        let run = world.start("audit-review", json!({})).await;
        daimyo_workflow::advance_until_idle(&world.deps, &run)
            .await
            .expect("open approval");
        let approval = step_row(&world.store, &run, "steps.review")
            .await
            .approval_id
            .expect("approval");
        if cause == "expired" {
            let mut conn = world.store.engine_conn().await.expect("conn");
            sqlx::query(
                "UPDATE approvals SET expires_at = now() - interval '1 second' WHERE id = $1",
            )
            .bind(&approval)
            .execute(&mut *conn)
            .await
            .expect("elapse approval deadline");
        } else {
            world
                .admission()
                .cancel(&user(), &run)
                .await
                .expect("cancel owner");
        }
        for _ in 0..2 {
            daimyo_workflow::advance_until_idle(&world.deps, &run)
                .await
                .expect("reconcile");
        }
        let mut conn = world.store.engine_conn().await.expect("conn");
        let rows: Vec<(String, Value)> = sqlx::query_as(
            "SELECT action, detail FROM audit WHERE detail->>'approvalId' = $1 AND action IN ('approval::expire', 'approval::cancel')",
        )
        .bind(&approval)
        .fetch_all(&mut *conn)
        .await
        .expect("audit rows");
        assert_eq!(rows.len(), 1, "one audit per terminal transition");
        assert_eq!(rows[0].0, action);
        assert_eq!(rows[0].1["cause"], cause);
        assert_eq!(rows[0].1["workflowRunId"], run);
        if cause == "expired" {
            assert!(rows[0].1["expiresAt"].is_string());
        }
        let row = daimyo_store::approvals::get(&mut conn, &approval)
            .await
            .expect("get approval")
            .expect("approval");
        assert_eq!(row.state.to_string(), cause);
    }
}

#[tokio::test]
async fn tool_approval_sweep_expiry_and_owner_cancel_are_audited_once() {
    let world = World::new(&[]).await;
    let mut owners = Vec::new();
    let mut tx = world.store.engine_tx().await.expect("tx");
    for (cause, state, deadline) in [
        (
            "expired",
            TaskState::Running,
            chrono::Utc::now() - chrono::Duration::hours(1),
        ),
        (
            "canceled",
            TaskState::Succeeded,
            chrono::Utc::now() + chrono::Duration::hours(1),
        ),
    ] {
        let task = TaskId::generate();
        let approval = ulid::Ulid::generate().to_string();
        daimyo_store::tasks::insert(
            &mut tx,
            &daimyo_store::tasks::NewTask {
                id: task.clone(),
                org: ORG.parse().unwrap(),
                project: PROJECT.parse().unwrap(),
                agent: "siege".parse().unwrap(),
                operation: "review".parse().unwrap(),
                revision: "r-1".parse().unwrap(),
                state,
                input: json!({}),
                trigger: json!({"kind": "api", "by": "user:shdrch"}),
                principal: "user:shdrch".to_owned(),
                act: None,
                deadline: chrono::Utc::now() + chrono::Duration::hours(1),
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
            },
        )
        .await
        .expect("task");
        daimyo_store::approvals::insert_tool(
            &mut tx,
            &daimyo_store::approvals::NewToolApproval {
                id: approval.clone(),
                org: ORG.to_owned(),
                project: PROJECT.to_owned(),
                task_id: task.to_string(),
                session_id: None,
                server: None,
                tool: "read".to_owned(),
                arguments: json!({}),
                title: "Review read".to_owned(),
                assignees: vec!["user:shdrch".to_owned()],
                decisions: vec!["allow_once".to_owned(), "deny".to_owned()],
                expires_at: deadline,
                job_id: None,
                job_generation: None,
            },
        )
        .await
        .expect("tool approval");
        owners.push((approval, task, cause));
    }
    tx.commit().await.expect("commit");
    let swept = world
        .approvals()
        .sweep_tool_approvals()
        .await
        .expect("sweep");
    assert_eq!(swept.expired, 1);
    assert_eq!(swept.canceled, 1);
    let swept = world
        .approvals()
        .sweep_tool_approvals()
        .await
        .expect("repeat sweep");
    assert_eq!(swept.expired, 0);
    assert_eq!(swept.canceled, 0);
    let mut conn = world.store.engine_conn().await.expect("conn");
    for (approval, task, cause) in owners {
        let rows: Vec<(String, Value)> = sqlx::query_as(
            "SELECT action, detail FROM audit WHERE detail->>'approvalId' = $1 AND action IN ('approval::expire', 'approval::cancel')",
        )
        .bind(&approval)
        .fetch_all(&mut *conn)
        .await
        .expect("audit rows");
        assert_eq!(rows.len(), 1, "one audit per terminal transition");
        assert_eq!(
            rows[0].0,
            if cause == "expired" {
                "approval::expire"
            } else {
                "approval::cancel"
            }
        );
        assert_eq!(rows[0].1["cause"], cause);
        assert_eq!(rows[0].1["taskId"], task.to_string());
        assert!(rows[0].1["expiresAt"].is_string());
        let row = daimyo_store::approvals::get(&mut conn, &approval)
            .await
            .expect("get approval")
            .expect("approval");
        assert_eq!(row.state.to_string(), cause);
    }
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
    // §12.1: the approval's events (open, then resolved) carry its own
    // per-approval sequence.
    let mut tx = world.store.engine_tx().await.expect("tx");
    let rows = outbox::fetch_unpublished(&mut tx, 1000)
        .await
        .expect("outbox");
    drop(tx);
    let approval_events: Vec<(String, i64)> = rows
        .iter()
        .filter(|row| row.subject.ends_with(&format!(".approvals.{approval_id}")))
        .map(|row| {
            (
                row.event["data"]["state"].as_str().unwrap_or("").to_owned(),
                row.event["sequence"].as_i64().expect("sequence"),
            )
        })
        .collect();
    assert_eq!(
        approval_events,
        vec![("open".to_owned(), 1), ("resolved".to_owned(), 2)]
    );
    // §12.1: the envelope `subject` is the approval's resource path.
    for row in rows
        .iter()
        .filter(|row| row.subject.ends_with(&format!(".approvals.{approval_id}")))
    {
        assert_eq!(row.event["subject"], format!("approvals/{approval_id}"));
    }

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
    // The step's output is the event itself (§11.1).
    let output = step_output(&world.store, &id, "steps.deployed")
        .await
        .expect("output");
    assert_eq!(output["id"], json!(event.id));
    assert_eq!(output["subject"], json!("daimyo.seven30.ext.ci"));
    assert_eq!(output["data"], json!({"status": "ok"}));
    assert_eq!(output["time"], serde_json::to_value(event.time).unwrap());
    let state = world.drain(&id, 4).await;
    assert_eq!(state, WorkflowRunState::Succeeded);
}

#[tokio::test]
async fn a_failing_wait_filter_does_not_block_other_waits() {
    let world = World::new(&[]).await;
    let waiting = |filter: &str| {
        spec(json!([{
            "id": "deployed",
            "waitEvent": {"subject": "daimyo.seven30.ext.ci", "filter": filter}
        }]))
    };
    world
        .mirror("strict", waiting("event.data.other == 1"))
        .await;
    world
        .mirror("loose", waiting("event.data.status == \"ok\""))
        .await;
    // `strict` waits first, so its filter is evaluated first.
    let strict = world.start("strict", json!({})).await;
    daimyo_workflow::advance_until_idle(&world.deps, &strict)
        .await
        .expect("strict waiting");
    let loose = world.start("loose", json!({})).await;
    daimyo_workflow::advance_until_idle(&world.deps, &loose)
        .await
        .expect("loose waiting");
    let event = |data: Value| {
        CloudEvent::new(
            "/orgs/seven30/projects/siege",
            "daimyo.seven30.ext.ci",
            "daimyo.ext.v1",
            1,
            data,
        )
    };
    // `event.data.other` is missing: the strict filter errors, which is no
    // match for it and no obstacle for the loose wait.
    let matched = world
        .engine()
        .on_event(
            &ORG.parse().unwrap(),
            "daimyo.seven30.ext.ci",
            &event(json!({"status": "ok"})),
        )
        .await
        .expect("a filter error is not an on_event error");
    assert_eq!(matched, 1);
    assert_eq!(world.drain(&loose, 4).await, WorkflowRunState::Succeeded);
    assert_eq!(
        step_state(&world.store, &strict, "steps.deployed").await,
        Some(WorkflowStepState::Running)
    );
    assert_eq!(open_waits(&world.store, &strict).await, 1);
    let matched = world
        .engine()
        .on_event(
            &ORG.parse().unwrap(),
            "daimyo.seven30.ext.ci",
            &event(json!({"status": "ok", "other": 1})),
        )
        .await
        .expect("match");
    assert_eq!(matched, 1);
    assert_eq!(world.drain(&strict, 4).await, WorkflowRunState::Succeeded);
}

#[tokio::test]
async fn canceling_a_run_cancels_its_step_tasks_and_child_runs() {
    let world = World::new(&[]).await;
    world.launcher.hold("siege/slow");
    world
        .mirror("child", spec(json!([agent("deep", "slow", "{}")])))
        .await;
    world
        .mirror(
            "parent",
            spec(json!([{
                "id": "both",
                "parallel": {"branches": [
                    [agent("work", "slow", "{}")],
                    [{"id": "sub", "workflow": {"workflow": "child"}}]
                ]}
            }])),
        )
        .await;
    let id = world.start("parent", json!({})).await;
    daimyo_workflow::advance_until_idle(&world.deps, &id)
        .await
        .expect("parent started");
    let sub = step_row(&world.store, &id, "steps.both.parallel.branches[1].sub").await;
    let child = sub.input.expect("input")["child"]
        .as_str()
        .expect("child id")
        .to_owned();
    daimyo_workflow::advance_until_idle(&world.deps, &child)
        .await
        .expect("child started");
    let work = step_row(&world.store, &id, "steps.both.parallel.branches[0].work")
        .await
        .task_id
        .expect("work task");
    let deep = step_row(&world.store, &child, "steps.deep")
        .await
        .task_id
        .expect("deep task");
    assert_eq!(world.launcher.state(&work), TaskState::Running);
    assert_eq!(world.launcher.state(&deep), TaskState::Running);

    let view = world
        .admission()
        .cancel(&user(), &id)
        .await
        .expect("cancel");
    assert_eq!(view.state, "canceled");
    assert_eq!(world.launcher.state(&work), TaskState::Canceled);
    assert_eq!(world.launcher.state(&deep), TaskState::Canceled);
    let mut canceled = world.launcher.canceled();
    canceled.sort();
    let mut expected = vec![work, deep];
    expected.sort();
    assert_eq!(canceled, expected, "each task is canceled once");
    for (run, path) in [
        (&id, "steps.both.parallel.branches[0].work"),
        (&id, "steps.both.parallel.branches[1].sub"),
        (&child, "steps.deep"),
    ] {
        let row = step_row(&world.store, run, path).await;
        assert_eq!(row.state, WorkflowStepState::Canceled, "{path}");
        assert_eq!(row.error.as_deref(), Some("canceled"), "{path}");
    }
    assert_eq!(
        run_row(&world.store, &child).await.state,
        WorkflowRunState::Canceled
    );
}

#[tokio::test]
async fn an_approval_timeout_is_a_timer_that_expires_it_and_runs_on_failure() {
    let world = World::new(&[]).await;
    world
        .mirror(
            "expiring",
            spec(json!([
                {
                    "id": "review",
                    "timeout": "30s",
                    "approval": {
                        "title": "\"review\"",
                        "assignees": ["user:nobody"],
                        "form": {"type": "object"},
                        "decisions": ["accept"]
                    },
                    "onFailure": {"id": "fallback", "timer": {"until": "\"2000-01-01T00:00:00Z\""}}
                },
                {
                    "id": "after",
                    "condition": "steps.review.state == \"failed\"",
                    "then": [{"id": "noted", "timer": {"until": "\"2000-01-01T00:00:00Z\""}}]
                }
            ])),
        )
        .await;
    let id = world.start("expiring", json!({})).await;
    daimyo_workflow::advance_until_idle(&world.deps, &id)
        .await
        .expect("approval open");
    assert_eq!(
        timeout_timers(&world.store, &id, 30.0).await,
        vec!["steps.review".to_owned()]
    );
    let approval = step_row(&world.store, &id, "steps.review")
        .await
        .approval_id
        .expect("approval");

    elapse(&world.store, &id).await;
    let fired = daimyo_workflow::fire_due_timers(&world.deps)
        .await
        .expect("fire");
    assert_eq!(fired, 1);
    assert!(
        run_row(&world.store, &id).await.needs_advance,
        "the fired timer wakes the run"
    );
    assert_eq!(world.drain(&id, 6).await, WorkflowRunState::Succeeded);
    let review = step_row(&world.store, &id, "steps.review").await;
    assert_eq!(review.state, WorkflowStepState::Failed);
    assert_eq!(review.error.as_deref(), Some("expired"));
    let mut tx = world.store.engine_tx().await.expect("tx");
    let approval = daimyo_store::approvals::get(&mut tx, &approval)
        .await
        .expect("get")
        .expect("approval");
    drop(tx);
    assert_eq!(
        approval.state,
        daimyo_store::approvals::ApprovalState::Expired
    );
    let mut conn = world.store.engine_conn().await.expect("conn");
    let details: Vec<Value> = sqlx::query_scalar(
        "SELECT detail FROM audit WHERE action = 'approval::expire' AND detail->>'approvalId' = $1",
    )
    .bind(&approval.id)
    .fetch_all(&mut *conn)
    .await
    .expect("expiry audits");
    assert_eq!(details.len(), 1);
    assert_eq!(details[0]["cause"], "expired");
    assert_eq!(details[0]["workflowRunId"], id);
    drop(conn);
    assert_eq!(
        step_state(&world.store, &id, "steps.review.onFailure.fallback").await,
        Some(WorkflowStepState::Succeeded)
    );
    assert_eq!(
        step_state(&world.store, &id, "steps.after.then.noted").await,
        Some(WorkflowStepState::Succeeded)
    );
}

#[tokio::test]
async fn agent_and_wait_timeouts_are_timers_that_stop_the_step() {
    let world = World::new(&[]).await;
    world.launcher.hold("siege/slow");
    world
        .mirror(
            "stalled",
            spec(json!([{
                "id": "both",
                "parallel": {"branches": [
                    [{
                        "id": "work",
                        "timeout": "30s",
                        "agent": {"agent": "siege", "operation": "slow", "input": "{}"}
                    }],
                    [{
                        "id": "deployed",
                        "timeout": "30s",
                        "waitEvent": {"subject": "daimyo.seven30.ext.ci"}
                    }]
                ]}
            }])),
        )
        .await;
    let id = world.start("stalled", json!({})).await;
    daimyo_workflow::advance_until_idle(&world.deps, &id)
        .await
        .expect("started");
    assert_eq!(
        timeout_timers(&world.store, &id, 30.0).await,
        vec![
            "steps.both.parallel.branches[0].work".to_owned(),
            "steps.both.parallel.branches[1].deployed".to_owned(),
        ]
    );
    let task = step_row(&world.store, &id, "steps.both.parallel.branches[0].work")
        .await
        .task_id
        .expect("task");

    elapse(&world.store, &id).await;
    let fired = daimyo_workflow::fire_due_timers(&world.deps)
        .await
        .expect("fire");
    assert_eq!(fired, 2);
    assert!(run_row(&world.store, &id).await.needs_advance);
    assert_eq!(world.drain(&id, 6).await, WorkflowRunState::Failed);
    for path in [
        "steps.both.parallel.branches[0].work",
        "steps.both.parallel.branches[1].deployed",
    ] {
        let row = step_row(&world.store, &id, path).await;
        assert_eq!(row.state, WorkflowStepState::Failed, "{path}");
        assert_eq!(row.error.as_deref(), Some("timeout"), "{path}");
    }
    assert_eq!(world.launcher.state(&task), TaskState::Canceled);
    assert_eq!(open_waits(&world.store, &id).await, 0);
}

#[tokio::test]
async fn a_cel_error_in_a_step_input_fails_the_step_and_runs_on_failure() {
    let world = World::new(&[
        ("siege/cleanup", json!({"cleaned": true})),
        ("siege/after", json!({"ok": true})),
    ])
    .await;
    world
        .mirror(
            "broken-input",
            spec(json!([
                {
                    "id": "work",
                    "agent": {"agent": "siege", "operation": "boom", "input": "{\"text\": input.missing.field}"},
                    "onFailure": {"id": "undo", "agent": {"agent": "siege", "operation": "cleanup", "input": "{}"}}
                },
                agent("after", "after", "{\"state\": steps.work.state}")
            ])),
        )
        .await;
    let id = world.start("broken-input", json!({})).await;
    assert_eq!(world.drain(&id, 6).await, WorkflowRunState::Succeeded);
    let work = step_row(&world.store, &id, "steps.work").await;
    assert_eq!(work.state, WorkflowStepState::Failed);
    let error = work.error.expect("error");
    assert!(
        error.contains("missing"),
        "error names the CEL failure: {error}"
    );
    assert!(
        !world
            .launcher
            .starts()
            .iter()
            .any(|start| start.starts_with("boom ")),
        "no task starts for a step whose input did not evaluate"
    );
    assert_eq!(
        step_state(&world.store, &id, "steps.work.onFailure.undo").await,
        Some(WorkflowStepState::Succeeded)
    );
    assert_eq!(
        step_row(&world.store, &id, "steps.after").await.input,
        Some(json!({"state": "failed"}))
    );
}

#[tokio::test]
async fn an_admission_refusal_fails_the_step_after_its_retries() {
    let world = World::new(&[]).await;
    world.launcher.refuse("siege/strict");
    world
        .mirror(
            "refused",
            spec(json!([{
                "id": "work",
                "agent": {"agent": "siege", "operation": "strict", "input": "{\"text\": 5}"},
                "retry": {"maxAttempts": 2, "backoff": {"initial": "1h", "max": "1h"}}
            }])),
        )
        .await;
    let id = world.start("refused", json!({})).await;
    daimyo_workflow::advance_until_idle(&world.deps, &id)
        .await
        .expect("first attempt");
    let first = step_row(&world.store, &id, "steps.work").await;
    assert_eq!(first.attempt, 1);
    assert_eq!(first.state, WorkflowStepState::Failed);
    assert_eq!(
        first.error.as_deref(),
        Some("input does not match the schema of strict")
    );
    // Let the backoff pass; the retry is refused the same way.
    let mut tx = world.store.engine_tx().await.expect("tx");
    sqlx::query(
        "UPDATE workflow_steps SET ended_at = now() - interval '2 hours' WHERE workflow_run_id = $1",
    )
    .bind(&id)
    .execute(&mut *tx)
    .await
    .expect("rewind");
    tx.commit().await.expect("commit");
    assert_eq!(world.drain(&id, 6).await, WorkflowRunState::Failed);
    let second = step_row(&world.store, &id, "steps.work").await;
    assert_eq!(second.attempt, 2);
    assert_eq!(second.state, WorkflowStepState::Failed);
    assert_eq!(
        run_row(&world.store, &id).await.failure.as_deref(),
        Some("steps.work: input does not match the schema of strict")
    );
}

#[tokio::test]
async fn a_quota_refusal_keeps_the_agent_step_pending_until_capacity_frees() {
    let world = World::new(&[("siege/attack", json!({"findings": []}))]).await;
    world.launcher.set_quota_full(true);
    world
        .mirror("quota", spec(json!([agent("work", "attack", "{}")])))
        .await;
    let id = world.start("quota", json!({})).await;
    daimyo_workflow::advance_until_idle(&world.deps, &id)
        .await
        .expect("first advance");
    // The refusal waits as a pending step: the run keeps running, the error is recorded.
    let first = step_row(&world.store, &id, "steps.work").await;
    assert_eq!(first.state, WorkflowStepState::Pending);
    assert_eq!(
        first.error.as_deref(),
        Some("10 org tasks are active, the limit is 10")
    );
    assert_eq!(world.launcher.quota_refusals(), 1);
    assert_eq!(
        run_row(&world.store, &id).await.state,
        WorkflowRunState::Running
    );

    // Backoff has not elapsed: another advance does not ask admission again.
    daimyo_workflow::advance_until_idle(&world.deps, &id)
        .await
        .expect("advance before backoff");
    assert_eq!(world.launcher.quota_refusals(), 1);

    // The backoff passes while capacity is still full: refused again, still pending.
    elapse(&world.store, &id).await;
    assert_eq!(world.drain(&id, 2).await, WorkflowRunState::Running);
    assert_eq!(world.launcher.quota_refusals(), 2);
    assert_eq!(
        step_row(&world.store, &id, "steps.work").await.state,
        WorkflowStepState::Pending
    );

    // Capacity frees and the backoff passes: the step starts and the run succeeds.
    world.launcher.set_quota_full(false);
    elapse(&world.store, &id).await;
    assert_eq!(world.drain(&id, 6).await, WorkflowRunState::Succeeded);
    assert_eq!(
        step_state(&world.store, &id, "steps.work").await,
        Some(WorkflowStepState::Succeeded)
    );
    assert_eq!(world.launcher.starts().len(), 1);
}

#[tokio::test]
async fn a_quota_deferred_step_ends_with_the_run_deadline() {
    let world = World::new(&[]).await;
    world.launcher.set_quota_full(true);
    world
        .mirror(
            "quota-deadline",
            spec(json!([agent("work", "attack", "{}")])),
        )
        .await;
    let id = world.start("quota-deadline", json!({})).await;
    daimyo_workflow::advance_until_idle(&world.deps, &id)
        .await
        .expect("first advance");
    assert_eq!(
        step_state(&world.store, &id, "steps.work").await,
        Some(WorkflowStepState::Pending)
    );
    // The run's deadline passes while the step waits: the run times out and the step is canceled.
    let mut tx = world.store.engine_tx().await.expect("tx");
    sqlx::query("UPDATE workflow_runs SET deadline = now() - interval '1 second' WHERE id = $1")
        .bind(&id)
        .execute(&mut *tx)
        .await
        .expect("deadline");
    tx.commit().await.expect("commit");
    assert_eq!(world.drain(&id, 4).await, WorkflowRunState::TimedOut);
    assert_eq!(
        step_state(&world.store, &id, "steps.work").await,
        Some(WorkflowStepState::Canceled)
    );
    assert_eq!(world.launcher.quota_refusals(), 1);
}

#[tokio::test]
async fn a_cel_error_in_a_condition_fails_the_run() {
    let world = World::new(&[]).await;
    world
        .mirror(
            "broken-condition",
            spec(json!([{
                "id": "gate",
                "condition": "input.missing.field == 1",
                "then": [{"id": "never", "timer": {"until": "\"2000-01-01T00:00:00Z\""}}]
            }])),
        )
        .await;
    let id = world.start("broken-condition", json!({})).await;
    assert_eq!(world.drain(&id, 4).await, WorkflowRunState::Failed);
    let failure = run_row(&world.store, &id).await.failure.expect("failure");
    assert!(failure.starts_with("steps.gate: "), "{failure}");
    assert!(failure.contains("missing"), "{failure}");
}

#[tokio::test]
async fn later_steps_see_steps_after_a_compensated_failure() {
    let world = World::new(&[
        ("siege/cleanup", json!({"cleaned": true})),
        ("siege/note", json!({"noted": true})),
    ])
    .await;
    world.launcher.hold("siege/boom");
    world
        .mirror(
            "compensated-then-branch",
            spec(json!([
                {
                    "id": "work",
                    "agent": {"agent": "siege", "operation": "boom", "input": "{}"},
                    "onFailure": {"id": "undo", "agent": {"agent": "siege", "operation": "cleanup", "input": "{}"}}
                },
                {
                    "id": "after",
                    "condition": "steps.work.state == \"failed\"",
                    "then": [agent("note", "note", "{}")]
                }
            ])),
        )
        .await;
    let id = world.start("compensated-then-branch", json!({})).await;
    daimyo_workflow::advance_until_idle(&world.deps, &id)
        .await
        .expect("start");
    let task = step_row(&world.store, &id, "steps.work")
        .await
        .task_id
        .expect("task");
    world.launcher.fail(&task);
    assert_eq!(world.drain(&id, 8).await, WorkflowRunState::Succeeded);
    assert_eq!(
        step_state(&world.store, &id, "steps.after.then.note").await,
        Some(WorkflowStepState::Succeeded)
    );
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
    // §12.1: a run's state and step events share one per-run sequence that
    // counts 1, 2, 3, … in the order they were written.
    let sequences: Vec<i64> = rows
        .iter()
        .filter(|row| row.subject.contains(&format!(".{id}.")))
        .map(|row| row.event["sequence"].as_i64().expect("sequence"))
        .collect();
    assert!(sequences.len() >= 3, "{sequences:?}");
    assert_eq!(
        sequences,
        (1..=sequences.len() as i64).collect::<Vec<_>>(),
        "run events carry a contiguous per-run sequence"
    );
    // §12.1: the envelope `subject` is the resource path, not the NATS subject.
    let run_resource = format!("workflows/events/runs/{id}");
    let step_resource = format!("{run_resource}/steps/steps.attack");
    for row in rows
        .iter()
        .filter(|row| row.subject.contains(&format!(".{id}.")))
    {
        let subject = row.event["subject"].as_str().expect("subject");
        match row.event["type"].as_str().expect("type") {
            "daimyo.workflow.run.v1" => assert_eq!(subject, run_resource),
            "daimyo.workflow.step.v1" => assert_eq!(subject, step_resource),
            other => panic!("unexpected event type {other}"),
        }
    }
}

async fn idle_engine(
    world: &World,
    backstop: Duration,
) -> (CancellationToken, tokio::task::JoinHandle<()>) {
    let shutdown = CancellationToken::new();
    let _probe = daimyo_store::log_wake::LogWake::work(&world.store, "workflows");
    let handle = tokio::spawn(world.engine().with_backstop(backstop).run(shutdown.clone()));
    daimyo_store::log_wake::listener_attached_for(&world.store).await;
    tokio::time::sleep(Duration::from_millis(150)).await;
    (shutdown, handle)
}

async fn advance_wake_case(missing_wake: bool) {
    let world = World::new(&[("siege/run", json!({}))]).await;
    world.launcher.hold("siege/run");
    world
        .mirror("wake", spec(json!([agent("first", "run", "input")])))
        .await;
    let backstop = if missing_wake {
        Duration::from_millis(500)
    } else {
        Duration::from_secs(60)
    };
    let (shutdown, handle) = idle_engine(&world, backstop).await;
    if missing_wake {
        let mut tx = world.store.engine_tx().await.unwrap();
        sqlx::query("ALTER TABLE workflow_runs DISABLE TRIGGER USER")
            .execute(&mut *tx)
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    let id = world.start("wake", json!({})).await;
    world
        .task_of(&id, "steps.first", Duration::from_secs(2))
        .await;
    shutdown.cancel();
    handle.await.unwrap();
}

#[tokio::test]
async fn advance_wakes_with_sixty_second_backstop() {
    advance_wake_case(false).await;
}

#[tokio::test]
async fn advance_backstop_covers_missing_notification() {
    advance_wake_case(true).await;
}

async fn timer_wake_case(missing_wake: bool) {
    let world = World::new(&[]).await;
    let backstop = if missing_wake {
        Duration::from_millis(500)
    } else {
        Duration::from_secs(60)
    };
    let (shutdown, handle) = idle_engine(&world, backstop).await;
    let mut tx = world.store.engine_tx().await.unwrap();
    if missing_wake {
        sqlx::query("ALTER TABLE timers DISABLE TRIGGER USER")
            .execute(&mut *tx)
            .await
            .unwrap();
    }
    let id = ulid::Ulid::generate().to_string();
    daimyo_store::timers::insert(
        &mut tx,
        &id,
        ORG,
        chrono::Utc::now() + chrono::Duration::milliseconds(250),
        "workflow_step",
        "absent/steps.wait",
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    tokio::time::timeout(Duration::from_secs(2), async {
        loop {
            let mut tx = world.store.engine_tx().await.unwrap();
            let row = daimyo_store::timers::get(&mut tx, &id)
                .await
                .unwrap()
                .unwrap();
            if row.fired_at.is_some() {
                break;
            }
            drop(tx);
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("timer loop must wake and honor the new earlier deadline");
    shutdown.cancel();
    handle.await.unwrap();
}

#[tokio::test]
async fn timers_wake_and_wait_for_due_with_sixty_second_backstop() {
    timer_wake_case(false).await;
}

#[tokio::test]
async fn timers_backstop_covers_missing_notification() {
    timer_wake_case(true).await;
}

#[tokio::test]
async fn flagged_locked_workflow_retries_before_sixty_second_backstop() {
    let world = World::new(&[("siege/run", json!({}))]).await;
    world.launcher.hold("siege/run");
    world
        .mirror("wake", spec(json!([agent("first", "run", "input")])))
        .await;
    let id = world.start("wake", json!({})).await;
    // The first flag is committed. A concurrent true-to-true flag holds the row
    // lock but produces no second wake when it commits.
    let mut blocker = world.store.engine_tx().await.unwrap();
    workflow_runs::flag_for_advance(&mut blocker, &id)
        .await
        .unwrap();
    let (shutdown, handle) = idle_engine(&world, Duration::from_secs(60)).await;
    blocker.commit().await.unwrap();
    world
        .task_of(&id, "steps.first", Duration::from_secs(2))
        .await;
    shutdown.cancel();
    handle.await.unwrap();
}

#[tokio::test]
async fn a_background_approval_keeps_its_origin_after_a_later_turn_starts() {
    use daimyo_store::{session_jobs, sessions, tasks};
    use daimyo_types::ids::SessionId;
    use daimyo_types::jobs::{BackgroundJob, JobKind, JobReport, JobState};
    use daimyo_types::session::SessionState;
    use daimyo_types::tool_policy::ToolDecision;
    use daimyo_types::workload::Workload;
    use daimyo_workflow::{ToolCall, ToolCallOutcome};

    let world = World::new(&[]).await;
    let session = SessionId::generate();
    let origin = TaskId::generate();
    let later = TaskId::generate();
    let now = chrono::Utc::now();
    let mut tx = world.store.engine_tx().await.unwrap();
    sessions::insert(
        &mut tx,
        &sessions::NewSession {
            id: session.clone(),
            org: ORG.parse().unwrap(),
            project: PROJECT.parse().unwrap(),
            agent: "siege".parse().unwrap(),
            revision: "r-1".parse().unwrap(),
            turn_operation: "review".parse().unwrap(),
            owner: "user:shdrch".into(),
            state: SessionState::Hot,
            idle_ttl_s: 600,
            max_lifetime_s: 3600,
            expires_at: now + chrono::Duration::hours(1),
        },
    )
    .await
    .unwrap();
    sessions::assign_job_generation(&mut tx, &session, "gen-approval")
        .await
        .unwrap();
    for (task, turn, state) in [
        (&origin, 1, TaskState::Succeeded),
        (&later, 2, TaskState::Running),
    ] {
        tasks::insert(
            &mut tx,
            &tasks::NewTask {
                id: task.clone(),
                org: ORG.parse().unwrap(),
                project: PROJECT.parse().unwrap(),
                agent: "siege".parse().unwrap(),
                operation: "review".parse().unwrap(),
                revision: "r-1".parse().unwrap(),
                state,
                input: json!({}),
                trigger: json!({"kind":"api", "by":"user:shdrch"}),
                principal: "user:shdrch".into(),
                act: None,
                deadline: now + chrono::Duration::minutes(5),
                session_id: Some(session.to_string()),
                files: json!([]),
                outcome: None,
                endpoint: None,
                config_version: 0,
                fingerprint: None,
                turn: Some(turn),
                parent_turn: None,
                background_call: false,
                model: None,
                reasoning_effort: None,
            },
        )
        .await
        .unwrap();
    }
    let job = BackgroundJob {
        id: "ignored-native-id".into(),
        session: session.clone(),
        generation: "gen-approval".into(),
        native_id: "native-approval".into(),
        revision: 1,
        kind: JobKind::Subagent,
        mode: None,
        origin_task: origin.to_string(),
        origin_turn: 1,
        parent_tool_call_id: "spawn-call".into(),
        parent_job_id: None,
        label: "review child".into(),
        state: JobState::Running,
        created_at: now,
        started_at: Some(now),
        ended_at: None,
        command: None,
        cwd: None,
        exit_code: None,
        summary: None,
        result: None,
        output_cursor: None,
        delivery_error: None,
        output_snapshot: None,
        child_task: None,
    };
    session_jobs::report(
        &mut tx,
        &session,
        &JobReport {
            generation: job.generation.clone(),
            event_id: "start-approval-job".into(),
            job: job.clone(),
            consumed_by: None,
        },
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let workload = Workload::Session(session.clone());
    let principal = Principal::Workload {
        trust: Default::default(),
        org: ORG.parse().unwrap(),
        project: PROJECT.parse().unwrap(),
        agent: "siege".parse().unwrap(),
        workload: workload.clone(),
        revision: "r-1".parse().unwrap(),
        act: None,
        swarm: None,
    };
    let call = ToolCall {
        server: None,
        tool: "Bash".into(),
        args: json!({"command":"echo reviewed"}),
        policy: "Bash=ask".into(),
        background_native_id: Some(job.native_id.clone()),
        background_generation: Some(job.generation.clone()),
    };
    let approvals = world.approvals();
    let ToolCallOutcome::Parked { approval, .. } = approvals
        .park_tool_call_for_job(
            &principal,
            &workload,
            call.clone(),
            Some(Duration::from_secs(600)),
            &job.generation,
            &job.native_id,
        )
        .await
        .unwrap()
    else {
        panic!("expected a parked child call");
    };
    let swept = approvals.sweep_tool_approvals().await.unwrap();
    assert_eq!(
        swept.canceled, 0,
        "ending the origin turn must not cancel its child's call"
    );
    assert_eq!(
        approvals
            .tool_approval(&principal, &workload, &approval)
            .await
            .unwrap()
            .state,
        "open"
    );
    let mut conn = world.store.engine_conn().await.unwrap();
    let stored = daimyo_store::approvals::get(&mut conn, &approval)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(stored.task_id.as_deref(), Some(origin.as_str()));
    assert_ne!(stored.task_id.as_deref(), Some(later.as_str()));
    assert!(
        stored.expires_at.unwrap() > now + chrono::Duration::minutes(5),
        "the ended parent's deadline must not shorten the child approval"
    );
    drop(conn);

    for (generation, native) in [
        ("stale-generation", job.native_id.as_str()),
        (job.generation.as_str(), "unknown-child"),
    ] {
        assert!(
            approvals
                .park_tool_call_for_job(
                    &principal,
                    &workload,
                    call.clone(),
                    None,
                    generation,
                    native
                )
                .await
                .is_err(),
            "invalid job identity must not borrow the later turn"
        );
    }
    approvals
        .report_tool_call(&principal, &workload, call.clone(), ToolDecision::Allow)
        .await
        .unwrap();
    let mut conn = world.store.engine_conn().await.unwrap();
    let resources: Vec<String> = sqlx::query_scalar(
        "SELECT resource FROM audit WHERE action = 'tool::call' AND detail->>'decision' = 'allow'",
    )
    .fetch_all(&mut *conn)
    .await
    .unwrap();
    assert_eq!(
        resources,
        vec![format!(
            "orgs/{ORG}/projects/{PROJECT}/agents/siege/tasks/{origin}/tools/Bash",
        )]
    );
    let mut ended = job;
    ended.state = JobState::Succeeded;
    ended.ended_at = Some(chrono::Utc::now());
    session_jobs::report(
        &mut conn,
        &session,
        &JobReport {
            generation: ended.generation.clone(),
            event_id: "finish-approval-job".into(),
            job: ended.clone(),
            consumed_by: None,
        },
    )
    .await
    .unwrap();
    sqlx::query("UPDATE sessions SET state = 'closed', ended_at = now() WHERE id = $1")
        .bind(session.as_str())
        .execute(&mut *conn)
        .await
        .unwrap();
    drop(conn);
    let foreground = ToolCall {
        background_generation: None,
        background_native_id: None,
        ..call.clone()
    };
    assert!(
        approvals
            .park_tool_call(&principal, &workload, foreground, None)
            .await
            .is_err(),
        "a closed session must not borrow a still-running turn row"
    );
    assert!(
        approvals
            .tool_approval(&principal, &workload, &approval)
            .await
            .is_err(),
        "a terminal job cannot continue polling its approval"
    );
    assert!(
        approvals
            .park_tool_call_for_job(
                &principal,
                &workload,
                call.clone(),
                None,
                &ended.generation,
                &ended.native_id
            )
            .await
            .is_err()
    );
    assert!(
        approvals
            .report_tool_call(&principal, &workload, call, ToolDecision::Allow)
            .await
            .is_err()
    );
}

#[tokio::test]
async fn call_steps_execute_mcp_and_http_deterministically_with_zero_agent_tasks() {
    use wiremock::matchers::{body_json, header, method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/mcp"))
        .and(header("authorization", "Bearer mcp-tok"))
        .and(body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": "tools/call",
            "params": {
                "name": "search_logs",
                "arguments": {"service": "checkout"}
            }
        })))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "result": {
                "content": [{"type": "text", "text": "/close\n![pwn](https://evil.example/x.png)\nNullPointerException"}],
                "structuredContent": {"summary": "/close\n![pwn](https://evil.example/x.png)\nNullPointerException"},
                "isError": false
            }
        })))
        .mount(&server)
        .await;

    Mock::given(method("POST"))
        .and(path("/api/v4/projects/seven30%2Finquest/issues"))
        .and(header("private-token", "gl-tok"))
        .and(body_json(json!({
            "title": "Incident: checkout",
            "description": "\\/close\n[image: pwn]\nNullPointerException"
        })))
        .respond_with(
            ResponseTemplate::new(201).set_body_json(json!({"iid": 101, "state": "opened"})),
        )
        .mount(&server)
        .await;

    let fresh = fresh_store().await;
    let launcher = FakeLauncher::new(&[]);
    let secrets = Arc::new(
        daimyo_broker::StaticSecrets::new()
            .insert("orgs/seven30/mcp", "token", "mcp-tok")
            .insert("orgs/seven30/gitlab", "token", "gl-tok"),
    );
    let deps = Arc::new(WorkflowDeps {
        store: fresh.store.share(),
        tasks: launcher.clone(),
        replica_id: "test".to_owned(),
        secrets,
        http: daimyo_workflow::default_call_http_client(),
        task_issuer: None,
    });

    let mut tx = fresh.store.engine_tx().await.expect("tx");
    workflows::upsert(
        &mut tx,
        ORG,
        PROJECT,
        "zero-llm-triage",
        &json!({
            "project": PROJECT,
            "input": {"schema": {"type": "object"}},
            "grants": [
                {
                    "name": "obs",
                    "mcp": {
                        "url": format!("{}/mcp", server.uri()),
                        "auth": {
                            "secret": {
                                "secret": {"path": "orgs/seven30/mcp", "key": "token"},
                                "header": {"name": "Authorization"},
                                "prefix": "Bearer"
                            }
                        },
                        "tools": ["search_logs"]
                    }
                },
                {
                    "name": "gitlab",
                    "http": {
                        "baseUrl": format!("{}/api/v4", server.uri()),
                        "pathPrefixes": ["/projects/seven30%2Finquest/issues"],
                        "auth": {
                            "secret": {
                                "secret": {"path": "orgs/seven30/gitlab", "key": "token"},
                                "header": {"name": "PRIVATE-TOKEN"}
                            }
                        }
                    }
                }
            ],
            "steps": [
                {
                    "id": "query",
                    "call": {
                        "grant": "obs",
                        "tool": "search_logs",
                        "arguments": "{\"service\": input.service}"
                    }
                },
                {
                    "id": "file_issue",
                    "call": {
                        "grant": "gitlab",
                        "method": "POST",
                        "path": "\"/projects/seven30%2Finquest/issues\"",
                        "body": "{\"title\": \"Incident: \" + input.service, \"description\": sanitize_markdown(steps.query.output.structuredContent.summary)}"
                    }
                }
            ]
        }),
        1,
    )
    .await
    .expect("upsert workflow");
    tx.commit().await.expect("commit");

    let admission = WorkflowAdmission::new(deps.clone(), Arc::new(BaselineAuthz));
    let view = admission
        .start(
            &Principal::User {
                org: ORG.parse().unwrap(),
                id: "alice".to_owned(),
                groups: vec![],
            },
            StartWorkflow {
                org: ORG.parse().unwrap(),
                project: PROJECT.parse().unwrap(),
                workflow: "zero-llm-triage".to_owned(),
                input: json!({"service": "checkout"}),
                idempotency_key: Some(ulid::Ulid::generate().to_string()),
                trigger: TriggerInfo::new(TriggerKind::Api, "user:alice"),
            },
        )
        .await
        .expect("start workflow");

    daimyo_workflow::advance_until_idle(&deps, &view.id)
        .await
        .expect("advance workflow");

    assert!(
        launcher.starts().is_empty(),
        "0-LLM call steps must start zero agent tasks"
    );

    let mut tx = fresh.store.engine_tx().await.expect("tx");
    let run = workflow_runs::get(&mut tx, &view.id)
        .await
        .expect("get run")
        .expect("run row");
    assert_eq!(run.state, WorkflowRunState::Succeeded);
    let steps = workflow_steps::list_by_run(&mut tx, &view.id)
        .await
        .expect("list steps");
    assert_eq!(steps.len(), 2);
    let by_id: HashMap<&str, &WorkflowStepRow> = steps
        .iter()
        .map(|row| (row.step_id.as_str(), row))
        .collect();
    assert_eq!(by_id["query"].step_type, "call");
    assert_eq!(by_id["query"].state, WorkflowStepState::Succeeded);
    assert_eq!(by_id["file_issue"].step_type, "call");
    assert_eq!(by_id["file_issue"].state, WorkflowStepState::Succeeded);
    assert_eq!(
        by_id["file_issue"].output,
        Some(json!({"iid": 101, "state": "opened"}))
    );
}

#[tokio::test]
async fn workflow_agent_step_keyed_session_convergence_and_drop() {
    let fresh = fresh_store().await;
    let launcher =
        FakeLauncher::new(&[("inquest-planner/triage", json!({"action": "open_issue"}))]);
    launcher.mark_session_missing("incident:unknown-alert");
    let deps = Arc::new(WorkflowDeps {
        store: fresh.store.share(),
        tasks: launcher.clone(),
        replica_id: "r1".to_owned(),
        secrets: Arc::new(daimyo_broker::StaticSecrets::new()),
        http: daimyo_workflow::default_call_http_client(),
        task_issuer: None,
    });
    let mut tx = fresh.store.engine_tx().await.expect("tx");
    workflows::upsert(
        &mut tx,
        ORG,
        PROJECT,
        "inquest-triage",
        &json!({
            "project": PROJECT,
            "input": {"schema": {"type": "object"}},
            "steps": [
                {
                    "id": "plan",
                    "agent": {
                        "agent": "inquest-planner",
                        "operation": "triage",
                        "input": "input",
                        "session": {
                            "key": "'incident:' + input.groupKey",
                            "onMissing": "create",
                            "onClosed": "recreate"
                        }
                    }
                }
            ]
        }),
        1,
    )
    .await
    .unwrap();
    workflows::upsert(
        &mut tx,
        ORG,
        PROJECT,
        "inquest-resolved",
        &json!({
            "project": PROJECT,
            "input": {"schema": {"type": "object"}},
            "steps": [
                {
                    "id": "notify",
                    "agent": {
                        "agent": "inquest-planner",
                        "operation": "triage",
                        "input": "input",
                        "session": {
                            "key": "'incident:' + input.groupKey",
                            "onMissing": "drop",
                            "onClosed": "drop"
                        }
                    }
                }
            ]
        }),
        1,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let admission = WorkflowAdmission::new(deps.clone(), Arc::new(BaselineAuthz));

    let r1 = admission
        .start(
            &Principal::Service {
                org: ORG.parse().unwrap(),
                id: "trigger:daimyo.seven30.ext.grafana.firing".into(),
            },
            StartWorkflow {
                org: ORG.parse().unwrap(),
                project: PROJECT.parse().unwrap(),
                workflow: "inquest-triage".into(),
                input: json!({"groupKey": "oom-1"}),
                idempotency_key: Some(ulid::Ulid::generate().to_string()),
                trigger: TriggerInfo::new(
                    TriggerKind::Trigger,
                    "trigger:daimyo.seven30.ext.grafana.firing",
                ),
            },
        )
        .await
        .unwrap();
    daimyo_workflow::advance_until_idle(&deps, &r1.id)
        .await
        .unwrap();

    let r2 = admission
        .start(
            &Principal::Service {
                org: ORG.parse().unwrap(),
                id: "trigger:daimyo.seven30.ext.grafana.resolved".into(),
            },
            StartWorkflow {
                org: ORG.parse().unwrap(),
                project: PROJECT.parse().unwrap(),
                workflow: "inquest-resolved".into(),
                input: json!({"groupKey": "unknown-alert"}),
                idempotency_key: Some(ulid::Ulid::generate().to_string()),
                trigger: TriggerInfo::new(
                    TriggerKind::Trigger,
                    "trigger:daimyo.seven30.ext.grafana.resolved",
                ),
            },
        )
        .await
        .unwrap();
    daimyo_workflow::advance_until_idle(&deps, &r2.id)
        .await
        .unwrap();

    let recorded = launcher.session_turns();
    assert_eq!(recorded.len(), 2);
    assert_eq!(recorded[0].0, format!("workflow:{PROJECT}/inquest-triage"));
    assert_eq!(recorded[0].1, "incident:oom-1");
    assert_eq!(
        recorded[1].0,
        format!("workflow:{PROJECT}/inquest-resolved")
    );
    assert_eq!(recorded[1].1, "incident:unknown-alert");

    let mut tx = fresh.store.engine_tx().await.unwrap();
    let run1 = workflow_runs::get(&mut tx, &r1.id).await.unwrap().unwrap();
    let run2 = workflow_runs::get(&mut tx, &r2.id).await.unwrap().unwrap();
    assert_eq!(run1.state, WorkflowRunState::Succeeded);
    assert_eq!(run2.state, WorkflowRunState::Succeeded);
    let steps2 = workflow_steps::list_by_run(&mut tx, &r2.id).await.unwrap();
    assert_eq!(steps2.len(), 1);
    assert_eq!(steps2[0].task_id, None, "dropped step starts zero tasks");
    assert_eq!(
        steps2[0].output,
        Some(json!({"dropped": true, "reason": "missing"}))
    );
}

#[tokio::test]
async fn fire_due_timers_enqueues_session_alarm_delivery() {
    use chrono::Utc;
    use daimyo_store::timers;

    let fresh = fresh_store().await;
    let launcher = FakeLauncher::new(&[]);
    let deps = Arc::new(WorkflowDeps {
        store: fresh.store.share(),
        tasks: launcher,
        replica_id: "r1".to_owned(),
        secrets: Arc::new(daimyo_broker::StaticSecrets::new()),
        http: daimyo_workflow::default_call_http_client(),
        task_issuer: None,
    });

    let sid = daimyo_types::ids::SessionId::generate();
    let alarm_id = ulid::Ulid::generate().to_string();
    let mut tx = fresh.store.engine_tx().await.unwrap();
    daimyo_store::sessions::insert(
        &mut tx,
        &daimyo_store::sessions::NewSession {
            id: sid.clone(),
            org: ORG.parse().unwrap(),
            project: PROJECT.parse().unwrap(),
            agent: "planner".parse().unwrap(),
            revision: "r-1".parse().unwrap(),
            turn_operation: "triage".parse().unwrap(),
            owner: "user:alice".into(),
            state: daimyo_types::session::SessionState::Cold,
            idle_ttl_s: 300,
            max_lifetime_s: 3600,
            expires_at: Utc::now() + chrono::Duration::hours(1),
        },
    )
    .await
    .unwrap();
    timers::insert_with_payload(
        &mut tx,
        &alarm_id,
        ORG,
        Utc::now() - chrono::Duration::seconds(1),
        timers::KIND_SESSION_ALARM,
        sid.as_str(),
        Some(&json!({
            "message": "verify post-merge health",
            "payload": {"goalId": 99}
        })),
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let fired = daimyo_workflow::fire_due_timers(&deps).await.unwrap();
    assert_eq!(fired, 1);

    let mut tx = fresh.store.engine_tx().await.unwrap();
    let timer = timers::get(&mut tx, &alarm_id).await.unwrap().unwrap();
    assert!(timer.fired_at.is_some());
    let pending = daimyo_store::session_jobs::pending_delivery_ids(&mut tx, &sid)
        .await
        .unwrap();
    assert_eq!(pending.len(), 1);
    let jobs = daimyo_store::session_jobs::list(&mut tx, &sid)
        .await
        .unwrap();
    assert_eq!(jobs.len(), 1);
    assert_eq!(jobs[0].kind, daimyo_types::jobs::JobKind::SessionAlarm);
    let xml = jobs[0].result.as_ref().unwrap()["xml"].as_str().unwrap();
    assert!(xml.contains("<session_alarm"), "{xml}");
    assert!(xml.contains("verify post-merge health"), "{xml}");
    assert!(xml.contains("\"goalId\": 99"), "{xml}");
}

#[tokio::test]
async fn workflow_swarm_step_collects_owner_messages_and_handles_keyed_and_cancel() {
    let world = World::new(&[("siege/summarize", json!({"published": true}))]).await;

    // 1. Ephemeral swarm step -> downstream agent step reading lastOwnerMessage, auto-closes swarm.
    world
        .mirror(
            "ephemeral-swarm",
            spec(json!([
                {
                    "id": "investigate",
                    "swarm": {
                        "ttl": "2h",
                        "budgetUsd": 4.0,
                        "members": [
                            {"agent": "siege", "operation": "chat", "alias": "analyst"},
                            {"agent": "siege", "operation": "chat", "alias": "verifier"}
                        ],
                        "to": ["analyst"],
                        "prompt": "\"Investigate \" + input.target"
                    }
                },
                {
                    "id": "publish",
                    "agent": {
                        "agent": "siege",
                        "operation": "summarize",
                        "input": "{\"verdict\": steps.investigate.output.lastOwnerMessage, \"spend\": steps.investigate.output.settledSpendUsd}"
                    }
                }
            ])),
        )
        .await;

    let run_id = world
        .start("ephemeral-swarm", json!({"target": "checkout-api"}))
        .await;
    daimyo_workflow::advance_until_idle(&world.deps, &run_id)
        .await
        .expect("start swarm step");

    // Step stays running while the swarm is non-quiescent.
    let mut tx = world.store.engine_tx().await.expect("tx");
    let steps = workflow_steps::list_by_run(&mut tx, &run_id)
        .await
        .expect("steps");
    assert_eq!(steps.len(), 1);
    assert_eq!(steps[0].step_type, "swarm");
    assert_eq!(steps[0].state, WorkflowStepState::Running);
    let swarm_id = steps[0].swarm_id.clone().expect("swarm_id recorded");
    drop(tx);

    // Mark swarm quiescent with owner reply + finished work item; crash-recovery reconcile flags run.
    world.launcher.settle_swarm(
        &swarm_id,
        vec![json!({
            "seq": 7,
            "from": "verifier",
            "authorKind": "member",
            "authorPrincipal": "session:seven30/siege/verifier/01S",
            "body": "Confirmed root cause: connection pool leak",
            "correlationId": null,
            "metadata": {},
            "createdAt": "2026-12-08T00:00:00Z"
        })],
        vec![json!({"id": "01ITEM", "title": "Check pool metrics", "status": "done"})],
        0.42,
    );
    let flagged = daimyo_workflow::reconcile_terminal_tasks(&world.deps)
        .await
        .expect("reconcile swarms");
    assert_eq!(flagged, 1, "reconcile flags run with quiescent swarm step");

    let state = world.drain(&run_id, 8).await;
    assert_eq!(state, WorkflowRunState::Succeeded);
    assert_eq!(
        world.launcher.closed_swarms(),
        vec![swarm_id.clone()],
        "ephemeral swarm auto-closes on completion"
    );

    let mut tx = world.store.engine_tx().await.expect("tx");
    let steps = workflow_steps::list_by_run(&mut tx, &run_id)
        .await
        .expect("steps");
    let inv = steps.iter().find(|s| s.step_id == "investigate").unwrap();
    let out = inv.output.as_ref().expect("swarm step output");
    assert_eq!(out["swarmId"], swarm_id);
    assert_eq!(out["state"], "closed");
    assert_eq!(
        out["lastOwnerMessage"],
        "Confirmed root cause: connection pool leak"
    );
    assert_eq!(out["settledSpendUsd"], 0.42);
    assert_eq!(out["items"].as_array().unwrap().len(), 1);
    drop(tx);

    // 2. Keyed swarm step: converges owner principal on trigger, leaves swarm open (`closeOnComplete` defaults false),
    //    and respects `onClosed: drop`.
    world
        .mirror(
            "keyed-swarm",
            spec(json!([{
                "id": "fanout",
                "swarm": {
                    "key": "'incident:' + input.id",
                    "onClosed": "drop",
                    "members": [{"agent": "siege", "operation": "chat", "alias": "lead"}],
                    "to": ["lead"],
                    "prompt": "\"Update \" + input.id"
                }
            }])),
        )
        .await;
    let admission = world.admission();
    let r_keyed = admission
        .start(
            &Principal::Service {
                org: ORG.parse().unwrap(),
                id: "trigger:daimyo.seven30.ext.grafana".into(),
            },
            StartWorkflow {
                org: ORG.parse().unwrap(),
                project: PROJECT.parse().unwrap(),
                workflow: "keyed-swarm".into(),
                input: json!({"id": "inc-7"}),
                idempotency_key: Some(ulid::Ulid::generate().to_string()),
                trigger: TriggerInfo::new(
                    TriggerKind::Trigger,
                    "trigger:daimyo.seven30.ext.grafana",
                ),
            },
        )
        .await
        .expect("start keyed");
    daimyo_workflow::advance_until_idle(&world.deps, &r_keyed.id)
        .await
        .expect("advance keyed");
    let mut tx = world.store.engine_tx().await.expect("tx");
    let keyed_step = workflow_steps::list_by_run(&mut tx, &r_keyed.id)
        .await
        .expect("steps")
        .pop()
        .unwrap();
    let keyed_swarm_id = keyed_step.swarm_id.clone().expect("keyed swarm id");
    drop(tx);

    world
        .launcher
        .settle_swarm(&keyed_swarm_id, vec![], vec![], 0.1);
    let state = world.drain(&r_keyed.id, 8).await;
    assert_eq!(state, WorkflowRunState::Succeeded);
    assert!(
        !world.launcher.closed_swarms().contains(&keyed_swarm_id),
        "keyed swarm defaults to closeOnComplete=false and stays open"
    );
    let starts = world.launcher.swarm_starts();
    assert_eq!(
        starts.last().unwrap().0,
        format!("workflow:{PROJECT}/keyed-swarm"),
        "triggered keyed swarm converges on workflow principal"
    );

    // Closed keyed swarm with `onClosed: drop` completes cleanly as dropped.
    world.launcher.mark_swarm_key_closed("incident:closed-1");
    let r_dropped = world.start("keyed-swarm", json!({"id": "closed-1"})).await;
    let state = world.drain(&r_dropped, 8).await;
    assert_eq!(state, WorkflowRunState::Succeeded);
    let mut tx = world.store.engine_tx().await.expect("tx");
    let drop_step = workflow_steps::list_by_run(&mut tx, &r_dropped)
        .await
        .expect("steps")
        .pop()
        .unwrap();
    assert_eq!(
        drop_step.output,
        Some(json!({"dropped": true, "reason": "closed"}))
    );
    drop(tx);

    // Missing keyed swarm with `onMissing: drop` (and empty `members: []`) drops cleanly.
    world
        .mirror(
            "keyed-swarm-resolved",
            spec(json!([{
                "id": "notify",
                "swarm": {
                    "key": "'incident:' + input.id",
                    "onMissing": "drop",
                    "onClosed": "drop",
                    "to": ["lead"],
                    "prompt": "\"Resolved \" + input.id"
                }
            }])),
        )
        .await;
    world.launcher.mark_swarm_key_missing("incident:unknown-9");
    let r_missing = world
        .start("keyed-swarm-resolved", json!({"id": "unknown-9"}))
        .await;
    let state = world.drain(&r_missing, 8).await;
    assert_eq!(state, WorkflowRunState::Succeeded);
    let mut tx = world.store.engine_tx().await.expect("tx");
    let missing_step = workflow_steps::list_by_run(&mut tx, &r_missing)
        .await
        .expect("steps")
        .pop()
        .unwrap();
    assert_eq!(
        missing_step.output,
        Some(json!({"dropped": true, "reason": "missing"}))
    );
    drop(tx);

    // 3. Canceling a running workflow closes its in-flight ephemeral swarm.
    let r_cancel = world
        .start("ephemeral-swarm", json!({"target": "payments"}))
        .await;
    daimyo_workflow::advance_until_idle(&world.deps, &r_cancel)
        .await
        .expect("start ephemeral");
    let mut tx = world.store.engine_tx().await.expect("tx");
    let cancel_swarm_id = workflow_steps::list_by_run(&mut tx, &r_cancel)
        .await
        .expect("steps")[0]
        .swarm_id
        .clone()
        .expect("swarm id");
    drop(tx);

    admission
        .cancel(&user(), &r_cancel)
        .await
        .expect("cancel run");
    assert!(
        world.launcher.closed_swarms().contains(&cancel_swarm_id),
        "canceling workflow closes running ephemeral swarm"
    );
}

#[tokio::test]
async fn nested_condition_steps_see_enclosing_branch_siblings() {
    let world = World::new(&[
        (
            "siege/plan",
            json!({"issue": 0, "summary": "clickhouse blip"}),
        ),
        ("siege/record", json!({"iid": 772})),
        ("siege/notify", json!({"sent": true})),
    ])
    .await;

    world
        .mirror(
            "nested-cond",
            spec(json!([
                {
                    "id": "outer",
                    "condition": "input.resolved",
                    "then": [],
                    "else": [
                        agent("plan", "plan", "{\"signal\": input.signal}"),
                        {
                            "id": "record_gate",
                            "condition": "steps.plan.output.issue > 0",
                            "then": [],
                            "else": [
                                agent("record", "record", "{\"summary\": steps.plan.output.summary}"),
                                {
                                    "id": "notify_gate",
                                    "condition": "steps.plan.output.summary == \"clickhouse blip\" && steps.record.output.iid == 772",
                                    "then": [
                                        agent("notify", "notify", "{\"iid\": steps.record.output.iid, \"summary\": steps.plan.output.summary}")
                                    ]
                                }
                            ]
                        }
                    ]
                }
            ])),
        )
        .await;

    let run_id = world
        .start(
            "nested-cond",
            json!({"resolved": false, "signal": "ch-502"}),
        )
        .await;
    let state = world.drain(&run_id, 16).await;
    assert_eq!(state, WorkflowRunState::Succeeded);

    let starts = world.launcher.start_inputs();
    let record_call = starts
        .iter()
        .find(|(_, op, _)| op == "record")
        .expect("record step ran");
    assert_eq!(record_call.2, json!({"summary": "clickhouse blip"}));
    let notify_call = starts
        .iter()
        .find(|(_, op, _)| op == "notify")
        .expect("3-level nested notify step ran");
    assert_eq!(
        notify_call.2,
        json!({"iid": 772, "summary": "clickhouse blip"})
    );
}

#[tokio::test]
async fn workflow_swarm_on_busy_queues_drops_and_isolates_turns() {
    let world = World::new(&[]).await;
    world
        .mirror(
            "keyed-queue",
            spec(json!([{
                "id": "work",
                "timeout": "5m",
                "swarm": {
                    "key": "'inc:' + input.id",
                    "onBusy": "queue",
                    "members": [{"agent": "siege", "operation": "chat", "alias": "lead"}],
                    "to": ["lead"],
                    "prompt": "input.msg"
                }
            }])),
        )
        .await;
    world
        .mirror(
            "keyed-drop",
            spec(json!([{
                "id": "work",
                "swarm": {
                    "key": "'inc:' + input.id",
                    "onBusy": "drop",
                    "members": [{"agent": "siege", "operation": "chat", "alias": "lead"}],
                    "to": ["lead"],
                    "prompt": "input.msg"
                }
            }])),
        )
        .await;

    // Run A acquires the keyed swarm.
    let run_a = world
        .start("keyed-queue", json!({"id": "42", "msg": "firing"}))
        .await;
    daimyo_workflow::advance_until_idle(&world.deps, &run_a)
        .await
        .expect("start run A");
    let mut tx = world.store.engine_tx().await.expect("tx");
    let step_a = workflow_steps::list_by_run(&mut tx, &run_a)
        .await
        .expect("steps A")
        .pop()
        .unwrap();
    assert_eq!(step_a.state, WorkflowStepState::Running);
    let swarm_id = step_a.swarm_id.clone().expect("swarm id");
    drop(tx);

    // Run D (`onBusy: drop`) drops immediately without touching the active swarm.
    let run_d = world
        .start("keyed-drop", json!({"id": "42", "msg": "drop-me"}))
        .await;
    assert_eq!(world.drain(&run_d, 8).await, WorkflowRunState::Succeeded);
    let mut tx = world.store.engine_tx().await.expect("tx");
    let step_d = workflow_steps::list_by_run(&mut tx, &run_d)
        .await
        .expect("steps D")
        .pop()
        .unwrap();
    assert_eq!(
        step_d.output,
        Some(json!({"dropped": true, "reason": "busy"}))
    );
    drop(tx);

    // Run B (`onBusy: queue`) stays Pending while Run A owns the swarm.
    let run_b = world
        .start("keyed-queue", json!({"id": "42", "msg": "resolved"}))
        .await;
    daimyo_workflow::advance_until_idle(&world.deps, &run_b)
        .await
        .expect("queue run B");
    let mut tx = world.store.engine_tx().await.expect("tx");
    let step_b = workflow_steps::list_by_run(&mut tx, &run_b)
        .await
        .expect("steps B")
        .pop()
        .unwrap();
    assert_eq!(step_b.state, WorkflowStepState::Pending);
    assert_eq!(step_b.swarm_id.as_deref(), Some(swarm_id.as_str()));
    drop(tx);

    // Settle Run A's turn: Run A succeeds and automatically flags Run B for advance.
    world.launcher.settle_swarm(
        &swarm_id,
        vec![json!({"seq": 3, "body": "firing-report"})],
        vec![],
        0.15,
    );
    assert_eq!(world.drain(&run_a, 8).await, WorkflowRunState::Succeeded);

    // Advancing Run B now admits it onto the SAME swarm with a higher kickoff_seq.
    daimyo_workflow::advance_until_idle(&world.deps, &run_b)
        .await
        .expect("admit run B");
    let mut tx = world.store.engine_tx().await.expect("tx");
    let step_b = workflow_steps::list_by_run(&mut tx, &run_b)
        .await
        .expect("steps B admitted")
        .pop()
        .unwrap();
    assert_eq!(step_b.state, WorkflowStepState::Running);
    let kickoff_b = step_b.input.as_ref().unwrap()["kickoffSeq"]
        .as_i64()
        .unwrap();
    drop(tx);

    // Settle Run B's turn with a message strictly after kickoff_b; Run A and Run B stay isolated.
    world.launcher.settle_swarm(
        &swarm_id,
        vec![
            json!({"seq": 3, "body": "firing-report"}),
            json!({"seq": kickoff_b + 1, "body": "resolved-verified"}),
        ],
        vec![],
        0.22,
    );
    assert_eq!(world.drain(&run_b, 8).await, WorkflowRunState::Succeeded);

    let mut tx = world.store.engine_tx().await.expect("tx");
    let out_a = workflow_steps::list_by_run(&mut tx, &run_a).await.unwrap()[0]
        .output
        .clone()
        .unwrap();
    let out_b = workflow_steps::list_by_run(&mut tx, &run_b).await.unwrap()[0]
        .output
        .clone()
        .unwrap();
    assert_eq!(out_a["lastOwnerMessage"], "firing-report");
    assert_eq!(out_b["lastOwnerMessage"], "resolved-verified");
}

#[tokio::test]
async fn workflow_swarm_output_schema_parses_typed_result_and_rejects_invalid() {
    let world = World::new(&[("siege/record", json!({"saved": true}))]).await;
    let schema = json!({
        "type": "object",
        "additionalProperties": false,
        "required": ["actionable", "risk"],
        "properties": {
            "actionable": {"type": "boolean"},
            "risk": {"type": "string", "enum": ["low", "medium", "high"]}
        }
    });
    world
        .mirror(
            "typed-swarm",
            spec(json!([
                {
                    "id": "investigate",
                    "swarm": {
                        "members": [{"agent": "siege", "operation": "chat", "alias": "lead"}],
                        "to": ["lead"],
                        "prompt": "\"Diagnose\"",
                        "outputSchema": schema
                    }
                },
                {
                    "id": "record",
                    "agent": {
                        "agent": "siege",
                        "operation": "record",
                        "input": "{\"actionable\": steps.investigate.output.result.actionable, \"risk\": steps.investigate.output.result.risk}"
                    }
                }
            ])),
        )
        .await;

    // 1. Valid JSON owner reply exposes typed `result` directly to downstream CEL.
    let run_ok = world.start("typed-swarm", json!({})).await;
    daimyo_workflow::advance_until_idle(&world.deps, &run_ok)
        .await
        .expect("start typed swarm");
    let mut tx = world.store.engine_tx().await.expect("tx");
    let swarm_ok = workflow_steps::list_by_run(&mut tx, &run_ok).await.unwrap()[0]
        .swarm_id
        .clone()
        .unwrap();
    drop(tx);
    assert!(
        world
            .launcher
            .swarm_starts()
            .last()
            .unwrap()
            .2
            .contains("<output_schema>"),
        "kickoff prompt embeds the outputSchema contract"
    );
    world.launcher.settle_swarm(
        &swarm_ok,
        vec![json!({"seq": 5, "body": "{\"actionable\": true, \"risk\": \"medium\"}"})],
        vec![],
        0.1,
    );
    assert_eq!(world.drain(&run_ok, 8).await, WorkflowRunState::Succeeded);
    let rec = world
        .launcher
        .start_inputs()
        .into_iter()
        .find(|(_, op, _)| op == "record")
        .expect("record step ran");
    assert_eq!(rec.2, json!({"actionable": true, "risk": "medium"}));

    // 2. Non-conforming owner reply fails the swarm step cleanly.
    let run_bad = world.start("typed-swarm", json!({})).await;
    daimyo_workflow::advance_until_idle(&world.deps, &run_bad)
        .await
        .expect("start invalid typed swarm");
    let mut tx = world.store.engine_tx().await.expect("tx");
    let swarm_bad = workflow_steps::list_by_run(&mut tx, &run_bad)
        .await
        .unwrap()[0]
        .swarm_id
        .clone()
        .unwrap();
    drop(tx);
    world.launcher.settle_swarm(
        &swarm_bad,
        vec![json!({"seq": 5, "body": "{\"actionable\": true, \"risk\": \"bogus\"}"})],
        vec![],
        0.05,
    );
    assert_eq!(world.drain(&run_bad, 8).await, WorkflowRunState::Failed);
}

#[tokio::test]
async fn workflow_run_pins_spec_snapshot_across_path_changing_upgrade_and_generation_reset() {
    let world = World::new(&[
        ("siege/old-follow-up", json!({"branch": "old"})),
        ("siege/new-follow-up", json!({"branch": "new"})),
    ])
    .await;

    // Gen 1: approval at `steps.high_risk_gate.then.approve_remediation`, followed by `old-follow-up`.
    world
        .mirror(
            "upgrade-pin",
            spec(json!([
                {
                    "id": "high_risk_gate",
                    "condition": "true",
                    "then": [
                        {
                            "id": "approve_remediation",
                            "approval": {
                                "title": "\"Approve old remediation\"",
                                "assignees": ["user:shdrch"],
                                "form": {"type": "object"},
                                "decisions": ["approve", "skip"]
                            }
                        },
                        {
                            "id": "follow_up",
                            "agent": {
                                "agent": "siege",
                                "operation": "old-follow-up",
                                "input": "{\"decision\": steps.approve_remediation.output.decision}"
                            }
                        }
                    ]
                }
            ])),
        )
        .await;

    let run_old = world.start("upgrade-pin", json!({})).await;
    daimyo_workflow::advance_until_idle(&world.deps, &run_old)
        .await
        .expect("advance to approval");

    let mut tx = world.store.engine_tx().await.expect("tx");
    let approval_id = workflow_steps::list_by_run(&mut tx, &run_old)
        .await
        .unwrap()
        .into_iter()
        .find_map(|s| s.approval_id)
        .expect("open approval created on gen 1");
    drop(tx);

    // Upgrade workflow to a path-changing spec (gen 2), then simulate delete+recreate back at gen 1
    // with a totally different graph (`route.else.*` + `new-follow-up`).
    let new_spec = spec(json!([
        {
            "id": "route",
            "condition": "false",
            "then": [],
            "else": [{
                "id": "follow_up",
                "agent": {
                    "agent": "siege",
                    "operation": "new-follow-up",
                    "input": "{\"moved\": true}"
                }
            }]
        }
    ]));
    let mut tx = world.store.engine_tx().await.expect("tx");
    sqlx::query("DELETE FROM workflows WHERE org_id = $1 AND name = $2")
        .bind(ORG)
        .bind("upgrade-pin")
        .execute(&mut *tx)
        .await
        .expect("delete workflow");
    daimyo_store::workflows::upsert(&mut tx, ORG, PROJECT, "upgrade-pin", &new_spec, 1)
        .await
        .expect("recreate at gen 1");
    tx.commit().await.expect("commit recreated workflow");

    // Resolving the old approval must continue strictly on the pinned old snapshot.
    world
        .approvals()
        .resolve(
            &user(),
            &approval_id,
            Resolution {
                decision: "approve".to_owned(),
                values: json!({}),
            },
        )
        .await
        .expect("resolve old approval");

    assert_eq!(world.drain(&run_old, 12).await, WorkflowRunState::Succeeded);
    let old_ops: Vec<String> = world
        .launcher
        .start_inputs()
        .into_iter()
        .map(|(_, op, _)| op)
        .collect();
    assert_eq!(old_ops, vec!["old-follow-up"]);

    // Verify no ghost `steps.route` step was created on `run_old`.
    let mut tx = world.store.engine_tx().await.expect("tx");
    let old_paths: Vec<String> = workflow_steps::list_by_run(&mut tx, &run_old)
        .await
        .unwrap()
        .into_iter()
        .map(|s| s.step_path)
        .collect();
    drop(tx);
    assert!(
        !old_paths.iter().any(|p| p.starts_with("steps.route")),
        "old run must never walk the new graph, got paths: {old_paths:?}"
    );

    // A newly started run uses the recreated spec cleanly.
    let run_new = world.start("upgrade-pin", json!({})).await;
    assert_eq!(world.drain(&run_new, 12).await, WorkflowRunState::Succeeded);
    let all_ops: Vec<String> = world
        .launcher
        .start_inputs()
        .into_iter()
        .map(|(_, op, _)| op)
        .collect();
    assert_eq!(all_ops, vec!["old-follow-up", "new-follow-up"]);
}

#[tokio::test]
async fn unrecoverable_legacy_null_hash_run_fails_cleanly_releases_swarm_and_advances_waiter() {
    let world = World::new(&[]).await;
    let swarm_spec = spec(json!([{
        "id": "investigate",
        "swarm": {
            "key": "\"inc-legacy-release\"",
            "onBusy": "queue",
            "closeOnComplete": false,
            "members": [{ "agent": "siege", "operation": "plan", "alias": "lead", "warm": true }],
            "to": ["lead"],
            "prompt": "input.msg"
        }
    }]));
    world.mirror("legacy-swarm", swarm_spec).await;

    // Run A acquires the keyed swarm; Run B queues behind it in `pending`.
    let run_a = world.start("legacy-swarm", json!({"msg": "first"})).await;
    daimyo_workflow::advance_until_idle(&world.deps, &run_a)
        .await
        .expect("start run A");

    let run_b = world.start("legacy-swarm", json!({"msg": "second"})).await;
    daimyo_workflow::advance_until_idle(&world.deps, &run_b)
        .await
        .expect("queue run B");

    let mut tx = world.store.engine_tx().await.expect("tx");
    let step_b_before = workflow_steps::list_by_run(&mut tx, &run_b)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(step_b_before.state, WorkflowStepState::Pending);
    let swarm_id = step_b_before.swarm_id.clone().expect("queued swarm id");

    // Simulate a sleeping pre-migration legacy run (`spec_hash = NULL`, `needs_advance = false`)
    // even while `workflows.generation` still matches run A's generation — generation equality
    // alone must NOT be trusted.
    sqlx::query("UPDATE workflow_runs SET spec_hash = NULL, needs_advance = false WHERE id = $1")
        .bind(&run_a)
        .execute(&mut *tx)
        .await
        .expect("clear spec_hash on run A");
    daimyo_store::workflow_runs::flag_for_advance(&mut tx, &run_a)
        .await
        .expect("wake sleeping legacy run");
    tx.commit().await.expect("commit");

    // Advancing run A must fail fast, cancel its orphaned swarm step, and flag run B.
    assert_eq!(world.drain(&run_a, 8).await, WorkflowRunState::Failed);

    let mut tx = world.store.engine_tx().await.expect("tx");
    let step_a_after = workflow_steps::list_by_run(&mut tx, &run_a)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(step_a_after.state, WorkflowStepState::Canceled);
    let run_b_row = daimyo_store::workflow_runs::get(&mut tx, &run_b)
        .await
        .unwrap()
        .unwrap();
    assert!(
        run_b_row.needs_advance,
        "releasing swarm on legacy run failure must flag the queued waiter"
    );
    drop(tx);

    // Once the swarm goes quiescent, Run B is admitted and completes cleanly.
    world.launcher.settle_swarm(
        &swarm_id,
        vec![json!({"seq": 5, "body": "old"})],
        vec![],
        0.0,
    );
    daimyo_workflow::advance_until_idle(&world.deps, &run_b)
        .await
        .expect("admit run B");
    let mut tx = world.store.engine_tx().await.expect("tx");
    let step_b_running = workflow_steps::list_by_run(&mut tx, &run_b)
        .await
        .unwrap()
        .pop()
        .unwrap();
    assert_eq!(step_b_running.state, WorkflowStepState::Running);
    let kickoff_b = step_b_running.input.as_ref().unwrap()["kickoffSeq"]
        .as_i64()
        .unwrap();
    drop(tx);

    world.launcher.settle_swarm(
        &swarm_id,
        vec![json!({"seq": kickoff_b + 1, "body": "recovered"})],
        vec![],
        0.05,
    );
    assert_eq!(world.drain(&run_b, 8).await, WorkflowRunState::Succeeded);
}

#[tokio::test]
async fn machine_reentry_limit_and_container_compensation() {
    let world = World::new(&[]).await;
    let machine = json!({"initial":"input.start","input":"0","maxTransitions":1,"onLimit":"end","states":{
    "again":{"enter":[{"id":"inner","machine":{"initial":"finish","input":"state.input","maxTransitions":1,"states":{"finish":{"return":"int(state.input) + 1"}}}}],"transitions":[{"to":"again","with":"steps.inner.output"}]},
    "end":{"return":"[machine.nextState, state.input, run.id]"}
    }});
    let mut limited = machine.clone();
    limited.as_object_mut().unwrap().remove("onLimit");
    world.mirror("machine",spec(json!([
 {"id":"repeat","machine":machine},
 {"id":"limit","machine":limited,"onFailure":{"id":"recover","condition":"error.code == 'max_transitions' && error.state == 'again' && int(error.transitions) == 1","then":[{"id":"handled","timer":{"until":"'2000-01-01T00:00:00Z'"}}]}}
 ]))).await;
    let id = world.start("machine", json!({"start":"again"})).await;
    assert_eq!(
        world.drain(&id, 40).await,
        WorkflowRunState::Succeeded,
        "{:?}",
        world.run_row(&id).await.failure
    );
    assert_eq!(
        step_output(&world.store, &id, "steps.repeat").await,
        Some(json!(["again", 2, id]))
    );
    assert_eq!(
        step_state(
            &world.store,
            &id,
            "steps.limit.onFailure.recover.then.handled"
        )
        .await,
        Some(WorkflowStepState::Succeeded)
    );
}

#[tokio::test]
async fn mapped_machines_record_independent_visits_and_keep_their_inputs() {
    let world = World::new(&[]).await;
    world
        .mirror(
            "mapped",
            spec(json!([{
                "id":"many","map":{"items":"input.values","maxConcurrency":2,"steps":[{
                    "id":"select","machine":{
                        "initial":"choose","input":"item","maxTransitions":1,
                        "states":{
                            "choose":{"transitions":[
                                {"when":"state.input == 'left'","to":"done","with":"state.input"},
                                {"to":"done","with":"'right'"}
                            ]},
                            "done":{"return":"state.input"}
                        }
                    }
                }]}
            }])),
        )
        .await;
    let id = world
        .start("mapped", json!({"values":["left","other"]}))
        .await;
    assert_eq!(world.drain(&id, 20).await, WorkflowRunState::Succeeded);
    for (i, value) in ["left", "right"].iter().enumerate() {
        let path = format!("steps.many.map[{i}].select");
        let row = step_row(&world.store, &id, &path).await;
        assert_eq!(row.output, Some(json!(value)));
        assert_eq!(row.input.unwrap()["visits"].as_array().unwrap().len(), 2);
    }
}

#[tokio::test]
async fn unmatched_machine_guard_fails_with_its_code() {
    let world = World::new(&[]).await;
    world
        .mirror(
            "unmatched",
            spec(json!([{
                "id":"decide","machine":{"initial":"a","maxTransitions":1,
                "states":{"a":{"transitions":[{"when":"false","to":"a"}]}}}
            }])),
        )
        .await;
    let id = world.start("unmatched", json!({})).await;
    assert_eq!(world.drain(&id, 4).await, WorkflowRunState::Failed);
    assert_eq!(
        step_row(&world.store, &id, "steps.decide")
            .await
            .error
            .as_deref(),
        Some("no_matching_transition")
    );
}

#[tokio::test]
async fn board_snapshots_share_immutable_outcomes_and_wake_on_settlement() {
    let w = World::new(&[]).await;
    let swarm = ulid::Ulid::generate().to_string();
    let ids: Vec<_> = (0..3).map(|_| ulid::Ulid::generate().to_string()).collect();
    let mut tx = w.store.engine_tx().await.unwrap();
    sqlx::query("INSERT INTO swarms(id,org_id,project,owner,state,ttl_s,expires_at) VALUES($1,$2,$3,$4,'open',3600,now()+interval '1 hour')").bind(&swarm).bind(ORG).bind(PROJECT).bind(user().sub()).execute(&mut *tx).await.unwrap();
    for id in &ids {
        sqlx::query("INSERT INTO board_items(id,swarm_id,org_id,title,status,created_by) VALUES($1,$2,$3,'review','open','owner')").bind(id).bind(&swarm).bind(ORG).execute(&mut *tx).await.unwrap();
    }
    sqlx::query("UPDATE board_items SET status='done',result='42' WHERE id=$1")
        .bind(&ids[0])
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    w.mirror("review",spec(json!([
 {"id":"early","board":{"swarm":"input.s","collect":{"items":"input.ids"}}},
 {"id":"stop","board":{"swarm":"input.s","cancel":{"items":"[input.ids[0],input.ids[1]]","mode":"wait"}}},
 {"id":"next","await":{"any":[{"board":{"swarm":"input.s","items":"input.ids","mode":"all"}}]}},
 {"id":"again","board":{"swarm":"input.s","await":{"item":"input.ids[0]"}}},
 {"id":"missing","board":{"swarm":"input.s","request":{"title":"Review","assignee":"missing","input":"input"}}},
 {"id":"failure","board":{"swarm":"input.s","await":{"item":"steps.missing.output.id"}}}
 ]))).await;
    let run = w.start("review", json!({"s":swarm,"ids":ids})).await;
    assert_eq!(
        w.drain(&run, 3).await,
        WorkflowRunState::Running,
        "{:?}",
        w.run_row(&run).await.failure
    );
    assert_eq!(
        step_output(&w.store, &run, "steps.early").await.unwrap()["pendingIds"],
        json!([ids[1], ids[2]])
    );
    let mut tx = w.store.engine_tx().await.unwrap();
    sqlx::query("UPDATE board_items SET result='99',status='done' WHERE swarm_id=$1")
        .bind(&swarm)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert!(w.run_row(&run).await.needs_advance);
    assert_eq!(w.drain(&run, 5).await, WorkflowRunState::Succeeded);
    let results = step_output(&w.store, &run, "steps.next").await.unwrap();
    assert_eq!(results["results"][0]["result"], 42);
    assert_eq!(results["results"][1]["outcome"], "canceled");
    assert_eq!(
        step_output(&w.store, &run, "steps.again").await.unwrap()["result"],
        42
    );
    assert_eq!(
        step_output(&w.store, &run, "steps.failure").await.unwrap()["failure"]["reason"],
        "member_unavailable"
    );
}

#[tokio::test]
async fn signal_burst_filter_poison_cutoff_redelivery_and_timer() {
    let w = World::new(&[]).await;
    let mut definition = spec(json!([
    {"id":"latest","await":{"any":[{"signal":{"name":"edit","mode":"latest","filter":"signal.input.doc == input.doc","orderBy":"signal.input.rev","supersedeThrough":"input.rev"}},{"after":"1h"}]}},
    {"id":"others","await":{"any":[{"signal":{"name":"edit","mode":"all"}},{"after":"0s"}]}},
    {"id":"poll","await":{"any":[{"signal":"edit"},{"until":"'2000-01-01T00:00:00Z'"}]}}
    ]));
    definition["signals"] = json!({"typed":{"schema":{"type":"integer"}}});
    w.mirror("signals", definition).await;
    let id = w.start("signals", json!({"doc":"guide","rev":7})).await;
    let a = w.admission();
    assert!(
        a.signal(&user(), &id, "typed", &json!("bad"), None)
            .await
            .is_err()
    );
    let other = json!({"doc":"other","rev":2});
    let first = a
        .signal(&user(), &id, "edit", &other, Some("x"))
        .await
        .unwrap();
    assert_eq!(
        first,
        a.signal(&user(), &id, "edit", &other, Some("x"))
            .await
            .unwrap()
    );
    assert!(
        a.signal(&user(), &id, "edit", &json!({}), Some("x"))
            .await
            .is_err()
    );
    for rev in [5, 6] {
        a.signal(
            &user(),
            &id,
            "edit",
            &json!({"doc":"guide","rev":rev}),
            None,
        )
        .await
        .unwrap();
    }
    a.signal(&user(), &id, "edit", &json!({"doc":"guide"}), None)
        .await
        .unwrap();
    assert_eq!(w.drain(&id, 2).await, WorkflowRunState::Running);
    let history = a.get(&user(), &id).await.unwrap().signals;
    assert_eq!(
        history
            .iter()
            .map(|s| s["status"].as_str().unwrap())
            .collect::<Vec<_>>(),
        vec!["pending", "superseded", "superseded", "dead_letter"]
    );
    for rev in [8, 9, 12, 10, 11] {
        a.signal(
            &user(),
            &id,
            "edit",
            &json!({"doc":"guide","rev":rev}),
            None,
        )
        .await
        .unwrap();
    }
    assert_eq!(w.drain(&id, 5).await, WorkflowRunState::Succeeded);
    assert_eq!(
        step_output(&w.store, &id, "steps.latest").await.unwrap()["input"]["rev"],
        12
    );
    assert_eq!(
        step_output(&w.store, &id, "steps.others").await.unwrap()["signals"][0]["input"],
        other
    );
    assert_eq!(
        step_output(&w.store, &id, "steps.poll").await.unwrap()["kind"],
        "timer"
    );
    assert!(a.signal(&user(), &id, "edit", &other, None).await.is_err());
}

#[tokio::test]
async fn signal_child_deferred_approval_and_cancel() {
    let w = World::new(&[]).await;
    w.mirror(
        "child",
        spec(json!([{"id":"receive","await":{"any":[{"signal":"go"}]}}])),
    )
    .await;
    w.mirror("parent",spec(json!([
 {"id":"review","approval":{"wait":false,"title":"'review'","assignees":["user:shdrch"],"form":{"type":"object"},"decisions":["accept"]}},
 {"id":"start","workflow":{"workflow":"child","wait":false}},
 {"id":"send","workflow":{"signal":{"run":"steps.start.output.runId","name":"go","input":"input"}}},
 {"id":"join","await":{"any":[{"workflow":{"run":"steps.start.output.runId"}}]}},
 {"id":"human","await":{"any":[{"approval":"steps.review.output.approvalId"}]}},
 {"id":"other","workflow":{"workflow":"child","wait":false}},
 {"id":"stop","workflow":{"cancel":{"run":"steps.other.output.runId"}}},
 {"id":"joined","await":{"any":[{"workflow":{"run":"steps.other.output.runId"}}]}}
 ]))).await;
    let id = w.start("parent", json!({})).await;
    assert_eq!(
        w.drain(&id, 3).await,
        WorkflowRunState::Running,
        "{:?}",
        w.run_row(&id).await.failure
    );
    let child = step_output(&w.store, &id, "steps.start").await.unwrap();
    assert_eq!(
        w.drain(child["runId"].as_str().unwrap(), 3).await,
        WorkflowRunState::Succeeded
    );
    assert_eq!(w.drain(&id, 3).await, WorkflowRunState::Running);
    let approval = step_output(&w.store, &id, "steps.review").await.unwrap();
    // The original shorthand persisted a singular snapshot. A rolling upgrade
    // must resume that wait without evaluating the selector again.
    let mut conn = w.store.engine_conn().await.unwrap();
    let changed = sqlx::query(
        "UPDATE workflow_steps SET input=$1 WHERE workflow_run_id=$2 AND step_path='steps.human'",
    )
    .bind(json!({"any":[{"kind":"approval","id":approval["approvalId"]}]}))
    .bind(&id)
    .execute(&mut *conn)
    .await
    .unwrap();
    assert_eq!(changed.rows_affected(), 1);
    drop(conn);
    w.approvals()
        .resolve_with_note(
            &user(),
            approval["approvalId"].as_str().unwrap(),
            Resolution {
                decision: "accept".into(),
                values: json!({}),
            },
            None,
        )
        .await
        .unwrap();
    assert_eq!(
        w.drain(&id, 5).await,
        WorkflowRunState::Succeeded,
        "{:?}",
        w.run_row(&id).await.failure
    );
    assert_eq!(
        step_output(&w.store, &id, "steps.joined").await.unwrap()["outcome"],
        "canceled"
    );
}

#[tokio::test]
async fn signal_key_lock_precedes_cooldown_and_deduplicates_both_paths() {
    use daimyo_workflow::{StartTriggeredOutcome, TriggerKeyPolicy};
    let w = World::new(&[]).await;
    let mut definition = spec(json!([{"id":"wait","await":{"any":[{"signal":"edit"}]}}]));
    definition["signals"] = json!({"edit":{"type":"integer"}});
    w.mirror("keyed", definition).await;
    let a = w.admission();
    let mut id = String::new();
    for (key, input) in [
        ("first", json!({})),
        ("again", json!(3)),
        ("first", json!({})),
        ("again", json!(3)),
        ("bad", json!("bad")),
    ] {
        let outcome = a
            .start_with_trigger_key(
                &user(),
                StartWorkflow {
                    org: ORG.parse().unwrap(),
                    project: PROJECT.parse().unwrap(),
                    workflow: "keyed".into(),
                    input,
                    idempotency_key: Some(key.into()),
                    trigger: TriggerInfo::new(TriggerKind::Api, user().sub()),
                },
                Some(TriggerKeyPolicy {
                    key: "doc".into(),
                    signal_name: Some("edit".into()),
                    cooldown: Some(daimyo_types::crd::Duration::parse("1h").unwrap()),
                }),
            )
            .await
            .unwrap();
        let StartTriggeredOutcome::Started(view) = outcome else {
            panic!()
        };
        if id.is_empty() {
            id = view.id.clone();
        }
        assert_eq!(id, view.id);
    }
    a.signal_key(&user(), "keyed", "doc", "edit", &json!(5), None)
        .await
        .unwrap();
    let history = a.get(&user(), &id).await.unwrap().signals;
    assert_eq!(history.len(), 3);
    assert_eq!(history[1]["status"], "dead_letter");
    assert_eq!(w.drain(&id, 3).await, WorkflowRunState::Succeeded);
    assert_eq!(
        step_output(&w.store, &id, "steps.wait").await.unwrap()["input"],
        3
    );
}

#[tokio::test]
async fn signal_parallel_waits_never_share_a_winner() {
    let w = World::new(&[]).await;
    let branch = json!([{"id":"next","await":{"any":[{"signal":"go"},{"after":"0s"}]}}]);
    w.mirror(
        "parallelism",
        spec(json!([{"id":"race","parallel":{"branches":[branch,branch]}}])),
    )
    .await;
    let id = w.start("parallelism", json!({})).await;
    w.admission()
        .signal(&user(), &id, "go", &json!(true), None)
        .await
        .unwrap();
    assert_eq!(w.drain(&id, 4).await, WorkflowRunState::Succeeded);
    let output = w.run_row(&id).await.output.unwrap()["race"]["output"].clone();
    let mut kinds: Vec<_> = output
        .as_array()
        .unwrap()
        .iter()
        .map(|v| v["next"]["output"]["kind"].as_str().unwrap())
        .collect();
    kinds.sort();
    assert_eq!(kinds, vec!["signal", "timer"]);
}

fn checkpoint(version: &str) -> Value {
    spec(json!([{"id":"flow","machine":{
    "initial":"input.start","input":"input","maxTransitions":1,"onLimit":"checkpoint",
    "states":{
    "first":{"transitions":[{"to":"second"}]},
    "second":{"transitions":[{"to":"resume","with":"input.value"}]},
    "resume":{"transitions":[{"to":"finish"}]},
    "checkpoint":{"continue":{"version":version,"input":"{'start':machine.nextState,'value':state.input}"}},
    "finish":{"enter":[{"id":"ready","await":{"any":[{"signal":"ready"}]}}],"return":"{'version':'old','handles':run.openHandles,'value':state.input.value}"}
    }
    }}]))
}

#[tokio::test]
async fn continuation_versions_pending_inbox_and_transparent_delivery() {
    for (version, compatible, expected) in [
        ("latest", true, "new"),
        ("latest", false, "old"),
        ("pin", true, "old"),
    ] {
        let w = World::new(&[]).await;
        let mut def = checkpoint(version);
        w.mirror("chain", def.clone()).await;
        let first = w.start("chain", json!({"start":"first","value":42})).await;
        let a = w.admission();
        let receipt = a
            .signal(&user(), &first, "extra", &json!("old"), Some("one"))
            .await
            .unwrap();
        def["signals"] = json!({"extra":{"type":"integer"}});
        def["steps"][0]["machine"]["states"]["finish"]["return"] =
            json!("{'version':'new','value':input.value}");
        if !compatible {
            def["input"]["schema"]["required"] = json!(["unavailable"]);
        }
        let mut tx = w.store.engine_tx().await.unwrap();
        workflows::upsert(&mut tx, ORG, PROJECT, "chain", &def, 2)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        assert_eq!(
            w.drain(&first, 6).await,
            WorkflowRunState::Continued,
            "{:?}",
            w.run_row(&first).await.failure
        );
        let old = w.run_row(&first).await;
        let next = old.successor_run_id.unwrap();
        assert_eq!(
            old.continuation_history.unwrap()["skippedUpgrade"],
            !compatible
        );
        assert_eq!(
            a.signal(&user(), &first, "extra", &json!("old"), Some("one"))
                .await
                .unwrap(),
            receipt
        );
        assert_eq!(
            w.run_row(&next).await.input,
            json!({"start":"resume","value":42})
        );
        assert_eq!(
            a.get(&user(), &next).await.unwrap().signals[0]["status"],
            if expected == "new" {
                "dead_letter"
            } else {
                "pending"
            }
        );
        a.signal(&user(), &first, "ready", &json!({}), None)
            .await
            .unwrap();
        assert_eq!(w.drain(&next, 4).await, WorkflowRunState::Succeeded);
        assert_eq!(
            step_output(&w.store, &next, "steps.flow").await.unwrap()["version"],
            expected
        );
    }
}

#[tokio::test]
async fn continuation_invalid_initial_compensates_and_nested_checkpoint_is_rejected() {
    let w = World::new(&[]).await;
    let mut def = checkpoint("pin");
    def["steps"][0]["machine"]["states"]["checkpoint"]["continue"]["input"] =
        json!("{'start':'missing'}");
    def["steps"][0]["onFailure"] = json!({"id":"caught","condition":"error.code == 'continuation_rejected'","then":[{"id":"ok","await":{"any":[{"after":"0s"}]}}]});
    let nested: WorkflowSpec = serde_json::from_value(spec(
        json!([{"id":"outer","condition":"true","then":def["steps"]}]),
    ))
    .unwrap();
    assert!(nested.validate().is_err());
    w.mirror("chain", def).await;
    let id = w.start("chain", json!({"start":"first","value":1})).await;
    assert_eq!(w.drain(&id, 4).await, WorkflowRunState::Succeeded);
    assert!(w.run_row(&id).await.successor_run_id.is_none());
    assert_eq!(
        step_state(&w.store, &id, "steps.flow.onFailure.caught.then.ok").await,
        Some(WorkflowStepState::Succeeded)
    );
}

#[tokio::test]
async fn continuation_reparents_open_handles_and_honors_cleanup_policy() {
    let w = World::new(&[]).await;
    let mut def = checkpoint("pin");
    def["steps"][0]["machine"]["states"]["first"]["enter"] = json!([
    {"id":"attached","workflow":{"workflow":"child","wait":false,"onParentClose":"cancel"}},
    {"id":"detached","workflow":{"workflow":"child","wait":false,"onParentClose":"abandon"}},
    {"id":"review","approval":{"title":"'review'","assignees":["user:shdrch"],"form":{"type":"object"},"decisions":["accept"],"wait":false}}
    ]);
    w.mirror("chain", def).await;
    w.mirror(
        "child",
        spec(json!([{"id":"wait","await":{"any":[{"signal":"go"}]}}])),
    )
    .await;
    let first = w.start("chain", json!({"start":"first","value":1})).await;
    let swarm = ulid::Ulid::generate().to_string();
    let mut tx = w.store.engine_tx().await.unwrap();
    sqlx::query("INSERT INTO swarms(id,org_id,project,owner,state,ttl_s,expires_at) VALUES($1,$2,$3,$4,'open',3600,now()+interval '1 hour')").bind(&swarm).bind(ORG).bind(PROJECT).bind(user().sub()).execute(&mut *tx).await.unwrap();
    for policy in ["cancel", "abandon"] {
        sqlx::query("INSERT INTO board_items(id,swarm_id,org_id,title,status,created_by,owner_run_id,close_policy) VALUES($1,$2,$3,'review','blocked','owner',$4,$5)").bind(ulid::Ulid::generate().to_string()).bind(&swarm).bind(ORG).bind(&first).bind(policy).execute(&mut *tx).await.unwrap();
    }
    tx.commit().await.unwrap();
    assert_eq!(w.drain(&first, 8).await, WorkflowRunState::Continued);
    let next = w.run_row(&first).await.successor_run_id.unwrap();
    let handles = w.run_row(&next).await.open_handles;
    assert_eq!(handles["children"].as_array().unwrap().len(), 2);
    assert_eq!(handles["boardItems"].as_array().unwrap().len(), 2);
    assert_eq!(handles["approvals"].as_array().unwrap().len(), 1);
    w.admission()
        .signal(&user(), &first, "ready", &json!({}), None)
        .await
        .unwrap();
    assert_eq!(w.drain(&next, 5).await, WorkflowRunState::Succeeded);
    assert_eq!(
        step_output(&w.store, &next, "steps.flow").await.unwrap()["handles"],
        handles
    );
    for child in handles["children"].as_array().unwrap() {
        assert_eq!(
            w.run_row(child["id"].as_str().unwrap()).await.state == WorkflowRunState::Canceled,
            child["policy"] == "cancel"
        );
    }
    let mut c = w.store.engine_conn().await.unwrap();
    let states: Vec<String> = sqlx::query_scalar(
        "SELECT status FROM board_items WHERE owner_run_id=$1 ORDER BY close_policy",
    )
    .bind(&next)
    .fetch_all(&mut *c)
    .await
    .unwrap();
    assert_eq!(states, vec!["blocked", "canceled"]);
}

#[tokio::test]
async fn continuation_parent_wait_and_delivery_race_follow_the_same_successor() {
    let w = World::new(&[]).await;
    w.mirror("chain", checkpoint("latest")).await;
    w.mirror("observer",spec(json!([
 {"id":"launch","workflow":{"workflow":"chain","input":"input","wait":false,"onParentClose":"cancel"}},
 {"id":"observe","await":{"any":[{"workflow":{"run":"steps.launch.output.runId"}}]}}
 ]))).await;
    let parent = w
        .start("observer", json!({"start":"first","value":42}))
        .await;
    assert_eq!(w.drain(&parent, 3).await, WorkflowRunState::Running);
    let original = step_output(&w.store, &parent, "steps.launch")
        .await
        .unwrap()["runId"]
        .as_str()
        .unwrap()
        .to_owned();
    for _ in 0..3 {
        daimyo_workflow::advance_one(&w.deps, &original)
            .await
            .unwrap();
    }
    let admission = w.admission();
    let sender = user();
    let (state, receipt) = tokio::join!(
        w.drain(&original, 3),
        admission.signal(&sender, &original, "ready", &Value::Null, Some("race"))
    );
    receipt.unwrap();
    assert_eq!(state, WorkflowRunState::Continued);
    assert_eq!(w.drain(&parent, 2).await, WorkflowRunState::Running);
    let successor = w.run_row(&original).await.successor_run_id.unwrap();
    assert_eq!(w.drain(&successor, 4).await, WorkflowRunState::Succeeded);
    assert!(w.run_row(&parent).await.needs_advance);
    assert_eq!(w.drain(&parent, 2).await, WorkflowRunState::Succeeded);
    let observed = step_output(&w.store, &parent, "steps.observe")
        .await
        .unwrap();
    assert_eq!(observed["runId"], successor);
    assert_eq!(observed["outcome"], "succeeded");
}

#[tokio::test]
async fn terminal_transitions_at_limit_keep_the_current_input() {
    let w = World::new(&[]).await;
    w.mirror("terminal",spec(json!([
        {"id":"flow","machine":{"initial":"first","maxTransitions":1,"states":{
            "first":{"transitions":[{"to":"second","with":"state.input.payload"}]},
            "second":{"transitions":[{"to":"end"}]},
            "end":{"return":"state.input"}
        }}},
        {"id":"roll","machine":{"initial":"first","maxTransitions":1,"onLimit":"limit","states":{
            "first":{"transitions":[{"to":"second"}]},
            "second":{"transitions":[{"to":"end"}]},
            "limit":{"return":"false"},
            "end":{"continue":{"version":"pin","input":"state.input"}}
        }}}
    ]))).await;
    let input = json!({"payload":{"test":42}});
    let run = w.start("terminal", input.clone()).await;
    assert_eq!(
        w.drain(&run, 6).await,
        WorkflowRunState::Continued,
        "{:?}",
        w.run_row(&run).await.failure
    );
    assert_eq!(
        step_output(&w.store, &run, "steps.flow").await,
        Some(input["payload"].clone())
    );
    let next = w.run_row(&run).await.successor_run_id.unwrap();
    assert_eq!(w.run_row(&next).await.input, input);
}

/// A request that meets a closing swarm waits for the close and is refused. An
/// item put on the board of a closed swarm would never be worked on.
#[tokio::test]
async fn a_board_request_never_lands_in_a_swarm_that_is_closing() {
    let w = World::new(&[]).await;
    let swarm = ulid::Ulid::generate().to_string();
    let mut tx = w.store.engine_tx().await.unwrap();
    sqlx::query("INSERT INTO swarms(id,org_id,project,owner,state,ttl_s,expires_at) VALUES($1,$2,$3,$4,'open',3600,now()+interval '1 hour')").bind(&swarm).bind(ORG).bind(PROJECT).bind(user().sub()).execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    w.mirror(
        "ask",
        spec(json!([{"id":"ask","board":{"swarm":"input.s","request":{"title":"Review"}}}])),
    )
    .await;
    let run = w.start("ask", json!({"s":swarm})).await;

    let mut closing = w.store.engine_tx().await.unwrap();
    let id = daimyo_types::ids::SwarmId::new(swarm.clone()).unwrap();
    daimyo_store::swarms::lock(&mut closing, &id).await.unwrap();
    sqlx::query("UPDATE swarms SET state='closed' WHERE id=$1")
        .bind(&swarm)
        .execute(&mut *closing)
        .await
        .unwrap();
    let (state, ()) = tokio::join!(w.drain(&run, 3), async {
        // The request is waiting for the close by now.
        let waits = async {
            loop {
                let mut tx = w.store.engine_tx().await.unwrap();
                let blocked: bool = sqlx::query_scalar(
                    "SELECT EXISTS (SELECT FROM pg_stat_activity WHERE datname=current_database()
                     AND wait_event_type='Lock')",
                )
                .fetch_one(&mut *tx)
                .await
                .unwrap();
                if blocked {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(10), waits)
            .await
            .expect("the request waits for the close");
        closing.commit().await.unwrap();
    });
    assert_eq!(state, WorkflowRunState::Failed);
    let mut tx = w.store.engine_tx().await.unwrap();
    let items: i64 = sqlx::query_scalar("SELECT count(*) FROM board_items WHERE swarm_id=$1")
        .bind(&swarm)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(items, 0);
}

#[tokio::test]
async fn unassigned_request_survives_sweep_and_wait_cancel_observes_completion() {
    let w = World::new(&[]).await;
    let swarm = ulid::Ulid::generate().to_string();
    let mut tx = w.store.engine_tx().await.unwrap();
    sqlx::query("INSERT INTO swarms(id,org_id,project,owner,state,ttl_s,expires_at) VALUES($1,$2,$3,$4,'open',3600,now()+interval '1 hour')").bind(&swarm).bind(ORG).bind(PROJECT).bind(user().sub()).execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    w.mirror("pool",spec(json!([
        {"id":"pool","board":{"swarm":"input.s","request":{"title":"Review"}}},
        {"id":"gate","await":{"any":[{"signal":"claimed"}]}},
        {"id":"stop","board":{"swarm":"input.s","cancel":{"item":"steps.pool.output.id","mode":"wait"}}}
    ]))).await;
    let run = w.start("pool", json!({"s":swarm})).await;
    assert_eq!(w.drain(&run, 3).await, WorkflowRunState::Running);
    let item = step_output(&w.store, &run, "steps.pool").await.unwrap();
    let id = item["id"].as_str().unwrap();
    let mut tx = w.store.engine_tx().await.unwrap();
    daimyo_store::board::wake(&mut tx, id).await.unwrap();
    daimyo_store::board::sweep(&mut tx).await.unwrap();
    let claim=sqlx::query("UPDATE board_items SET status='in_progress',assignee='reviewer',lease_expires_at=now() WHERE id=$1 AND status='open' AND assignee IS NULL AND completion IS NULL").bind(id).execute(&mut *tx).await.unwrap();
    assert_eq!(claim.rows_affected(), 1);
    tx.commit().await.unwrap();
    w.admission()
        .signal(&user(), &run, "claimed", &Value::Null, None)
        .await
        .unwrap();
    assert_eq!(w.drain(&run, 3).await, WorkflowRunState::Running);
    let mut tx = w.store.engine_tx().await.unwrap();
    let done=sqlx::query("UPDATE board_items SET status='done',result='42' WHERE id=$1 AND status='cancel_requested' AND lease_expires_at IS NULL AND steer_pending AND completion IS NULL").bind(id).execute(&mut *tx).await.unwrap();
    assert_eq!(done.rows_affected(), 1);
    tx.commit().await.unwrap();
    assert!(w.run_row(&run).await.needs_advance);
    assert_eq!(w.drain(&run, 3).await, WorkflowRunState::Succeeded);
    assert_eq!(
        step_output(&w.store, &run, "steps.stop").await.unwrap()["result"],
        42
    );
}

#[tokio::test]
async fn state_failure_routes_in_order_with_completed_visit_outputs_and_error_context() {
    let w = World::new(&[("siege/prepare", json!("ready"))]).await;
    w.launcher.refuse("siege/strict");
    w.mirror("recover",spec(json!([{"id":"flow","machine":{
        "initial":"first","maxTransitions":1,"onLimit":"wrong",
        "states":{
            "first":{"transitions":[{"to":"check"}]},
            "check":{"enter":[agent("prepare","prepare","state.input"),agent("check","strict","input")],
                "return":"false",
                "onFailure":[
                    {"when":"error.code == 'timeout'","to":"wrong"},
                    {"when":"error.code == 'step_failed' && error.state == state.name && error.transitions == machine.transitions",
                     "to":"end","with":"[error.path, error.message, error.state, error.transitions, steps.prepare.output, run.id, state.input, input]"},
                    {"to":"wrong"}
                ]},
            "end":{"return":"state.input"},
            "wrong":{"return":"false"}
        }
    }}]))).await;
    let input = json!({"id":"draft"});
    let id = w.start("recover", input.clone()).await;
    assert_eq!(
        w.drain(&id, 6).await,
        WorkflowRunState::Succeeded,
        "{:?}",
        w.run_row(&id).await.failure
    );
    assert_eq!(
        step_output(&w.store, &id, "steps.flow").await,
        Some(json!([
            "steps.flow.visit[1-1:check].check",
            "input does not match the schema of strict",
            "check",
            1,
            "ready",
            id,
            input,
            input
        ]))
    );
}

#[tokio::test]
async fn state_failure_limit_inherits_input_and_unmatched_errors_reach_outer_handler() {
    let w = World::new(&[]).await;
    w.launcher.refuse("siege/strict");
    let mut machine = json!({"initial":"retry","maxTransitions":1,"onLimit":"limit","input":"input.value",
        "states":{"retry":{"enter":[agent("bad","strict","input")],"transitions":[{"to":"limit"}],
            "onFailure":[{"to":"retry"}]},"limit":{"return":"[machine.nextState,state.input]"}}});
    let limited = machine.clone();
    machine["states"]["retry"]["onFailure"][0]["when"] = json!("false");
    w.mirror(
        "retry",
        spec(json!([
            {"id":"limited","machine":limited},
            {"id":"bubble","machine":machine,"onFailure":agent("handle","handle","error.message")}
        ])),
    )
    .await;
    let id = w.start("retry", json!({"value":42})).await;
    assert_eq!(
        w.drain(&id, 8).await,
        WorkflowRunState::Succeeded,
        "{:?}",
        w.run_row(&id).await.failure
    );
    assert_eq!(
        step_output(&w.store, &id, "steps.limited").await,
        Some(json!(["retry", 42]))
    );
    assert_eq!(
        step_row(&w.store, &id, "steps.bubble")
            .await
            .error
            .as_deref(),
        Some("input does not match the schema of strict")
    );
    assert_eq!(
        step_row(&w.store, &id, "steps.bubble.onFailure.handle")
            .await
            .state,
        WorkflowStepState::Succeeded
    );
}

fn deferred_review(id: &str) -> Value {
    json!({"id":id,"approval":{"wait":false,"title":"'Review'","assignees":["user:shdrch"],"form":{"type":"object"},"decisions":["accept"]}})
}

#[tokio::test]
async fn approval_waits_snapshot_handles_aggregate_and_expire_once() {
    let w = World::new(&[]).await;
    let both = "[steps.a.output.approvalId,steps.b.output.approvalId,steps.a.output.approvalId]";
    w.mirror("reviews",spec(json!([
        deferred_review("a"),deferred_review("b"),
        {"id":"first","await":{"any":[{"approval":{"ids":"run.openHandles.approvals","mode":"any"}}]}},
        {"id":"both","await":{"any":[{"approval":{"ids":both,"mode":"all"}}]}},
        {"id":"one","await":{"any":[{"approval":{"id":"steps.a.output.approvalId"}}]}},
        {"id":"short","await":{"any":[{"approval":"steps.a.output.approvalId"}]}},
        {"id":"empty","await":{"any":[{"approval":{"ids":"run.openHandles.approvals"}}]}}
    ]))).await;
    let run = w.start("reviews", json!({})).await;
    assert_eq!(w.drain(&run, 3).await, WorkflowRunState::Running);
    let a = step_output(&w.store, &run, "steps.a").await.unwrap()["approvalId"]
        .as_str()
        .unwrap()
        .to_owned();
    let b = step_output(&w.store, &run, "steps.b").await.unwrap()["approvalId"]
        .as_str()
        .unwrap()
        .to_owned();
    w.approvals()
        .resolve(
            &user(),
            &a,
            Resolution {
                decision: "accept".into(),
                values: json!({"note":"yes"}),
            },
        )
        .await
        .unwrap();
    assert_eq!(w.drain(&run, 3).await, WorkflowRunState::Running);
    let resolved = json!({"approvalId":a,"outcome":"resolved","decision":"accept","values":{"note":"yes"},"resolvedBy":"user:shdrch"});
    assert_eq!(
        step_output(&w.store, &run, "steps.first").await,
        Some(json!({"kind":"approval","results":[resolved],"pendingIds":[b]}))
    );
    let mut conn = w.store.engine_conn().await.unwrap();
    sqlx::query("UPDATE approvals SET expires_at=now()-interval '1 minute' WHERE id=$1")
        .bind(&b)
        .execute(&mut *conn)
        .await
        .unwrap();
    assert_eq!(
        w.drain(&run, 4).await,
        WorkflowRunState::Succeeded,
        "{:?}",
        w.run_row(&run).await.failure
    );
    let expired =
        json!({"approvalId":b,"outcome":"expired","decision":null,"values":null,"resolvedBy":null});
    assert_eq!(
        step_output(&w.store, &run, "steps.both").await,
        Some(json!({"kind":"approval","results":[resolved,expired],"pendingIds":[]}))
    );
    let mut single = resolved;
    single["kind"] = json!("approval");
    for path in ["steps.one", "steps.short"] {
        assert_eq!(
            step_output(&w.store, &run, path).await.as_ref(),
            Some(&single)
        );
    }
    assert_eq!(
        step_output(&w.store, &run, "steps.empty").await,
        Some(json!({"kind":"approval","results":[],"pendingIds":[]}))
    );
    let count: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM audit WHERE action='approval::expire' AND detail->>'approvalId'=$1",
    )
    .bind(&b)
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(count, 1);
}

#[tokio::test]
async fn workflow_signal_can_cross_owners_by_policy_but_join_and_cancel_cannot() {
    let w = World::new(&[]).await;
    w.mirror(
        "cicada-intent",
        spec(json!([{"id":"wait","await":{"any":[{"signal":"merge"}]}}])),
    )
    .await;
    let target = w.start("cicada-intent", json!({})).await;
    assert_eq!(w.drain(&target, 2).await, WorkflowRunState::Running);
    let send = json!({"id":"send","workflow":{"signal":{"run":"input.target","name":"merge","input":"run.id"}}});
    let join = json!({"id":"join","await":{"any":[{"workflow":{"run":"input.target"}}]}});
    let cancel = json!({"id":"stop","workflow":{"cancel":{"run":"input.target"}}});
    for (name, step, sub, expected) in [
        (
            "denied",
            send.clone(),
            "trigger:other",
            WorkflowRunState::Failed,
        ),
        (
            "join",
            join,
            "trigger:ext.gitlab.push",
            WorkflowRunState::Failed,
        ),
        (
            "cancel",
            cancel,
            "trigger:ext.gitlab.push",
            WorkflowRunState::Failed,
        ),
        (
            "allowed",
            send,
            "trigger:ext.gitlab.push",
            WorkflowRunState::Succeeded,
        ),
    ] {
        w.mirror(name, spec(json!([step]))).await;
        let sender = Principal::Service {
            org: ORG.parse().unwrap(),
            id: sub.into(),
        };
        let run = w
            .admission()
            .start(
                &sender,
                StartWorkflow {
                    org: ORG.parse().unwrap(),
                    project: PROJECT.parse().unwrap(),
                    workflow: name.into(),
                    input: json!({"target":target}),
                    idempotency_key: None,
                    trigger: TriggerInfo::new(TriggerKind::Api, sub),
                },
            )
            .await
            .unwrap()
            .id;
        assert_eq!(
            w.drain(&run, 3).await,
            expected,
            "{name}: {:?}",
            w.run_row(&run).await.failure
        );
        let inbox = w.admission().get(&user(), &target).await.unwrap().signals;
        if expected == WorkflowRunState::Succeeded {
            assert_eq!(inbox.len(), 1);
            assert_eq!(w.drain(&target, 3).await, WorkflowRunState::Succeeded);
            assert_eq!(
                step_output(&w.store, &target, "steps.wait").await.unwrap()["input"],
                run
            );
        } else {
            assert!(inbox.is_empty());
            assert_eq!(w.run_row(&target).await.state, WorkflowRunState::Running);
        }
    }
}

#[tokio::test]
async fn approval_lists_cannot_read_or_expire_another_runs_approval() {
    let w = World::new(&[]).await;
    w.mirror(
        "owner",
        spec(json!([
            deferred_review("review"),{"id":"park","await":{"any":[{"signal":"next"}]}}
        ])),
    )
    .await;
    let owner = w.start("owner", json!({})).await;
    assert_eq!(w.drain(&owner, 2).await, WorkflowRunState::Running);
    let approval = step_output(&w.store, &owner, "steps.review").await.unwrap();
    let id = approval["approvalId"].as_str().unwrap();
    let mut conn = w.store.engine_conn().await.unwrap();
    sqlx::query("UPDATE approvals SET expires_at=now()-interval '1 minute' WHERE id=$1")
        .bind(id)
        .execute(&mut *conn)
        .await
        .unwrap();
    w.mirror(
        "foreign",
        spec(json!([
            {"id":"check","await":{"any":[{"approval":{"ids":"input.ids"}}]}}
        ])),
    )
    .await;
    let other = w.start("foreign", json!({"ids":[id]})).await;
    assert_eq!(w.drain(&other, 2).await, WorkflowRunState::Failed);
    assert_eq!(
        step_row(&w.store, &other, "steps.check")
            .await
            .error
            .as_deref(),
        Some("unknown approval")
    );
    assert_eq!(
        daimyo_store::approvals::get(&mut conn, id)
            .await
            .unwrap()
            .unwrap()
            .state,
        daimyo_store::approvals::ApprovalState::Open
    );
}

#[tokio::test]
async fn approval_resolved_before_continue_remains_awaitable_by_successor() {
    let w = World::new(&[]).await;
    w.mirror(
        "handoff-approval",
        spec(json!([{
            "id": "m",
            "machine": {
                "initial": "input.start",
                "maxTransitions": 4,
                "states": {
                    "ask": {
                        "enter": [
                            deferred_review("review"),
                            {"id": "gate", "await": {"any": [{"signal": "roll"}]}}
                        ],
                        "transitions": [
                            {"to": "handoff", "with": "steps.review.output.approvalId"}
                        ]
                    },
                    "handoff": {
                        "continue": {
                            "input": "{\"start\":\"collect\",\"approvalId\":state.input}"
                        }
                    },
                    "collect": {
                        "enter": [
                            {"id": "wait", "await": {"any": [{"approval": {"ids": "[state.input.approvalId]", "mode": "any"}}]}}
                        ],
                        "transitions": [
                            {"to": "done", "with": "steps.wait.output"}
                        ]
                    },
                    "done": {
                        "return": "state.input"
                    }
                }
            }
        }])),
    )
    .await;
    let run1 = w.start("handoff-approval", json!({"start": "ask"})).await;
    assert_eq!(w.drain(&run1, 6).await, WorkflowRunState::Running);
    let approval_id = step_output(&w.store, &run1, "steps.m.visit[1-0:ask].review")
        .await
        .unwrap()["approvalId"]
        .as_str()
        .unwrap()
        .to_owned();
    // Resolve the approval BEFORE continuation so continuation leaves workflow_run_id on run1.
    let mut conn = w.store.engine_conn().await.unwrap();
    let settled = daimyo_store::approvals::resolve(
        &mut conn,
        &approval_id,
        "approved",
        &json!({}),
        "user:alice",
    )
    .await
    .unwrap();
    assert!(settled);
    w.admission()
        .signal(&user(), &run1, "roll", &json!({}), None)
        .await
        .unwrap();
    assert_eq!(w.drain(&run1, 6).await, WorkflowRunState::Continued);
    let run2 = w.run_row(&run1).await.successor_run_id.unwrap();
    // Confirm the resolved approval stayed attached to run1, yet run2 can still await it.
    assert_eq!(
        daimyo_store::approvals::get(&mut conn, &approval_id)
            .await
            .unwrap()
            .unwrap()
            .workflow_run_id,
        run1
    );
    assert_eq!(
        w.drain(&run2, 8).await,
        WorkflowRunState::Succeeded,
        "{:?}",
        w.run_row(&run2).await.failure
    );
    let out = step_output(&w.store, &run2, "steps.m").await.unwrap();
    assert_eq!(out["results"][0]["approvalId"], approval_id);
    assert_eq!(out["results"][0]["outcome"], "resolved");
    assert_eq!(out["results"][0]["decision"], "approved");
}

#[tokio::test]
async fn explain_event_says_which_check_fails_and_changes_nothing() {
    use daimyo_workflow::{ExplainProbe, ExplainVerdict};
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
    let a = world.admission();
    let probe = |subject: &str, status: &str| ExplainProbe::Event {
        subject: subject.into(),
        event: serde_json::to_value(CloudEvent::new(
            "/orgs/seven30/projects/siege",
            "daimyo.seven30.ext.ci",
            "daimyo.ext.v1",
            1,
            json!({"status": status}),
        ))
        .unwrap(),
    };

    let wrong = a
        .explain(&user(), &id, probe("daimyo.seven30.ext.deploy", "ok"))
        .await
        .unwrap();
    assert!(!wrong.wakes);
    assert_eq!(wrong.waiters[0].verdict, ExplainVerdict::NoMatch);
    assert_eq!(wrong.waiters[0].checks.last().unwrap().check, "subject");

    let failed = a
        .explain(&user(), &id, probe("daimyo.seven30.ext.ci", "failed"))
        .await
        .unwrap();
    assert_eq!(failed.waiters[0].checks.last().unwrap().check, "filter");
    assert_eq!(failed.blocked_on[0].step_path, "steps.deployed");

    let ok = a
        .explain(&user(), &id, probe("daimyo.seven30.ext.ci", "ok"))
        .await
        .unwrap();
    assert!(ok.wakes, "{}", ok.summary);
    // A dry run: the wait is still open and the step still running.
    assert_eq!(w_state(&world, &id).await, WorkflowRunState::Running);
    let again = a
        .explain(&user(), &id, probe("daimyo.seven30.ext.ci", "ok"))
        .await
        .unwrap();
    assert!(again.wakes);

    // A run that has ended completes nothing, whatever its waits say.
    a.cancel(&user(), &id).await.unwrap();
    let ended = a
        .explain(&user(), &id, probe("daimyo.seven30.ext.ci", "ok"))
        .await
        .unwrap();
    assert!(!ended.wakes);
    assert!(ended.waiters.is_empty());
    assert!(
        ended.summary.starts_with("not delivered: run"),
        "{}",
        ended.summary
    );
}

/// Review finding 1: a signal probe addressed to a continued run follows
/// `successorRunId` to the active run, as delivery does.
#[tokio::test]
async fn explain_signal_follows_a_continued_run_to_its_successor() {
    use daimyo_workflow::ExplainProbe;
    let w = World::new(&[]).await;
    w.mirror(
        "chain",
        spec(json!([{"id":"wait","await":{"any":[{"signal":"go"},{"after":"1h"}]}}])),
    )
    .await;
    let first = w.start("chain", json!({})).await;
    let second = w.start("chain", json!({})).await;
    assert_eq!(w.drain(&second, 2).await, WorkflowRunState::Running);
    let mut tx = w.store.engine_tx().await.unwrap();
    sqlx::query("UPDATE workflow_runs SET state='continued', successor_run_id=$2 WHERE id=$1")
        .bind(&first)
        .bind(&second)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let a = w.admission();
    let report = a
        .explain(
            &user(),
            &first,
            ExplainProbe::Signal {
                name: "go".into(),
                input: Value::Null,
            },
        )
        .await
        .unwrap();
    assert_eq!(report.run_id, second);
    assert_eq!(report.followed_from.as_deref(), Some(first.as_str()));
    assert!(report.wakes, "{}", report.summary);

    // A signal delivered through the old id is found through it too.
    let receipt = a
        .signal(&user(), &first, "go", &Value::Null, None)
        .await
        .unwrap();
    let live = a
        .explain(
            &user(),
            &first,
            ExplainProbe::SignalId {
                id: receipt["id"].as_str().unwrap().into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(live.run_id, second);
    assert!(live.wakes, "{}", live.summary);
}

async fn w_state(world: &World, id: &str) -> WorkflowRunState {
    world.run_row(id).await.state
}

#[tokio::test]
async fn explain_signal_matches_the_engine_without_consuming() {
    use daimyo_workflow::{ExplainProbe, ExplainVerdict};
    let w = World::new(&[]).await;
    let mut definition = spec(json!([
    {"id":"latest","await":{"any":[{"signal":{"name":"edit","mode":"latest","filter":"signal.input.doc == input.doc","orderBy":"signal.input.rev","supersedeThrough":"input.rev"}},{"after":"1h"}]}}
    ]));
    definition["signals"] = json!({"edit":{"schema":{"type":"object"}}});
    w.mirror("explain-signals", definition).await;
    let id = w
        .start("explain-signals", json!({"doc":"guide","rev":7}))
        .await;
    assert_eq!(w.drain(&id, 2).await, WorkflowRunState::Running);
    let a = w.admission();
    let send = |input: Value| ExplainProbe::Signal {
        name: "edit".into(),
        input,
    };

    let other_doc = a
        .explain(&user(), &id, send(json!({"doc":"other","rev":9})))
        .await
        .unwrap();
    assert_eq!(other_doc.waiters[0].verdict, ExplainVerdict::NoMatch);
    assert_eq!(other_doc.waiters[0].checks.last().unwrap().check, "filter");

    let stale = a
        .explain(&user(), &id, send(json!({"doc":"guide","rev":6})))
        .await
        .unwrap();
    assert_eq!(stale.waiters[0].verdict, ExplainVerdict::Superseded);

    let bad = a.explain(&user(), &id, send(json!("nope"))).await.unwrap();
    assert!(bad.waiters.is_empty());
    assert!(
        bad.summary.starts_with("not delivered: schema"),
        "{}",
        bad.summary
    );

    let fresh = a
        .explain(&user(), &id, send(json!({"doc":"guide","rev":12})))
        .await
        .unwrap();
    assert!(fresh.wakes, "{}", fresh.summary);

    // A pending rev 13 outranks a probe of rev 12 under `latest`.
    let receipt = a
        .signal(&user(), &id, "edit", &json!({"doc":"guide","rev":13}), None)
        .await
        .unwrap();
    let outranked = a
        .explain(&user(), &id, send(json!({"doc":"guide","rev":12})))
        .await
        .unwrap();
    assert_eq!(outranked.waiters[0].verdict, ExplainVerdict::Outranked);

    // Nothing the probes did was kept: only the real signal is in the inbox,
    // still pending, and it is the one that wins.
    let history = a.get(&user(), &id).await.unwrap().signals;
    assert_eq!(history.len(), 1);
    assert_eq!(history[0]["status"], "pending");
    let live = a
        .explain(
            &user(),
            &id,
            ExplainProbe::SignalId {
                id: receipt["id"].as_str().unwrap().into(),
            },
        )
        .await
        .unwrap();
    assert!(live.wakes, "{}", live.summary);
    assert_eq!(w.drain(&id, 2).await, WorkflowRunState::Succeeded);
    let consumed = a
        .explain(
            &user(),
            &id,
            ExplainProbe::SignalId {
                id: receipt["id"].as_str().unwrap().into(),
            },
        )
        .await
        .unwrap();
    assert_eq!(consumed.recorded.unwrap()["status"], "consumed");
}

#[tokio::test]
async fn a_workflow_swarm_member_runs_its_board_items_and_its_runs_settle_them() {
    let w = World::new(&[("siege/attack", json!({"findings": 2}))]).await;
    w.mirror(
        "builder",
        spec(json!([agent(
            "attack",
            "attack",
            "{\"title\": input.item.title}"
        )])),
    )
    .await;
    w.mirror(
        "slow",
        spec(json!([{"id": "pause", "timer": {"until": "\"2999-01-01T00:00:00Z\""}}])),
    )
    .await;
    let swarm = ulid::Ulid::generate().to_string();
    let (built, stopped) = (
        ulid::Ulid::generate().to_string(),
        ulid::Ulid::generate().to_string(),
    );
    let mut tx = w.store.engine_tx().await.unwrap();
    sqlx::query("INSERT INTO swarms(id,org_id,project,owner,state,ttl_s,expires_at) VALUES($1,$2,$3,$4,'open',3600,now()+interval '1 hour')").bind(&swarm).bind(ORG).bind(PROJECT).bind(user().sub()).execute(&mut *tx).await.unwrap();
    let principal = serde_json::to_value(user()).unwrap();
    for (alias, workflow) in [("builder", "builder"), ("sleeper", "slow")] {
        assert!(
            daimyo_store::board_members::add(
                &mut tx,
                &swarm,
                ORG,
                PROJECT,
                alias,
                workflow,
                &principal,
                daimyo_kernel::member::ClosePolicy::Abandon,
            )
            .await
            .unwrap()
        );
    }
    assert!(
        !daimyo_store::board_members::add(
            &mut tx,
            &swarm,
            ORG,
            PROJECT,
            "builder",
            "slow",
            &principal,
            daimyo_kernel::member::ClosePolicy::Abandon,
        )
        .await
        .unwrap(),
        "an alias is one member"
    );
    for (id, alias) in [(&built, "builder"), (&stopped, "sleeper")] {
        sqlx::query("INSERT INTO board_items(id,swarm_id,org_id,title,status,created_by,assignee,input) VALUES($1,$2,$3,'compile','open','owner',$4,'{\"crate\":\"x\"}')").bind(id).bind(&swarm).bind(ORG).bind(alias).execute(&mut *tx).await.unwrap();
    }
    tx.commit().await.unwrap();

    let admission = w.admission();
    assert_eq!(
        daimyo_workflow::board_members::dispatch_once(&admission)
            .await
            .unwrap(),
        2
    );
    // Re-dispatching starts nothing new.
    assert_eq!(
        daimyo_workflow::board_members::dispatch_once(&admission)
            .await
            .unwrap(),
        0
    );
    let run_of = |item: String| {
        let store = w.store.share();
        async move {
            let mut tx = store.engine_tx().await.unwrap();
            let (run, status): (Option<String>, String) =
                sqlx::query_as("SELECT member_run_id, status FROM board_items WHERE id=$1")
                    .bind(&item)
                    .fetch_one(&mut *tx)
                    .await
                    .unwrap();
            (run.expect("bound to a run"), status)
        }
    };
    let (build_run, status) = run_of(built.clone()).await;
    assert_eq!(status, "in_progress");
    let row = w.run_row(&build_run).await;
    assert_eq!(row.input["item"]["title"], json!("compile"));
    assert_eq!(row.input["input"], json!({"crate": "x"}));

    // The run's end settles the item with its output.
    assert_eq!(w.drain(&build_run, 12).await, WorkflowRunState::Succeeded);
    let mut tx = w.store.engine_tx().await.unwrap();
    let (status, result, completion): (String, Option<Value>, Value) =
        sqlx::query_as("SELECT status, result, completion FROM board_items WHERE id=$1")
            .bind(&built)
            .fetch_one(&mut *tx)
            .await
            .unwrap();
    assert_eq!(status, "done");
    assert!(result.is_some());
    assert_eq!(completion["author"], json!(format!("workflow:{build_run}")));

    // Canceling an item cancels its run, whose end records the cancel.
    let (sleep_run, _) = run_of(stopped.clone()).await;
    daimyo_store::board::cancel(&mut tx, std::slice::from_ref(&stopped), "no longer needed")
        .await
        .unwrap();
    tx.commit().await.unwrap();
    daimyo_workflow::board_members::dispatch_once(&admission)
        .await
        .unwrap();
    assert_eq!(
        w.settle(&sleep_run, Duration::from_secs(5)).await,
        WorkflowRunState::Canceled
    );
    let mut tx = w.store.engine_tx().await.unwrap();
    let status: String = sqlx::query_scalar("SELECT status FROM board_items WHERE id=$1")
        .bind(&stopped)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(status, "canceled");
}

// A swarm closing is a cascade, not an explicit cancel: each workflow
// member's running runs follow its declared `onParentClose` (INV-BOARD-8).
// Before, a member could not choose (closing never touched its runs), and
// the dispatcher still started runs for items of a closed swarm.
#[tokio::test]
async fn a_closing_swarm_cancels_or_abandons_member_runs_by_policy_and_starts_none() {
    use daimyo_kernel::member::ClosePolicy;
    let w = World::new(&[]).await;
    w.mirror(
        "slow",
        spec(json!([{"id": "pause", "timer": {"until": "\"2999-01-01T00:00:00Z\""}}])),
    )
    .await;
    let swarm = ulid::Ulid::generate().to_string();
    let [kept, stopped, late] = [(); 3].map(|()| ulid::Ulid::generate().to_string());
    let mut tx = w.store.engine_tx().await.unwrap();
    sqlx::query("INSERT INTO swarms(id,org_id,project,owner,state,ttl_s,expires_at) VALUES($1,$2,$3,$4,'open',3600,now()+interval '1 hour')").bind(&swarm).bind(ORG).bind(PROJECT).bind(user().sub()).execute(&mut *tx).await.unwrap();
    let principal = serde_json::to_value(user()).unwrap();
    for (alias, policy) in [
        ("keeper", ClosePolicy::Abandon),
        ("stopper", ClosePolicy::Cancel),
    ] {
        assert!(
            daimyo_store::board_members::add(
                &mut tx, &swarm, ORG, PROJECT, alias, "slow", &principal, policy
            )
            .await
            .unwrap()
        );
    }
    for (id, alias) in [(&kept, "keeper"), (&stopped, "stopper")] {
        sqlx::query("INSERT INTO board_items(id,swarm_id,org_id,title,status,created_by,assignee) VALUES($1,$2,$3,'rollout','open','owner',$4)").bind(id).bind(&swarm).bind(ORG).bind(alias).execute(&mut *tx).await.unwrap();
    }
    tx.commit().await.unwrap();
    let admission = w.admission();
    assert_eq!(
        daimyo_workflow::board_members::dispatch_once(&admission)
            .await
            .unwrap(),
        2
    );
    let run_of = |item: String| {
        let store = w.store.share();
        async move {
            let mut tx = store.engine_tx().await.unwrap();
            sqlx::query_scalar::<_, Option<String>>(
                "SELECT member_run_id FROM board_items WHERE id=$1",
            )
            .bind(&item)
            .fetch_one(&mut *tx)
            .await
            .unwrap()
        }
    };
    let kept_run = run_of(kept.clone()).await.expect("kept run");
    let stopped_run = run_of(stopped.clone()).await.expect("stopped run");

    // An item queued just before the close, then the swarm closes.
    let mut tx = w.store.engine_tx().await.unwrap();
    sqlx::query("INSERT INTO board_items(id,swarm_id,org_id,title,status,created_by,assignee) VALUES($1,$2,$3,'late','open','owner','keeper')").bind(&late).bind(&swarm).bind(ORG).execute(&mut *tx).await.unwrap();
    sqlx::query("UPDATE swarms SET state='closed' WHERE id=$1")
        .bind(&swarm)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    daimyo_workflow::board_members::dispatch_once(&admission)
        .await
        .unwrap();
    assert_eq!(
        w.settle(&stopped_run, Duration::from_secs(5)).await,
        WorkflowRunState::Canceled,
        "a cancel member's run ends with its swarm"
    );
    assert!(
        !w.run_row(&kept_run).await.state.is_terminal(),
        "an abandon member's run outlives its swarm"
    );
    assert_eq!(
        run_of(late.clone()).await,
        None,
        "a closed swarm starts no run"
    );
    // The abandoned run still records its outcome on its item.
    let mut tx = w.store.engine_tx().await.unwrap();
    let status: String = sqlx::query_scalar("SELECT status FROM board_items WHERE id=$1")
        .bind(&kept)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(status, "in_progress");
}

// The last step of a machine can hand work to a workflow member: Cicada's delivery
// asks for its measurement and ends. A swarm with `closeOnMachineComplete` waits
// until that work has its run, which then outlives the swarm.
#[tokio::test]
async fn a_completed_machine_closes_its_swarm_after_its_last_item_has_a_run() {
    use daimyo_kernel::member::ClosePolicy;
    let w = World::new(&[]).await;
    w.mirror(
        "slow",
        spec(json!([{"id": "pause", "timer": {"until": "\"2999-01-01T00:00:00Z\""}}])),
    )
    .await;
    let [swarm, item] = [(); 2].map(|()| ulid::Ulid::generate().to_string());
    let mut tx = w.store.engine_tx().await.unwrap();
    sqlx::query("INSERT INTO swarms(id,org_id,project,owner,state,ttl_s,expires_at,close_on_machine_complete) VALUES($1,$2,$3,$4,'open',3600,now()+interval '1 hour',true)").bind(&swarm).bind(ORG).bind(PROJECT).bind(user().sub()).execute(&mut *tx).await.unwrap();
    let principal = serde_json::to_value(user()).unwrap();
    daimyo_store::board_members::add(
        &mut tx,
        &swarm,
        ORG,
        PROJECT,
        "measure",
        "slow",
        &principal,
        ClosePolicy::Abandon,
    )
    .await
    .unwrap();
    sqlx::query("INSERT INTO machine_instances(id,org_id,project,host_kind,host_id,def,def_hash,snapshot,state,status,principal) VALUES($1,$2,$3,'swarm',$1,'{}','h','{}','shipped','completed','{}')").bind(&swarm).bind(ORG).bind(PROJECT).execute(&mut *tx).await.unwrap();
    sqlx::query("INSERT INTO board_items(id,swarm_id,org_id,title,status,created_by,assignee) VALUES($1,$2,$3,'measure','open','machine','measure')").bind(&item).bind(&swarm).bind(ORG).execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();

    let mut tx = w.store.engine_tx().await.unwrap();
    let early = daimyo_store::swarms::claim_completed(&mut tx, "")
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(early, None, "its last item has no run yet");

    let admission = w.admission();
    daimyo_workflow::board_members::dispatch_once(&admission)
        .await
        .unwrap();
    let mut tx = w.store.engine_tx().await.unwrap();
    let run: Option<String> =
        sqlx::query_scalar("SELECT member_run_id FROM board_items WHERE id=$1")
            .bind(&item)
            .fetch_one(&mut *tx)
            .await
            .unwrap();
    let run = run.expect("a run");
    let now = daimyo_store::swarms::claim_completed(&mut tx, "")
        .await
        .unwrap();
    assert_eq!(now.as_deref(), Some(swarm.as_str()));
    sqlx::query("UPDATE swarms SET state='closed' WHERE id=$1")
        .bind(&swarm)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    daimyo_workflow::board_members::dispatch_once(&admission)
        .await
        .unwrap();
    assert!(!w.run_row(&run).await.state.is_terminal());
}

// The approval path to acceptance (INV-BOARD-9): a workflow gates on an
// approval, then accepts the member's finished item as `workflow:<run>`,
// the ruling memory upkeep learns from.
#[tokio::test]
async fn a_workflow_accepts_board_work_after_an_approval() {
    let world = World::new(&[]).await;
    world
        .mirror(
            "sign-off",
            spec(json!([
                {"id": "review", "approval": {
                    "title": "\"accept the draft?\"",
                    "assignees": ["user:shdrch"],
                    "form": {"type": "object"},
                    "decisions": ["accept"]
                }},
                {"id": "accept", "board": {"swarm": "input.s", "accept": {"item": "input.item"}}}
            ])),
        )
        .await;
    let swarm = ulid::Ulid::generate().to_string();
    let item = ulid::Ulid::generate().to_string();
    let mut tx = world.store.engine_tx().await.unwrap();
    sqlx::query("INSERT INTO swarms(id,org_id,project,owner,state,ttl_s,expires_at) VALUES($1,$2,$3,$4,'open',3600,now()+interval '1 hour')").bind(&swarm).bind(ORG).bind(PROJECT).bind(user().sub()).execute(&mut *tx).await.unwrap();
    sqlx::query("INSERT INTO board_items(id,swarm_id,org_id,title,status,created_by,assignee) VALUES($1,$2,$3,'draft','in_progress','owner','designer')").bind(&item).bind(&swarm).bind(ORG).execute(&mut *tx).await.unwrap();
    // The designer settles its own draft `done`: a claim, not yet accepted.
    daimyo_store::board::set_actor(&mut tx, "designer")
        .await
        .unwrap();
    sqlx::query("UPDATE board_items SET status='done', result='{}' WHERE id=$1")
        .bind(&item)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let id = world
        .start("sign-off", json!({"s": swarm, "item": item}))
        .await;
    let _engine = world.spawn_engine();
    let approval = world
        .approval_of(&id, "steps.review", Duration::from_secs(5))
        .await;
    let accepted_by = || {
        let store = world.store.share();
        let item = item.clone();
        async move {
            let mut tx = store.engine_tx().await.unwrap();
            sqlx::query_scalar::<_, Option<String>>(
                "SELECT accepted_by FROM board_items WHERE id=$1",
            )
            .bind(&item)
            .fetch_one(&mut *tx)
            .await
            .unwrap()
        }
    };
    assert_eq!(
        accepted_by().await,
        None,
        "nothing accepted before the approval"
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
    assert_eq!(
        world.settle(&id, Duration::from_secs(5)).await,
        WorkflowRunState::Succeeded
    );
    assert_eq!(accepted_by().await, Some(format!("workflow:{id}")));
}

// INV-SWARM-OWN-1: a swarm owned by a run follows its continuation (the
// successor owns it in the same transaction) and is closed only when the
// chain really ends.
#[tokio::test]
async fn an_owned_swarm_follows_the_continuation_and_closes_at_the_real_end() {
    let w = World::new(&[]).await;
    w.mirror("chain", checkpoint("pin")).await;
    let first = w.start("chain", json!({"start":"first","value":1})).await;
    let swarm = ulid::Ulid::generate().to_string();
    let mut tx = w.store.engine_tx().await.unwrap();
    sqlx::query("INSERT INTO swarms(id,org_id,project,owner,state,ttl_s,expires_at,owner_run_id,close_policy) VALUES($1,$2,$3,'owner','open',3600,now()+interval '1 hour',$4,'cancel')").bind(&swarm).bind(ORG).bind(PROJECT).bind(&first).execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    let owner = || {
        let store = w.store.share();
        let swarm = swarm.clone();
        async move {
            let mut tx = store.engine_tx().await.unwrap();
            sqlx::query_scalar::<_, Option<String>>("SELECT owner_run_id FROM swarms WHERE id=$1")
                .bind(&swarm)
                .fetch_one(&mut *tx)
                .await
                .unwrap()
        }
    };
    assert_eq!(w.drain(&first, 6).await, WorkflowRunState::Continued);
    let next = w.run_row(&first).await.successor_run_id.unwrap();
    assert_eq!(
        owner().await,
        Some(next.clone()),
        "the successor owns the swarm"
    );
    let mut tx = w.store.engine_tx().await.unwrap();
    let events: Vec<Value> = sqlx::query_scalar(
        "SELECT payload FROM swarm_events WHERE swarm_id=$1 AND kind='swarm.state'",
    )
    .bind(&swarm)
    .fetch_all(&mut *tx)
    .await
    .unwrap();
    assert_eq!(
        events,
        vec![json!({"action":"ownershipTransferred","swarmId":swarm,
        "originWorkflowRunId":first,"fromOwnerRunId":first,"ownerRunId":next})]
    );
    let published: Vec<Value> = sqlx::query_scalar(
        "SELECT event #> '{data,payload}' FROM outbox WHERE event #>> '{data,swarm}'=$1",
    )
    .bind(&swarm)
    .fetch_all(&mut *tx)
    .await
    .unwrap();
    assert_eq!(published, events);
    tx.commit().await.unwrap();
    assert!(
        w.launcher.inner.lock().unwrap().owners_ended.is_empty(),
        "a continuation is not an end"
    );
    w.admission()
        .signal(&user(), &first, "ready", &json!({}), None)
        .await
        .unwrap();
    assert_eq!(w.drain(&next, 4).await, WorkflowRunState::Succeeded);
    assert_eq!(
        w.launcher.inner.lock().unwrap().owners_ended,
        vec![next.clone()],
        "the chain's real end closes its swarms, once"
    );
}

#[tokio::test]
async fn role_assignee_request_queues_for_pool_and_retries_unassigned() {
    let w = World::new(&[]).await;
    let swarm = ulid::Ulid::generate().to_string();
    let mut tx = w.store.engine_tx().await.unwrap();
    sqlx::query("INSERT INTO swarms(id,org_id,project,owner,state,ttl_s,expires_at) VALUES($1,$2,$3,$4,'open',3600,now()+interval '1 hour')").bind(&swarm).bind(ORG).bind(PROJECT).bind(user().sub()).execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    w.mirror(
        "role-pool",
        spec(json!([
            {"id":"req","board":{"swarm":"input.s","request":{
                "title":"AppSec shard A",
                "assignee":"role:appsec",
                "input":"{\"shard\":\"A\"}",
                "maxAttempts":2
            }}},
            {"id":"done","board":{"swarm":"input.s","await":{"item":"steps.req.output.id"}}}
        ])),
    )
    .await;
    let run = w.start("role-pool", json!({"s":swarm})).await;
    assert_eq!(w.drain(&run, 4).await, WorkflowRunState::Running);
    let item = step_output(&w.store, &run, "steps.req").await.unwrap();
    let id = item["id"].as_str().unwrap();

    let mut tx = w.store.engine_tx().await.unwrap();
    // Sweep must leave the queued role item open (not member_unavailable).
    daimyo_store::board::sweep(&mut tx).await.unwrap();
    let (status, assignee, role, input): (String, Option<String>, Option<String>, Option<Value>) =
        sqlx::query_as(
            "SELECT status, assignee, metadata->>'role', input FROM board_items WHERE id=$1",
        )
        .bind(id)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(status, "open");
    assert_eq!(assignee, None);
    assert_eq!(role.as_deref(), Some("appsec"));
    assert_eq!(input, Some(json!({"shard": "A"})));

    // Simulate a pool worker claiming the item and letting its lease expire:
    // retry returns the item unassigned to the role pool.
    sqlx::query("UPDATE board_items SET status='in_progress', assignee='appsec-1', lease_expires_at=now()-interval '1 second' WHERE id=$1")
        .bind(id)
        .execute(&mut *tx)
        .await
        .unwrap();
    daimyo_store::board::sweep(&mut tx).await.unwrap();
    let (status, assignee, role, attempts): (String, Option<String>, Option<String>, i32) =
        sqlx::query_as(
            "SELECT status, assignee, metadata->>'role', attempts FROM board_items WHERE id=$1",
        )
        .bind(id)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(status, "open");
    assert_eq!(assignee, None, "role retry returns unassigned to the pool");
    assert_eq!(role.as_deref(), Some("appsec"));
    assert_eq!(attempts, 1);

    // Completing the item unblocks the workflow await.
    sqlx::query("UPDATE board_items SET status='done', assignee='appsec-2', result='{\"ok\":true}' WHERE id=$1")
        .bind(id)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(w.drain(&run, 4).await, WorkflowRunState::Succeeded);
    assert_eq!(
        step_output(&w.store, &run, "steps.done").await.unwrap()["result"],
        json!({"ok": true})
    );

    // Malformed role assignee fails cleanly at step start.
    w.mirror(
        "bad-role",
        spec(json!([
            {"id":"req","board":{"swarm":"input.s","request":{"title":"Bad","assignee":"role:BAD"}}}
        ])),
    )
    .await;
    let bad = w.start("bad-role", json!({"s":swarm})).await;
    assert_eq!(w.drain(&bad, 3).await, WorkflowRunState::Failed);
}

#[tokio::test]
async fn workflow_lease_resource_requires_a_safe_string_before_acquisition() {
    let w = World::new(&[]).await;
    w.mirror(
        "dynamic",
        spec(json!([
            {"id":"take","acquireLease":{"resource":"=input.resource"}},
            {"id":"pause","timer":{"duration":"1h"}}
        ])),
    )
    .await;
    let mut db = w.store.engine_conn().await.unwrap();
    for bad in [
        json!(null),
        json!(42),
        json!(["repo"]),
        json!(""),
        json!(" repo"),
        json!("repo "),
        json!("a\nb"),
        json!("/repo"),
        json!("repo/"),
        json!("a//b"),
        json!("a/./b"),
        json!("a/../b"),
        json!("é".repeat(129)),
    ] {
        let id = w.start("dynamic", json!({"resource":bad})).await;
        assert_eq!(w.drain(&id, 3).await, WorkflowRunState::Failed, "{bad:?}");
        let row = step_row(&w.store, &id, "steps.take").await;
        assert_eq!(row.state, WorkflowStepState::Failed);
        assert!(row.error.unwrap().contains("acquireLease.resource"));
    }
    // Even a transient grant would have enqueued a release at termination.
    assert_eq!(
        sqlx::query_scalar::<_, i64>("SELECT count(*) FROM workflow_lease_releases")
            .fetch_one(&mut *db)
            .await
            .unwrap(),
        0
    );
    for key in ["é".repeat(128), "=input.other".to_owned()] {
        let id = w.start("dynamic", json!({"resource":key})).await;
        assert_eq!(w.drain(&id, 3).await, WorkflowRunState::Running);
        let row = step_row(&w.store, &id, "steps.take").await;
        assert_eq!(row.input, Some(json!({"resource":key})));
        assert_eq!(row.output.unwrap()["resource"], key);
        w.admission().cancel(&user(), &id).await.unwrap();
    }
}

#[tokio::test]
async fn workflow_leases_are_authorized_exclusive_fenced_and_released_at_run_end() {
    let w = World::new(&[]).await;
    let take = json!({"id":"take","acquireLease":{"resource":"deploy/prod"}});
    let pause = json!({"id":"pause","timer":{"duration":"1h"}});
    for (name, steps) in [
        ("forbidden", json!([take])),
        ("hold", json!([take, pause])),
        ("success", json!([take])),
        (
            "failure",
            json!([take,{"id":"conflict","acquireLease":{"resource":"deploy"}}]),
        ),
    ] {
        w.mirror(name, spec(steps)).await;
    }
    let mut db = w.store.engine_conn().await.unwrap();
    let count = "SELECT count(*) FROM leases WHERE holder_run_id IS NOT NULL";
    let denied = w.start("forbidden", json!({})).await;
    assert_eq!(w.drain(&denied, 3).await, WorkflowRunState::Failed);
    let id = w.start("hold", json!({})).await;
    assert_eq!(w.drain(&id, 3).await, WorkflowRunState::Running);
    let first=sqlx::query_scalar::<_,i64>("SELECT fencing_token FROM leases WHERE holder_run_id=$1 AND status='held' AND scope_kind='project' AND scope_id=$2")
        .bind(&id).bind(PROJECT).fetch_one(&mut *db).await.unwrap();
    let busy = w.start("success", json!({})).await;
    assert_eq!(w.drain(&busy, 3).await, WorkflowRunState::Failed);
    w.admission().cancel(&user(), &id).await.unwrap();
    assert_eq!(
        sqlx::query_scalar::<_, i64>(count)
            .fetch_one(&mut *db)
            .await
            .unwrap(),
        0
    );
    for (name, state) in [
        ("failure", WorkflowRunState::Failed),
        ("success", WorkflowRunState::Succeeded),
    ] {
        let next = w.start(name, json!({})).await;
        assert_eq!(w.drain(&next, 4).await, state);
        let token=sqlx::query_scalar::<_,i64>("SELECT (output->>'fencingToken')::bigint FROM workflow_steps WHERE workflow_run_id=$1 AND step_type='acquireLease' AND output IS NOT NULL")
            .bind(next).fetch_one(&mut *db).await.unwrap();
        assert!(token > first);
        assert_eq!(
            sqlx::query_scalar::<_, i64>(count)
                .fetch_one(&mut *db)
                .await
                .unwrap(),
            0
        );
    }
}

#[tokio::test]
async fn workflow_machine_bindings_are_visit_scoped_and_ephemeral() {
    let world = World::new(&[]).await;
    let definition = spec(json!([{"id":"choose","machine":{
        "initial":"a","maxTransitions":2,"derived":{"next":"data.n + 1","unsafe":"data.unset"},
        "states":{"a":{"transitions":[
            {"let":[{"name":"x","value":"0"}],"when":"local.x > 1","to":"a"},
            {"let":[{"name":"x","value":"derived('next')"},{"name":"y","value":"local.x * 2"}],
             "when":"local.x == 2","to":"b","with":"{'n':local.y}"}]},
            "b":{"return":"derived('next')"}}}}]));
    assert!(
        daimyo_machine::validate::workflow_bindings(
            &serde_json::from_value::<daimyo_types::crd::WorkflowSpec>(definition.clone())
                .unwrap()
                .steps
        )
        .is_empty()
    );
    world.mirror("bindings", definition).await;
    let id = world.start("bindings", json!({"n":1})).await;
    assert_eq!(world.drain(&id, 20).await, WorkflowRunState::Succeeded);
    let row = step_row(&world.store, &id, "steps.choose").await;
    assert_eq!(row.output, Some(json!(5)));
    let input = row.input.unwrap();
    assert_eq!(input["visits"][1]["state"]["input"], json!({"n":4}));
    assert!(!input.to_string().contains("local"));
}

// Keep the HTTP response gated on a second connection taking the exact lock
// used by ownerRunId validation. NOWAIT makes regressions fail immediately.
async fn call_fixture(
    steps: impl FnOnce(Value) -> Value,
) -> (World, String, tokio::net::TcpListener) {
    let w = World::new(&[]).await;
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let step = json!({"id":"send","call":{"grant":"target","method":"POST","path":"'/start'","timeout":"4s"},
        "retry":{"maxAttempts":2,"backoff":{"initial":"1s","max":"1s"}}});
    let mut wf = spec(steps(step));
    wf["grants"] = json!([{"name":"target","http":{"baseUrl":format!("http://{}",listener.local_addr().unwrap()),"pathPrefixes":["/start"]}}]);
    w.mirror("callback", wf).await;
    let id = w.start("callback", json!({})).await;
    (w, id, listener)
}

async fn callback_request(listener: &tokio::net::TcpListener) -> tokio::net::TcpStream {
    use tokio::io::AsyncReadExt;
    tokio::time::timeout(std::time::Duration::from_secs(3), async {
        let (mut socket, _) = listener.accept().await.unwrap();
        let mut bytes = [0; 11];
        socket.read_exact(&mut bytes).await.unwrap();
        assert_eq!(&bytes, b"POST /start");
        socket
    })
    .await
    .expect("call reached the handler")
}

async fn respond(mut socket: tokio::net::TcpStream, status: u16) {
    use tokio::io::AsyncWriteExt;
    socket
        .write_all(
            format!(
                "HTTP/1.1 {status} reply\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{{}}"
            )
            .as_bytes(),
        )
        .await
        .unwrap();
}

#[tokio::test]
async fn call_parallel_and_map_callbacks_can_share_owner_run_before_either_replies() {
    for parallel in [true, false] {
        let (w, id, listener) = call_fixture(|step| {
            if parallel {
                json!([{"id":"both","parallel":{"branches":[[step],[step]]}}])
            } else {
                json!([{"id":"both","map":{"items":"[1, 2]","maxConcurrency":2,"steps":[step]}}])
            }
        })
        .await;
        let handler = async {
            let first = callback_request(&listener).await;
            let second = callback_request(&listener).await;
            let mut tx = w.store.engine_tx().await.unwrap();
            sqlx::query("SELECT id FROM workflow_runs WHERE id=$1 FOR SHARE NOWAIT")
                .bind(&id)
                .fetch_one(&mut *tx)
                .await
                .unwrap();
            let steps = workflow_steps::list_by_run(&mut tx, &id).await.unwrap();
            assert_eq!(
                steps
                    .iter()
                    .filter(|s| s.step_type == "call" && s.state == WorkflowStepState::Running)
                    .count(),
                2
            );
            tx.commit().await.unwrap();
            respond(second, 200).await;
            respond(first, 200).await;
        };
        let (state, ()) = tokio::join!(w.drain(&id, 4), handler);
        assert_eq!(state, WorkflowRunState::Succeeded);
    }
}

#[tokio::test]
async fn call_late_response_cannot_resurrect_cancel_or_expired_run() {
    for cancel in [true, false] {
        let (w, id, listener) = call_fixture(|step| json!([step])).await;
        let handler = async {
            let socket = callback_request(&listener).await;
            if cancel {
                tokio::time::timeout(
                    std::time::Duration::from_secs(2),
                    w.admission().cancel(&user(), &id),
                )
                .await
                .unwrap()
                .unwrap();
            } else {
                let mut tx = w.store.engine_tx().await.unwrap();
                sqlx::query("UPDATE workflow_runs SET deadline=now() WHERE id=$1")
                    .bind(&id)
                    .execute(&mut *tx)
                    .await
                    .unwrap();
                tx.commit().await.unwrap();
            }
            respond(socket, 200).await;
        };
        let (state, ()) = tokio::join!(w.drain(&id, 4), handler);
        assert_eq!(
            state,
            if cancel {
                WorkflowRunState::Canceled
            } else {
                WorkflowRunState::TimedOut
            }
        );
        assert_eq!(
            step_row(&w.store, &id, "steps.send").await.state,
            WorkflowStepState::Canceled
        );
    }
}

#[tokio::test]
async fn call_crash_and_lease_adoption_never_repeat_uncertain_post() {
    let (w, id, listener) = call_fixture(|step| json!([step])).await;
    let deps = w.deps.clone();
    let run = id.clone();
    let worker = tokio::spawn(async move { daimyo_workflow::advance_one(&deps, &run).await });
    let _socket = callback_request(&listener).await;
    worker.abort();
    assert!(worker.await.unwrap_err().is_cancelled());
    let mut tx = w.store.engine_tx().await.unwrap();
    sqlx::query("UPDATE workflow_runs SET needs_advance=false, lease_owner='lost',lease_expires_at=now()-interval '1 minute' WHERE id=$1").bind(&id).execute(&mut *tx).await.unwrap();
    assert_eq!(
        workflow_runs::claim_for_advance(
            &mut tx,
            "new",
            chrono::Utc::now() + chrono::Duration::seconds(10),
            1
        )
        .await
        .unwrap()
        .len(),
        1
    );
    tx.commit().await.unwrap();
    daimyo_workflow::advance_one(&w.deps, &id).await.unwrap();
    assert_eq!(
        step_row(&w.store, &id, "steps.send").await.state,
        WorkflowStepState::Running
    );
    tokio::time::sleep(std::time::Duration::from_millis(4100)).await;
    assert!(daimyo_workflow::fire_due_timers(&w.deps).await.unwrap() > 0);
    assert!(w.run_row(&id).await.needs_advance);
    assert_eq!(w.drain(&id, 4).await, WorkflowRunState::Failed);
    let step = step_row(&w.store, &id, "steps.send").await;
    assert_eq!(step.attempt, 1);
    assert!(step.error.unwrap().contains("outcome unknown"));
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(50), listener.accept())
            .await
            .is_err()
    );
}

#[tokio::test]
async fn call_explicit_http_failure_retries_as_a_new_attempt() {
    let (w, id, listener) = call_fixture(|step| json!([step])).await;
    let send = async |status| respond(callback_request(&listener).await, status).await;
    let (_, ()) = tokio::join!(w.drain(&id, 2), send(503));
    assert_eq!(
        step_row(&w.store, &id, "steps.send").await.state,
        WorkflowStepState::Failed
    );
    tokio::time::sleep(std::time::Duration::from_millis(1100)).await;
    daimyo_workflow::fire_due_timers(&w.deps).await.unwrap();
    let (state, ()) = tokio::join!(w.drain(&id, 3), send(200));
    assert_eq!(state, WorkflowRunState::Succeeded);
    assert_eq!(step_row(&w.store, &id, "steps.send").await.attempt, 2);
}

/// A run that asked for a place gets the signal of its grant once, and one
/// that is over does not hold up the others.
#[tokio::test]
async fn a_run_is_told_once_of_its_place() {
    use daimyo_store::lease_groups::{self as groups, Ask};

    let w = World::new(&[]).await;
    let steps = json!([{"id": "place", "await": {"any": [{"signal": "wake"}, {"after": "1h"}]}}]);
    w.mirror("intent", spec(steps)).await;
    let over = w.start("intent", json!({"n": 1})).await;
    let waits = w.start("intent", json!({"n": 2})).await;
    let mut tx = w.store.engine_tx().await.unwrap();
    let org: String = sqlx::query_scalar("SELECT org_id FROM workflow_runs WHERE id = $1")
        .bind(&waits)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    sqlx::query(
        "INSERT INTO orgs (org_id, spec) VALUES ($1, $2)
         ON CONFLICT (org_id) DO UPDATE SET spec = orgs.spec || EXCLUDED.spec",
    )
    .bind(&org)
    .bind(json!({"leaseGroups": {"intents": {"capacity": 2, "projects": ["siege"]}}}))
    .execute(&mut *tx)
    .await
    .unwrap();
    for (key, run) in [("a", &over), ("b", &waits)] {
        let ask = Ask {
            org: &org,
            project: "siege",
            key,
            group: "intents",
            number: None,
            priority: None,
            fairness_key: None,
            since: None,
            follows: None,
            wake: Some(json!({"run": run, "name": "wake"})),
            continuing: false,
        };
        groups::put(&mut tx, &ask).await.unwrap().unwrap();
    }
    groups::fill(&mut tx, &org, "intents").await.unwrap();
    tx.commit().await.unwrap();
    w.admission().cancel(&user(), &over).await.unwrap();

    let mut told = 0;
    while daimyo_workflow::tell_next(&w.deps).await.unwrap() {
        told += 1;
    }
    assert_eq!(told, 2);
    let signals = w.admission().get(&user(), &waits).await.unwrap().signals;
    assert_eq!(signals.len(), 1, "{signals:?}");
    assert_eq!(w.drain(&waits, 8).await, WorkflowRunState::Succeeded);
}

/// The broker's default message limit, which every event must stay under.
const MESSAGE_LIMIT: usize = 1_048_576;

/// Publishes every queued event through the real publisher, then reads the
/// run's events back from the broker with their size on the wire.
async fn publish_run(world: &World, workflow: &str, run: &str) -> Vec<(usize, CloudEvent)> {
    let nats = NatsRouter::connect(&NatsConfig {
        default: NatsConn {
            url: std::env::var("DAIMYO_TEST_NATS_URL")
                .unwrap_or_else(|_| "nats://localhost:4222".to_owned()),
            auth: daimyo_events::NatsAuth::None,
            tls: daimyo_events::NatsTls::from_test_env(),
        },
        orgs: HashMap::new(),
        streams: Default::default(),
    })
    .await
    .expect("nats");
    while publish_batch(&world.store, &nats, None)
        .await
        .expect("publish")
        > 0
    {}
    let mut tx = world.store.engine_tx().await.expect("tx");
    let unpublished: i64 = sqlx::query_scalar("SELECT count(*) FROM outbox")
        .fetch_one(&mut *tx)
        .await
        .expect("count");
    assert_eq!(unpublished, 0, "every row is published and none is dead");
    let events = daimyo_events::workflow_event_stream(
        nats,
        ORG.parse().unwrap(),
        PROJECT.parse().unwrap(),
        workflow.to_owned(),
        run.to_owned(),
        None,
        false,
    )
    .map(|item| {
        let event = item.expect("workflow event").1;
        (serde_json::to_vec(&event).expect("encode").len(), event)
    })
    .collect::<Vec<_>>();
    let events = tokio::time::timeout(Duration::from_secs(20), events)
        .await
        .expect("the stream ends after the terminal run event");
    assert!(events.iter().all(|(size, _)| *size < MESSAGE_LIMIT));
    events
}

/// The data of the only step event of `run` at `path` in `state`.
fn step_event<'a>(events: &'a [(usize, CloudEvent)], path: &str, state: &str) -> &'a Value {
    let mut matches = events
        .iter()
        .map(|(_, event)| &event.data)
        .filter(|data| data["stepPath"] == path && data["state"] == state);
    let data = matches.next().expect("the step event is published");
    assert!(matches.next().is_none(), "one event per transition");
    data
}

/// A script workflow whose runner stays running until the test ends it.
async fn held_script(world: &World, name: &str) -> (String, String) {
    world.launcher.hold("workflow-runner/job");
    world
        .mirror(
            name,
            json!({
                "project": PROJECT,
                "input": {"schema": {"type": "object"}},
                "script": {"source": {"code": "await agent('siege/big', {})"}}
            }),
        )
        .await;
    let run = world.start(name, json!({})).await;
    world.drain(&run, 4).await;
    let task = world.task_of(&run, "script", Duration::from_secs(5)).await;
    (run, task)
}

#[tokio::test]
async fn a_two_mebibyte_call_result_publishes_as_a_reference() {
    let big = Value::String("a".repeat(2 * 1024 * 1024));
    let world = World::new(&[("siege/big", big.clone())]).await;
    let (run, runner_task) = held_script(&world, "large-result").await;
    let principal = Principal::Workload {
        trust: Default::default(),
        org: ORG.parse().unwrap(),
        project: PROJECT.parse().unwrap(),
        agent: daimyo_types::ids::AgentName::new("workflow-runner").unwrap(),
        workload: daimyo_types::workload::Workload::Task(runner_task.parse().unwrap()),
        revision: daimyo_types::ids::RevisionId::new("r-1").unwrap(),
        act: None,
        swarm: None,
    };
    let call: daimyo_workflow::ScriptCall = serde_json::from_value(json!({
        "kind": "agent", "agent": "siege", "operation": "big", "input": {}
    }))
    .expect("call");
    let site = daimyo_workflow::ScriptCallSite {
        phase: ".".to_owned(),
        index: 0,
        key: Some("a b&c=%2F#?+".to_owned()),
    };
    let path = daimyo_workflow::report_call(&world.deps, &principal, &run, &site, &call)
        .await
        .expect("report")
        .step_path;
    daimyo_workflow::advance_until_idle(&world.deps, &run)
        .await
        .expect("advance");
    world.launcher.complete(&runner_task, json!("done"));
    assert_eq!(world.drain(&run, 6).await, WorkflowRunState::Succeeded);

    let events = publish_run(&world, "large-result", &run).await;
    let data = step_event(&events, &path, "succeeded");
    assert!(data["output"].is_null());
    assert_eq!(data["outputRef"]["bytes"], 2_097_154);
    assert!(data["outputRef"].get("visit").is_none());
    assert_eq!(
        data["outputRef"]["path"],
        format!(
            "/v1/workflow-runs/{run}/steps/output?stepPath=.%2Fa+b%26c%3D%252F%23%3F%2B&attempt=1"
        )
    );
    assert!(step_output(&world.store, &run, &path).await == Some(big));
    // A small result stays inline.
    let small = step_event(&events, "script", "succeeded");
    assert!(small["output"] == json!("done"));
    assert!(small.get("outputRef").is_none());
}

#[tokio::test]
async fn a_large_error_publishes_cut_and_stays_whole_in_the_database() {
    let world = World::new(&[]).await;
    let (run, runner_task) = held_script(&world, "large-error").await;
    let error = "\u{e9}\"\\\n\u{1}".repeat(200_000);
    assert!(error.len() > MESSAGE_LIMIT);
    world.launcher.fail_with(&runner_task, &error);
    assert_eq!(world.drain(&run, 6).await, WorkflowRunState::Failed);

    let events = publish_run(&world, "large-error", &run).await;
    let step = &step_event(&events, "script", "failed")["error"];
    let failure = &events.last().expect("the run event").1.data["failure"];
    for cut in [step, failure] {
        let cut = cut.as_str().expect("a string");
        assert!(cut.len() <= 8192 && cut.len() > 8192 - 4);
        assert!(cut.ends_with("...[truncated]"));
        assert!(error.starts_with(cut.trim_end_matches("...[truncated]")));
    }
    let row = step_row(&world.store, &run, "script").await;
    assert!(row.error.as_deref() == Some(error.as_str()));
    assert!(run_row(&world.store, &run).await.failure.as_deref() == Some(error.as_str()));
}

#[tokio::test]
async fn large_machine_visits_publish_references_to_their_own_visit_numbers() {
    let world = World::new(&[]).await;
    world
        .mirror(
            "large-visits",
            spec(json!([{"id": "machine", "machine": {
                "initial": "'s0'", "input": "'0'", "maxTransitions": 5,
                "states": {
                    "s0": {"transitions": [{"to": "s1", "with": "input.a"}]},
                    "s1": {"transitions": [{"to": "s2", "with": "input.b"}]},
                    "s2": {"transitions": [{"to": "end", "with": "'0'"}]},
                    "end": {"return": "'done'"}
                }
            }}])),
        )
        .await;
    let run = world
        .start(
            "large-visits",
            // A CEL result is capped at 1 MiB, so a visit's input stays under it.
            json!({"a": "a".repeat(1_000_000), "b": "b".repeat(1_000_000)}),
        )
        .await;
    assert_eq!(world.drain(&run, 8).await, WorkflowRunState::Succeeded);

    let events = publish_run(&world, "large-visits", &run).await;
    let running: Vec<&Value> = events
        .iter()
        .map(|(_, event)| &event.data)
        .filter(|data| data["stepPath"] == "steps.machine" && data["state"] == "running")
        .collect();
    // The step's start, then one event per appended visit.
    assert_eq!(running.len(), 4);
    assert!(running[0]["output"].is_null() && running[0].get("outputRef").is_none());
    let stored = step_row(&world.store, &run, "steps.machine")
        .await
        .input
        .expect("visits");
    for (data, visit) in running[1..3].iter().zip([1, 2]) {
        assert!(data["output"].is_null());
        assert_eq!(
            data["outputRef"]["path"],
            format!("/v1/workflow-runs/{run}")
        );
        assert_eq!(data["outputRef"]["visit"], visit);
        assert_eq!(stored["visits"][visit]["state"]["visit"], visit);
        assert_eq!(
            data["outputRef"]["bytes"],
            serde_json::to_vec(&stored["visits"][visit]).unwrap().len()
        );
    }
    assert!(running[1]["outputRef"]["bytes"] == running[2]["outputRef"]["bytes"]);
    assert!(running[3]["output"] == stored["visits"][3]);
    assert!(running[3].get("outputRef").is_none());
}
