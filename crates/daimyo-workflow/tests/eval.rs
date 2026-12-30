//! Offline evaluation over the shipped `evaluate` workflow (§15.3, F6).
//!
//! These need the dev stack:
//! `DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo
//! cargo test -p daimyo-workflow`. Each test copies a migrated database.
//!
//! The test parses `deploy/examples/evaluate.yaml`, mirrors it, and runs it
//! over five rows with an in-memory launcher: `stable` answers the prompt
//! verbatim while `canary` appends `!`, so the exact-equality scorer marks
//! every A-side row 1.0 and every B-side row 0.0.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};

use async_trait::async_trait;
use daimyo_authz::Authorizer;
use daimyo_store::workflow_runs::WorkflowRunState;
use daimyo_store::{Store, workflow_runs, workflows};
use daimyo_types::crd::WorkflowSpec;
use daimyo_types::ids::{OrgName, TaskId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::task::{TaskState, TriggerInfo, TriggerKind};
use daimyo_workflow::{
    CreateTaskRequest, StartWorkflow, TaskLauncher, TaskRef, WorkflowAdmission, WorkflowDeps,
    WorkflowEngine,
};
use serde_json::{Value, json};

const ORG: &str = "seven30";
const PROJECT: &str = "marrow";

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
/// One test's store: the guard drops the database when the test ends.
struct TestStore {
    _db: daimyo_store::TestDatabase,
    store: Store,
}

async fn fresh_store() -> TestStore {
    // Copied from the migrated template (`TestDatabase::create`), not
    // created+migrated from scratch.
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

/// The five dataset rows the fake `dataset-reader/read` serves.
fn five_rows() -> Value {
    Value::Array(
        (1..=5)
            .map(|n| json!({"prompt": format!("p{n}"), "expected": {"text": format!("p{n}")}}))
            .collect(),
    )
}

/// An in-memory launcher keyed on `(agent, operation)`, idempotent on the
/// task's idempotency key like the production launcher.
struct EvalLauncher {
    inner: Mutex<EvalInner>,
}

struct EvalInner {
    tasks: HashMap<String, (TaskState, Value)>,
    by_key: HashMap<String, String>,
    /// `(endpoint, input)` of every `marrow/shape` start.
    marrow_starts: Vec<(Option<String>, Value)>,
    reads: usize,
    scores: usize,
}

impl EvalLauncher {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(EvalInner {
                tasks: HashMap::new(),
                by_key: HashMap::new(),
                marrow_starts: Vec::new(),
                reads: 0,
                scores: 0,
            }),
        })
    }
    fn marrow_endpoints(&self) -> Vec<Option<String>> {
        self.inner
            .lock()
            .expect("lock")
            .marrow_starts
            .iter()
            .map(|(endpoint, _)| endpoint.clone())
            .collect()
    }

    fn reads(&self) -> usize {
        self.inner.lock().expect("lock").reads
    }

    fn scores(&self) -> usize {
        self.inner.lock().expect("lock").scores
    }
}

#[async_trait]
impl TaskLauncher for EvalLauncher {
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
        let key = format!("{}/{}", req.agent, req.operation);
        let output = match key.as_str() {
            "dataset-reader/read" => {
                inner.reads += 1;
                match req.input.get("rows") {
                    Some(rows) => json!({"rows": rows.clone()}),
                    None => json!({"rows": five_rows()}),
                }
            }
            "marrow/shape" => {
                let prompt = req
                    .input
                    .get("prompt")
                    .and_then(Value::as_str)
                    .unwrap_or("");
                let text = match req.endpoint.as_deref() {
                    Some("stable") => prompt.to_owned(),
                    Some("canary") => format!("{prompt}!"),
                    other => {
                        return Err(Problem::new(ProblemKind::InvalidInput)
                            .with_detail(format!("unknown endpoint {other:?}")));
                    }
                };
                inner
                    .marrow_starts
                    .push((req.endpoint.clone(), req.input.clone()));
                json!({"text": text})
            }
            "score-evaluator/score" => {
                inner.scores += 1;
                let output = req.input.get("output").cloned().unwrap_or(Value::Null);
                let expected = req.input.get("expected").cloned().unwrap_or(Value::Null);
                let matched = output == expected;
                json!({
                    "endpoint": req.input.get("endpoint").cloned().unwrap_or(Value::Null),
                    "score": if matched { 1.0 } else { 0.0 },
                    "match": matched,
                })
            }
            other => {
                return Err(Problem::new(ProblemKind::NotFound)
                    .with_detail(format!("no script for {other}")));
            }
        };
        let id = TaskId::generate();
        inner
            .tasks
            .insert(id.to_string(), (TaskState::Succeeded, output));
        inner
            .by_key
            .insert(req.idempotency_key.clone(), id.to_string());
        Ok(TaskRef { id })
    }

    async fn task_state(&self, task: &TaskId) -> Result<daimyo_workflow::TaskSnapshot, Problem> {
        let inner = self.inner.lock().expect("lock");
        let existing = inner
            .tasks
            .get(task.as_str())
            .ok_or_else(|| Problem::new(ProblemKind::NotFound))?;
        let value = existing.0.is_terminal().then(|| existing.1.clone());
        Ok(daimyo_workflow::TaskSnapshot {
            state: existing.0,
            value,
            failure_message: None,
            failure_reason: None,
        })
    }

    async fn cancel_task(&self, _principal: &Principal, task: &TaskId) -> Result<(), Problem> {
        let mut inner = self.inner.lock().expect("lock");
        if let Some(existing) = inner.tasks.get_mut(task.as_str())
            && !existing.0.is_terminal()
        {
            existing.0 = TaskState::Canceled;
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
    launcher: Arc<EvalLauncher>,
    deps: Arc<WorkflowDeps>,
}

impl World {
    async fn new() -> Self {
        let TestStore { _db, store } = fresh_store().await;
        let launcher = EvalLauncher::new();
        let deps = Arc::new(WorkflowDeps {
            store: store.share(),
            tasks: launcher.clone(),
            replica_id: "test".to_owned(),
            secrets: Arc::new(daimyo_broker::StaticSecrets::new()),
            http: daimyo_workflow::default_call_http_client(),
            task_issuer: None,
        });
        Self {
            _db,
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
}

#[tokio::test]
async fn evaluate_workflow_scores_both_endpoints() {
    let doc: serde_json::Value =
        serde_yaml::from_str(include_str!("../../../deploy/examples/evaluate.yaml"))
            .expect("shipped evaluate.yaml parses");
    let spec_value = doc.get("spec").cloned().expect("evaluate.yaml has spec");
    let spec_typed: WorkflowSpec =
        serde_json::from_value(spec_value.clone()).expect("evaluate spec deserializes");
    spec_typed.validate().expect("evaluate spec validates");
    assert!(
        spec_typed
            .cel_expressions()
            .iter()
            .any(|(path, _)| path.ends_with("agent.endpoint")),
        "the endpoint CEL expressions are collected"
    );

    let world = World::new().await;
    world.mirror("evaluate", spec_value).await;
    let id = world
        .start(
            "evaluate",
            json!({
                "dataset": "five.jsonl",
                "agent": "marrow",
                "operation": "shape",
                "evaluator": "score-evaluator",
                "endpointA": "stable",
                "endpointB": "canary",
            }),
        )
        .await;
    let state = world.drain(&id, 20).await;
    assert_eq!(
        state,
        WorkflowRunState::Succeeded,
        "workflow run {id} {state:?}"
    );

    let endpoints = world.launcher.marrow_endpoints();
    assert_eq!(
        endpoints
            .iter()
            .filter(|endpoint| endpoint.as_deref() == Some("stable"))
            .count(),
        5,
        "five A-side tasks resolve stable"
    );
    assert_eq!(
        endpoints
            .iter()
            .filter(|endpoint| endpoint.as_deref() == Some("canary"))
            .count(),
        5,
        "five B-side tasks resolve canary"
    );
    assert_eq!(world.launcher.reads(), 1, "the read step runs once");
    assert_eq!(world.launcher.scores(), 10, "two scores per row");

    let mut tx = world.store.engine_tx().await.expect("tx");
    let row = workflow_runs::get(&mut tx, &id)
        .await
        .expect("get")
        .expect("row");
    let output = row.output.expect("succeeded workflow runs carry output");
    let rows = output
        .get("evaluate")
        .and_then(|evaluate| evaluate.get("output"))
        .and_then(Value::as_array)
        .expect("the evaluate step outputs one object per row");
    assert_eq!(rows.len(), 5, "one score pair per dataset row");
    for elem in rows {
        assert_eq!(
            elem.get("scoreA").and_then(|step| step.get("output")),
            Some(&json!({"endpoint": "stable", "score": 1.0, "match": true})),
            "the A-side output matches the prompt exactly"
        );
        assert_eq!(
            elem.get("scoreB").and_then(|step| step.get("output")),
            Some(&json!({"endpoint": "canary", "score": 0.0, "match": false})),
            "the canary `!` breaks exact equality"
        );
    }
    // Each agent step records the endpoint its task was admitted on, so the
    // run still says what each side ran after the endpoints move (§15.3).
    let recorded: Vec<(String, Option<String>)> = sqlx::query_as(
        "SELECT step_id, endpoint FROM workflow_steps \
         WHERE workflow_run_id = $1 AND step_type = 'agent'",
    )
    .bind(&id)
    .fetch_all(&mut *tx)
    .await
    .expect("steps");
    for (step, endpoint) in &recorded {
        let expected = match step.as_str() {
            "taskA" => "stable",
            "taskB" => "canary",
            // Steps that name no endpoint record admission's default.
            _ => "stable",
        };
        assert_eq!(endpoint.as_deref(), Some(expected), "step {step}");
    }
    assert_eq!(recorded.len(), 21, "read, then four agent steps per row");
    let _ = world.engine();
}
