//! The outcome loop (§6.4): a task's result is graded, and a failing grade
//! comes back as feedback until it passes or the iterations run out.
//!
//! Needs the dev stack, like the other engine tests:
//! `DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo`.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use daimyo_authz::Authorizer;
use daimyo_engine::{Admission, AuthzSource, CreateTask, Engine};
use daimyo_launcher::{Backend, Handle, LaunchError, LaunchSpec};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName};
use daimyo_types::outcome::{GraderRef, ResolvedOutcome};
use daimyo_types::problem::Problem;
use daimyo_types::task::{FailureReason, TaskState};
use serde_json::json;
use tokio_util::sync::CancellationToken;
use url::Url;

use crate::agent::ScriptedAgent;

/// The agent whose result is graded.
const AGENT: &str = "writer";
/// The grader agent.
const GRADER: &str = "grader";

/// A backend that serves one scripted agent and records every launch.
struct RoutingBackend {
    agent: ScriptedAgent,
    calls: Mutex<Vec<LaunchSpec>>,
}

impl RoutingBackend {
    async fn new() -> Arc<Self> {
        Arc::new(Self {
            agent: ScriptedAgent::spawn().await,
            calls: Mutex::new(Vec::new()),
        })
    }

    fn calls(&self) -> Vec<LaunchSpec> {
        self.calls.lock().expect("lock").clone()
    }
}

#[async_trait]
impl Backend for RoutingBackend {
    async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
        self.calls.lock().expect("lock").push(spec.clone());
        Ok((
            Handle(json!({"task": spec.task.id.to_string()})),
            self.agent.url().clone(),
        ))
    }

    async fn locate(&self, handle: &Handle) -> Result<Option<Url>, LaunchError> {
        Ok(handle.0.get("task").map(|_| self.agent.url().clone()))
    }

    async fn finish(&self, _handle: &Handle) -> Result<(), LaunchError> {
        Ok(())
    }

    async fn exec_in_sidecar(
        &self,
        _handle: &Handle,
        _args: &[String],
        _timeout: Duration,
    ) -> Result<std::process::Output, LaunchError> {
        Ok(std::process::Output {
            status: std::process::ExitStatus::default(),
            stdout: Vec::new(),
            stderr: Vec::new(),
        })
    }

    async fn replace_grants(
        &self,
        _handle: &Handle,
        _grants: &daimyo_types::grants::GrantsFile,
    ) -> Result<(), LaunchError> {
        Ok(())
    }
}

/// Permits a task principal's `agent::invoke` on top of the baseline, so the
/// grader and the follow-up are admitted as the caller's calls (§7.3, §6.4).
struct Permitting(Arc<Authorizer>);

#[async_trait]
impl AuthzSource for Permitting {
    async fn authorizer(&self, _org: &OrgName) -> Result<Arc<Authorizer>, Problem> {
        Ok(self.0.clone())
    }
}

fn permitting() -> Arc<dyn AuthzSource> {
    Arc::new(Permitting(Arc::new(
        Authorizer::new(&[(
            "org-task-invoke".to_owned(),
            "permit(principal is Task, action == Action::\"agent::invoke\", \
                 resource is Operation);"
                .to_owned(),
        )])
        .expect("policy loads"),
    )))
}

/// An outcome graded by `grader.grade` in the test's project.
fn outcome(max_iterations: u32) -> ResolvedOutcome {
    ResolvedOutcome {
        rubric: "the text must not be a draft".to_owned(),
        grader: GraderRef {
            project: ProjectName::new("marrow").unwrap(),
            agent: AgentName::new(GRADER).unwrap(),
            operation: OperationName::new("grade").unwrap(),
        },
        max_iterations,
        iteration: 0,
        caller: None,
    }
}

/// Seeds the writer and the grader and returns an admission over them.
async fn world() -> (super::Harness, Arc<RoutingBackend>) {
    let harness = super::Harness::new(None).await;
    let backend = RoutingBackend::new().await;
    let mut tx = harness.store.engine_tx().await.expect("tx");
    super::seed_agent(
        &mut tx,
        &harness.org,
        &harness.project,
        AGENT,
        json!({"type": "object"}),
        vec![format!("{GRADER}.grade"), format!("{AGENT}.say")],
    )
    .await;
    super::seed_operation(
        &mut tx,
        &harness.org,
        &harness.project,
        GRADER,
        "grade",
        json!({"type": "object", "required": ["passed", "criteria"]}),
        Vec::new(),
        vec![super::model_grant()],
    )
    .await;
    tx.commit().await.expect("seed");
    (harness, backend)
}

fn request(harness: &super::Harness, input: serde_json::Value, iterations: u32) -> CreateTask {
    CreateTask {
        outcome: Some(outcome(iterations)),
        ..harness.request(AGENT, input)
    }
}

async fn run(
    harness: &super::Harness,
    backend: Arc<RoutingBackend>,
    input: serde_json::Value,
    iterations: u32,
) -> daimyo_store::tasks::TaskRow {
    let deps = harness.deps_with_backend_and_authz(Duration::from_secs(30), backend, permitting());
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(&harness.principal(), &request(harness, input, iterations))
        .await
        .expect("admitted");
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let engine = tokio::spawn(async move { Engine::new(deps).run(token).await });
    let row = harness.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    row
}

#[tokio::test]
async fn a_passing_grade_succeeds_on_the_first_attempt() {
    let (harness, backend) = world().await;
    let row = run(
        &harness,
        backend.clone(),
        json!({"mode": "echo", "text": "the final report"}),
        3,
    )
    .await;
    assert_eq!(
        row.state,
        TaskState::Succeeded,
        "{}: {:?}",
        row.failure_message.clone().unwrap_or_default(),
        row.failure_reason
    );
    assert_eq!(
        row.result.as_ref().unwrap()["echo"]["text"],
        "the final report"
    );
    let grades = harness.grades(&row.id).await;
    assert_eq!(grades.len(), 1, "one grade");
    assert!(grades[0].passed);
    assert_eq!(grades[0].iteration, 1);
    // The grader ran once, as its own task, and saw the rubric and the result.
    let graders = backend
        .calls()
        .into_iter()
        .filter(|spec| spec.task.agent.as_str() == GRADER)
        .count();
    assert_eq!(graders, 1);
}

#[tokio::test]
async fn a_failing_grade_comes_back_as_feedback_and_then_passes() {
    let (harness, backend) = world().await;
    let row = run(&harness, backend.clone(), json!({"mode": "draft"}), 3).await;
    assert_eq!(row.state, TaskState::Succeeded, "{:?}", row.failure_message);
    let grades = harness.grades(&row.id).await;
    assert!(!grades[0].passed);
    assert!(grades[1].passed);
    // The image agent retried as a follow-up task carrying the feedback.
    let follow_ups: Vec<_> = backend
        .calls()
        .into_iter()
        .filter(|spec| spec.task.agent.as_str() == AGENT && spec.task.id.to_string() != row.id)
        .collect();
    assert_eq!(follow_ups.len(), 1, "one follow-up attempt");
}

#[tokio::test]
async fn exhausted_iterations_fail_with_reason_outcome() {
    let (harness, backend) = world().await;
    let row = run(
        &harness,
        backend,
        json!({"mode": "echo", "text": "draft"}),
        1,
    )
    .await;
    assert_eq!(row.state, TaskState::Failed);
    assert_eq!(row.failure_reason, Some(FailureReason::Outcome));
    let grades = harness.grades(&row.id).await;
    assert_eq!(grades.len(), 1);
    assert!(!grades[0].passed);
    // The rejected result is still the task's result (§6.4).
    assert!(row.result.is_some(), "the rejected result is kept");
}

#[tokio::test]
async fn the_graders_spend_counts_against_the_callers_budget() {
    let (harness, backend) = world().await;
    let row = run(
        &harness,
        backend,
        json!({"mode": "echo", "text": "the final report"}),
        3,
    )
    .await;
    assert_eq!(row.state, TaskState::Succeeded);
    // The caller's settle writes its own ledger row just after the terminal
    // transition the harness waits on, so poll for the pair.
    let mut total = rust_decimal::Decimal::ZERO;
    for _ in 0..200 {
        let mut tx = harness.store.engine_tx().await.expect("tx");
        total = sqlx::query_scalar(
            "SELECT COALESCE(SUM(usd), 0) FROM ledger WHERE org_id = $1 AND project = $2",
        )
        .bind(harness.org.as_str())
        .bind(harness.project.as_str())
        .fetch_one(&mut *tx)
        .await
        .expect("spend");
        tx.commit().await.expect("commit");
        if total.to_string() == "0.020000" {
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    // The writer and the grader each record the fake gateway's $0.01.
    assert_eq!(
        total.to_string(),
        "0.020000",
        "grader spend is in the budget"
    );
}

/// The archived record of a graded task carries its grades, and the grader's
/// spend is summed into the caller's cost (§6.4).
#[tokio::test]
async fn the_archive_record_carries_the_grades_and_the_graders_spend() {
    let (harness, backend) = world().await;
    harness.use_dev_bucket().await;
    let deps = harness.deps_with_backend_authz_archive(
        Duration::from_secs(30),
        backend,
        permitting(),
        Some(super::Harness::dev_archive()),
    );
    let created = Admission::new(deps.clone())
        .create_task(
            &harness.principal(),
            &request(
                &harness,
                json!({"mode": "echo", "text": "the final report"}),
                3,
            ),
        )
        .await
        .expect("admitted");
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let engine = tokio::spawn(async move { Engine::new(deps).run(token).await });
    let row = harness.terminal(&created.id).await;
    assert_eq!(row.state, TaskState::Succeeded, "{:?}", row.failure_message);
    let stores = daimyo_archive::ObjectStores::new(&daimyo_archive::StorageConfig::from_env());
    let store: Arc<dyn object_store::ObjectStore> =
        stores.for_bucket("daimyo-dev").expect("bucket");
    let prefix = format!(
        "tasks/{}/{}/{}/{}/{}",
        harness.project,
        AGENT,
        row.created_at.format("%Y"),
        row.created_at.format("%m"),
        created.id
    );
    let bytes = super::poll_object(&store, &format!("{prefix}/task.json")).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    let record: serde_json::Value = serde_json::from_slice(&bytes).expect("task.json is JSON");
    assert_eq!(record["grades"][0]["passed"], true, "{record}");
    assert_eq!(record["grades"][0]["iteration"], 1, "{record}");
    // The writer and the grader each spent the fake gateway's $0.01.
    let cost = record["cost"]["usd"].as_f64().expect("a cost");
    assert!(
        (cost - 0.02).abs() < 1e-9,
        "the grader's spend is summed: {cost}"
    );
}
