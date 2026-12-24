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
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, TaskId};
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
/// An agent that lists no grader in `calls`, so its grader is refused.
const UNLISTED: &str = "writer-unlisted";
/// An agent that lists its grader but not its own operation, so its follow-up
/// is refused.
const NO_SELF: &str = "writer-noself";
/// An agent whose launches the quota tests hold, so it keeps a quota slot.
const BLOCKER: &str = "blocker";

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
            Handle(json!({"task": spec.target.workload.to_string()})),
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

/// Holds every launch of [`BLOCKER`] until the gate opens, so the blocker keeps
/// its slot in the org's quota for as long as the test needs it.
struct Gated {
    inner: Arc<RoutingBackend>,
    gate: tokio::sync::watch::Receiver<bool>,
}

#[async_trait]
impl Backend for Gated {
    async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
        if spec.target.agent.as_str() == BLOCKER {
            let mut gate = self.gate.clone();
            // A closed gate reads as open: the test ends either way.
            let _ = gate.wait_for(|open| *open).await;
        }
        self.inner.start(spec).await
    }

    async fn locate(&self, handle: &Handle) -> Result<Option<Url>, LaunchError> {
        self.inner.locate(handle).await
    }

    async fn finish(&self, handle: &Handle) -> Result<(), LaunchError> {
        self.inner.finish(handle).await
    }

    async fn exec_in_sidecar(
        &self,
        handle: &Handle,
        args: &[String],
        timeout: Duration,
    ) -> Result<std::process::Output, LaunchError> {
        self.inner.exec_in_sidecar(handle, args, timeout).await
    }

    async fn replace_grants(
        &self,
        handle: &Handle,
        grants: &daimyo_types::grants::GrantsFile,
    ) -> Result<(), LaunchError> {
        self.inner.replace_grants(handle, grants).await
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
        progress_before: 0,
    }
}

/// Seeds the writer and the grader and returns an admission over them.
async fn world() -> (super::Harness, Arc<RoutingBackend>) {
    world_with(None).await
}

/// [`world`] in an org whose concurrent-task quota is `concurrent_tasks`.
async fn world_with(concurrent_tasks: Option<u32>) -> (super::Harness, Arc<RoutingBackend>) {
    let harness = super::Harness::new(concurrent_tasks).await;
    let backend = RoutingBackend::new().await;
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let output = json!({"type": "object"});
    super::seed_agent(
        &mut tx,
        &harness.org,
        &harness.project,
        AGENT,
        output.clone(),
        vec![format!("{GRADER}.grade"), format!("{AGENT}.say")],
    )
    .await;
    super::seed_agent(
        &mut tx,
        &harness.org,
        &harness.project,
        UNLISTED,
        output.clone(),
        vec![format!("{UNLISTED}.say")],
    )
    .await;
    super::seed_agent(
        &mut tx,
        &harness.org,
        &harness.project,
        NO_SELF,
        output.clone(),
        vec![format!("{GRADER}.grade")],
    )
    .await;
    super::seed_agent(
        &mut tx,
        &harness.org,
        &harness.project,
        BLOCKER,
        output,
        Vec::new(),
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
        memory: Vec::new(),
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
    run_request(harness, backend, request(harness, input, iterations)).await
}

/// Admits `create` and runs the engine until the task is terminal, then stops
/// the engine, so the task's settle has landed when this returns.
async fn run_request(
    harness: &super::Harness,
    backend: Arc<RoutingBackend>,
    create: CreateTask,
) -> daimyo_store::tasks::TaskRow {
    let deps = harness.deps_with_backend_and_authz(Duration::from_secs(30), backend, permitting());
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(&harness.principal(), &create)
        .await
        .expect("admitted");
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let engine = tokio::spawn(async move { Engine::new(deps).run(token).await });
    let row = harness.terminal_recorded(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    row
}

/// Every ledger row of the harness's project as `(task, usd, provisional)`.
async fn ledger_rows(harness: &super::Harness) -> Vec<(String, String, bool)> {
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let rows: Vec<(String, rust_decimal::Decimal, bool)> = sqlx::query_as(
        "SELECT task_id, usd, provisional FROM ledger \
         WHERE org_id = $1 AND project = $2 ORDER BY recorded_at",
    )
    .bind(harness.org.as_str())
    .bind(harness.project.as_str())
    .fetch_all(&mut *tx)
    .await
    .expect("ledger rows");
    let _ = tx.commit().await;
    rows.into_iter()
        .map(|(task, usd, provisional)| (task, format!("{usd:.6}"), provisional))
        .collect()
}

/// How many tasks the org's quota has refused so far.
async fn quota_refusals(harness: &super::Harness) -> i64 {
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM tasks WHERE state = 'rejected'")
        .fetch_one(&mut *tx)
        .await
        .expect("count refusals");
    let _ = tx.commit().await;
    count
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
        .filter(|spec| spec.target.agent.as_str() == GRADER)
        .count();
    assert_eq!(graders, 1);
}

/// Grading writes to the task whose lease is renewed beside it: admitting the
/// grader and recording the grade may hold the task's row across a heartbeat,
/// and must still finish.
#[tokio::test]
async fn a_lease_renewal_does_not_block_the_grading_it_runs_beside() {
    let (harness, backend) = world().await;
    super::hold_rows_across_heartbeats(&harness._db.url).await;
    let deps = harness.deps_with_backend_and_authz(super::HELD_ROW_TTL, backend, permitting());
    let input = json!({"mode": "echo", "text": "the final report"});
    let created = Admission::new(deps.clone())
        .create_task(&harness.principal(), &request(&harness, input, 3))
        .await
        .expect("admitted");
    let (engine, shutdown) = super::start_engine(deps);
    let row = harness.terminal_recorded(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    assert_eq!(row.state, TaskState::Succeeded, "{:?}", row.failure_message);
    assert_eq!(harness.grades(&row.id).await.len(), 1, "graded once");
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
        .filter(|spec| {
            spec.target.agent.as_str() == AGENT && spec.target.workload.to_string() != row.id
        })
        .collect();
    assert_eq!(follow_ups.len(), 1, "one follow-up attempt");
}

#[tokio::test]
async fn depth_three_callee_can_grade_and_follow_up_without_using_agent_call_budget() {
    let (harness, backend) = world().await;
    let mut deps =
        harness.deps_with_backend_and_authz(Duration::from_secs(30), backend, permitting());
    Arc::get_mut(&mut deps).unwrap().cfg.agent_call_limits =
        daimyo_types::grants::AgentCallLimits {
            concurrent: 0,
            total: 0,
        };
    let admission = Admission::new(deps.clone());
    let root = admission
        .create_task(&harness.principal(), &harness.request(AGENT, json!({})))
        .await
        .expect("root");
    let child = admission
        .create_task(&harness.principal(), &harness.request(AGENT, json!({})))
        .await
        .expect("child");
    let callee = admission
        .create_task(
            &harness.principal(),
            &request(&harness, json!({"mode":"draft"}), 3),
        )
        .await
        .expect("callee");
    let mut tx = harness.store.engine_tx().await.expect("tx");
    daimyo_store::tasks::set_parent(&mut tx, &child.id, &root.id)
        .await
        .expect("parent");
    daimyo_store::tasks::set_parent(&mut tx, &callee.id, &child.id)
        .await
        .expect("parent");
    tx.commit().await.expect("commit");
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let engine = tokio::spawn(async move { Engine::new(deps).run(token).await });
    let row = harness.terminal_recorded(&callee.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    assert_eq!(row.state, TaskState::Succeeded, "{:?}", row.failure_message);
    assert_eq!(harness.grades(&row.id).await.len(), 2);
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let calls: i64 =
        sqlx::query_scalar("SELECT count(*) FROM tasks WHERE parent_task_id = $1 AND agent_call")
            .bind(callee.id.as_str())
            .fetch_one(&mut *tx)
            .await
            .expect("calls");
    assert_eq!(
        calls, 0,
        "graders and follow-ups do not consume agent calls"
    );
}

#[tokio::test]
async fn exhausted_iterations_fail_with_reason_outcome() {
    let (harness, backend) = world().await;
    let row = run(
        &harness,
        backend,
        json!({"mode": "echo", "text": "draft"}),
        3,
    )
    .await;
    assert_eq!(row.state, TaskState::Failed);
    assert_eq!(row.failure_reason, Some(FailureReason::Outcome));
    let grades = harness.grades(&row.id).await;
    assert_eq!(
        grades.len(),
        3,
        "system follow-ups may exceed delegation depth"
    );
    assert!(grades.iter().all(|grade| !grade.passed));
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

/// The grader's spend lands on the grader's own ledger row. A gateway that has
/// not flushed yet leaves that row provisional, and the sweep settles it with
/// the final figure once the gateway reports it (§6.4, §8.4).
#[tokio::test]
async fn the_graders_spend_is_ledgered_on_its_own_row_and_settles_when_flushed() {
    let (harness, backend) = world().await;
    harness.keys.set_spend(Some(0.0));
    let row = run(
        &harness,
        backend,
        json!({"mode": "echo", "text": "the final report"}),
        3,
    )
    .await;
    assert_eq!(row.state, TaskState::Succeeded, "{:?}", row.failure_message);

    let rows = ledger_rows(&harness).await;
    assert_eq!(rows.len(), 2, "the writer's row and the grader's: {rows:?}");
    let grader = rows
        .iter()
        .find(|(task, _, _)| *task != row.id)
        .expect("the grader's own row");
    assert_eq!(grader.1, "0.000000", "{rows:?}");
    assert!(grader.2, "the zero reading is provisional: {rows:?}");

    harness.keys.set_spend(Some(0.01));
    let deps = harness.deps(Duration::from_secs(30));
    daimyo_engine::reconcile_provisional(&deps, 0).await;
    let rows = ledger_rows(&harness).await;
    assert!(
        rows.iter()
            .all(|(_, usd, provisional)| usd == "0.010000" && !provisional),
        "both rows settle to the gateway's figure: {rows:?}"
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

/// A grader the caller's revision does not list in `calls` is refused, and the
/// refusal names the missing entry (§6.4, §7.4 rule 2).
#[tokio::test]
async fn a_grader_missing_from_the_callers_calls_is_refused_by_name() {
    let (harness, backend) = world().await;
    let create = CreateTask {
        memory: Vec::new(),
        outcome: Some(outcome(3)),
        ..harness.request(
            UNLISTED,
            json!({"mode": "echo", "text": "the final report"}),
        )
    };
    let row = run_request(&harness, backend, create).await;
    assert_eq!(row.state, TaskState::Failed);
    assert_eq!(row.failure_reason, Some(FailureReason::Outcome));
    assert_eq!(
        row.failure_message.as_deref(),
        Some("the grader was not admitted: grader.grade is not in this agent's calls")
    );
}

/// A follow-up whose agent does not list its own operation in `calls` is
/// refused, and the refusal names the missing entry (§6.4, §7.4 rule 2).
#[tokio::test]
async fn a_follow_up_missing_from_its_own_calls_is_refused_by_name() {
    let (harness, backend) = world().await;
    let create = CreateTask {
        memory: Vec::new(),
        outcome: Some(outcome(3)),
        ..harness.request(NO_SELF, json!({"mode": "draft"}))
    };
    let row = run_request(&harness, backend, create).await;
    assert_eq!(row.state, TaskState::Failed);
    assert_eq!(row.failure_reason, Some(FailureReason::Outcome));
    assert_eq!(
        row.failure_message.as_deref(),
        Some("the follow-up was not admitted: writer-noself.say is not in this agent's calls")
    );
}

/// The org's quota refuses the grader while another task holds the last slot.
/// That refusal clears when the slot frees, so the grader is admitted then and
/// the caller succeeds; the refusal is not the caller's failure (§6.4).
#[tokio::test]
async fn a_grader_refused_by_the_org_quota_is_admitted_once_a_slot_frees() {
    let (harness, backend) = world_with(Some(2)).await;
    let (open, gate) = tokio::sync::watch::channel(false);
    let gated = Arc::new(Gated {
        inner: backend,
        gate,
    });
    let deps = harness.deps_with_backend_and_authz(Duration::from_secs(30), gated, permitting());
    let admission = Admission::new(deps.clone());
    let blocker = admission
        .create_task(
            &harness.principal(),
            &harness.request(BLOCKER, json!({"mode": "echo", "text": "hold"})),
        )
        .await
        .expect("the blocker is admitted");
    let caller = admission
        .create_task(
            &harness.principal(),
            &request(
                &harness,
                json!({"mode": "echo", "text": "the final report"}),
                3,
            ),
        )
        .await
        .expect("the caller is admitted");
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let engine = tokio::spawn(async move { Engine::new(deps).run(token).await });

    // The grader is refused while the blocker, held at its launch, keeps the
    // last slot.
    let mut refused = 0;
    for _ in 0..400 {
        refused = quota_refusals(&harness).await;
        if refused > 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    assert!(refused > 0, "the grader was refused by the quota");
    open.send(true).expect("the gate is open");

    let row = harness.terminal(&caller.id).await;
    let blocked = harness.terminal(&blocker.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    assert_eq!(blocked.state, TaskState::Succeeded);
    assert_eq!(row.state, TaskState::Succeeded, "{:?}", row.failure_message);
    let grades = harness.grades(&row.id).await;
    assert_eq!(grades.len(), 1, "one grade, once admitted");
    assert!(grades[0].passed);
}

/// Holds every grader launch forever: the replica dies while its grader is
/// admitted but not yet running, which is the mid-grade point a restart must
/// survive.
struct HeldGrader(Arc<RoutingBackend>);

#[async_trait]
impl Backend for HeldGrader {
    async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
        if spec.target.agent.as_str() == GRADER {
            std::future::pending::<()>().await;
        }
        self.0.start(spec).await
    }

    async fn locate(&self, handle: &Handle) -> Result<Option<Url>, LaunchError> {
        self.0.locate(handle).await
    }

    async fn finish(&self, handle: &Handle) -> Result<(), LaunchError> {
        self.0.finish(handle).await
    }

    async fn exec_in_sidecar(
        &self,
        handle: &Handle,
        args: &[String],
        timeout: Duration,
    ) -> Result<std::process::Output, LaunchError> {
        self.0.exec_in_sidecar(handle, args, timeout).await
    }

    async fn replace_grants(
        &self,
        handle: &Handle,
        grants: &daimyo_types::grants::GrantsFile,
    ) -> Result<(), LaunchError> {
        self.0.replace_grants(handle, grants).await
    }
}

/// Every grader task the org admitted, oldest first.
async fn graders(harness: &super::Harness) -> Vec<String> {
    let mut tx = harness.store.engine_tx().await.expect("tx");
    let ids: Vec<String> = sqlx::query_scalar(
        "SELECT id FROM tasks WHERE org_id = $1 AND agent = $2 ORDER BY created_at, id",
    )
    .bind(harness.org.as_str())
    .bind(GRADER)
    .fetch_all(&mut *tx)
    .await
    .expect("graders");
    let _ = tx.commit().await;
    ids
}

/// A server that dies mid-grade re-attaches to the grader it admitted: each
/// iteration has one grader, and the recovered grade is that grader's (§6.4).
#[tokio::test]
async fn a_server_that_dies_mid_grade_re_attaches_to_its_grader() {
    let (harness, backend) = world().await;
    let held = harness.deps_with_backend_and_authz(
        super::LEASE_TTL,
        Arc::new(HeldGrader(backend.clone())),
        permitting(),
    );
    let created = Admission::new(held.clone())
        .create_task(
            &harness.principal(),
            &request(&harness, json!({"mode": "draft"}), 3),
        )
        .await
        .expect("admitted");

    // Replica one admits the first grader, whose launch never returns.
    let (first, _first_shutdown) = super::start_engine(held);
    let first_grader = tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            if let Some(id) = graders(&harness).await.into_iter().next() {
                return id;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the writer admitted its grader");
    first.abort();

    // Replica two adopts the writer once its lease lapses and grades again.
    let deps = harness.deps_with_backend_and_authz(super::LEASE_TTL, backend.clone(), permitting());
    let (second, second_shutdown) = super::start_engine(deps);
    let row = harness.terminal_recorded(&created.id).await;
    second_shutdown.cancel();
    second.await.expect("engine stops");

    assert_eq!(row.state, TaskState::Succeeded, "{:?}", row.failure_message);
    let grades = harness.grades(&row.id).await;
    assert_eq!(
        graders(&harness).await.len(),
        grades.len(),
        "one grader per iteration"
    );
    assert_eq!(
        grades[0].grader_task, first_grader,
        "the recovered grade is the first replica's grader"
    );
}

/// Serves every grader launch from a stubborn agent: its stream never ends
/// and it ignores `tasks/cancel`, so a running grader lasts until its cancel
/// grace runs out.
struct BlockingGrader {
    inner: Arc<RoutingBackend>,
    stubborn: ScriptedAgent,
}

#[async_trait]
impl Backend for BlockingGrader {
    async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
        if spec.target.agent.as_str() != GRADER {
            return self.inner.start(spec).await;
        }
        self.inner.calls.lock().expect("lock").push(spec.clone());
        let handle = Handle(json!({"task": spec.target.workload.to_string(), "stubborn": true}));
        Ok((handle, self.stubborn.url().clone()))
    }

    async fn locate(&self, handle: &Handle) -> Result<Option<Url>, LaunchError> {
        if handle.0.get("stubborn").is_some() {
            return Ok(Some(self.stubborn.url().clone()));
        }
        self.inner.locate(handle).await
    }

    async fn finish(&self, handle: &Handle) -> Result<(), LaunchError> {
        self.inner.finish(handle).await
    }

    async fn exec_in_sidecar(
        &self,
        handle: &Handle,
        args: &[String],
        timeout: Duration,
    ) -> Result<std::process::Output, LaunchError> {
        self.inner.exec_in_sidecar(handle, args, timeout).await
    }

    async fn replace_grants(
        &self,
        handle: &Handle,
        grants: &daimyo_types::grants::GrantsFile,
    ) -> Result<(), LaunchError> {
        self.inner.replace_grants(handle, grants).await
    }
}

/// The grader task that is running now, once the caller is waiting on it.
async fn running_grader(harness: &super::Harness) -> TaskId {
    tokio::time::timeout(Duration::from_secs(20), async {
        loop {
            let mut tx = harness.store.engine_tx().await.expect("tx");
            let id: Option<String> = sqlx::query_scalar(
                "SELECT id FROM tasks WHERE org_id = $1 AND agent = $2 AND state = 'running' \
                 ORDER BY created_at LIMIT 1",
            )
            .bind(harness.org.as_str())
            .bind(GRADER)
            .fetch_optional(&mut *tx)
            .await
            .expect("running grader");
            let _ = tx.commit().await;
            if let Some(id) = id {
                return id.parse().expect("task id");
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    })
    .await
    .expect("the grader runs")
}

/// Cancelling a task whose grader is running ends both at once: the caller is
/// `canceled` as the cancel lands, the grader is canceled through the call
/// cascade, and no second iteration starts (§6.4, §7.3, §8.6).
#[tokio::test]
async fn cancelling_a_task_while_its_grader_runs_cancels_both() {
    let (harness, backend) = world().await;
    let blocking = Arc::new(BlockingGrader {
        inner: backend,
        stubborn: ScriptedAgent::spawn_stubborn().await,
    });
    let deps = harness.deps_with_backend_and_authz(Duration::from_secs(30), blocking, permitting());
    let admission = Admission::new(deps.clone());
    let created = admission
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

    let grader = running_grader(&harness).await;
    let asked = tokio::time::Instant::now();
    admission
        .cancel(&harness.principal(), &created.id, None)
        .await
        .expect("the cancel is accepted");
    let row = harness.terminal(&created.id).await;
    let graded = harness.terminal(&grader).await;
    let ended_in = asked.elapsed();
    shutdown.cancel();
    engine.await.expect("engine stops");

    assert_eq!(row.state, TaskState::Canceled, "{:?}", row.failure_message);
    assert!(
        row.failure_message
            .as_deref()
            .is_some_and(|message| message.contains("shdrch")),
        "the message names who canceled: {:?}",
        row.failure_message
    );
    assert_eq!(
        graded.state,
        TaskState::Canceled,
        "{:?}",
        graded.failure_message
    );
    assert!(
        ended_in < Duration::from_secs(10),
        "both ended within seconds, took {ended_in:?}"
    );
    assert_eq!(
        graders(&harness).await,
        vec![grader.to_string()],
        "no grader for a second iteration"
    );
    assert!(harness.grades(created.id.as_str()).await.is_empty());
}
