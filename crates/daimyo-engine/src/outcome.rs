//! The outcome loop: grade a task's result and iterate on the feedback (§6.4).
//!
//! A task that carries a [`ResolvedOutcome`] does not end when its agent
//! returns a result. [`judge`] runs the grader as a child task, records the
//! grade against the task the API returned, and says whether the result
//! stands, the outcome fails, or the feedback goes back for another attempt.
//! A session turn or a harness agent retries in its own pod; an image agent
//! gets a follow-up task, and the caller folds the follow-up's verdict back.

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use daimyo_store::grades::{self, GradeRow};
use daimyo_store::idempotency;
use daimyo_store::tasks::{self, TaskPatch, TaskRow};
use daimyo_types::events::{TASK_ARTIFACT_V1, TASK_GRADED_V1};
use daimyo_types::ids::{SessionId, TaskId};
use daimyo_types::outcome::{self, Grade, ResolvedOutcome};
use daimyo_types::principal::{Actor, Principal};
use daimyo_types::problem::ProblemKind;
use daimyo_types::task::{FailureReason, TaskState, TriggerInfo, TriggerKind};
use serde_json::Value;
use tracing::warn;

use crate::admission::IDEMPOTENCY_SCOPE;
use crate::deps::EngineDeps;
use crate::events::TaskEvents;
use crate::machine::TaskInput;
use crate::view::{CreateTask, TaskView};

/// How often a wait checks whether the child ended.
const POLL: Duration = Duration::from_millis(50);
/// How long a terminal child gets to finish settling before the wait gives up
/// on its ledger row (§6.4). A settle that never lands (a failed ledger write)
/// must not hold the caller forever.
pub(crate) const SETTLE_GRACE: Duration = Duration::from_secs(10);
/// The first wait after a child is refused by a transient quota (§6.4).
const ADMIT_RETRY_FIRST: Duration = Duration::from_secs(1);
/// The longest wait between two admission attempts (§6.4).
const ADMIT_RETRY_MAX: Duration = Duration::from_secs(30);

/// What the loop decided for an agent attempt that returned a result.
#[derive(Debug)]
pub(crate) enum Verdict {
    /// The grade passed, or the task carries no outcome: end `succeeded`.
    Accept,
    /// The outcome failed: end `failed` with reason `outcome` and this message.
    Fail(String),
    /// The same task stays `running` and receives another message, its input
    /// carrying `feedback` (§6.4).
    RetrySamePod { feedback: Value },
    /// An image agent's follow-up task was admitted; this task waits for it.
    RetryFollowUp { task: TaskId },
    /// The caller was asked to cancel while its result was graded: the
    /// attempt is over, so the caller ends `canceled` and nothing is fed back
    /// (§6.4, §8.5).
    Canceled,
}

/// What a grader's run came to (§6.4).
enum Grading {
    /// The grader ended and its grade was read.
    Graded(Grade),
    /// The caller was asked to cancel while the grader was admitted or running.
    Canceled,
}

/// The lease a wait keeps warm while the grader or the follow-up runs (§6.4).
///
/// A supervised task guards its own row's lease; a session turn's grader wait
/// runs under the session's lease, since turn tasks carry no lease of their
/// own. The renewal is owner-guarded, exactly as the supervising loop's
/// heartbeat: a claim that left this replica is not revived.
#[derive(Clone, Debug)]
pub(crate) enum Heart {
    /// The task row's lease.
    Task {
        /// The task whose lease is held.
        task: TaskId,
        /// The claim the lease belongs to.
        owner: String,
    },
    /// The session row's lease (a session turn's wait).
    Session {
        /// The session whose lease is held.
        session: SessionId,
        /// The replica the lease belongs to.
        owner: String,
    },
}

impl Heart {
    /// Who holds the guarded lease.
    pub(crate) fn owner(&self) -> &str {
        match self {
            Heart::Task { owner, .. } | Heart::Session { owner, .. } => owner,
        }
    }

    /// Renews the lease and says whether the store confirmed it: the check
    /// before anything the store cannot fence, such as a pod.
    pub(crate) async fn confirmed(&self, deps: &EngineDeps) -> bool {
        matches!(self.renew(deps).await, Ok(true))
    }

    /// Extends the guarded lease one `lease_ttl`. `false` means the lease is
    /// no longer the owner's; a store that cannot answer counts as held, like
    /// in the supervising loop's heartbeat.
    pub(crate) async fn beat(&self, deps: &EngineDeps) -> bool {
        self.renew(deps).await.unwrap_or(true)
    }

    /// [`Self::beat`] that also reports a store that did not answer.
    pub(crate) async fn renew(&self, deps: &EngineDeps) -> daimyo_store::Result<bool> {
        let expires = Utc::now() + chrono_duration(deps.cfg.lease_ttl);
        let mut tx = deps.store.engine_tx().await?;
        let held = match self {
            Heart::Task { task, owner } => tasks::renew_lease(&mut tx, task, owner, expires).await,
            Heart::Session { session, owner } => {
                daimyo_store::sessions::renew_lease(&mut tx, session, owner, expires).await
            }
        }?;
        tx.commit().await?;
        Ok(held)
    }
}

/// Grades `row`'s result and decides what the task does next (§6.4).
///
/// `result` is the schema-valid result the agent just returned. A task
/// without an outcome is accepted at once, so every result goes through here.
/// `heart` keeps the caller's lease warm while the grader runs.
pub(crate) async fn judge(
    deps: &Arc<EngineDeps>,
    row: &TaskRow,
    result: &Value,
    heart: &Heart,
) -> Verdict {
    let Some(resolved) = resolved_of(row) else {
        return Verdict::Accept;
    };
    let task = match row.task_id() {
        Ok(task) => task,
        Err(err) => return Verdict::Fail(format!("task id: {err}")),
    };
    let grade = match Box::pin(run_grader(deps, row, &task, &resolved, result, heart)).await {
        Ok(Grading::Graded(grade)) => grade,
        Ok(Grading::Canceled) => return Verdict::Canceled,
        Err(message) => return Verdict::Fail(message),
    };
    if let Err(err) = record_grade(deps, row, &task, &resolved, &grade).await {
        warn!(task_id = %task, error = %err, "recording a grade failed");
    }
    // A cancel that landed while the grade came in ends the caller too (§6.4).
    if caller_canceled(deps, &task).await {
        return Verdict::Canceled;
    }
    if grade.passed {
        return Verdict::Accept;
    }
    if !resolved.iterations_left() {
        return Verdict::Fail(format!(
            "the result failed its rubric after {} attempts",
            resolved.max_iterations
        ));
    }
    let feedback = serde_json::to_value(grade.feedback()).expect("feedback serializes");
    if same_pod(deps, row).await {
        Verdict::RetrySamePod { feedback }
    } else {
        match Box::pin(start_follow_up(deps, row, &resolved, feedback, heart)).await {
            Ok(task) => Verdict::RetryFollowUp { task },
            Err(message) => Verdict::Fail(message),
        }
    }
}

/// Whether the attempt continues in its own pod (§6.4).
///
/// A session turn already shares its pod across turns. A harness agent runs
/// the harness image, which keeps its CLI session under `/workspace`, so the
/// next attempt resumes there instead of starting cold.
async fn same_pod(deps: &EngineDeps, row: &TaskRow) -> bool {
    if row.session_id.is_some() {
        return true;
    }
    let mut tx = match deps.store.engine_tx().await {
        Ok(tx) => tx,
        Err(_) => return false,
    };
    let stored = daimyo_store::revisions::get(&mut tx, &row.org_id, &row.agent, &row.revision)
        .await
        .ok()
        .flatten();
    let _ = tx.commit().await;
    stored
        .and_then(|row| {
            serde_json::from_value::<daimyo_config::CompiledRevision>(row.compiled).ok()
        })
        .is_some_and(|compiled| compiled.harness.is_some())
}

/// Runs the grader and reads its grade (§6.4).
///
/// The grader is a child task of this one, so its spend lands on its own
/// ledger row and its end cascades from this task's cancel. A grader that
/// does not succeed, or whose output is not a grade, fails the outcome.
///
/// The grader's idempotency key names the caller's task and iteration only, so
/// a server that died mid-grade re-attaches to the grader it admitted instead
/// of admitting a second one for the same iteration (§6.4).
async fn run_grader(
    deps: &Arc<EngineDeps>,
    row: &TaskRow,
    task: &TaskId,
    resolved: &ResolvedOutcome,
    result: &Value,
    heart: &Heart,
) -> Result<Grading, String> {
    let artifacts = stored_artifacts(deps, task).await;
    let build = || grader_request(row, resolved, result, &artifacts, remaining(deps, row));
    let grader = match attached_grader(deps, row, &build()?).await? {
        Some(grader) => grader,
        None => match admit_child(deps, row, heart, build).await {
            Ok(view) => view.id,
            Err(detail) => {
                if caller_canceled(deps, task).await {
                    return Ok(Grading::Canceled);
                }
                return Err(format!("the grader was not admitted: {detail}"));
            }
        },
    };
    let Some(graded) = wait_for_terminal(deps, &grader, task, heart).await? else {
        return Ok(Grading::Canceled);
    };
    if graded.state != TaskState::Succeeded {
        let reason = graded
            .failure_reason
            .map(|reason| reason.to_string())
            .unwrap_or_else(|| "no reason".to_owned());
        return Err(format!("the grader ended {} ({reason})", graded.state));
    }
    let output = graded
        .result
        .ok_or_else(|| "the grader succeeded without a result".to_owned())?;
    if jsonschema::validate(&outcome::grade_schema(), &output).is_err() {
        return Err("grader output did not match its schema".to_owned());
    }
    Ok(Grading::Graded(Grade {
        iteration: resolved.iteration + 1,
        passed: output["passed"].as_bool().unwrap_or(false),
        criteria: serde_json::from_value(output["criteria"].clone()).unwrap_or_default(),
        grader_task: grader.to_string(),
    }))
}

/// The grader's task request: fresh context, the rubric, the result and the
/// attempt's artifacts (§6.4).
fn grader_request(
    row: &TaskRow,
    resolved: &ResolvedOutcome,
    result: &Value,
    artifacts: &[String],
    deadline: Duration,
) -> Result<CreateTask, String> {
    Ok(CreateTask {
        memory: Vec::new(),
        org: parse(&row.org_id)?,
        project: resolved.grader.project.clone(),
        agent: resolved.grader.agent.clone(),
        operation: resolved.grader.operation.clone(),
        input: outcome::grader_input(&resolved.rubric, result, artifacts),
        endpoint: Some("stable".to_owned()),
        idempotency_key: format!("outcome:{}:{}", row.id, resolved.iteration + 1),
        trigger: TriggerInfo::new(TriggerKind::Api, task_sub(row)),
        deadline: Some(deadline),
        request_id: None,
        files: Vec::new(),
        outcome: None,
        background: false,
        parent_tool_call_id: None,
        model: None,
        reasoning_effort: None,
        ..Default::default()
    })
}

/// The grader an earlier attempt of this iteration admitted, when its key is
/// still held: the server died mid-grade, so the grader is re-attached rather
/// than admitted again. The held grader must have been asked the same question
/// (its input, agent, operation and project); a different one under the same
/// key is refused.
async fn attached_grader(
    deps: &EngineDeps,
    row: &TaskRow,
    request: &CreateTask,
) -> Result<Option<TaskId>, String> {
    let sub = task_sub(row);
    let key = idempotency::KeyRef {
        org_id: &row.org_id,
        scope: IDEMPOTENCY_SCOPE,
        principal: &sub,
        key: &request.idempotency_key,
    };
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| err.to_string())?;
    let held = idempotency::held(&mut tx, key)
        .await
        .map_err(|err| err.to_string())?;
    let grader = match held {
        Some(id) => {
            let id = TaskId::new(id).map_err(|err| err.to_string())?;
            let found = tasks::get(&mut tx, &id)
                .await
                .map_err(|err| err.to_string())?;
            Some(found.ok_or_else(|| format!("the grader {id} of this attempt is gone"))?)
        }
        None => None,
    };
    tx.commit().await.map_err(|err| err.to_string())?;
    let Some(grader) = grader else {
        return Ok(None);
    };
    if grader.agent != request.agent.as_str()
        || grader.operation != request.operation.as_str()
        || grader.project != request.project.as_str()
        || grader.input
            != *daimyo_store::jsonb::value(&request.input).map_err(|err| err.to_string())?
    {
        return Err(format!(
            "the grader {} admitted for this attempt asked another question",
            grader.id
        ));
    }
    grader.task_id().map(Some).map_err(|err| err.to_string())
}

/// How long a child task gets: what remains of the caller's deadline, at
/// least a minute so a grade started at the deadline still runs, and never
/// past the task deadline maximum (§8.3). A session turn's deadline is its
/// session's expiry, which is longer than any task may run; admission would
/// refuse a child asked for that long.
fn remaining(deps: &EngineDeps, row: &TaskRow) -> Duration {
    (row.deadline - Utc::now())
        .to_std()
        .unwrap_or(Duration::ZERO)
        .max(Duration::from_secs(60))
        .min(deps.cfg.deadline_max)
}

/// The caller's task principal, so the child authorizes as its call (§7.3).
fn task_principal(
    row: &TaskRow,
    trust: daimyo_types::crd::AgentTrust,
) -> Result<Principal, String> {
    Ok(Principal::Workload {
        trust,
        org: parse(&row.org_id)?,
        project: parse(&row.project)?,
        agent: parse(&row.agent)?,
        workload: daimyo_types::workload::Workload::Task(
            row.task_id().map_err(|err| err.to_string())?,
        ),
        revision: parse(&row.revision)?,
        act: row
            .act
            .clone()
            .map(|act| serde_json::from_value::<Actor>(act).map_err(|err| err.to_string()))
            .transpose()?,
        swarm: None,
    })
}

fn task_sub(row: &TaskRow) -> String {
    daimyo_types::principal::task_sub(&row.org_id, &row.project, &row.agent, &row.id)
}

/// Polls until `task` is terminal, heartbeating the caller's lease meanwhile.
///
/// The engine supervises the child like any other task, so this only waits.
/// `None` when `caller` was asked to cancel meanwhile: the caller then ends,
/// and the call cascade cancels `task` (§6.4, §7.3).
pub(crate) async fn wait_for_terminal(
    deps: &EngineDeps,
    task: &TaskId,
    caller: &TaskId,
    heart: &Heart,
) -> Result<Option<TaskRow>, String> {
    let mut poll = tokio::time::interval(POLL);
    let mut heartbeat = tokio::time::interval(deps.cfg.lease_renew);
    let mut ended: Option<(TaskRow, tokio::time::Instant)> = None;
    loop {
        tokio::select! {
            _ = heartbeat.tick() => {
                heart.beat(deps).await;
            }
            _ = poll.tick() => {
                if caller_canceled(deps, caller).await {
                    return Ok(None);
                }
                if let Some((row, at)) = &ended {
                    // The child's settle writes its ledger row, which the
                    // caller's archive cost sums (§6.4): wait for it, bounded.
                    if settled(deps, task).await || at.elapsed() > SETTLE_GRACE {
                        return Ok(Some(row.clone()));
                    }
                    continue;
                }
                let mut tx = deps
                    .store
                    .engine_tx()
                    .await
                    .map_err(|err| err.to_string())?;
                let row = tasks::get(&mut tx, task)
                    .await
                    .map_err(|err| err.to_string())?
                    .ok_or_else(|| format!("task {task} disappeared"))?;
                tx.commit().await.map_err(|err| err.to_string())?;
                if row.state.is_terminal() {
                    ended = Some((row, tokio::time::Instant::now()));
                }
            }
        }
    }
}

/// Whether a terminal task's settle has written its ledger row (§6.4).
///
/// A store failure reads as settled: the wait keeps the caller's cost
/// complete, which is not worth failing a task over.
pub(crate) async fn settled(deps: &EngineDeps, task: &TaskId) -> bool {
    let Ok(mut tx) = deps.store.engine_tx().await else {
        return true;
    };
    let written = daimyo_store::ledger::recorded(&mut tx, task.as_str())
        .await
        .unwrap_or(true);
    let _ = tx.commit().await;
    written
}

/// Records the grade and emits `daimyo.task.graded.v1` (§6.4).
///
/// A grade belongs to the task the API returned: on a follow-up, the
/// outcome's `caller` names that task, and the row and the event land there,
/// not on the follow-up.
async fn record_grade(
    deps: &EngineDeps,
    row: &TaskRow,
    task: &TaskId,
    resolved: &ResolvedOutcome,
    grade: &Grade,
) -> Result<(), String> {
    let owner = resolved.caller.clone().unwrap_or_else(|| task.clone());
    let org = parse(&row.org_id)?;
    let events = TaskEvents::new(&org, &parse(&row.project)?, &parse(&row.agent)?, &owner);
    let data = serde_json::to_value(grade).expect("grade serializes");
    let mut event = events.progress(&data);
    event.r#type = TASK_GRADED_V1.to_owned();
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| err.to_string())?;
    grades::insert(&mut tx, &org, &owner, grade)
        .await
        .map_err(|err| err.to_string())?;
    deps.metrics.observe_grade(org.as_str(), grade.passed);
    daimyo_store::task_events::append_progress(&mut tx, &owner, event, &events.event_subject())
        .await
        .map_err(|err| err.to_string())?;
    tx.commit().await.map_err(|err| err.to_string())?;
    Ok(())
}

/// Admits the follow-up attempt of an image agent (§6.4).
///
/// The follow-up carries the outcome with one more attempt spent, the caller
/// named as the grade and verdict owner, and the feedback merged into the
/// input. It runs as the caller's call, so its spend counts against the
/// caller's budget and its cancel cascades.
async fn start_follow_up(
    deps: &Arc<EngineDeps>,
    row: &TaskRow,
    resolved: &ResolvedOutcome,
    feedback: Value,
    heart: &Heart,
) -> Result<TaskId, String> {
    let mut input = row.input.clone();
    input
        .as_object_mut()
        .ok_or_else(|| "the task input is not an object".to_owned())?
        .insert("feedback".to_owned(), feedback);
    let mut carried = resolved.clone();
    carried.iteration += 1;
    if carried.caller.is_none() {
        carried.caller = Some(row.task_id().map_err(|err| err.to_string())?);
    }
    let view = admit_child(deps, row, heart, || {
        Ok(CreateTask {
            memory: Vec::new(),
            org: parse(&row.org_id)?,
            project: parse(&row.project)?,
            agent: parse(&row.agent)?,
            operation: parse(&row.operation)?,
            input: input.clone(),
            endpoint: Some("stable".to_owned()),
            idempotency_key: format!("outcome-retry:{}:{}", row.id, carried.iteration),
            trigger: TriggerInfo::new(TriggerKind::Api, task_sub(row)),
            deadline: Some(remaining(deps, row)),
            request_id: None,
            files: serde_json::from_value(row.files.clone()).unwrap_or_default(),
            outcome: Some(carried.clone()),
            background: false,
            parent_tool_call_id: None,
            model: row.model.clone(),
            reasoning_effort: row.reasoning_effort.clone(),
            ..Default::default()
        })
    })
    .await
    .map_err(|detail| format!("the follow-up was not admitted: {detail}"))?;
    Ok(view.id)
}

/// Admits a child task of `caller`, waiting out a transient quota refusal
/// (§6.4).
///
/// A `quota-exceeded` refusal clears when a task holding a slot ends, so the
/// admission is retried with backoff while the caller's deadline has room for
/// another try. The caller's lease is kept warm meanwhile, and the wait ends
/// as soon as the caller stops running. Any other refusal fails at once, and
/// so does the last refusal once the deadline is reached. `build` makes the
/// request afresh for each try, so the child's deadline is what remains then.
async fn admit_child(
    deps: &Arc<EngineDeps>,
    caller: &TaskRow,
    heart: &Heart,
    build: impl Fn() -> Result<CreateTask, String>,
) -> Result<TaskView, String> {
    let mut conn = deps
        .store
        .engine_conn()
        .await
        .map_err(|err| err.to_string())?;
    let revision =
        daimyo_store::revisions::get(&mut conn, &caller.org_id, &caller.agent, &caller.revision)
            .await
            .map_err(|err| err.to_string())?
            .ok_or_else(|| "caller revision is gone".to_owned())?;
    let compiled: daimyo_config::CompiledRevision =
        serde_json::from_value(revision.compiled).map_err(|err| err.to_string())?;
    let principal = task_principal(caller, compiled.trust)?;
    drop(conn);
    let admission = crate::Admission::new(deps.clone());
    let mut wait = ADMIT_RETRY_FIRST;
    loop {
        let request = build()?;
        let problem = match Box::pin(admission.create_outcome_task(&principal, &request)).await {
            Ok(view) => return Ok(view),
            Err(problem) => problem,
        };
        let detail = problem
            .detail
            .clone()
            .unwrap_or_else(|| problem.title.clone());
        if problem.kind != ProblemKind::QuotaExceeded {
            return Err(detail);
        }
        let left = (caller.deadline - Utc::now())
            .to_std()
            .unwrap_or(Duration::ZERO);
        if left.is_zero() || !caller_running(deps, caller).await {
            return Err(detail);
        }
        pause(deps, heart, wait.min(left)).await;
        wait = (wait * 2).min(ADMIT_RETRY_MAX);
    }
}

/// Sleeps for `wait`, renewing the caller's lease meanwhile.
async fn pause(deps: &EngineDeps, heart: &Heart, wait: Duration) {
    let until = tokio::time::sleep(wait);
    tokio::pin!(until);
    let mut heartbeat = tokio::time::interval(deps.cfg.lease_renew);
    loop {
        tokio::select! {
            () = &mut until => return,
            _ = heartbeat.tick() => {
                heart.beat(deps).await;
            }
        }
    }
}

/// Whether the caller is still running: neither ended nor being cancelled.
///
/// A caller that cannot be read counts as running, so a store failure does
/// not fail the child by itself.
async fn caller_running(deps: &EngineDeps, caller: &TaskRow) -> bool {
    let Ok(task) = caller.task_id() else {
        return true;
    };
    let Ok(mut tx) = deps.store.engine_tx().await else {
        return true;
    };
    let row = tasks::get(&mut tx, &task).await;
    let requested = tasks::cancel_requested(&mut tx, &task).await;
    let _ = tx.commit().await;
    match row {
        Ok(Some(row)) => {
            !row.state.is_terminal()
                && row.state != TaskState::Canceling
                && !matches!(requested, Ok(true))
        }
        _ => true,
    }
}

/// Whether the caller was asked to cancel (§8.5). A caller that cannot be read
/// counts as not canceled, so a store failure does not end a task by itself.
async fn caller_canceled(deps: &EngineDeps, caller: &TaskId) -> bool {
    let Ok(mut tx) = deps.store.engine_tx().await else {
        return false;
    };
    let requested = tasks::cancel_requested(&mut tx, caller).await;
    let _ = tx.commit().await;
    matches!(requested, Ok(true))
}

/// Writes the feedback into a `running` task's input and spends one attempt.
///
/// A same-pod retry sends another message without a transition, because
/// `running` has no edge back to itself that would carry it (§6.4). The
/// update only lands while the task is still `running`, so a cancel that won
/// the race is left untouched.
pub(crate) async fn store_feedback(
    deps: &EngineDeps,
    task: &TaskId,
    feedback: &Value,
) -> daimyo_store::Result<()> {
    let mut tx = deps.store.engine_tx().await?;
    store_feedback_in(&mut tx, task, feedback).await?;
    tx.commit().await?;
    Ok(())
}

/// [`store_feedback`] in the caller's transaction.
pub(crate) async fn store_feedback_in(
    tx: &mut sqlx::PgConnection,
    task: &TaskId,
    feedback: &Value,
) -> daimyo_store::Result<()> {
    let row =
        tasks::get(&mut *tx, task)
            .await?
            .ok_or_else(|| daimyo_store::StoreError::NotFound {
                entity: "task",
                id: task.to_string(),
            })?;
    let mut input = row.input.clone();
    input["feedback"] = feedback.clone();
    let mut resolved = resolved_of(&row).ok_or_else(|| daimyo_store::StoreError::InvalidValue {
        entity: "task outcome",
        value: "missing".to_owned(),
    })?;
    resolved.iteration += 1;
    // The agent events recorded so far belong to the attempts before this one:
    // a reattach to this attempt's stream skips them (§8.5). The attempt's
    // agent task is over, so its id is cleared: a turn lost before the next
    // acknowledgement is sent again, not resubscribed to the finished task.
    let stored = daimyo_store::task_events::count_of_type(
        &mut *tx,
        task,
        daimyo_types::events::TASK_EVENT_V1,
    )
    .await?;
    resolved.progress_before =
        u64::try_from(stored).map_err(|_| daimyo_store::StoreError::InvalidValue {
            entity: "task progress count",
            value: "negative".to_owned(),
        })?;
    let input = daimyo_store::jsonb::value(&input)?;
    let outcome = daimyo_store::jsonb::encode(&resolved)?;
    sqlx::query(
        "UPDATE tasks SET input = $2, outcome = $3, a2a_task_id = NULL, \
         backend_handle = CASE WHEN session_id IS NOT NULL THEN NULL ELSE backend_handle END, updated_at = now() \
         WHERE id = $1 AND state = 'running'",
    )
    .bind(task.as_str())
    .bind(&*input)
    .bind(outcome)
    .execute(tx)
    .await?;
    Ok(())
}

/// The outcome a task row carries, when it has one and it parses.
pub(crate) fn resolved_of(row: &TaskRow) -> Option<ResolvedOutcome> {
    row.outcome
        .clone()
        .and_then(|value| serde_json::from_value(value).ok())
}

/// Every grade of a task, oldest attempt first (§6.4).
pub async fn grades_of(deps: &EngineDeps, task: &TaskId) -> Vec<Grade> {
    let mut tx = match deps.store.engine_tx().await {
        Ok(tx) => tx,
        Err(_) => return Vec::new(),
    };
    let rows = grades::list(&mut tx, task).await.unwrap_or_default();
    let _ = tx.commit().await;
    rows.into_iter().map(|row: GradeRow| row.grade()).collect()
}

/// The names of the artifacts a task stored, from its artifact events.
pub(crate) async fn stored_artifacts(deps: &EngineDeps, task: &TaskId) -> Vec<String> {
    let mut tx = match deps.store.engine_tx().await {
        Ok(tx) => tx,
        Err(_) => return Vec::new(),
    };
    let rows = daimyo_store::task_events::list_after(&mut tx, task, None, i64::MAX)
        .await
        .unwrap_or_default();
    let _ = tx.commit().await;
    rows.into_iter()
        .filter(|row| row.event.r#type == TASK_ARTIFACT_V1)
        .filter_map(|row| {
            row.event
                .data
                .get("name")
                .and_then(Value::as_str)
                .map(str::to_owned)
        })
        .collect()
}

/// The edge a verdict asks the supervisor to apply, when the verdict ends the
/// task. A retry has no edge: the task stays `running`. A cancel is applied by
/// its caller, which ends the task itself.
pub(crate) fn terminal_edge(
    verdict: &Verdict,
    result: Value,
) -> Option<(TaskInput, TaskPatch, Option<String>)> {
    // The agent's result is what the task stores either way (§6.4): a pass
    // keeps it as the result, a failing grade keeps it so the caller can see
    // what was rejected.
    let patch = TaskPatch {
        result: Some(result),
        ..TaskPatch::default()
    };
    match verdict {
        Verdict::Accept => Some((TaskInput::Result { valid: true }, patch, None)),
        // `running` has no edge for `outcome`, so the grade failure takes the
        // agent-failure edge and the caller stamps the reason afterwards.
        Verdict::Fail(message) => Some((
            TaskInput::AgentFailed,
            TaskPatch {
                failure_reason: Some(FailureReason::Outcome),
                ..patch
            },
            Some(message.clone()),
        )),
        Verdict::RetrySamePod { .. } | Verdict::RetryFollowUp { .. } | Verdict::Canceled => None,
    }
}

/// The caller's verdict once its follow-up attempt ends (§6.4).
///
/// The follow-up's terminal state folds back: a pass ends the caller
/// `succeeded` with the follow-up's result; anything else ends it with the
/// follow-up's reason, result and message.
pub(crate) fn fold_edge(row: &TaskRow) -> (TaskInput, TaskPatch, Option<String>) {
    match row.state {
        TaskState::Succeeded => (
            TaskInput::Result { valid: true },
            TaskPatch {
                result: row.result.clone(),
                ..TaskPatch::default()
            },
            None,
        ),
        TaskState::NeedsReview => (
            TaskInput::Blocked,
            TaskPatch {
                blocked: row.blocked.clone(),
                ..TaskPatch::default()
            },
            None,
        ),
        _ => (
            TaskInput::AgentFailed,
            TaskPatch {
                result: row.result.clone(),
                failure_reason: row.failure_reason,
                ..TaskPatch::default()
            },
            Some(
                row.failure_message
                    .clone()
                    .unwrap_or_else(|| format!("the follow-up attempt ended {}", row.state)),
            ),
        ),
    }
}

fn chrono_duration(duration: Duration) -> chrono::Duration {
    chrono::Duration::from_std(duration).unwrap_or(chrono::Duration::MAX)
}

fn parse<T>(value: &str) -> Result<T, String>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    value.parse().map_err(|err: T::Err| err.to_string())
}
