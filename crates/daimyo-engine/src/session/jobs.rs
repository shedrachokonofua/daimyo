//! Session-owned background jobs (§11a.9).
//!
//! The engine admits parent turns and forwards controls. Native execution
//! stays in the session pod. A report is accepted only from that session's
//! workload token, and only when its origin is the active turn or a job this
//! session already registered. Completion never becomes model input by itself:
//! the supervisor claims a batch, attaches it to an admitted turn, and records
//! `consumedBy` only when that turn acknowledges the delivery.

use daimyo_a2a::A2aClient;
use daimyo_authz::Action;
use daimyo_store::{sessions, tasks};
use daimyo_types::contract::SessionContext;
use daimyo_types::ids::{SessionId, TaskId};
use daimyo_types::jobs::{
    BackgroundJob, BackgroundJobCapability, JobCounts, JobDelivery, JobKind, JobOutput,
    JobOutputGap, JobOutputSnapshot, JobReport, JobState, SessionBackgroundContext,
};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::session::SessionState;
use daimyo_types::task::{TaskState, TriggerKind};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sqlx::PgConnection;
use ulid::Ulid;

use crate::deps::EngineDeps;
use crate::session::{
    WARMED_BY_JOB, authorize_session, closed, load_row, not_found, queue_turn_with_hop,
    unavailable, warm,
};

/// JSON-RPC method the live harness answers for job control.
///
/// The engine calls it on the session pod's A2A URL. It is not a model turn.
pub const CONTROL_METHOD: &str = "daimyo/jobs";

/// Non-secret launch env carrying the runtime generation (§11a.9).
pub const GENERATION_ENV: &str = "DAIMYO_JOB_GENERATION";

/// Largest output body one read returns.
pub const OUTPUT_LIMIT_MAX: u32 = 64 * 1024;

/// Completions coalesced into one follow-up turn.
const DELIVERY_BATCH: usize = 32;

/// What `daimyo/jobs` is asked to do.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JobControlParams {
    /// `list`, `output`, or `stop`.
    pub action: JobControlAction,
    /// Generation the live runtime must match.
    pub generation: String,
    /// Native or stable job id, required for output and stop.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub job_id: Option<String>,
    /// Output cursor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cursor: Option<u64>,
    /// Output byte cap, at most 64 KiB.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub limit: Option<u32>,
    /// Stable control id. Stop is idempotent under it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
}

/// One control verb.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobControlAction {
    /// Every live job of the generation.
    List,
    /// A bounded cursor read.
    Output,
    /// Ask the runtime to stop one job.
    Stop,
}

/// `list` result.
///
/// The capability is the runtime handshake: an old or custom runtime that
/// cannot report it fails an enabled session's turn instead of pretending.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JobList {
    /// What the live runtime actually implements for this generation.
    pub background_jobs: BackgroundJobCapability,
    /// Live jobs of the requested generation.
    pub jobs: Vec<BackgroundJob>,
}

/// Origin the engine proved before accepting a report.
#[derive(Clone, Debug, PartialEq, Eq)]
enum AuthorizedOrigin {
    /// The session's current non-superseded running turn.
    ActiveTask { task: TaskId, turn: u32 },
    /// A job this session already registered.
    ParentJob {
        job: String,
        task: String,
        turn: u32,
    },
}

/// Store verdict for one report. Matches `daimyo_store::session_jobs`.
#[derive(Clone, Debug, PartialEq)]
enum ReportOutcome {
    Applied(BackgroundJob),
    Duplicate(BackgroundJob),
    StaleGeneration,
    Terminal(BackgroundJob),
    UnknownSession,
    UnknownParent,
    Closed,
}

/// Stop row state.
#[derive(Clone, Debug, PartialEq)]
enum StopOutcome {
    AlreadyTerminal(BackgroundJob),
    Stopping(BackgroundJob),
}

/// Acknowledgement of a claimed delivery.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum AckOutcome {
    Delivered,
    NotClaimed,
    Duplicate,
    Unknown,
}

/// Whether a stop is still waiting on the runtime.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum StopStatus {
    /// The runtime acknowledged the stop intent.
    Stopping,
    /// Stop intent is recorded but the runtime has not acknowledged it:
    /// transport failed or no live pod answers. Not an acknowledgement.
    Pending,
    /// The job was already terminal.
    Terminal,
}

/// Lists the session's jobs. Requires `session::read`.
pub async fn list(
    deps: &EngineDeps,
    principal: &Principal,
    session: &SessionId,
) -> Result<Vec<BackgroundJob>, Problem> {
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let row = load_row(&mut tx, session).await?;
    let caller = crate::admission::caller_context(&mut tx, principal).await;
    authorize_session(deps, principal, Action::SessionRead, &row, &caller).await?;
    let jobs = store::list(&mut tx, session).await.map_err(unavailable)?;
    tx.commit().await.map_err(unavailable)?;
    Ok(jobs)
}

/// One job snapshot. Requires `session::read`.
pub async fn get(
    deps: &EngineDeps,
    principal: &Principal,
    session: &SessionId,
    job: &str,
) -> Result<BackgroundJob, Problem> {
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let row = load_row(&mut tx, session).await?;
    let caller = crate::admission::caller_context(&mut tx, principal).await;
    authorize_session(deps, principal, Action::SessionRead, &row, &caller).await?;
    let found = store::get(&mut tx, session, job)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| job_not_found(job))?;
    tx.commit().await.map_err(unavailable)?;
    Ok(found)
}

/// Reads retained output through the live runtime. Requires `session::read`.
///
/// A cold session has no live cursor. The last stored snapshot is not
/// presented as a complete log.
pub async fn output(
    deps: &EngineDeps,
    principal: &Principal,
    session: &SessionId,
    job: &str,
    cursor: u64,
    limit: Option<u32>,
) -> Result<JobOutput, Problem> {
    let limit = limit.unwrap_or(OUTPUT_LIMIT_MAX).min(OUTPUT_LIMIT_MAX);
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let row = load_row(&mut tx, session).await?;
    let caller = crate::admission::caller_context(&mut tx, principal).await;
    // Authorization precedes every read, live or retained: a denied caller
    // never reaches the stored snapshot through the live path failing.
    authorize_session(deps, principal, Action::SessionRead, &row, &caller).await?;
    let found = store::get(&mut tx, session, job)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| job_not_found(job))?;
    let generation = store::generation(&mut tx, session)
        .await
        .map_err(unavailable)?;
    let handle = row.pod_handle.clone();
    tx.commit().await.map_err(unavailable)?;
    // The live runtime answers when it is this job's generation and the pod
    // is reachable. A missing incarnation, a stale generation, or a native
    // job the live runtime no longer holds falls back to the retained
    // snapshot; an authorization or policy refusal never does.
    let live = match (generation.as_deref(), handle) {
        (Some(live_generation), Some(handle)) if live_generation == found.generation => {
            live_url(deps, Some(handle)).await.ok()
        }
        _ => None,
    };
    if let Some(url) = live {
        let client = A2aClient::new(deps.a2a_http.clone(), url);
        match control_output(
            &client,
            &JobControlParams {
                action: JobControlAction::Output,
                generation: found.generation.clone(),
                job_id: Some(found.native_id.clone()),
                cursor: Some(cursor),
                limit: Some(limit),
                request_id: None,
            },
        )
        .await
        {
            Ok(read) => return Ok(read),
            Err(problem) if is_missing_incarnation(&problem) => {}
            Err(problem) => return Err(problem),
        }
    }
    retained_output(&found, cursor, limit)
}

/// Whether a live output failure means the incarnation does not hold the job.
///
/// Only absence falls back to the retained snapshot. Denials, transport
/// policy and server faults propagate.
fn is_missing_incarnation(problem: &Problem) -> bool {
    matches!(problem.kind, ProblemKind::NotFound)
        || problem
            .detail
            .as_deref()
            .is_some_and(|detail| detail.contains("not live") || detail.contains("not registered"))
}

/// Serves the retained output snapshot without waking anything (§11a.9).
///
/// Bytes before `base_cursor` are a reported gap, never silence. A cursor
/// past the retained end reads empty at the end; `eof` is the snapshot's.
fn retained_output(job: &BackgroundJob, cursor: u64, limit: u32) -> Result<JobOutput, Problem> {
    let Some(snapshot) = &job.output_snapshot else {
        return Err(no_runtime(&job.session));
    };
    Ok(snapshot_output(snapshot, cursor, limit))
}

/// Slices one retained snapshot at `cursor`, capped at `limit` bytes.
fn snapshot_output(snapshot: &JobOutputSnapshot, cursor: u64, limit: u32) -> JobOutput {
    let base = snapshot.base_cursor;
    let bytes = snapshot.text.as_bytes();
    let end = base.saturating_add(bytes.len() as u64);
    if cursor >= end {
        return JobOutput {
            text: String::new(),
            cursor,
            next_cursor: end,
            eof: snapshot.eof,
            gap: (cursor > end).then_some(JobOutputGap {
                from: end,
                to: cursor,
            }),
        };
    }
    let from = cursor.max(base);
    let start = usize::try_from(from - base).unwrap_or(0);
    let take = usize::try_from(limit).unwrap_or(0).min(bytes.len() - start);
    let mut stop = start + take;
    while stop > start && std::str::from_utf8(&bytes[start..stop]).is_err() {
        stop -= 1;
    }
    let text = String::from_utf8_lossy(&bytes[start..stop]).into_owned();
    JobOutput {
        text,
        cursor,
        next_cursor: from + (stop - start) as u64,
        eof: snapshot.eof && stop == bytes.len(),
        gap: (cursor < base).then_some(JobOutputGap {
            from: cursor,
            to: base,
        }),
    }
}

/// Records stop intent and asks the live runtime to stop. Requires `session::use`.
///
/// `Stopping` is HTTP 202. `Terminal` is HTTP 200. No turn is queued.
pub async fn stop(
    deps: &std::sync::Arc<EngineDeps>,
    principal: &Principal,
    session: &SessionId,
    job: &str,
    request_id: Option<String>,
) -> Result<(BackgroundJob, StopStatus), Problem> {
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let row = load_row(&mut tx, session).await?;
    let caller = crate::admission::caller_context(&mut tx, principal).await;
    authorize_session(deps, principal, Action::SessionUse, &row, &caller).await?;
    if row.state.is_terminal() {
        return Err(closed(session));
    }
    sessions::lock_state(&mut tx, session)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| not_found(session))?;
    let outcome = store::stop(&mut tx, session, job)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| job_not_found(job))?;
    let (snapshot, status) = match outcome {
        StopOutcome::AlreadyTerminal(job) => (job, StopStatus::Terminal),
        StopOutcome::Stopping(job) => (job, StopStatus::Stopping),
    };
    if status == StopStatus::Stopping && snapshot.kind == JobKind::AgentCall {
        // A background call has no native process: stopping it cancels its
        // child task, whose terminal transition ends the job (§11a.9). The
        // child is canceled after this transaction commits, never under the
        // session lock (see [`stop_agent_calls`]).
        let child = snapshot
            .child_task
            .as_deref()
            .ok_or_else(|| unavailable("agent call job has no child task"))?;
        let child = child.parse::<TaskId>().map_err(unavailable)?;
        emit_job(&mut tx, &row, &snapshot).await?;
        tx.commit().await.map_err(unavailable)?;
        cancel_children(deps, &[child], &format!("stopped by {}", principal.sub())).await;
        return Ok((snapshot, StopStatus::Stopping));
    }
    if status == StopStatus::Stopping {
        super::job_approvals::cancel(&mut tx, &snapshot.id, &principal.sub())
            .await
            .map_err(unavailable)?;
    }
    emit_job(&mut tx, &row, &snapshot).await?;
    let generation = store::generation(&mut tx, session)
        .await
        .map_err(unavailable)?;
    let handle = row.pod_handle.clone();
    tx.commit().await.map_err(unavailable)?;
    if status != StopStatus::Stopping {
        return Ok((snapshot, status));
    }
    // Forward only to the runtime that owns this job's generation: a native
    // id from an old generation must never select a same-named job on the
    // newer runtime. An old-generation live row is terminalized by the
    // lost-generation path, never by a stop control.
    let current = generation.as_deref() == Some(snapshot.generation.as_str());
    if !current {
        return Ok((snapshot, StopStatus::Pending));
    }
    let Some(generation) = generation else {
        return Ok((snapshot, StopStatus::Pending));
    };
    let Ok(url) = live_url(deps, handle).await else {
        return Ok((snapshot, StopStatus::Pending));
    };
    let client = A2aClient::new(deps.a2a_http.clone(), url);
    match control_stop(
        &client,
        &JobControlParams {
            action: JobControlAction::Stop,
            generation,
            job_id: Some(snapshot.native_id.clone()),
            cursor: None,
            limit: None,
            request_id,
        },
    )
    .await
    {
        Ok(_) => Ok((snapshot, StopStatus::Stopping)),
        // Transport or absence leaves intent recorded and pending; an
        // explicit runtime refusal is the caller's error, not a pending ack.
        Err(problem) if is_missing_incarnation(&problem) => Ok((snapshot, StopStatus::Pending)),
        Err(problem) => Err(problem),
    }
}

/// The fixed envelope of a job-origin turn (§11a.9).
///
/// It is engine-built, never user input: it is validated as this type instead
/// of against the operation's prompt schema, which does not describe it.
#[derive(Clone, Debug, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CompletionBatch {
    /// Claimed completions the turn must acknowledge.
    pub deliveries: Vec<JobDelivery>,
    /// Canonical job ids, one per delivery.
    pub job_ids: Vec<String>,
}

impl CompletionBatch {
    /// Validates the batch: bounded, non-empty, unique, with matching job ids.
    pub fn validate(&self) -> Result<(), String> {
        if self.deliveries.is_empty() {
            return Err("a completion batch must carry at least one delivery".to_owned());
        }
        if self.deliveries.len() > DELIVERY_BATCH {
            return Err(format!(
                "a completion batch carries at most {DELIVERY_BATCH} deliveries"
            ));
        }
        let mut ids = std::collections::BTreeSet::new();
        let mut jobs = std::collections::BTreeSet::new();
        for delivery in &self.deliveries {
            if delivery.id.is_empty() || delivery.job.id.is_empty() {
                return Err("a completion delivery needs a delivery id and a job id".to_owned());
            }
            if !ids.insert(delivery.id.as_str()) {
                return Err(format!("delivery {} appears twice", delivery.id));
            }
            if !jobs.insert(delivery.job.id.as_str()) {
                return Err(format!("job {} appears twice", delivery.job.id));
            }
        }
        let named: std::collections::BTreeSet<&str> =
            self.job_ids.iter().map(String::as_str).collect();
        if named.len() != self.job_ids.len() || named != jobs {
            return Err("jobIds must name exactly the batched deliveries' jobs".to_owned());
        }
        Ok(())
    }
}

/// How a consumed delivery resolved against the stored job.
enum AckPath {
    /// The job belongs to the live generation; its report continues.
    Current(BackgroundJob),
    /// The job belongs to an older generation; only the acknowledgement applies.
    Older(BackgroundJob),
}

/// Acknowledges the delivery `task` holds for the reported job (§11a.9).
///
/// The envelope generation fences the reporter, not the job: a completion
/// claimed under an older generation is still owed to the admitted turn. The
/// reported snapshot names the job by its canonical id (or, absent one, by
/// the unique generation and native id this task holds), must match the
/// stored generation and native id, and the claim by `task` is the proof the
/// delivery was admitted. An old-generation job is never re-reported under
/// the current envelope.
async fn acknowledge_consumed(
    conn: &mut PgConnection,
    session: &SessionId,
    task: &str,
    current: &str,
    reported: &BackgroundJob,
) -> Result<AckPath, Problem> {
    let stored = if reported.id.is_empty() {
        let claimed = store::load_claimed(conn, session, task)
            .await
            .map_err(unavailable)?;
        let mut matching = claimed.into_iter().filter(|delivery| {
            delivery.job.generation == reported.generation
                && delivery.job.native_id == reported.native_id
        });
        let Some(delivery) = matching.next() else {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail("the reporting turn holds no completion for this job"));
        };
        delivery.job
    } else {
        let Some(job) = store::get(conn, session, &reported.id)
            .await
            .map_err(unavailable)?
        else {
            return Err(Problem::new(ProblemKind::InvalidInput)
                .with_detail("the reported job id is not on this session"));
        };
        job
    };
    if stored.generation != reported.generation || stored.native_id != reported.native_id {
        return Err(Problem::new(ProblemKind::InvalidInput)
            .with_detail("the reported snapshot does not match the stored job"));
    }
    match store::acknowledge_jobs(conn, session, task, &[stored.id.as_str()])
        .await
        .map_err(unavailable)?
    {
        AckOutcome::Delivered | AckOutcome::Duplicate => {}
        AckOutcome::NotClaimed | AckOutcome::Unknown => {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail("consumedBy does not name the task that claimed this delivery"));
        }
    }
    Ok(if stored.generation == current {
        AckPath::Current(stored)
    } else {
        AckPath::Older(stored)
    })
}

/// Accepts one lifecycle report from the session's own workload token.
pub async fn report(
    deps: &EngineDeps,
    principal: &Principal,
    session: &SessionId,
    body: &JobReport,
) -> Result<BackgroundJob, Problem> {
    let Principal::Workload { workload, .. } = principal else {
        return Err(not_session_workload());
    };
    if workload.session() != Some(session) {
        return Err(not_session_workload());
    }
    if body.job.session != *session {
        return Err(Problem::new(ProblemKind::InvalidInput)
            .with_detail("the report session must match the job snapshot"));
    }
    if body.consumed_by.is_none() && body.job.kind == JobKind::AgentCall {
        return Err(Problem::new(ProblemKind::InvalidInput)
            .with_detail("agent_call jobs are engine-owned; a runtime cannot report them"));
    }
    if body.consumed_by.is_none() && body.generation != body.job.generation {
        return Err(Problem::new(ProblemKind::InvalidInput)
            .with_detail("the report generation must match the job snapshot"));
    }
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let row = load_row(&mut tx, session).await?;
    if row.state.is_terminal() {
        return Err(closed(session));
    }
    sessions::lock_state(&mut tx, session)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| not_found(session))?;
    let generation = store::generation(&mut tx, session)
        .await
        .map_err(unavailable)?;
    if generation.as_deref() != Some(body.generation.as_str()) {
        return Err(stale_generation());
    }
    let mut existing = store::native(&mut tx, session, &body.generation, &body.job.native_id)
        .await
        .map_err(unavailable)?;
    if let Some(task) = body.consumed_by.as_deref() {
        match acknowledge_consumed(&mut tx, session, task, &body.generation, &body.job).await? {
            AckPath::Older(job) => {
                // The acknowledgement is the only write this path makes.
                tx.commit().await.map_err(unavailable)?;
                return Ok(job);
            }
            AckPath::Current(job) => existing = Some(job),
        }
    }
    let mut stamped = body.clone();
    if let Some(stored) = &existing {
        stamped.job.origin_task = stored.origin_task.clone();
        stamped.job.origin_turn = stored.origin_turn;
        stamped.job.parent_job_id = stored.parent_job_id.clone();
    } else {
        let origin = authorize_origin(&mut tx, session, &body.job).await?;
        match origin {
            AuthorizedOrigin::ActiveTask { task, turn } => {
                stamped.job.origin_task = task.to_string();
                stamped.job.origin_turn = turn;
                stamped.job.parent_job_id = None;
            }
            AuthorizedOrigin::ParentJob { job, task, turn } => {
                stamped.job.parent_job_id = Some(job);
                stamped.job.origin_task = task;
                stamped.job.origin_turn = turn;
            }
        }
    }
    let outcome = store::report(&mut tx, session, &stamped)
        .await
        .map_err(|err| match err {
            daimyo_store::StoreError::InvalidValue { .. } => Problem::new(
                ProblemKind::InvalidInput,
            )
            .with_detail("the retained output snapshot regressed or exceeds the retained window"),
            other => unavailable(other),
        })?;
    let (snapshot, applied) = match outcome {
        ReportOutcome::Applied(job) => (job, true),
        ReportOutcome::Duplicate(job) | ReportOutcome::Terminal(job) => (job, false),
        ReportOutcome::StaleGeneration => return Err(stale_generation()),
        ReportOutcome::UnknownParent => {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail("the parent job is not registered on this session"));
        }
        ReportOutcome::UnknownSession => return Err(not_found(session)),
        ReportOutcome::Closed => return Err(closed(session)),
    };
    // A duplicate event id or a terminal-state clash changed nothing; the
    // durable snapshot event was already emitted for the stored snapshot.
    if applied {
        emit_job(&mut tx, &row, &snapshot).await?;
    }
    tx.commit().await.map_err(unavailable)?;
    Ok(snapshot)
}

/// Assigns a fresh generation while launching a pod, replacing any previous one.
///
/// Jobs of the generation being replaced become `lost` only after the caller
/// confirms the previous runtime is gone. Passing `lose_previous` false keeps
/// them: a launch that has not yet proved the old process dead must not.
pub async fn assign_launch_generation(
    conn: &mut PgConnection,
    session: &SessionId,
    lose_previous: bool,
    row: &daimyo_store::sessions::SessionRow,
) -> Result<String, Problem> {
    let generation = Ulid::generate().to_string();
    let previous = store::replace_generation(conn, session, &generation)
        .await
        .map_err(unavailable)?;
    if lose_previous
        && let Some(previous) = previous
        && previous != generation
    {
        let lost = store::lost_generation(conn, session, &previous)
            .await
            .map_err(unavailable)?;
        for job in lost {
            super::job_approvals::cancel(conn, &job.id, "session:lost")
                .await
                .map_err(unavailable)?;
            emit_job(conn, row, &job).await?;
        }
    }
    Ok(generation)
}

/// Adopts the native inventory of the live generation before the next turn.
pub async fn reconcile(
    deps: &EngineDeps,
    session: &SessionId,
    url: &url::Url,
) -> Result<(), String> {
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| err.to_string())?;
    sessions::lock_state(&mut tx, session)
        .await
        .map_err(|err| err.to_string())?;
    let Some(generation) = store::generation(&mut tx, session)
        .await
        .map_err(|err| err.to_string())?
    else {
        tx.commit().await.map_err(|err| err.to_string())?;
        return Ok(());
    };
    let row = sessions::get(&mut tx, session)
        .await
        .map_err(|err| err.to_string())?
        .ok_or_else(|| format!("session {session} is gone"))?;
    // Capture the known live inventory before the RPC: a job registered
    // after this snapshot is not a disappearance, so only rows known live
    // here (at this revision) may be marked lost against the RPC result.
    let known_live: std::collections::BTreeMap<String, u64> = store::list(&mut tx, session)
        .await
        .map_err(|err| err.to_string())?
        .into_iter()
        .filter(|job| job.generation == generation && job.state.is_live())
        .map(|job| (job.native_id, job.revision))
        .collect();
    drop(tx);
    let client = A2aClient::new(deps.a2a_http.clone(), url.clone());
    // An enabled session never dispatches a turn against a runtime whose
    // job contract is unproven: transport, decode and handshake failures
    // fail the turn so the supervisor backs off instead of going cold or
    // running foreground-only semantics under a background-capable view.
    let listed = control_list(
        &client,
        &JobControlParams {
            action: JobControlAction::List,
            generation: generation.clone(),
            job_id: None,
            cursor: None,
            limit: None,
            request_id: None,
        },
    )
    .await
    .map_err(|err| {
        format!(
            "job inventory handshake failed: {}",
            err.detail.unwrap_or(err.title)
        )
    })?;
    handshake(&listed)?;
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| err.to_string())?;
    sessions::lock_state(&mut tx, session)
        .await
        .map_err(|err| err.to_string())?;
    let live: std::collections::BTreeSet<String> = listed
        .jobs
        .iter()
        .map(|job| job.native_id.clone())
        .collect();
    for job in listed.jobs {
        if job.generation != generation || job.session != *session {
            continue;
        }
        let mut stamped = job.clone();
        if let Some(stored) = store::native(&mut tx, session, &generation, &stamped.native_id)
            .await
            .map_err(|err| err.to_string())?
        {
            stamped.origin_task = stored.origin_task;
            stamped.origin_turn = stored.origin_turn;
            stamped.parent_job_id = stored.parent_job_id;
        } else {
            let Ok(origin) = authorize_origin(&mut tx, session, &stamped).await else {
                continue;
            };
            match origin {
                AuthorizedOrigin::ActiveTask { task, turn } => {
                    stamped.origin_task = task.to_string();
                    stamped.origin_turn = turn;
                    stamped.parent_job_id = None;
                }
                AuthorizedOrigin::ParentJob {
                    job: parent,
                    task,
                    turn,
                } => {
                    stamped.parent_job_id = Some(parent);
                    stamped.origin_task = task;
                    stamped.origin_turn = turn;
                }
            }
        }
        // The event id names this snapshot's revision, so a later reconcile
        // of a changed (even newly terminal) snapshot is a new event, not a
        // duplicate of the first adoption.
        let event_id = format!(
            "adopt:{generation}:{}:{}:{}",
            stamped.native_id,
            stamped.revision,
            stamped.state.as_str()
        );
        let report = JobReport {
            generation: generation.clone(),
            event_id,
            job: stamped,
            consumed_by: None,
        };
        // A failed adoption report is a failed reconciliation: the stored
        // inventory does not match the runtime, so the turn must not run
        // against it silently.
        let outcome = store::report(&mut tx, session, &report)
            .await
            .map_err(|err| err.to_string())?;
        if let ReportOutcome::Applied(snapshot) = outcome {
            emit_job(&mut tx, &row, &snapshot)
                .await
                .map_err(|err| err.detail.unwrap_or(err.title))?;
        }
    }
    let stored = store::list(&mut tx, session)
        .await
        .map_err(|err| err.to_string())?;
    for job in stored {
        // Only jobs known live before the RPC, still at the captured
        // revision, and absent from the inventory are lost. A registration
        // or lifecycle change that raced the RPC changed the revision (or
        // was never known), so reconcile leaves it to its reporter.
        let raced = known_live.get(&job.native_id) != Some(&job.revision);
        if job.generation == generation
            && job.state.is_live()
            && !live.contains(&job.native_id)
            && !raced
        {
            let mut lost = job.clone();
            lost.state = JobState::Lost;
            let report = JobReport {
                generation: generation.clone(),
                event_id: format!("lost:{generation}:{}:{}", job.native_id, job.revision),
                job: lost,
                consumed_by: None,
            };
            let outcome = store::report(&mut tx, session, &report)
                .await
                .map_err(|err| err.to_string())?;
            if let ReportOutcome::Applied(snapshot) = outcome {
                emit_job(&mut tx, &row, &snapshot)
                    .await
                    .map_err(|err| err.detail.unwrap_or(err.title))?;
            }
        }
    }
    tx.commit().await.map_err(|err| err.to_string())?;
    Ok(())
}

/// Forwards one pending stop after adoption. A failed call stays pending.
pub async fn flush_stops(
    deps: &EngineDeps,
    session: &SessionId,
    url: &url::Url,
) -> Result<(), String> {
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| err.to_string())?;
    let Some(generation) = store::generation(&mut tx, session)
        .await
        .map_err(|err| err.to_string())?
    else {
        return Ok(());
    };
    let jobs = store::list(&mut tx, session)
        .await
        .map_err(|err| err.to_string())?;
    drop(tx);
    let client = A2aClient::new(deps.a2a_http.clone(), url.clone());
    for job in jobs {
        if job.state != JobState::Stopping || job.generation != generation {
            continue;
        }
        let _ = control_stop(
            &client,
            &JobControlParams {
                action: JobControlAction::Stop,
                generation: generation.clone(),
                job_id: Some(job.native_id),
                cursor: None,
                limit: None,
                request_id: Some(format!("stop:{}:{}", job.id, job.revision)),
            },
        )
        .await;
    }
    Ok(())
}

/// Marks every live job of `generation` lost after the runtime is confirmed gone.
pub async fn lose_generation(
    conn: &mut PgConnection,
    row: &daimyo_store::sessions::SessionRow,
    generation: &str,
) -> Result<(), String> {
    let session = row.session_id().map_err(|err| err.to_string())?;
    let lost = store::lost_generation(conn, &session, generation)
        .await
        .map_err(|err| err.to_string())?;
    for job in lost {
        super::job_approvals::cancel(conn, &job.id, "session:lost").await?;
        emit_job(conn, row, &job)
            .await
            .map_err(|err| err.detail.unwrap_or(err.title))?;
    }
    Ok(())
}

/// Live jobs or runnable deliveries make the session busy for cooling.
pub async fn pins_hot(conn: &mut PgConnection, session: &SessionId) -> Result<bool, String> {
    store::busy(conn, session)
        .await
        .map_err(|err| err.to_string())
}

/// Close and expiry suppress wakes. The caller holds the session lock.
pub async fn suppress_wakes(conn: &mut PgConnection, session: &SessionId) -> Result<(), String> {
    store::suppress(conn, session, "session closed")
        .await
        .map_err(|err| err.to_string())?;
    Ok(())
}

/// Marks every running or stopping job of the session terminal.
pub async fn end_live(
    conn: &mut PgConnection,
    session: &SessionId,
    state: daimyo_types::jobs::JobState,
) -> Result<Vec<BackgroundJob>, String> {
    store::end_live(conn, session, state)
        .await
        .map_err(|err| err.to_string())
}

/// Stops every live background agent call of a closing session (§11a.9).
///
/// The caller holds the session lock. Each job moves to `stopping` and its
/// snapshot is emitted. The children are asked to cancel only after the
/// session transaction commits ([`cancel_stopping_children`]): a child's
/// terminal transition locks the child row and then the session, so locking a
/// child row here, under the session lock, would invert that order.
pub async fn stop_agent_calls(
    conn: &mut PgConnection,
    row: &daimyo_store::sessions::SessionRow,
) -> Result<(), String> {
    let session = row.session_id().map_err(|err| err.to_string())?;
    let stopping = store::stop_agent_calls(conn, &session)
        .await
        .map_err(|err| err.to_string())?;
    for job in stopping {
        emit_job(conn, row, &job)
            .await
            .map_err(|err| err.detail.unwrap_or(err.title))?;
    }
    Ok(())
}

/// Asks the child of every `stopping` agent call of `session` to cancel, with
/// `reason` as its cancel message (§11a.9).
///
/// Runs after the transaction that stopped the jobs committed, one child per
/// transaction, without the session lock. A child that never launched ends
/// `canceled` at once; a running one is canceled by its supervisor. Each
/// child's terminal transition then ends its job. A failure is logged: the
/// child then runs to its own end, which still settles the job.
pub(crate) async fn cancel_stopping_children(
    deps: &std::sync::Arc<EngineDeps>,
    session: &SessionId,
    reason: &str,
) {
    let jobs = match deps.store.engine_tx().await {
        Ok(mut tx) => {
            let jobs = store::list(&mut tx, session).await;
            let _ = tx.commit().await;
            jobs.map_err(|err| err.to_string())
        }
        Err(err) => Err(err.to_string()),
    };
    let children: Vec<TaskId> = match jobs {
        Ok(jobs) => jobs
            .into_iter()
            .filter(|job| job.kind == JobKind::AgentCall && job.state == JobState::Stopping)
            .filter_map(|job| job.child_task.and_then(|child| child.parse().ok()))
            .collect(),
        Err(err) => {
            tracing::warn!(%session, error = %err, "reading the stopping agent calls failed");
            return;
        }
    };
    cancel_children(deps, &children, reason).await;
}

/// Requests the cancel of each background-call child, each in its own
/// transaction, then settles the ones that never launched (§8.5).
async fn cancel_children(deps: &std::sync::Arc<EngineDeps>, children: &[TaskId], reason: &str) {
    let mut unlaunched = Vec::new();
    for child in children {
        match request_child_cancel(deps, child, reason).await {
            Ok(Some(true)) => unlaunched.push(child.clone()),
            Ok(_) => {}
            Err(err) => {
                tracing::warn!(%child, error = %err, "canceling a background call's child failed");
            }
        }
    }
    crate::completion::settle_admitted_calls(deps, &unlaunched).await;
}

/// Records the cancel of one live child. `Some(true)` when it never launched,
/// `None` when it is already terminal or gone.
async fn request_child_cancel(
    deps: &EngineDeps,
    child: &TaskId,
    reason: &str,
) -> Result<Option<bool>, String> {
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| err.to_string())?;
    let Some(row) = tasks::get(&mut tx, child)
        .await
        .map_err(|err| err.to_string())?
    else {
        return Ok(None);
    };
    if row.state.is_terminal() {
        return Ok(None);
    }
    tasks::request_cancel(&mut tx, child)
        .await
        .map_err(|err| err.to_string())?;
    tasks::set_cancel_message(&mut tx, child, reason)
        .await
        .map_err(|err| err.to_string())?;
    tx.commit().await.map_err(|err| err.to_string())?;
    Ok(Some(matches!(
        row.state,
        TaskState::Pending | TaskState::Admitted
    )))
}

/// Rewind drops pending deliveries whose origin turn was superseded.
pub async fn suppress_dropped_turns(
    conn: &mut PgConnection,
    session: &SessionId,
    dropped_turns: &[i32],
) -> Result<(), String> {
    store::suppress_origin_turns(conn, session, dropped_turns)
        .await
        .map_err(|err| err.to_string())?;
    Ok(())
}

/// Whether a rewind must refuse: a live job or a claimed delivery (§11a.9).
///
/// Pending deliveries do not block: the rewind's dropped-turn suppression
/// handles them. Live execution and another turn's claim do.
pub async fn rewind_blocked(conn: &mut PgConnection, session: &SessionId) -> Result<bool, Problem> {
    store::rewind_blocked(conn, session)
        .await
        .map_err(unavailable)
}

/// Counts live jobs. Missing store support is zero, not a fabricated capability.
pub async fn counts(conn: &mut PgConnection, session: &SessionId) -> JobCounts {
    let Ok(jobs) = store::list(conn, session).await else {
        return JobCounts::default();
    };
    let mut counts = JobCounts::default();
    for job in jobs {
        if !job.state.is_live() {
            continue;
        }
        match job.kind {
            JobKind::Subagent => counts.subagent = counts.subagent.saturating_add(1),
            JobKind::Command => counts.command = counts.command.saturating_add(1),
            JobKind::AgentCall => counts.agent_call = counts.agent_call.saturating_add(1),
            JobKind::SwarmMessage | JobKind::SwarmItem | JobKind::SessionAlarm => {}
        }
    }
    counts
}

/// Capability advertised on the session view.
///
/// The revision must have opted in on the server's built-in harness image
/// (a custom image is refused at compile). Kinds are the native ones the
/// shipped adapter for that harness kind implements, plus `agent_call` when
/// the revision can call other agents (§11a.8): that kind is engine-owned, so
/// no adapter implements it. The live `daimyo/jobs` list handshake must still
/// confirm the native kinds before any enabled turn is dispatched.
pub fn capability(compiled: &daimyo_config::CompiledRevision) -> BackgroundJobCapability {
    let unsupported = BackgroundJobCapability {
        supported: false,
        kinds: Vec::new(),
    };
    if !opted_in(&compiled.config_contents) || compiled.harness_image_custom {
        return unsupported;
    }
    // Every shipped adapter implements both native kinds (probed against the
    // pinned runtimes). Named-service readiness is a `mode`, not a kind:
    // no adapter stamps it without a real readiness signal.
    let mut kinds = match compiled.harness {
        Some(
            daimyo_types::crd::HarnessKind::ClaudeCode
            | daimyo_types::crd::HarnessKind::Omp
            | daimyo_types::crd::HarnessKind::Molecule
            | daimyo_types::crd::HarnessKind::Strands,
        ) => JobKind::NATIVE.to_vec(),
        Some(daimyo_types::crd::HarnessKind::Agy) | None => return unsupported,
    };
    if !compiled.calls.is_empty() {
        kinds.push(JobKind::AgentCall);
    }
    BackgroundJobCapability {
        supported: true,
        kinds,
    }
}

/// Whether the live runtime handshake proves the full job contract.
///
/// Missing, malformed or partial support is a hard failure for an enabled
/// session: unknown support is never success.
fn handshake(listed: &JobList) -> Result<(), String> {
    let capability = &listed.background_jobs;
    if !capability.supported || capability.kinds.is_empty() {
        return Err(
            "the live runtime does not advertise background job support for this generation"
                .to_owned(),
        );
    }
    if capability
        .kinds
        .iter()
        .any(|kind| !JobKind::NATIVE.contains(kind))
    {
        return Err("the live runtime advertised an unknown background job kind".to_owned());
    }
    if listed
        .jobs
        .iter()
        .any(|job| !capability.kinds.contains(&job.kind))
    {
        return Err("the live runtime listed a job kind its handshake does not support".to_owned());
    }
    Ok(())
}

/// Whether this session's pinned revision opted into background jobs.
///
/// The compiled bundle is `{"harness": {"backgroundJobs": {"enabled": true, "budgetUsd": ...}}}`.
/// Absent means the existing foreground lifetime. A bare boolean is not enough.
pub fn opted_in(config_contents: &serde_json::Value) -> bool {
    config_contents
        .get("harness")
        .and_then(|harness| harness.get("backgroundJobs"))
        .and_then(|jobs| jobs.get("enabled"))
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

/// Selects the next turn: an in-flight adopt, a queued human turn, then one
/// completion batch. Human turns already queued win over unclaimed completions.
pub async fn select_next(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    session: &SessionId,
    enabled: bool,
) -> Result<Option<tasks::TaskRow>, String> {
    if let Some(turn) = sessions::next_pending_turn(conn, session)
        .await
        .map_err(|err| err.to_string())?
    {
        return Ok(Some(turn));
    }
    if !enabled {
        let has_non_native = daimyo_store::session_jobs::has_non_native_deliveries(conn, session)
            .await
            .map_err(|err| err.to_string())?;
        if !has_non_native {
            return Ok(None);
        }
    }
    select_completion(deps, conn, session).await
}

/// Wakes a cold session whose pending completions are runnable (§11a.9).
///
/// A background agent call finishes in its own pod, so its parent may have
/// gone cold meanwhile. Under the session lock, the owner's `session::use` is
/// re-proven, the session is warmed with [`crate::session::WARMED_BY_JOB`] and
/// one completion turn is queued. Returns whether a turn was queued; a session
/// that is no longer cold, has no pending completion, or did not opt in is left
/// alone. A hot-slot refusal is an error and leaves the completions pending, so
/// the next discovery pass retries.
pub async fn wake_cold(deps: &EngineDeps, session: &SessionId) -> Result<bool, String> {
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| err.to_string())?;
    let Some((state, _)) = sessions::lock_state(&mut tx, session)
        .await
        .map_err(|err| err.to_string())?
    else {
        return Ok(false);
    };
    if state != SessionState::Cold {
        return Ok(false);
    }
    let row = sessions::get(&mut tx, session)
        .await
        .map_err(|err| err.to_string())?
        .ok_or_else(|| format!("session {session} is gone"))?;
    let org = row.org().map_err(|err| err.to_string())?;
    let agent = row
        .agent
        .parse::<daimyo_types::ids::AgentName>()
        .map_err(|err| err.to_string())?;
    let revision = row
        .revision
        .parse::<daimyo_types::ids::RevisionId>()
        .map_err(|err| err.to_string())?;
    let compiled = crate::session::load_revision(&mut tx, &org, &agent, &revision)
        .await
        .map_err(|err| err.detail.unwrap_or(err.title))?;
    let has_non_native = daimyo_store::session_jobs::has_non_native_deliveries(&mut tx, session)
        .await
        .map_err(|err| err.to_string())?;
    if !opted_in(&compiled.config_contents) && row.swarm_id.is_none() && !has_non_native {
        return Ok(false);
    }
    let queued = select_completion(deps, &mut tx, session).await?;
    tx.commit().await.map_err(|err| err.to_string())?;
    Ok(queued.is_some())
}

/// Claims the session's pending completions into one job-origin turn.
///
/// Claiming or refusing a completion writes delivery rows, so the session lock
/// comes first: close, rewind and report all follow session then deliveries,
/// and the reverse order deadlocks.
async fn select_completion(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    session: &SessionId,
) -> Result<Option<tasks::TaskRow>, String> {
    if sessions::lock_state(conn, session)
        .await
        .map_err(|err| err.to_string())?
        .is_none()
    {
        return Ok(None);
    }
    let Some(owner) = sessions::get(conn, session)
        .await
        .map_err(|err| err.to_string())?
        .map(|row| row.owner.clone())
    else {
        return Ok(None);
    };
    // Owner permission is the session owner's current `session::use`, not the
    // workload token that reported the completion.
    if !owner_may_use(deps, conn, session, &owner).await? {
        refuse_pending(
            conn,
            session,
            "the session owner may not start a completion turn",
        )
        .await;
        return Ok(None);
    }
    // Refusals are retried only by an explicit authorized admission
    // (`attach_context` after the owner's `session::use` is proven). Clearing
    // them on every poll would re-queue a refused batch with no delay.
    match queue_completion_batch(deps, conn, session).await {
        Ok(turn) => Ok(turn),
        Err(err) => {
            tracing::warn!(%session, error = %err, "job completion admission refused");
            Ok(None)
        }
    }
}

/// Refuses every pending completion and records why (§11a.9).
///
/// A refused delivery is not runnable: it neither pins the session hot nor
/// retries on the next poll. Cleared deliveries become pending again when a
/// later admission re-evaluates them.
async fn refuse_pending(conn: &mut PgConnection, session: &SessionId, reason: &str) {
    let Ok(ids) = store::pending_ids(conn, session).await else {
        return;
    };
    if ids.is_empty() {
        return;
    }
    let borrowed: Vec<&str> = ids.iter().map(String::as_str).collect();
    let _ = store::mark_refused(conn, session, &borrowed, reason).await;
}

/// Re-evaluates refused deliveries at an explicit authorized admission (§11a.9).
///
/// Refusal records a condition (owner permission, budget, admission) that can
/// change without any native event. Only an admitted turn the owner may use
/// retries them: the ordinary poll never clears a refusal, so a condition
/// that is still true cannot re-queue the same batch on every pass.
async fn clear_refused(conn: &mut PgConnection, session: &SessionId) {
    let Ok(ids) = store::refused_ids(conn, session).await else {
        return;
    };
    if ids.is_empty() {
        return;
    }
    let borrowed: Vec<&str> = ids.iter().map(String::as_str).collect();
    let _ = store::clear_refused(conn, session, &borrowed).await;
}

/// Attaches completions to an admitted turn when opted in (§11a.9).
///
/// A job-origin turn sees exactly the batch it already claimed: claiming a
/// second batch inside its context would fragment the first. Any other
/// admitted turn atomically claims one bounded batch of pending completions
/// under the session row lock and carries it, so a human reply sees pending
/// completions without an extra reply and without mutating its input.
/// Ownership is the claim itself: `acknowledge_turn` consumes ids loaded
/// from the claim when the turn input names none. The context key itself
/// carries the generation even when nothing is claimed.
pub async fn attach_context(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    session: &SessionId,
    turn: &tasks::TaskRow,
    context: &mut SessionContext,
    enabled: bool,
) -> Result<(), String> {
    if !enabled && !is_job_turn(turn) {
        let has_non_native = daimyo_store::session_jobs::has_non_native_deliveries(conn, session)
            .await
            .map_err(|err| err.to_string())?;
        if !has_non_native {
            return Ok(());
        }
    }
    sessions::lock_state(conn, session)
        .await
        .map_err(|err| err.to_string())?
        .ok_or_else(|| format!("session {session} is gone"))?;
    let generation = store::generation(conn, session)
        .await
        .map_err(|err| err.to_string())?;
    let task = turn.task_id().map_err(|err| err.to_string())?;
    let mut deliveries = store::load_claimed(conn, session, task.as_str())
        .await
        .map_err(|err| err.to_string())?;
    if deliveries.is_empty() && !is_job_turn(turn) {
        // Dispatch attachment: one bounded batch, claimed atomically with
        // the context build. Refused deliveries stay refused until an
        // admission re-evaluation clears them.
        let row = sessions::get(conn, session)
            .await
            .map_err(|err| err.to_string())?
            .ok_or_else(|| format!("session {session} is gone"))?;
        if owner_may_use(deps, conn, session, &row.owner).await? {
            clear_refused(conn, session).await;
            deliveries = store::claim_completions(
                conn,
                session,
                task.as_str(),
                i64::try_from(DELIVERY_BATCH).unwrap_or(32),
            )
            .await
            .map_err(|err| err.to_string())?;
        }
    }
    if !enabled && deliveries.is_empty() {
        return Ok(());
    }
    let Some(generation) = generation.or_else(|| {
        (!deliveries.is_empty()).then(|| daimyo_types::jobs::ENGINE_GENERATION.to_owned())
    }) else {
        return Ok(());
    };
    context.background_jobs = Some(SessionBackgroundContext {
        generation,
        deliveries,
    });
    Ok(())
}

/// Whether `turn` is a job-origin turn (it already owns its batch).
pub(crate) fn is_job_turn(turn: &tasks::TaskRow) -> bool {
    serde_json::from_value::<daimyo_types::task::TriggerInfo>(turn.trigger.clone())
        .is_ok_and(|trigger| trigger.kind == daimyo_types::task::TriggerKind::Job)
}

/// Refuses the deliveries a turn claimed, recording the refusal (§11a.9).
///
/// Refused rows clear their claim, stop pinning the session, and are not
/// claimed again until `clear_refused` runs at a later admission.
pub async fn refuse_turn_claims(
    conn: &mut PgConnection,
    session: &SessionId,
    task: &str,
    reason: &str,
) -> Result<(), String> {
    let claimed = store::load_claimed(conn, session, task)
        .await
        .map_err(|err| err.to_string())?;
    if claimed.is_empty() {
        return Ok(());
    }
    let ids: Vec<&str> = claimed
        .iter()
        .map(|delivery| delivery.id.as_str())
        .collect();
    store::mark_refused(conn, session, &ids, reason)
        .await
        .map_err(|err| err.to_string())?;
    Ok(())
}

/// Releases claims held by a turn that ended without a result.
pub async fn release_turn(
    conn: &mut PgConnection,
    session: &SessionId,
    task: &str,
) -> Result<(), String> {
    store::release_claims(conn, session, task)
        .await
        .map_err(|err| err.to_string())?;
    Ok(())
}

/// Records that `turn` consumed the deliveries attached to its input.
///
/// A repeat of the same task and ids is a duplicate, not a second receipt.
/// Deliveries claimed by another task, already delivered, released, or
/// reassigned are left alone; the remaining claims settle in one call.
pub async fn acknowledge_turn(deps: &EngineDeps, turn: &tasks::TaskRow) -> Result<(), String> {
    let Some(session) = turn.session_id.as_deref() else {
        return Ok(());
    };
    let session = session
        .parse::<SessionId>()
        .map_err(|err| err.to_string())?;
    let mut ids: Vec<String> = turn
        .input
        .get("deliveries")
        .and_then(Value::as_array)
        .map(|rows| {
            rows.iter()
                .filter_map(|row| row.get("id").and_then(Value::as_str).map(str::to_owned))
                .collect::<Vec<_>>()
        })
        .unwrap_or_default();
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| err.to_string())?;
    let claimed: Vec<String> = store::load_claimed(&mut tx, &session, &turn.id)
        .await
        .map_err(|err| err.to_string())?
        .into_iter()
        .map(|delivery| delivery.id)
        .collect();
    if ids.is_empty() {
        ids = claimed;
    } else {
        // A batch is settled atomically over the rows this turn still holds.
        // A row it already delivered, or one released and re-claimed by a
        // later turn, is left alone instead of failing the whole batch.
        let held: std::collections::BTreeSet<&str> = claimed.iter().map(String::as_str).collect();
        ids.retain(|id| held.contains(id.as_str()));
    }
    if ids.is_empty() {
        return Ok(());
    }
    let borrowed: Vec<&str> = ids.iter().map(String::as_str).collect();
    let outcome = store::acknowledge(&mut tx, &session, &turn.id, &borrowed)
        .await
        .map_err(|err| err.to_string())?;
    if !matches!(outcome, AckOutcome::Delivered | AckOutcome::Duplicate) {
        tx.rollback().await.ok();
        return Err(format!(
            "job deliveries for turn {} were not claimed by it",
            turn.id
        ));
    }
    tx.commit().await.map_err(|err| err.to_string())?;
    Ok(())
}

/// Conflicting upgrade/rotation while jobs are live.
pub fn rotation_conflict(session: &SessionId) -> Problem {
    Problem::new(ProblemKind::Conflict).with_detail(format!(
        "session {session} has live background jobs; wait until they settle before changing the runtime"
    ))
}

async fn authorize_origin(
    conn: &mut PgConnection,
    session: &SessionId,
    job: &BackgroundJob,
) -> Result<AuthorizedOrigin, Problem> {
    if let Some(parent) = &job.parent_job_id {
        let registered = store::get(conn, session, parent)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| {
                Problem::new(ProblemKind::Conflict)
                    .with_detail("the parent job is not registered on this session")
            })?;
        return Ok(AuthorizedOrigin::ParentJob {
            job: registered.id,
            task: registered.origin_task,
            turn: registered.origin_turn,
        });
    }
    let running = sessions::running_turn(conn, session)
        .await
        .map_err(unavailable)?;
    let Some(turn) = running else {
        return Err(Problem::new(ProblemKind::Conflict).with_detail(
            "a job report needs the session's running turn or a registered parent job",
        ));
    };
    if turn.superseded_at.is_some() || turn.state != TaskState::Running {
        return Err(Problem::new(ProblemKind::Conflict)
            .with_detail("the session has no active turn that can launch a job"));
    }
    let task = turn.task_id().map_err(crate::session::row_unreadable)?;
    // The reporter stamps the turn that launched the job. A spooled
    // registration flushed while another turn runs must not silently adopt
    // that turn's policy or approval context: refuse instead (§11a.9).
    if !job.origin_task.is_empty() && job.origin_task != task.as_str() {
        return Err(Problem::new(ProblemKind::Conflict).with_detail(format!(
            "the job's launching turn {} is not the turn running now",
            job.origin_task
        )));
    }
    Ok(AuthorizedOrigin::ActiveTask {
        task,
        turn: u32::try_from(turn.turn.unwrap_or(0)).unwrap_or(0),
    })
}

async fn owner_may_use(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    session: &SessionId,
    owner: &str,
) -> Result<bool, String> {
    let Ok(row) = load_row(conn, session).await else {
        return Ok(false);
    };
    let principal = owner_principal(&row, owner)?;
    let caller = crate::admission::caller_context(conn, &principal).await;
    Ok(
        authorize_session(deps, &principal, Action::SessionUse, &row, &caller)
            .await
            .is_ok(),
    )
}

fn owner_principal(
    row: &daimyo_store::sessions::SessionRow,
    owner: &str,
) -> Result<Principal, String> {
    let org = row
        .org_id
        .parse()
        .map_err(|err: daimyo_types::ids::IdError| err.to_string())?;
    let owner = owner.trim();
    if owner.is_empty() {
        return Err("session owner is empty".to_owned());
    }
    if owner.starts_with("task:") || owner.starts_with("session:") {
        return Err(format!(
            "workload principal {owner:?} cannot be reconstructed as a session owner"
        ));
    }
    if let Some(id) = owner.strip_prefix("user:") {
        if id.is_empty() {
            return Err("user session owner has an empty id".to_owned());
        }
        return Ok(Principal::User {
            org,
            id: id.to_owned(),
            groups: Vec::new(),
        });
    }
    Ok(Principal::Service {
        org,
        id: owner.to_owned(),
    })
}

/// Claims one bounded batch and queues its job-origin turn.
///
/// The batch key names the attempt, so a released batch retries as a new
/// turn instead of finding the failed attempt's terminal task.
pub async fn queue_completion_batch(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    session: &SessionId,
) -> Result<Option<tasks::TaskRow>, String> {
    let row = sessions::get(conn, session)
        .await
        .map_err(|err| err.to_string())?
        .ok_or_else(|| format!("session {session} is gone"))?;
    let mut row = row;
    match row.state {
        SessionState::Hot => {}
        // The parent went cold while its background call ran: warm it before
        // claiming, so a hot-slot refusal leaves the completions pending
        // instead of refusing them (§11a.9).
        SessionState::Cold => {
            let pending = store::pending_ids(conn, session)
                .await
                .map_err(|err| err.to_string())?;
            if pending.is_empty() {
                return Ok(None);
            }
            Box::pin(warm(deps, conn, &mut row, WARMED_BY_JOB))
                .await
                .map_err(|err| err.detail.unwrap_or(err.title))?;
        }
        _ => return Ok(None),
    }
    let placeholder = format!("claim:{session}");
    let claimed = store::claim_completions(
        conn,
        session,
        &placeholder,
        i64::try_from(DELIVERY_BATCH).unwrap_or(32),
    )
    .await
    .map_err(|err| err.to_string())?;
    if claimed.is_empty() {
        return Ok(None);
    }
    let mut ids: Vec<&str> = claimed
        .iter()
        .map(|delivery| delivery.id.as_str())
        .collect();
    ids.sort_unstable();
    // A batch whose earlier attempt ended terminal must not be found by an
    // idempotency key that names only the deliveries: the retry is a new
    // attempt with a fresh key, and the deliveries claim the new turn.
    let attempt = Ulid::generate().to_string();
    let key = format!("jobs:{attempt}:{}", ids.join(","));
    let job_ids: Vec<String> = claimed
        .iter()
        .map(|delivery| delivery.job.id.clone())
        .collect();
    let batch = CompletionBatch {
        deliveries: claimed.clone(),
        job_ids,
    };
    if let Err(detail) = batch.validate() {
        refuse_claimed(conn, session, &placeholder, &detail).await;
        return Err(detail);
    }
    let input = serde_json::to_value(&batch).map_err(|err| err.to_string())?;
    let owner = match owner_principal(&row, &row.owner) {
        Ok(owner) => owner,
        Err(detail) => {
            refuse_claimed(conn, session, &placeholder, &detail).await;
            return Err(detail);
        }
    };
    let max_hop = claimed
        .iter()
        .filter_map(|delivery| {
            delivery
                .job
                .result
                .as_ref()
                .and_then(|value| value.get("hop"))
                .and_then(Value::as_i64)
        })
        .max()
        .and_then(|hop| i32::try_from(hop.max(0)).ok())
        .unwrap_or(0);
    let turn = match queue_turn_with_hop(
        deps,
        conn,
        &owner,
        &row,
        &input,
        false,
        &key,
        TriggerKind::Job,
        &[],
        None,
        max_hop,
    )
    .await
    {
        Ok(turn) => turn,
        Err(err) => {
            let detail = err.detail.unwrap_or(err.title);
            // Nothing owns the batch yet: refusing it stops the placeholder
            // claim from pinning the session and waking it forever.
            refuse_claimed(conn, session, &placeholder, &detail).await;
            if let Some(swarm_id) = row
                .swarm_id
                .as_deref()
                .and_then(|id| daimyo_types::ids::SwarmId::new(id).ok())
            {
                crate::swarm::maybe_emit_idle_by_id(conn, &swarm_id).await;
            }
            return Err(detail);
        }
    };
    let task = turn.task.id.clone();
    let delivery_ids: Vec<&str> = claimed
        .iter()
        .map(|delivery| delivery.id.as_str())
        .collect();
    if let Err(err) =
        store::reassign_claim(conn, session, &placeholder, task.as_str(), &delivery_ids).await
    {
        let detail = err.to_string();
        refuse_claimed(conn, session, &placeholder, &detail).await;
        return Err(detail);
    }
    tasks::get(conn, &task).await.map_err(|err| err.to_string())
}

/// Refuses the deliveries a not-yet-queued batch holds under `task`.
async fn refuse_claimed(conn: &mut PgConnection, session: &SessionId, task: &str, reason: &str) {
    let Ok(claimed) = store::load_claimed(conn, session, task).await else {
        return;
    };
    if claimed.is_empty() {
        return;
    }
    let ids: Vec<&str> = claimed
        .iter()
        .map(|delivery| delivery.id.as_str())
        .collect();
    let _ = store::mark_refused(conn, session, &ids, reason).await;
}

/// Appends the durable `daimyo.session.job.v1` snapshot event for `job`.
///
/// The store owns the one builder of this event, so the snapshots the engine
/// emits and the ones a settled background call emits are identical in shape.
pub async fn emit_job(
    conn: &mut PgConnection,
    row: &daimyo_store::sessions::SessionRow,
    job: &BackgroundJob,
) -> Result<(), Problem> {
    store::append_job_event(conn, row, job)
        .await
        .map_err(unavailable)
}

async fn live_url(deps: &EngineDeps, handle: Option<Value>) -> Result<url::Url, Problem> {
    let Some(handle) = handle else {
        return Err(Problem::new(ProblemKind::Conflict)
            .with_detail("the session has no live runtime for job output"));
    };
    match deps.backend.locate(&daimyo_launcher::Handle(handle)).await {
        Ok(Some(url)) => Ok(url),
        Ok(None) => {
            Err(Problem::new(ProblemKind::Conflict).with_detail("the session runtime is gone"))
        }
        Err(err) => Err(unavailable(err)),
    }
}

async fn control_list(client: &A2aClient, params: &JobControlParams) -> Result<JobList, Problem> {
    client
        .call(CONTROL_METHOD, params)
        .await
        .map_err(unavailable)
}

async fn control_output(
    client: &A2aClient,
    params: &JobControlParams,
) -> Result<JobOutput, Problem> {
    let output: JobOutput = client
        .call(CONTROL_METHOD, params)
        .await
        .map_err(unavailable)?;
    if output.text.len() > OUTPUT_LIMIT_MAX as usize {
        return Err(
            Problem::new(ProblemKind::PayloadTooLarge).with_detail("job output exceeded 64 KiB")
        );
    }
    Ok(output)
}

async fn control_stop(
    client: &A2aClient,
    params: &JobControlParams,
) -> Result<BackgroundJob, Problem> {
    client
        .call(CONTROL_METHOD, params)
        .await
        .map_err(unavailable)
}

fn job_not_found(job: &str) -> Problem {
    Problem::new(ProblemKind::NotFound).with_detail(format!("job {job} not found"))
}

fn stale_generation() -> Problem {
    Problem::new(ProblemKind::Conflict)
        .with_detail("the job report is from a stale runtime generation")
}

fn no_runtime(session: &SessionId) -> Problem {
    Problem::new(ProblemKind::Conflict)
        .with_detail(format!("session {session} has no runtime generation"))
}

fn not_session_workload() -> Problem {
    Problem::new(ProblemKind::PolicyDenied)
        .with_detail("only this session's workload token may report job events")
}

/// Store boundary. The real functions live in `daimyo_store::session_jobs`
/// and `sessions::{job_generation, assign_job_generation}` once TypesStorage
/// lands them. These wrappers are the only call site.
mod store {
    use super::*;

    pub async fn generation(
        conn: &mut PgConnection,
        session: &SessionId,
    ) -> daimyo_store::Result<Option<String>> {
        daimyo_store::sessions::job_generation(conn, session).await
    }

    pub async fn replace_generation(
        conn: &mut PgConnection,
        session: &SessionId,
        generation: &str,
    ) -> daimyo_store::Result<Option<String>> {
        daimyo_store::sessions::replace_job_generation(conn, session, generation).await
    }

    pub async fn report(
        conn: &mut PgConnection,
        session: &SessionId,
        report: &JobReport,
    ) -> daimyo_store::Result<ReportOutcome> {
        match daimyo_store::session_jobs::report(conn, session, report).await? {
            daimyo_store::session_jobs::JobReportOutcome::Applied(job) => {
                Ok(ReportOutcome::Applied(job))
            }
            daimyo_store::session_jobs::JobReportOutcome::Duplicate(job) => {
                Ok(ReportOutcome::Duplicate(job))
            }
            daimyo_store::session_jobs::JobReportOutcome::StaleGeneration => {
                Ok(ReportOutcome::StaleGeneration)
            }
            daimyo_store::session_jobs::JobReportOutcome::Terminal(job) => {
                Ok(ReportOutcome::Terminal(job))
            }
            daimyo_store::session_jobs::JobReportOutcome::UnknownSession => {
                Ok(ReportOutcome::UnknownSession)
            }
            daimyo_store::session_jobs::JobReportOutcome::UnknownParent => {
                Ok(ReportOutcome::UnknownParent)
            }
            daimyo_store::session_jobs::JobReportOutcome::Closed => Ok(ReportOutcome::Closed),
        }
    }

    pub async fn append_job_event(
        conn: &mut PgConnection,
        row: &daimyo_store::sessions::SessionRow,
        job: &BackgroundJob,
    ) -> daimyo_store::Result<()> {
        daimyo_store::session_jobs::append_job_event(conn, row, job).await
    }

    pub async fn list(
        conn: &mut PgConnection,
        session: &SessionId,
    ) -> daimyo_store::Result<Vec<BackgroundJob>> {
        daimyo_store::session_jobs::list(conn, session).await
    }

    pub async fn get(
        conn: &mut PgConnection,
        session: &SessionId,
        job: &str,
    ) -> daimyo_store::Result<Option<BackgroundJob>> {
        daimyo_store::session_jobs::get(conn, session, job).await
    }

    pub async fn busy(conn: &mut PgConnection, session: &SessionId) -> daimyo_store::Result<bool> {
        daimyo_store::session_jobs::busy(conn, session).await
    }

    pub async fn stop(
        conn: &mut PgConnection,
        session: &SessionId,
        job: &str,
    ) -> daimyo_store::Result<Option<StopOutcome>> {
        Ok(
            match daimyo_store::session_jobs::stop(conn, session, job).await? {
                Some(daimyo_store::session_jobs::StopOutcome::AlreadyTerminal(job)) => {
                    Some(StopOutcome::AlreadyTerminal(job))
                }
                Some(daimyo_store::session_jobs::StopOutcome::Stopping(job)) => {
                    Some(StopOutcome::Stopping(job))
                }
                None => None,
            },
        )
    }

    pub async fn native(
        conn: &mut PgConnection,
        session: &SessionId,
        generation: &str,
        native_id: &str,
    ) -> daimyo_store::Result<Option<BackgroundJob>> {
        let jobs = daimyo_store::session_jobs::list(conn, session).await?;
        Ok(jobs
            .into_iter()
            .find(|job| job.generation == generation && job.native_id == native_id))
    }

    pub async fn acknowledge_jobs(
        conn: &mut PgConnection,
        session: &SessionId,
        task: &str,
        job_ids: &[&str],
    ) -> daimyo_store::Result<AckOutcome> {
        Ok(
            match daimyo_store::session_jobs::acknowledge_jobs(conn, session, task, job_ids).await?
            {
                daimyo_store::session_jobs::AckOutcome::Delivered => AckOutcome::Delivered,
                daimyo_store::session_jobs::AckOutcome::NotClaimed => AckOutcome::NotClaimed,
                daimyo_store::session_jobs::AckOutcome::Duplicate => AckOutcome::Duplicate,
                daimyo_store::session_jobs::AckOutcome::Unknown => AckOutcome::Unknown,
            },
        )
    }

    pub async fn load_claimed(
        conn: &mut PgConnection,
        session: &SessionId,
        task: &str,
    ) -> daimyo_store::Result<Vec<JobDelivery>> {
        daimyo_store::session_jobs::load_claimed(conn, session, task).await
    }

    pub async fn release_claims(
        conn: &mut PgConnection,
        session: &SessionId,
        task: &str,
    ) -> daimyo_store::Result<u64> {
        daimyo_store::session_jobs::release_claims(conn, session, task).await
    }

    pub async fn claim_completions(
        conn: &mut PgConnection,
        session: &SessionId,
        task: &str,
        limit: i64,
    ) -> daimyo_store::Result<Vec<JobDelivery>> {
        daimyo_store::session_jobs::claim_completions(conn, session, task, limit).await
    }

    pub async fn reassign_claim(
        conn: &mut PgConnection,
        session: &SessionId,
        from_task: &str,
        to_task: &str,
        ids: &[&str],
    ) -> daimyo_store::Result<u64> {
        daimyo_store::session_jobs::reassign_claim(conn, session, from_task, to_task, ids).await
    }

    pub async fn acknowledge(
        conn: &mut PgConnection,
        session: &SessionId,
        task: &str,
        ids: &[&str],
    ) -> daimyo_store::Result<AckOutcome> {
        Ok(
            match daimyo_store::session_jobs::acknowledge(conn, session, task, ids).await? {
                daimyo_store::session_jobs::AckOutcome::Delivered => AckOutcome::Delivered,
                daimyo_store::session_jobs::AckOutcome::NotClaimed => AckOutcome::NotClaimed,
                daimyo_store::session_jobs::AckOutcome::Duplicate => AckOutcome::Duplicate,
                daimyo_store::session_jobs::AckOutcome::Unknown => AckOutcome::Unknown,
            },
        )
    }

    pub async fn suppress(
        conn: &mut PgConnection,
        session: &SessionId,
        reason: &str,
    ) -> daimyo_store::Result<u64> {
        daimyo_store::session_jobs::suppress(conn, session, reason).await
    }
    pub async fn end_live(
        conn: &mut PgConnection,
        session: &SessionId,
        state: daimyo_types::jobs::JobState,
    ) -> daimyo_store::Result<Vec<BackgroundJob>> {
        daimyo_store::session_jobs::end_live(conn, session, state).await
    }

    pub async fn stop_agent_calls(
        conn: &mut PgConnection,
        session: &SessionId,
    ) -> daimyo_store::Result<Vec<BackgroundJob>> {
        daimyo_store::session_jobs::stop_agent_calls(conn, session).await
    }
    pub async fn suppress_origin_turns(
        conn: &mut PgConnection,
        session: &SessionId,
        turns: &[i32],
    ) -> daimyo_store::Result<u64> {
        daimyo_store::session_jobs::suppress_origin_turns(conn, session, turns).await
    }

    pub async fn lost_generation(
        conn: &mut PgConnection,
        session: &SessionId,
        generation: &str,
    ) -> daimyo_store::Result<Vec<BackgroundJob>> {
        daimyo_store::session_jobs::lost_generation(conn, session, generation).await
    }

    pub async fn mark_refused(
        conn: &mut PgConnection,
        session: &SessionId,
        ids: &[&str],
        reason: &str,
    ) -> daimyo_store::Result<u64> {
        daimyo_store::session_jobs::mark_delivery_refused(conn, session, ids, reason).await
    }

    pub async fn clear_refused(
        conn: &mut PgConnection,
        session: &SessionId,
        ids: &[&str],
    ) -> daimyo_store::Result<u64> {
        daimyo_store::session_jobs::clear_delivery_refusal(conn, session, ids).await
    }

    pub async fn pending_ids(
        conn: &mut PgConnection,
        session: &SessionId,
    ) -> daimyo_store::Result<Vec<String>> {
        daimyo_store::session_jobs::pending_delivery_ids(conn, session).await
    }

    pub async fn refused_ids(
        conn: &mut PgConnection,
        session: &SessionId,
    ) -> daimyo_store::Result<Vec<String>> {
        daimyo_store::session_jobs::refused_delivery_ids(conn, session).await
    }

    pub async fn rewind_blocked(
        conn: &mut PgConnection,
        session: &SessionId,
    ) -> daimyo_store::Result<bool> {
        let jobs = daimyo_store::session_jobs::list(conn, session).await?;
        if jobs.iter().any(|job| job.state.is_live()) {
            return Ok(true);
        }
        let claimed = sqlx::query_scalar!(
            "SELECT COUNT(*) FROM session_job_deliveries WHERE session_id = $1 AND state = 'claimed'",
            session.as_str()
        )
        .fetch_one(&mut *conn)
        .await?;
        Ok(claimed.unwrap_or(0) > 0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn compiled_with(
        kind: Option<daimyo_types::crd::HarnessKind>,
        custom: bool,
        spec: Value,
    ) -> daimyo_config::CompiledRevision {
        let mut compiled: daimyo_config::CompiledRevision = serde_json::from_value(json!({
            "image": "registry.example/harness@sha256:4f",
            "contract": "v1",
            "operations": [],
            "resources": {"cpu": "1", "memory": "2Gi", "workspace": "4Gi"},
            "grants": [],
            "sandboxes": [],
            "calls": [],
            "configContents": spec,
            "contentHash": "test",
        }))
        .expect("compiled revision fixture");
        compiled.harness = kind;
        compiled.harness_image_custom = custom;
        compiled
    }

    #[test]
    fn opted_out_sessions_advertise_nothing() {
        let spec = json!({"harness": {"kind": "omp"}});
        assert!(!opted_in(&spec));
        let compiled = compiled_with(Some(daimyo_types::crd::HarnessKind::Omp), false, spec);
        let capability = capability(&compiled);
        assert!(!capability.supported);
        assert!(capability.kinds.is_empty());
    }

    #[test]
    fn opted_in_sessions_advertise_the_shipped_adapter_kinds() {
        let spec = json!({"harness": {"backgroundJobs": {"enabled": true, "budgetUsd": 5.0}}});
        assert!(opted_in(&spec));
        let omp = compiled_with(
            Some(daimyo_types::crd::HarnessKind::Omp),
            false,
            spec.clone(),
        );
        assert_eq!(
            capability(&omp).kinds,
            vec![JobKind::Subagent, JobKind::Command]
        );
        // The pinned Claude adapter rides background Bash on its task
        // frames, so both kinds are implemented; service readiness is not.
        let claude = compiled_with(
            Some(daimyo_types::crd::HarnessKind::ClaudeCode),
            false,
            spec.clone(),
        );
        assert_eq!(
            capability(&claude).kinds,
            vec![JobKind::Subagent, JobKind::Command]
        );
        let strands = compiled_with(
            Some(daimyo_types::crd::HarnessKind::Strands),
            false,
            spec.clone(),
        );
        assert_eq!(
            capability(&strands).kinds,
            vec![JobKind::Subagent, JobKind::Command]
        );
        // A custom image never advertises support from its kind alone.
        let custom = compiled_with(Some(daimyo_types::crd::HarnessKind::Omp), true, spec);
        assert!(!capability(&custom).supported);
    }

    #[test]
    fn handshake_requires_proven_support() {
        let empty = JobList {
            background_jobs: BackgroundJobCapability {
                supported: false,
                kinds: Vec::new(),
            },
            jobs: Vec::new(),
        };
        assert!(handshake(&empty).is_err(), "unsupported is not success");
        let proven = JobList {
            background_jobs: BackgroundJobCapability {
                supported: true,
                kinds: vec![JobKind::Subagent],
            },
            jobs: Vec::new(),
        };
        assert!(handshake(&proven).is_ok());
    }

    #[test]
    fn owner_principal_rejects_workload_and_empty_owners() {
        let now = chrono::Utc::now();
        let row = daimyo_store::sessions::SessionRow {
            id: "01J9Z8GYB2M3N4P5Q6R7S8T9V0".into(),
            org_id: "acme".into(),
            project: "proj".into(),
            agent: "dev".into(),
            revision: "r-1".into(),
            turn_operation: "chat".into(),
            owner: "user:ada".into(),
            state: SessionState::Hot,
            idle_ttl_s: 60,
            max_lifetime_s: 3600,
            expires_at: now,
            workspace_ref: None,
            workspace_bytes: None,
            workspace_pvc: None,
            workspace_snapshot: None,
            workspace_pvc_detached_at: None,
            checkpoint: None,
            snapshot_seq: 0,
            next_turn: 1,
            pod_handle: None,
            grants_expires_at: None,
            last_activity_at: now,
            evict_requested_at: None,
            warmed_at: None,
            warm_trigger: None,
            lease_owner: None,
            lease_expires_at: None,
            created_at: now,
            updated_at: now,
            ended_at: None,
            forked_from: None,
            forked_at_turn: None,
            parent_session: None,
            runtime: "pod".into(),
            swarm_id: None,
            swarm_alias: None,
            swarm_reply_to: None,
            swarm_turn_budget_usd: None,
            session_key: None,
        };
        assert_eq!(
            owner_principal(&row, "user:ada").unwrap(),
            Principal::User {
                org: daimyo_types::ids::OrgName::new("acme").unwrap(),
                id: "ada".into(),
                groups: Vec::new(),
            }
        );
        assert_eq!(
            owner_principal(&row, "service:metatron").unwrap(),
            Principal::Service {
                org: daimyo_types::ids::OrgName::new("acme").unwrap(),
                id: "service:metatron".into(),
            }
        );
        assert_eq!(
            owner_principal(&row, "ci:acme/repo").unwrap(),
            Principal::Service {
                org: daimyo_types::ids::OrgName::new("acme").unwrap(),
                id: "ci:acme/repo".into(),
            }
        );
        assert!(owner_principal(&row, "task:acme/proj/dev/01J9Z8GYB2M3N4P5Q6R7S8T9V0").is_err());
        assert!(owner_principal(&row, "session:acme/proj/dev/01J9Z8GYB2M3N4P5Q6R7S8T9V0").is_err());
        assert!(owner_principal(&row, "user:").is_err());
        assert!(owner_principal(&row, "   ").is_err());
    }
}
