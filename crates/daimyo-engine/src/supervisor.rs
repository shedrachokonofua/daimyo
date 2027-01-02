//! Supervision of one task: launch, stream, completion, cancellation (§8.3–8.5).
//!
//! A supervisor holds the task's lease and is the only thing that moves it. It
//! ends every terminal transition by revoking the grants and finishing the
//! backend instance, and it stops the moment the lease is no longer its own,
//! so a replica that lost the task cannot keep writing it.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use daimyo_a2a::{A2aClient, A2aError, A2aStream, StreamItem, Terminal};
use daimyo_broker::MintContext;
use daimyo_config::CompiledRevision;
use daimyo_launcher::{Handle, LaunchSpec, LaunchTarget};
use daimyo_store::lease_groups::{self, Standing};
use daimyo_store::log_wake::LogWake;
use daimyo_store::tasks::{self, TaskPatch};
use daimyo_store::{StoreError, revisions, task_events};
use daimyo_types::contract::{TaskContext, TaskMessage, TaskResume, env, ports};
use daimyo_types::events::TASK_EVENT_V1;
use daimyo_types::grants::{GrantsFile, IssuedGrant};
use daimyo_types::ids::{AgentName, OrgName, ProjectName, RevisionId, TaskId};
use daimyo_types::interruption::Interruption;
use daimyo_types::task::{FailureReason, TaskState, TriggerInfo};
use daimyo_types::workload::Workload;
use futures::StreamExt;
use serde_json::Value;
use sqlx::postgres::PgConnection;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, warn};

use crate::deps::EngineDeps;
use crate::engine::Claim;
use crate::engine::ReattachTimer;
use crate::events::TaskEvents;
use crate::machine::{TaskInput, next_state};

/// Consecutive malformed stream items after which the stream is treated as
/// severed (§8.5): a stream that yields only garbage cannot spin forever.
/// A single malformed item between good ones is still skipped; any good
/// item resets the count.
const MALFORMED_BOUND: u32 = 3;

/// Marker stored inside `backend_handle` while a committed durable resume
/// waits for its replacement handle (§8.7).
const DURABLE_RESUME_PENDING_KEY: &str = "durable_resume_pending";

/// Whether `row` already spent a resume whose replacement handle is not yet
/// persisted.
fn resume_pending(row: &tasks::TaskRow) -> bool {
    row.backend_handle
        .as_ref()
        .and_then(|value| value.get(DURABLE_RESUME_PENDING_KEY))
        .and_then(Value::as_bool)
        .unwrap_or(false)
}

/// Copies `handle` with `durable_resume_pending: true` so the old handle stays
/// readable for grant recovery and teardown while adoption skips reattach.
fn mark_resume_pending(handle: Option<&Value>) -> Value {
    let mut map = handle
        .and_then(Value::as_object)
        .cloned()
        .unwrap_or_default();
    map.insert(DURABLE_RESUME_PENDING_KEY.to_owned(), Value::Bool(true));
    Value::Object(map)
}

/// Whether `value` contains real backend handle fields beyond the pending
/// resume marker.
fn has_real_handle(value: &Value) -> bool {
    value
        .as_object()
        .is_some_and(|map| map.keys().any(|k| k != DURABLE_RESUME_PENDING_KEY))
}

/// The first wait before a lost durable task is relaunched (§8.7).
const RESUME_RETRY_FIRST: Duration = Duration::from_secs(1);

/// The longest wait between two resume attempts of a lost durable task.
const RESUME_RETRY_MAX: Duration = Duration::from_secs(60);

/// The exponential backoff before resume attempt `attempt` (1-based):
/// 1 s, 2 s, 4 s, … capped at [`RESUME_RETRY_MAX`]. Attempts are already
/// bounded by `maxResumes` and the task deadline.
fn resume_backoff(attempt: i32) -> Duration {
    let doublings = u32::try_from(attempt.saturating_sub(1).max(0))
        .unwrap_or(16)
        .min(16);
    RESUME_RETRY_FIRST
        .saturating_mul(1 << doublings)
        .min(RESUME_RETRY_MAX)
}

/// The first wait before reopening a severed stream whose instance is still
/// alive (§8.5).
const SEVER_BACKOFF_FIRST: Duration = Duration::from_millis(500);

/// The longest wait between two reopens of a severed stream.
const SEVER_BACKOFF_MAX: Duration = Duration::from_secs(30);

/// Consecutive severings with no relayed progress after which a still-alive
/// instance is treated as unresponsive (§8.5).
///
/// The wait before attempt `n` (1-based) is 0.5 s doubled, capped at 30 s.
/// The waits before the reopens — attempts 1 through 25 — sum to 601.5 s,
/// about ten minutes. The next severing with still no progress, the 26th,
/// ends the task through `lost_or_resume` instead of reopening again. The
/// task deadline bounds the wait regardless.
const SEVER_UNRESPONSIVE: u32 = 26;

/// The wait before reopening a stream severed `attempt` times in a row with no
/// relayed progress (1-based): 0.5 s, 1 s, 2 s, … capped at `cap`.
fn sever_backoff(attempt: u32, cap: Duration) -> Duration {
    let doublings = attempt.saturating_sub(1).min(16);
    SEVER_BACKOFF_FIRST
        .saturating_mul(1_u32 << doublings)
        .min(cap)
}

/// The severing that makes an instance unresponsive when reopens wait at most
/// `cap`: a lower cap reopens more often over the same ten minutes.
fn sever_unresponsive(cap: Duration) -> u32 {
    let window: Duration = (1..SEVER_UNRESPONSIVE)
        .map(|attempt| sever_backoff(attempt, SEVER_BACKOFF_MAX))
        .sum();
    let mut waited = Duration::ZERO;
    let mut attempt = 1;
    while waited < window {
        waited += sever_backoff(attempt, cap);
        attempt += 1;
    }
    attempt
}

/// The longest wait between two reopens of a molecule run's stream. A runner
/// that cuts a run keeps it for 20 s: a server whose stream dropped before the
/// cut has to reopen inside that window.
const RUNNER_BACKOFF_MAX: Duration = Duration::from_secs(5);

/// How often a supervisor looks for a cancellation request while streaming.
const CANCEL_POLL: Duration = Duration::from_millis(250);

/// The first wait before a launch that may succeed later is retried: one
/// the cluster had no capacity for, or one the API server's connection
/// failed under.
const LAUNCH_RETRY_FIRST: Duration = Duration::from_secs(1);

/// The longest wait between two such launch attempts.
const LAUNCH_RETRY_MAX: Duration = Duration::from_secs(15);

/// How many times a launch is tried again after the connection to the API
/// server failed under it. Capacity is waited for until the deadline; a
/// connection that keeps failing is an outage, and the task says so.
const LAUNCH_TRANSPORT_RETRIES: u32 = 3;

/// How long a lost instance may still be terminating before its task is declared
/// lost (§8.7): a deleted pod answers the backend until its containers exit.
const GONE_WAIT: Duration = Duration::from_secs(90);

/// How often that wait re-checks the instance.
const GONE_POLL: Duration = Duration::from_secs(2);

/// How often a durable task's sidecar archives its journal (§8.7).
pub(crate) const JOURNAL_INTERVAL_SECS: u64 = 5;

/// Outcome of supervising one task.
#[derive(Debug)]
pub enum SuperviseOutcome {
    /// The task reached a terminal state.
    Terminal(TaskState),
    /// This replica lost the lease; another one owns the task now.
    LostLease,
    /// The replica is shutting down; the lease is released for adoption.
    Shutdown,
    /// A stream was severed while the instance is still alive (§8.5).
    ///
    /// Internal to [`Supervisor::reattach`]: the loop waits out the sever
    /// backoff, re-locates the instance and opens a fresh resubscribe. Never
    /// escapes a single supervision.
    RetryReattach,
    /// The outcome loop kept the task running for another attempt in the same
    /// pod (§6.4). The supervisor sends the next message instead of ending.
    RetryOutcome,
    /// The instance of a durable task is gone and its resume budget allows
    /// another launch (§8.7).
    ///
    /// Internal to [`Supervisor::run`]: the loop relaunches the task from its
    /// journal. Never escapes a single supervision.
    Resume,
    /// The runner rejected an unstarted turn with `CODE_RUNNER_DRAINING`
    /// (-32004) after checking idempotency.
    ///
    /// Internal to [`Supervisor::launch`]: the loop tears down the draining
    /// instance and launches on a non-draining runner. Never escapes.
    RelaunchDraining,
}

impl SuperviseOutcome {
    /// The terminal state the task reached, when it did.
    pub fn terminal_state(&self) -> Option<TaskState> {
        match self {
            Self::Terminal(state) => Some(*state),
            Self::LostLease
            | Self::Shutdown
            | Self::RetryReattach
            | Self::RetryOutcome
            | Self::Resume
            | Self::RelaunchDraining => None,
        }
    }
}
/// What the outcome loop decided for a schema-valid result (§6.4).
enum Graded {
    /// Commit this edge; the task ends.
    Edge(Box<(TaskInput, TaskPatch, Option<String>)>),
    /// Another attempt in this pod: the supervisor resends the message.
    Resend,
    /// The supervision ended while waiting on the follow-up (cancel,
    /// deadline or shutdown); return this outcome.
    Ended(SuperviseOutcome),
}
/// What `Supervisor::await_follow_up` saw.
enum Awaited {
    /// The follow-up ended; its verdict folds back onto the caller.
    Ended(Box<daimyo_store::tasks::TaskRow>),
    /// The caller itself ended or the lease left; return this outcome.
    Left(SuperviseOutcome),
}

/// Supervises `task` until it terminates, the lease is lost, or shutdown is asked.
pub async fn supervise(
    deps: Arc<EngineDeps>,
    claim: Claim,
    shutdown: CancellationToken,
    reattach_timer: Option<ReattachTimer>,
) -> SuperviseOutcome {
    supervise_with_signer(
        deps.clone(),
        claim.task,
        claim.owner,
        shutdown,
        reattach_timer,
        deps,
    )
    .await
}

/// Supervise a claimed task with a caller-supplied object URL signer.
pub async fn supervise_with_signer(
    deps: Arc<EngineDeps>,
    task: TaskId,
    owner: String,
    shutdown: CancellationToken,
    reattach_timer: Option<ReattachTimer>,
    signer: Arc<dyn crate::files::LaunchSigner>,
) -> SuperviseOutcome {
    // Model-free command tasks (`task_mode = 'command'`, §8.6) run directly
    // through the batch launcher without loading an agent revision or A2A.
    if let Ok(mut conn) = deps.store.engine_conn().await
        && let Ok(Some((mode, Some(spec)))) =
            daimyo_store::command_tasks::get_command_spec(&mut conn, &task).await
        && mode == "command"
    {
        drop(conn);
        return crate::command_task::supervise_command_task(deps, task, owner, spec, shutdown)
            .await;
    }
    let mut supervisor = match Supervisor::load(&deps, &task, &owner, reattach_timer, signer).await
    {
        Ok(supervisor) => supervisor,
        Err(err) => {
            warn!(task_id = %task, error = %err, "supervision could not load the task");
            release_claim(&deps, &task, &owner).await;
            return SuperviseOutcome::LostLease;
        }
    };
    // The supervising loop is the only writer that extends the lease: it
    // renews on its own ticks and on every transition it owns, so a slow
    // agent stream can never let the task look adoptable mid-turn. No
    // background renewal task exists, so an aborted supervisor leaves exactly
    // one writer behind — the row's last expiry — instead of a task that can
    // revive a lease its replica no longer supervises.
    let span = supervisor.trace.span(
        &task,
        supervisor.meta.org.as_str(),
        supervisor.meta.project.as_str(),
        supervisor.meta.agent.as_str(),
    );
    supervisor.run(&shutdown).instrument(span).await
}

/// Drops `owner`'s claim on `task`, so the adoption scan takes the task at
/// once (§8.5). A failed supervision must not leave a lease that looks live.
pub(crate) async fn release_claim(deps: &EngineDeps, task: &TaskId, owner: &str) {
    let Ok(mut tx) = deps.store.engine_tx().await else {
        return;
    };
    let _ = tasks::release_lease(&mut tx, task, owner).await;
    let _ = tx.commit().await;
}

/// Immutable task identity and metadata parsed once at load time.
///
/// `deadline` is deliberately omitted so every consumer reads
/// `Supervisor::row.deadline` directly and cannot observe a stale pre-grant
/// deadline cached before `Standing::Begun`.
struct TaskMeta {
    id: TaskId,
    org: OrgName,
    project: ProjectName,
    agent: AgentName,
    revision: RevisionId,
    config_version: u32,
    trigger: TriggerInfo,
    model: Option<String>,
    reasoning_effort: Option<String>,
}

/// Only the object identities survive a retry. The caller must not start
/// the backend if any part of the attempt's signed payload is missing.
pub(crate) struct LaunchLinks {
    pub(crate) files: crate::files::Downloads,
    pub(crate) memory: crate::files::Downloads,
    pub(crate) journal: Option<crate::journal::Restore>,
}

impl LaunchLinks {
    pub(crate) async fn sign(
        &self,
        spec: &mut LaunchSpec,
        signer: &dyn crate::files::LaunchSigner,
    ) -> Result<(), String> {
        spec.files = self
            .files
            .sign(signer)
            .await
            .map_err(|err| format!("presigning the file inputs failed: {err}"))?;
        spec.memory_fetch = self
            .memory
            .sign(signer)
            .await
            .map_err(|err| format!("resolving the memory mounts failed: {err}"))?;
        spec.journal_restore = match &self.journal {
            Some(chain) => Some(
                chain
                    .sign(signer)
                    .await
                    .map_err(|err| format!("presigning the journal restore failed: {err}"))?,
            ),
            None => None,
        };
        Ok(())
    }
}

/// One task's supervision state.
struct Supervisor {
    signer: Arc<dyn crate::files::LaunchSigner>,
    deps: Arc<EngineDeps>,
    /// The lease owner this supervision runs under. `row.lease_owner` is what
    /// the row said when it was last read, which may be a newer claim.
    owner: String,
    reattach_timer: Option<ReattachTimer>,
    events: TaskEvents,
    row: tasks::TaskRow,
    compiled: CompiledRevision,
    meta: TaskMeta,
    /// The task's trace: its `traceparent` goes on every A2A request and
    /// into the pod's `TRACEPARENT` (§15.4).
    trace: crate::TraceContext,
    /// Agent events relayed so far, each counted once (the `max_events` cap).
    relayed: u64,
    /// Replayed agent events still to drop from a resubscribed stream (§8.5).
    ///
    /// A resubscribe replays the A2A task's whole event history. The events
    /// already stored as progress rows are skipped instead of appended again,
    /// so every agent event lands in `task_events` exactly once, however many
    /// times the task is adopted or reattached.
    skip_replayed: u64,
    /// Consecutive severings of this supervision with no relayed progress
    /// between them (§8.5).
    ///
    /// While the backend still reports the instance alive, each severing
    /// reopens the recorded A2A task's stream after a backoff. Any relayed
    /// event resets the streak. After [`SEVER_UNRESPONSIVE`] severings with
    /// no progress the agent is treated as unresponsive.
    reattached: u32,
    /// The sever bound was reached while the instance was still alive (§8.5).
    ///
    /// Counts as gone for [`Self::lost_or_resume`]: a durable task resumes,
    /// and that resume finishes this pod before it starts the next one.
    unresponsive: bool,
    /// Why the task's run was lost, once known.
    interruption: Option<Interruption>,
    /// `interruption` is a report this task already resumed for.
    resume_recorded: bool,
    /// The resume context the relaunched agent receives (§8.7); `None` on a
    /// first launch.
    resume: Option<TaskResume>,
    /// Workflow run identifier propagated as LLM prompt-cache / router affinity
    /// for workflow-spawned tasks.
    cache_affinity: Option<String>,
}

impl Supervisor {
    /// Loads everything supervision needs and checks the lease is still ours.
    async fn load(
        deps: &Arc<EngineDeps>,
        task: &TaskId,
        owner: &str,
        reattach_timer: Option<ReattachTimer>,
        signer: Arc<dyn crate::files::LaunchSigner>,
    ) -> Result<Self, String> {
        let mut tx = deps
            .store
            .engine_tx()
            .await
            .map_err(|err| err.to_string())?;
        let row = tasks::get(&mut tx, task)
            .await
            .map_err(|err| err.to_string())?
            .ok_or_else(|| format!("task {task} not found"))?;
        if row.session_id.is_some() {
            return Err(format!("task {task} is owned by its session supervisor"));
        }
        if row.lease_owner.as_deref() != Some(owner) {
            return Err(format!(
                "task {task} is leased to {:?}, not to this claim",
                row.lease_owner
            ));
        }
        let compiled = load_compiled(&mut tx, &row).await?;
        let meta = task_meta(&row, compiled.config_version())?;
        let cache_affinity = resolve_workflow_cache_affinity(&mut *tx, task, &meta.trigger).await;
        let org = row.org().map_err(|err| err.to_string())?;
        let events = TaskEvents::new(&org, &meta.project, &meta.agent, task);
        Ok(Self {
            deps: deps.clone(),
            owner: owner.to_owned(),
            signer,
            reattach_timer,
            events,
            row,
            compiled,
            meta,
            trace: crate::TraceContext::for_task(task),
            relayed: 0,
            skip_replayed: 0,
            reattached: 0,
            unresponsive: false,
            interruption: None,
            resume_recorded: false,
            resume: None,
            cache_affinity,
        })
    }

    /// Drives the task from whatever active state the row is in.
    async fn run(&mut self, shutdown: &CancellationToken) -> SuperviseOutcome {
        let mut outcome = match self.row.state {
            TaskState::Admitted => self.start(shutdown).await,
            // A pending durable resume already spent its budget and event:
            // relaunch from the journal without reattaching to the old run.
            TaskState::Running if resume_pending(&self.row) => {
                self.adopt_pending_resume(shutdown).await
            }
            // A task that was waiting for cluster capacity holds no instance
            // yet: its launch resumes instead of a reattach.
            TaskState::Starting if self.row.backend_handle.is_none() => self.start(shutdown).await,
            TaskState::Starting | TaskState::Running | TaskState::Canceling => {
                self.reattach(shutdown).await
            }
            other => Ok(SuperviseOutcome::Terminal(other)),
        };
        // A lost durable instance relaunches from this loop, not inside the
        // stream that noticed the loss, so each resume runs at the same stack
        // depth however large the resume budget is (§8.7). Resumes wait with
        // backoff (1 s, doubling, capped) so a pod that keeps dying does not
        // spin; the wait is bounded by `maxResumes` and the deadline.
        while matches!(outcome, Ok(SuperviseOutcome::Resume)) {
            let backoff = resume_backoff(self.row.resumes_used + 1);
            // Both paths can settle/archive the task. Keep their large
            // state machines out of the supervisor's inline future.
            match Box::pin(self.wait_for_resume(backoff, shutdown, None)).await {
                Ok(Some(ended)) => {
                    outcome = Ok(ended);
                    break;
                }
                Ok(None) => outcome = Box::pin(self.resume(shutdown)).await,
                Err(err) => {
                    outcome = Err(err);
                    break;
                }
            }
        }
        match outcome {
            Ok(outcome) => outcome,
            Err(StepError::Superseded(state)) => SuperviseOutcome::Terminal(state),
            Err(StepError::LostClaim) => Box::pin(self.give_up()).await,
            Err(StepError::Failed(detail)) => {
                warn!(error = %detail, "supervision failed");
                self.release_lease().await;
                SuperviseOutcome::LostLease
            }
        }
    }

    /// Adopts a task whose durable resume was already committed (§8.7).
    async fn adopt_pending_resume(
        &mut self,
        shutdown: &CancellationToken,
    ) -> Result<SuperviseOutcome, StepError> {
        if self.cancel_requested().await? {
            return self.end_without_agent(false).await;
        }
        if self.past_deadline() {
            return self.end_without_agent(true).await;
        }
        self.resume_recorded = true;
        Box::pin(self.resume(shutdown)).await
    }

    /// Ends a supervision whose claim is gone.
    ///
    /// Either the task ended, and what this supervisor created since is
    /// released; or another claim holds it. That claim's pod has the same name
    /// as this one's, so nothing outside is touched any more.
    async fn give_up(&mut self) -> SuperviseOutcome {
        let row = match self.task_id() {
            Ok(task) => crate::completion::load_row(&self.deps, &task).await,
            Err(_) => None,
        };
        let Some(row) = row.filter(|row| row.state.is_terminal()) else {
            warn!(task_id = %self.row.id, lease_owner = %self.owner, "the lease is another claim's; supervision stops");
            return SuperviseOutcome::LostLease;
        };
        self.row = row;
        crate::completion::release_superseded(&self.deps, &self.row).await;
        SuperviseOutcome::Terminal(self.row.state)
    }

    /// Starts a task that holds no instance yet, unless it must never launch.
    ///
    /// A cancel requested before launch ends the task in `canceled` without
    /// minting grants or starting an instance (§8.1). It waits here for its
    /// place in the project's lease group, if there is one. A task whose deadline
    /// already passed never launches either: it times out at once, with no
    /// grants minted and no agent to wait for (§8.5).
    async fn start(&mut self, shutdown: &CancellationToken) -> Result<SuperviseOutcome, StepError> {
        if self.cancel_requested().await? {
            return self.cancel_unlaunched().await;
        }
        if self.past_deadline() && !self.waits().await? {
            return self.time_out_unstarted().await;
        }
        if let Some(ended) = Box::pin(self.take_place(shutdown)).await? {
            return Ok(ended);
        }
        self.launch(shutdown).await
    }

    /// Whether the task waits for a place: its deadline is still to be moved.
    async fn waits(&self) -> Result<bool, StepError> {
        let task = self.task_id()?;
        let failed = |err: daimyo_store::StoreError| StepError::Failed(err.to_string());
        let mut tx = self.deps.store.engine_tx().await.map_err(failed)?;
        lease_groups::waits(&mut tx, &task).await.map_err(failed)
    }

    /// Waits until the task has its place in the project's lease group, which
    /// is at once for a project without one (INV-LEASE-11). Returns how it ended
    /// when it did not get that far.
    async fn take_place(
        &mut self,
        shutdown: &CancellationToken,
    ) -> Result<Option<SuperviseOutcome>, StepError> {
        let task = self.task_id()?;
        let failed = |err: daimyo_store::StoreError| StepError::Failed(err.to_string());
        let mut wake = LogWake::task(&self.deps.store, task.as_str());
        // One clock for the whole wait: wakes must not put off the renewal.
        let mut heartbeat = tokio::time::interval(self.deps.cfg.lease_renew);
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            wake.drain();
            let mut tx = self.deps.store.engine_tx().await.map_err(failed)?;
            let standing = lease_groups::stand(&mut tx, &task).await.map_err(failed)?;
            // Beginning moves the task's deadline, which only its claim may do.
            // Checked last: `stand` locks runs and sessions before the task.
            if standing != Standing::Go
                && !tasks::hold_claim(&mut tx, &task, &self.owner)
                    .await
                    .map_err(failed)?
            {
                tx.rollback().await.ok();
                return Err(StepError::LostClaim);
            }
            match standing {
                Standing::Go => {
                    tx.commit()
                        .await
                        .map_err(|err| StepError::Failed(err.to_string()))?;
                    return Ok(None);
                }
                Standing::Begun { group, waited } => {
                    // Read the extended row inside the same transaction so
                    // `self.row` matches the exact committed post-grant row;
                    // every deadline consumer reads `self.row.deadline`.
                    let Some(row) = tasks::get(&mut tx, &task).await.map_err(failed)? else {
                        tx.rollback().await.ok();
                        return Err(StepError::Failed(format!("task {task} vanished on begin")));
                    };
                    tx.commit()
                        .await
                        .map_err(|err| StepError::Failed(err.to_string()))?;
                    self.deps.metrics.observe_lease_wait_for_operation(
                        self.meta.org.as_str(),
                        &group,
                        row.operation.as_str(),
                        waited,
                    );
                    self.row = row;
                    return Ok(None);
                }
                Standing::Wait => {
                    tx.commit()
                        .await
                        .map_err(|err| StepError::Failed(err.to_string()))?;
                }
            }
            tokio::select! {
                () = shutdown.cancelled() => {
                    self.release_lease().await;
                    return Ok(Some(SuperviseOutcome::LostLease));
                }
                () = wake.changed() => {}
                _ = heartbeat.tick() => {
                    if !self.touch_lease().await {
                        return Ok(Some(SuperviseOutcome::LostLease));
                    }
                }
            }
            if self.cancel_requested().await? {
                return self.cancel_unlaunched().await.map(Some);
            }
        }
    }

    /// Ends a task whose deadline passed before it ran (§8.5).
    ///
    /// No agent acknowledged the task, so there is none to stop and no
    /// cancel grace to wait out: the task is `timed_out` at once, and the
    /// settlement finishes whatever instance it has.
    async fn time_out_unstarted(&mut self) -> Result<SuperviseOutcome, StepError> {
        self.transition(TaskInput::Cancel { deadline: true }, TaskPatch::default())
            .await?;
        Ok(SuperviseOutcome::Terminal(self.row.state))
    }

    /// Ends a task that has no instance on a cancel request (§8.1).
    ///
    /// An `admitted` task cancels straight to `canceled`; a `starting` task
    /// that waited for capacity passes through `canceling`, with no agent to
    /// wait for.
    async fn cancel_unlaunched(&mut self) -> Result<SuperviseOutcome, StepError> {
        self.end_without_agent(false).await
    }

    /// Ends a task whose instance is gone or never existed (§8.5): a cancel
    /// settles `canceled`, a passed deadline `timed_out`. Nothing is left to
    /// stop, so a `canceling` task finishes at once.
    async fn end_without_agent(&mut self, deadline: bool) -> Result<SuperviseOutcome, StepError> {
        self.transition(TaskInput::Cancel { deadline }, TaskPatch::default())
            .await?;
        if self.row.state == TaskState::Canceling {
            self.transition(TaskInput::CancelDone { deadline }, TaskPatch::default())
                .await?;
        }
        Ok(SuperviseOutcome::Terminal(self.row.state))
    }

    /// Mints grants, starts the backend and streams the task (§8.3).
    async fn launch(
        &mut self,
        shutdown: &CancellationToken,
    ) -> Result<SuperviseOutcome, StepError> {
        let launch_started = std::time::Instant::now();
        let runtime = launch_runtime(&self.compiled);
        if self.row.backend_handle.is_none() {
            // A crash during readiness can leave deterministic objects even
            // though no handle was recorded. Remove them before replacing
            // credentials, or AlreadyExists would reuse the revoked Secret.
            //
            // Only what is there before the claim is confirmed goes: what
            // comes after that may be a newer claim's.
            let namespace = daimyo_types::crd::tasks_namespace(&self.meta.org);
            let workload = Workload::Task(self.meta.id.clone());
            let backend = self.deps.backend.clone();
            let found = backend
                .find_unrecorded(runtime, &namespace, &workload)
                .await;
            // An instance is recorded before its agent gets the message, so
            // one that works is found here and kept.
            if self.recorded_meanwhile().await? {
                return Box::pin(self.reattach(shutdown)).await;
            }
            let discarded = match found {
                Ok(found) => {
                    let discard = backend
                        .discard_found(runtime, &namespace, &workload, &found)
                        .instrument(tracing::info_span!("prepare.discard", ?runtime));
                    self.while_claimed(discard).await?
                }
                Err(err) => Err(err),
            };
            if let Err(err) = discarded {
                return self
                    .fail_start(format!("cleaning the unrecorded launch failed: {err}"))
                    .await;
            }
        }
        // Run independent launch preparation I/O in parallel: minting grants,
        // selecting file inputs, and resolving memory mounts. Using
        // `tokio::join!` (rather than cancelling mid-flight) ensures any
        // minted credentials are explicitly revoked if a sibling fails.
        let mint_fut = self
            .mint_grants_set()
            .instrument(tracing::info_span!("prepare.mint_grants"));
        let inputs_fut = crate::files::resolve_inputs(
            &self.deps,
            &self.meta.org,
            Some(&self.meta.id),
            &self.row.files,
            &[],
            None,
        )
        .instrument(tracing::info_span!("prepare.inputs"));
        let memory_fut = async {
            let mounts = match self.deps.store.engine_tx().await {
                Ok(mut tx) => crate::memory::workload_mounts(
                    &mut tx,
                    &self.meta.org,
                    &self.compiled.memory,
                    &Workload::Task(self.meta.id.clone()),
                )
                .await
                .map_err(|err| err.to_string()),
                Err(err) => Err(err.to_string()),
            }?;
            crate::memory::resolve_mounts(&self.deps, &self.meta.org, &self.meta.project, &mounts)
                .await
        }
        .instrument(tracing::info_span!("prepare.memory"));
        let (mint_res, files_res, memory_res) = self
            .holding_lease(async { tokio::join!(mint_fut, inputs_fut, memory_fut) })
            .await;
        let minted = match mint_res {
            Ok(minted) => minted,
            // A mint or superseded-set revocation failure ends the start;
            // adoption must not repeatedly mint replacement credentials (§8.3).
            Err(StepError::Failed(err)) => {
                return self
                    .fail_start(format!("preparing launch grants failed: {err}"))
                    .await;
            }
            Err(err) => return Err(err),
        };
        let files = match files_res {
            Ok(files) => files,
            Err(crate::files::PresignInputsError::AvailabilityHold(msg)) => {
                self.revoke_minted_set(&minted.id).await;
                return self.fail_availability_hold(msg).await;
            }
            Err(err) => {
                self.revoke_minted_set(&minted.id).await;
                return self
                    .fail_start(format!("presigning the file inputs failed: {err}"))
                    .await;
            }
        };
        let mut memory = match memory_res {
            Ok(memory) => memory,
            Err(err) => {
                self.revoke_minted_set(&minted.id).await;
                return self
                    .fail_start(format!("resolving the memory mounts failed: {err}"))
                    .await;
            }
        };
        if let Err(err) = self.confirm_claim().await {
            self.revoke_minted_set(&minted.id).await;
            return Err(err);
        }
        // A durable task journals from its first launch: the journal is the
        // recovery point a later resume restores (§8.7).
        let grants = self.with_journal_sink(minted.file, 1, None).await;
        // A cancel requested while the grants were minted ends the task before
        // any instance starts (§8.5).
        if self.cancel_requested().await? {
            return self.cancel_unlaunched().await;
        }
        let links = LaunchLinks {
            files,
            memory: std::mem::take(&mut memory.fetch),
            journal: None,
        };
        let mut spec = self.launch_spec(grants, memory);
        crate::config::configure_git_identity(&self.deps, &self.compiled, &mut spec)
            .await
            .map_err(StepError::Failed)?;
        // Re-check revocation right before starting the backend (1.4, R2 §2.3);
        // fail closed on DB errors without marking drained.
        let pre_start_revoked = match self.deps.store.engine_conn().await {
            Ok(mut conn) => {
                match daimyo_store::grant_state::get_task(&mut conn, &self.meta.id).await {
                    Ok(Some(s)) => Ok(s.grant_revoked_epoch.is_some()),
                    Ok(None) => Err("task row missing before launch".to_owned()),
                    Err(err) => Err(format!("reading task grant_state before launch: {err}")),
                }
            }
            Err(err) => Err(format!("DB unavailable before launch: {err}")),
        };
        match pre_start_revoked {
            Ok(true) => {
                self.revoke_minted_set(&minted.id).await;
                self.mark_drained().await?;
                return self
                    .fail_start("task grants were revoked before launch")
                    .await;
            }
            Err(reason) => {
                self.revoke_minted_set(&minted.id).await;
                return self.fail_start(reason).await;
            }
            Ok(false) => {}
        }
        // Withhold scoped Git write grants from initial pod startup until the
        // sidecar advertises `scoped-git-writes`, so a legacy sidecar never
        // receives a scoped Git token (§8.6, 1.5). The molecule backend proves
        // the same before it sends a launch, so its grants go in whole.
        let full_grants_if_scoped = (spec.runtime == daimyo_launcher::Runtime::Pod
            && spec.grants.has_scoped_git_write())
        .then(|| spec.grants.clone());
        let mut launch_spec = spec.clone();
        if full_grants_if_scoped.is_some() {
            launch_spec.grants = spec.grants.without_scoped_git_writes();
        }
        let prepared = std::time::Instant::now();
        let mut draining_handoffs = 0_u32;
        let mut draining_backoff = LAUNCH_RETRY_FIRST;
        let mut first_attempt = true;
        loop {
            let (handle, url) = match self
                .start_instance(&launch_spec, &links, Some(&minted.id), shutdown)
                .instrument(tracing::info_span!("prepare.start"))
                .await?
            {
                Launch::Started(started) => started,
                Launch::Ended(outcome) => return Ok(outcome),
            };
            // The instance is reachable by name, and a newer claim's has the same
            // one: what follows writes to it or removes it.
            if let Err(err) = self.confirm_claim().await {
                return Err(self.finish_if_ended(&handle, err).await);
            }
            // Fail closed on DB errors when re-checking revocation after `start` (R2 §2.3, R3 G2).
            // Zero DB locks or connections are held across backend I/O.
            let workload = Workload::Task(self.meta.id.clone());
            let revoked_during_start = match self.deps.store.engine_conn().await {
                Ok(mut conn) => {
                    match daimyo_store::grant_state::get_task(&mut conn, &self.meta.id).await {
                        Ok(Some(s)) => s.grant_revoked_epoch.is_some(),
                        Ok(None) => true,
                        Err(err) => {
                            tracing::warn!(task = %self.meta.id, %err, "failing closed: grant_state read failed after launch");
                            true
                        }
                    }
                }
                Err(err) => {
                    tracing::warn!(task = %self.meta.id, %err, "failing closed: DB unavailable for grant_state recheck");
                    true
                }
            };
            if revoked_during_start {
                return self
                    .abort_revoked_launch(&handle, &minted.id, workload)
                    .await;
            }
            // The instance is reachable by name, and a newer claim's has the same
            // one: what follows writes to it or removes it.
            if let Err(err) = self.confirm_claim().await {
                return Err(self.finish_if_ended(&handle, err).await);
            }
            if let Some(full_grants) = full_grants_if_scoped.as_ref()
                && let Err(err) = self.deps.install_scoped_grants(&handle, full_grants).await
            {
                let _ = self.deps.backend.finish(&handle).await;
                self.revoke_minted_set(&minted.id).await;
                return self
                    .fail_start(format!("installing scoped git grants failed: {err}"))
                    .await;
            }
            // Where a launch that reached readiness spent its time (§15.4): the
            // backend reports its own stages, and these two bracket them.
            if first_attempt {
                first_attempt = false;
                let labels = daimyo_launcher::LaunchLabels::of(&spec);
                self.deps.metrics.observe_launch_stage(
                    labels,
                    "prepare",
                    prepared.duration_since(launch_started).as_secs_f64(),
                );
                self.deps.metrics.observe_launch_stage(
                    labels,
                    "total",
                    launch_started.elapsed().as_secs_f64(),
                );
            }
            // Persist `backend_handle` ONLY inside a `FOR UPDATE` transaction that
            // confirms `grant_revoked_epoch IS NULL`. If `:revoke-grants` landed
            // concurrently during `replace_grants`, fence & tear down immediately (R3 G2).
            let persisted = match self.persist_handle_if_not_revoked(&handle).await {
                Ok(persisted) => persisted,
                Err(err) => return Err(self.finish_if_ended(&handle, err).await),
            };
            if !persisted {
                return self
                    .abort_revoked_launch(&handle, &minted.id, workload)
                    .await;
            }
            if self.row.state == TaskState::Admitted {
                self.transition(TaskInput::Launched, TaskPatch::default())
                    .await?;
            }
            // The deadline may pass while the instance starts.
            if self.past_deadline() {
                return self.time_out_unstarted().await;
            }

            let client = A2aClient::new(self.deps.a2a_http.clone(), url)
                .with_traceparent(self.trace.traceparent());
            match self.stream_attempt(client, shutdown).await? {
                SuperviseOutcome::RelaunchDraining => {
                    if let Some(outcome) = self
                        .hand_off_draining(
                            &handle,
                            None,
                            &mut draining_handoffs,
                            &mut draining_backoff,
                            shutdown,
                        )
                        .await?
                    {
                        return Ok(outcome);
                    }
                    continue;
                }
                outcome => return Ok(outcome),
            }
        }
    }

    /// Sends the task's message and consumes the agent's stream (§8.4).
    ///
    /// An outcome retry (§6.4) comes back here with the feedback already in
    /// the task's input, so the agent receives a new message on the same pod
    /// instead of the previous stream being reopened.
    async fn stream_attempt(
        &mut self,
        client: A2aClient,
        shutdown: &CancellationToken,
    ) -> Result<SuperviseOutcome, StepError> {
        // An outcome retry (§6.4) sends the next message on the same pod, so
        // the attempt repeats until the verdict ends the task.
        loop {
            // The agent's name is the same for every claim, so a message sent
            // without one would reach the agent of whoever holds the task.
            self.confirm_claim().await?;
            match client.message_stream(&self.message()).await {
                Ok(stream) => {
                    let outcome = self
                        .consume_stream(client.clone(), stream, shutdown)
                        .await?;
                    // A severed tail with a committed task id and a live instance
                    // diverts into the reattach loop, which re-locates and
                    // resubscribes the recorded task (with the identity check)
                    // instead of opening a second agent task. Anything else flows
                    // through unchanged.
                    if matches!(outcome, SuperviseOutcome::RetryReattach) {
                        // `reattach` owns the reopen loop. Boxing it keeps
                        // that state machine off this frame: a stream that
                        // breaks until the deadline would otherwise overflow
                        // the task's stack.
                        return Box::pin(self.reattach(shutdown)).await;
                    }
                    if matches!(outcome, SuperviseOutcome::RetryOutcome) {
                        continue;
                    }
                    return Ok(outcome);
                }
                // A draining runner checks idempotency first and refuses only
                // unstarted turns with CODE_RUNNER_DRAINING (-32004). Hand the
                // launch off to a non-draining runner instead of failing it.
                Err(A2aError::Rpc {
                    code: daimyo_a2a::CODE_RUNNER_DRAINING,
                    message,
                }) if self.row.a2a_task_id.is_none() && self.row.state == TaskState::Starting => {
                    warn!(task_id = %self.row.id, %message, "the runner is draining; handing off unstarted task");
                    return Ok(SuperviseOutcome::RelaunchDraining);
                }
                // The agent answered the stream with a JSON-RPC error (for
                // example an operation it does not implement): that is the
                // agent's own verdict, not a launch failure (§8.4, §13.4).
                Err(A2aError::Rpc { code, message }) => {
                    warn!(code, %message, "the agent refused the task stream");
                    self.transition_noted(
                        TaskInput::AgentFailed,
                        TaskPatch::default(),
                        Some(message),
                    )
                    .await?;
                    return Ok(SuperviseOutcome::Terminal(self.row.state));
                }
                Err(err) => return self.fail_start(&err).await,
            }
        }
    }

    /// Starts the backend instance, waiting out a cluster without capacity
    /// and a dropped connection to its API server.
    ///
    /// A capacity rejection (a namespace `ResourceQuota`) is transient: the
    /// launch is retried with backoff until the task's deadline, then fails
    /// `start` with the rejection. A launch the API server's connection
    /// failed under is retried the same way, at most
    /// [`LAUNCH_TRANSPORT_RETRIES`] times. The first refusal moves the task
    /// to `starting` (its grants are minted, §8.1) with the reason on the
    /// state event, so callers see why it waits. Meanwhile the lease is
    /// renewed, a cancel request ends the task, and shutdown hands it to
    /// another replica, which resumes the launch.
    async fn start_instance(
        &mut self,
        spec: &LaunchSpec,
        links: &LaunchLinks,
        minted: Option<&str>,
        shutdown: &CancellationToken,
    ) -> Result<Launch, StepError> {
        let mut spec = spec.clone();
        let mut backoff = LAUNCH_RETRY_FIRST;
        let mut dropped = 0;
        loop {
            // Confirm the lease before signing, not between signing and start.
            // A lost claim may finish an in-flight start for cleanup but must
            // never advance an unfinished signature into a new backend call.
            let invoked = std::sync::atomic::AtomicBool::new(false);
            let attempt = {
                let start = async {
                    links.sign(&mut spec, self.signer.as_ref()).await?;
                    invoked.store(true, std::sync::atomic::Ordering::Relaxed);
                    Ok::<_, String>(self.deps.backend.start(&spec).await)
                };
                tokio::pin!(start);
                match self.claimed_until(start.as_mut()).await {
                    Err(StepError::LostClaim)
                        if invoked.load(std::sync::atomic::Ordering::Relaxed)
                            && self.ended().await =>
                    {
                        if let Ok(Ok((handle, _))) = start.await {
                            self.finish_ended(&handle).await;
                        }
                        return Err(StepError::LostClaim);
                    }
                    started => started?,
                }
            };
            let started = match attempt {
                Ok(started) => started,
                Err(reason) => {
                    if let Some(id) = minted {
                        self.revoke_minted_set(id).await;
                    }
                    return self.fail_start(reason).await.map(Launch::Ended);
                }
            };
            let err = match started {
                Ok(started) => return Ok(Launch::Started(started)),
                Err(daimyo_launcher::LaunchError::MissingComponent { .. })
                    if self.deps.retired_molecule_fallback(&spec).is_some() =>
                {
                    let current = self
                        .deps
                        .retired_molecule_fallback(&spec)
                        .expect("checked above")
                        .to_owned();
                    warn!(
                        task = %self.row.id,
                        retired = %spec.image,
                        current = %current,
                        "no molecule runner holds the revision's retired agent component; launching on the pool's current component"
                    );
                    spec.image = current;
                    continue;
                }
                Err(err) if err.is_capacity() => err,
                Err(err)
                    if err.is_transport()
                        && dropped < LAUNCH_TRANSPORT_RETRIES
                        && !self.past_deadline() =>
                {
                    dropped += 1;
                    err
                }
                // A start the deadline cut short (the backend bounds its
                // readiness wait by it) is a timeout, not a broken launch.
                Err(_) if self.past_deadline() => {
                    return self.time_out_unstarted().await.map(Launch::Ended);
                }
                Err(err) => return self.fail_start(&err).await.map(Launch::Ended),
            };
            let left = (self.row.deadline - Utc::now())
                .to_std()
                .unwrap_or(Duration::ZERO);
            if left.is_zero() {
                return self.fail_start(&err).await.map(Launch::Ended);
            }
            if self.row.state == TaskState::Admitted {
                warn!(error = %err, "the launch did not go through; retrying it");
                self.transition_noted(
                    TaskInput::Launched,
                    TaskPatch::default(),
                    Some(err.to_string()),
                )
                .await?;
            }
            if let Some(outcome) = self.wait_for_capacity(backoff.min(left), shutdown).await? {
                return Ok(Launch::Ended(outcome));
            }
            backoff = (backoff * 2).min(LAUNCH_RETRY_MAX);
        }
    }

    /// Waits out the resume backoff before a lost durable task relaunches
    /// (§8.7); `Some` ends supervision. The wait never outlives the task:
    /// shutdown releases the lease, a cancel settles `canceled`, and a
    /// passed deadline settles `timed_out` instead of resuming.
    async fn wait_for_resume(
        &mut self,
        wait: Duration,
        shutdown: &CancellationToken,
        timer: Option<ReattachTimer>,
    ) -> Result<Option<SuperviseOutcome>, StepError> {
        let wake = match timer {
            Some(timer) => futures::future::Either::Left(timer(wait)),
            None => futures::future::Either::Right(tokio::time::sleep(wait)),
        };
        tokio::pin!(wake);
        let mut heartbeat = tokio::time::interval(self.deps.cfg.lease_renew);
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut cancel_poll = tokio::time::interval(CANCEL_POLL);
        cancel_poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => {
                    self.release_lease().await;
                    return Ok(Some(SuperviseOutcome::Shutdown));
                }
                _ = &mut wake => return Ok(None),
                _ = heartbeat.tick() => {
                    if !self.touch_lease().await {
                        return Err(StepError::LostClaim);
                    }
                },
                _ = cancel_poll.tick() => {
                    if self.cancel_requested().await? {
                        return self.end_without_agent(false).await.map(Some);
                    }
                    if self.past_deadline() {
                        return self.end_without_agent(true).await.map(Some);
                    }
                }
            }
        }
    }

    /// Waits `wait` before the next launch attempt; `Some` ends supervision.
    async fn wait_for_capacity(
        &mut self,
        wait: Duration,
        shutdown: &CancellationToken,
    ) -> Result<Option<SuperviseOutcome>, StepError> {
        let wake = tokio::time::sleep(wait);
        tokio::pin!(wake);
        let mut heartbeat = tokio::time::interval(self.deps.cfg.lease_renew);
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut cancel_poll = tokio::time::interval(CANCEL_POLL);
        cancel_poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => {
                    self.release_lease().await;
                    return Ok(Some(SuperviseOutcome::Shutdown));
                }
                _ = &mut wake => return Ok(None),
                _ = heartbeat.tick() => {
                    if !self.touch_lease().await {
                        return Err(StepError::LostClaim);
                    }
                },
                _ = cancel_poll.tick() => {
                    if self.cancel_requested().await? {
                        return self.cancel_unlaunched().await.map(Some);
                    }
                }
            }
        }
    }

    /// Adopts a task whose instance is still there (§8.5).
    ///
    /// A stream severed while the backend still reports the instance alive is
    /// reopened — the recorded A2A task's stream, never a fresh
    /// `message_stream`, which would execute the agent twice — after a backoff
    /// that doubles while no progress arrives. The resubscribe identity check
    /// guards against split-brain replay. A missing instance, an unknown task
    /// id, or [`SEVER_UNRESPONSIVE`] severings with no progress means `lost`
    /// (a durable task resumes). `consume_stream` reports a severed tail back
    /// here through [`SuperviseOutcome::RetryReattach`].
    async fn reattach(
        &mut self,
        shutdown: &CancellationToken,
    ) -> Result<SuperviseOutcome, StepError> {
        loop {
            // A severing already counted in `reattached` waits out its
            // backoff before the reopen. Adoption enters with a zero streak
            // and resubscribes at once.
            if self.reattached > 0 {
                let wait = sever_backoff(self.reattached, self.sever_cap());
                let timer = self.reattach_timer.clone();
                if let Some(ended) = Box::pin(self.wait_for_resume(wait, shutdown, timer)).await? {
                    return Ok(ended);
                }
            }
            let outcome = Box::pin(self.reattach_once(shutdown)).await?;
            if !matches!(outcome, SuperviseOutcome::RetryReattach) {
                return Ok(outcome);
            }
        }
    }

    /// The longest wait between two reopens of this task's stream.
    fn sever_cap(&self) -> Duration {
        if crate::interruption::on_a_runner(self.row.backend_handle.as_ref()) {
            RUNNER_BACKOFF_MAX
        } else {
            SEVER_BACKOFF_MAX
        }
    }

    /// One reattach attempt: open, identity-check, then consume.
    async fn reattach_once(
        &mut self,
        shutdown: &CancellationToken,
    ) -> Result<SuperviseOutcome, StepError> {
        let Some(handle) = self.row.backend_handle.clone().map(Handle) else {
            // Settlement does not fit in this frame (§8.7).
            return Box::pin(self.lost_or_resume(None)).await;
        };
        let url = match self.deps.backend.locate(&handle).await {
            Ok(Some(url)) => url,
            Ok(None) => return Box::pin(self.lost_or_resume(None)).await,
            Err(err) => return Err(StepError::Failed(err.to_string())),
        };
        let client = A2aClient::new(self.deps.a2a_http.clone(), url)
            .with_traceparent(self.trace.traceparent());
        let recorded = self.row.a2a_task_id.clone();
        if self.row.state == TaskState::Canceling {
            return self.resume_cancel(&client, recorded, shutdown).await;
        }
        // The adopter verifies the resubscribe names the recorded A2A task before
        // the tail is consumed: a stream whose opening names a different A2A task
        // belongs to a replaced backend instance, never to this Daimyo task (§8.5).
        if recorded.is_none() {
            self.confirm_claim().await?;
        }
        let opened = match recorded.clone() {
            Some(a2a_task_id) => client.resubscribe(&a2a_task_id).await,
            None => client.message_stream(&self.message()).await,
        };
        let mut opened = match opened {
            Ok(stream) => stream,
            Err(err) => {
                // The instance was just located alive; a refused reopen is
                // another severing, not proof it is gone (§8.5).
                warn!(error = %err, "reattach failed; checking whether the instance is still alive");
                return Box::pin(self.stream_severed(err)).await;
            }
        };
        // The resubscribe's opening item is the replayed A2A task, already
        // recorded on the Daimyo task: put it back at the head of the stream so the
        // supervising loop sees the A2A task's own opening first, exactly as if
        // this supervisor had opened it (§8.5). A stream whose opening names
        // a different A2A task belongs to a replaced backend instance, never to
        // this Daimyo task.
        if let Some(recorded) = recorded {
            use futures::StreamExt;
            let first = opened.next().await;
            let same = matches!(first, Some(Ok(StreamItem::Started { task_id: ref a2a_task_id })) if daimyo_store::jsonb::text(a2a_task_id) == daimyo_store::jsonb::text(&recorded));
            if !same {
                return self.replaced_instance().await;
            }
            let Some(Ok(StreamItem::Started {
                task_id: a2a_task_id,
            })) = first
            else {
                return self.replaced_instance().await;
            };
            opened = opened.prepend(StreamItem::Started {
                task_id: a2a_task_id,
            });
            // The replay repeats every event the A2A task produced; the ones
            // already stored are skipped, and the cap keeps counting each
            // agent event once (§8.5).
            let stored = self.stored_progress().await?;
            self.skip_replayed = stored;
            self.relayed = stored;
        }
        Box::pin(self.consume_stream(client, opened, shutdown)).await
    }

    /// Relays the stream until a terminal event, a cap, a cancel, or shutdown.
    ///
    /// A resubscribe replays the events the A2A task already produced and then the
    /// Daimyo task's current state (§8.5): only the tail's terminal event may move
    /// the Daimyo task, and a verdict the Daimyo task already holds is acknowledged
    /// without moving it. A severed tail with a committed A2A task id and a live
    /// instance reports [`SuperviseOutcome::RetryReattach`]; callers divert that
    /// into [`Self::reattach`], which reopens the recorded A2A task's stream
    /// after a backoff.
    async fn consume_stream(
        &mut self,
        client: A2aClient,
        mut stream: A2aStream,
        shutdown: &CancellationToken,
    ) -> Result<SuperviseOutcome, StepError> {
        let mut cancel_poll = tokio::time::interval(CANCEL_POLL);
        cancel_poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut deadline_sleep = Box::pin(self.sleep_until_deadline());
        // The supervising loop is the task's heartbeat while the stream is
        // quiet: touching the lease here keeps a slow agent from looking
        // adoptable, independently of the renewal task and the transition
        // writes.
        let mut heartbeat = tokio::time::interval(self.deps.cfg.lease_renew);
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        // Consecutive malformed items with no good item between (§8.5).
        let mut malformed = 0_u32;
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => {
                    self.release_lease().await;
                    return Ok(SuperviseOutcome::Shutdown);
                }
                _ = heartbeat.tick() => {
                    if !self.touch_lease().await {
                        return Err(StepError::LostClaim);
                    }
                },
                _ = &mut deadline_sleep, if matches!(self.row.state, TaskState::Starting | TaskState::Running) => {
                    // A cancel the caller requested settles `canceled` even
                    // when the deadline ran out too (§8.5).
                    let deadline = !self.cancel_requested().await?;
                    // Before the agent acknowledged the task there is no one
                    // to stop: no grace (§8.5).
                    if self.row.state == TaskState::Starting {
                        return self.end_without_agent(deadline).await;
                    }
                    return self.begin_cancel(&client, &mut stream, deadline, shutdown).await;
                }
                _ = cancel_poll.tick(), if matches!(self.row.state, TaskState::Starting | TaskState::Running) => {
                    if self.cancel_requested().await? {
                        return self.begin_cancel(&client, &mut stream, false, shutdown).await;
                    }
                }
                item = stream.next() => {
                    match item {
                        Some(Ok(item)) => {
                            malformed = 0;
                            if matches!(item, StreamItem::Terminal(Terminal::Canceled))
                                && let Some(cut) = stream.runner_cut()
                            {
                                let why = cut.interruption.clone();
                                return Box::pin(self.run_cut(why)).await;
                            }
                            // The tail arrives on the resubscribe's terminal
                            // event at the latest: a terminal event is the
                            // A2A task's final verdict, so it moves the Daimyo task even
                            // when the replay never caught up (§8.5).
                            if let Some(outcome) = self.on_item(shutdown, item).await? {
                                return Ok(outcome);
                            }
                        }
                        Some(Err(err @ daimyo_a2a::A2aError::Malformed(_))) => {
                            malformed += 1;
                            if malformed > MALFORMED_BOUND {
                                warn!(error = %err, consecutive = malformed, "too many malformed agent events in a row; treating the stream as severed");
                                return Box::pin(self.stream_severed(err)).await;
                            }
                            warn!(error = %err, "skipping malformed agent event");
                        }
                        Some(Err(err)) => {
                            return Box::pin(self.stream_severed(err)).await;
                        }
                        // Boxed so settlement stays out of the stream loop's frame.
                        None => return Box::pin(self.lost_or_resume(None)).await,
                    }
                }
            }
        }
    }

    /// Handles a severed tail (§8.5).
    ///
    /// Every severing locates the instance. Alive, and still under
    /// [`SEVER_UNRESPONSIVE`] consecutive severings with no relayed progress,
    /// reopens the recorded A2A task's stream after a backoff — never a fresh
    /// `message_stream`, so the agent is not executed twice. Only `Ok(None)`
    /// (the instance is gone), a severing before the A2A task id was recorded,
    /// or a missing backend handle goes to [`Self::lost_or_resume`]. A locate
    /// error fails the step so adoption retries it; it is not treated as loss.
    ///
    /// `relayed` counts the events already persisted, so the log shows whether
    /// the open and replay worked before the break: a nonzero count means the
    /// severing is mid-tail (pod restart or network RST), not a bad open. It
    /// fires for any consumer (launch or adoption) because a launch stream
    /// whose task id is already committed is observationally identical to a
    /// resubscribe: same task, same replay, same identity check on reopen.
    async fn stream_severed(
        &mut self,
        err: daimyo_a2a::A2aError,
    ) -> Result<SuperviseOutcome, StepError> {
        let relayed = self.relayed;
        if self.row.a2a_task_id.is_none() {
            warn!(error = %err, relayed, "stream failed before the A2A task id was recorded; the instance is treated as gone");
            return Box::pin(self.lost_or_resume(None)).await;
        }
        let alive = match self.row.backend_handle.clone().map(Handle) {
            Some(handle) => self.deps.backend.locate(&handle).await,
            None => return Box::pin(self.lost_or_resume(None)).await,
        };
        match alive {
            Ok(Some(_)) if self.reattached + 1 >= sever_unresponsive(self.sever_cap()) => {
                warn!(error = %err, relayed, attempt = self.reattached, "stream severed {SEVER_UNRESPONSIVE} times with no progress; the agent is unresponsive");
                self.unresponsive = true;
                Box::pin(self.lost_or_resume(None)).await
            }
            Ok(Some(_)) => {
                self.reattached = self.reattached.saturating_add(1);
                warn!(error = %err, relayed, attempt = self.reattached, "stream severed but the instance is alive; reopening the recorded task's stream");
                Ok(SuperviseOutcome::RetryReattach)
            }
            Ok(None) => {
                warn!(error = %err, relayed, "stream failed and the instance is gone");
                Box::pin(self.lost_or_resume(None)).await
            }
            Err(locate_err) => Err(StepError::Failed(locate_err.to_string())),
        }
    }

    /// Handles one stream item. `Some` ends supervision.
    async fn on_item(
        &mut self,
        shutdown: &CancellationToken,
        item: StreamItem,
    ) -> Result<Option<SuperviseOutcome>, StepError> {
        match item {
            StreamItem::Started {
                task_id: a2a_task_id,
            } => {
                // The supervising loop never sees a resubscribe opening: the
                // adopter consumed it as the replay's identity check. Only a
                // stream this supervisor opened may acknowledge the A2A task, which
                // is exactly the `starting` case below.
                self.set_a2a_task_id(&a2a_task_id).await?;
                if self.row.state == TaskState::Starting {
                    self.transition(TaskInput::Streamed, TaskPatch::default())
                        .await?;
                }
                Ok(None)
            }
            // One-shot tasks have no live session subscriber. Deltas never
            // enter the durable relay or consume replay/event limits.
            StreamItem::TextDelta(_) => Ok(None),
            StreamItem::Event(event) => {
                self.relay(event).await?;
                Ok(None)
            }
            StreamItem::Terminal(terminal) => {
                // `on_terminal` no-ops a verdict the Daimyo task already holds, so a
                // resubscribed tail replays its history without forking the
                // Daimyo task's outcome (§8.5).
                Ok(Some(self.on_terminal(shutdown, terminal).await?))
            }
        }
    }

    /// Relays one agent event, failing the task when a cap is exceeded (§8.5).
    ///
    /// An event a resubscribe replays that is already stored is dropped: it
    /// was relayed before the stream was reopened.
    async fn relay(
        &mut self,
        mut event: daimyo_types::contract::AgentEvent,
    ) -> Result<(), StepError> {
        if self.skip_replayed > 0 {
            self.skip_replayed -= 1;
            return Ok(());
        }
        self.relayed += 1;
        // A stored event is progress: the next severing starts its backoff
        // over instead of counting toward the unresponsive bound (§8.5).
        self.reattached = 0;
        if let daimyo_types::contract::AgentEvent::Artifact {
            name,
            uri,
            data: Some(payload),
        } = &mut event
            && uri.is_empty()
            && let Ok(task_id) = self.task_id()
            && let Some(stored_uri) = crate::artifacts::persist_inline_artifact(
                &self.deps, &self.row, &task_id, name, payload,
            )
            .await
        {
            *uri = stored_uri;
        }
        let data = serde_json::to_value(&event).expect("agent event serializes");
        let bytes = serde_json::to_vec(&data)
            .expect("agent event serializes")
            .len();
        let caps = &self.deps.cfg.caps;
        let over = if bytes > caps.max_event_bytes {
            Some(format!(
                "agent event {} is {bytes} bytes, over the {} byte limit",
                self.relayed, caps.max_event_bytes
            ))
        } else if self.relayed > caps.max_events {
            Some(format!(
                "the agent sent more than the {} event limit",
                caps.max_events
            ))
        } else {
            None
        };
        if let Some(message) = over {
            self.transition_noted(
                TaskInput::LimitExceeded,
                TaskPatch::default(),
                Some(message.clone()),
            )
            .await?;
            return Err(StepError::Failed(format!("output cap exceeded: {message}")));
        }
        let cloud = self.events.progress(&data);
        let subject = self.events.event_subject();
        let task = self.task_id()?;
        let mut tx = self.claimed_tx().await?;
        task_events::append_progress(&mut tx, &task, cloud, &subject)
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        tx.commit()
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        Ok(())
    }

    /// How many agent events the task already stored as progress rows.
    async fn stored_progress(&self) -> Result<u64, StepError> {
        let task = self.task_id()?;
        let mut tx = self
            .deps
            .store
            .engine_tx()
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        let stored = task_events::count_of_type(&mut tx, &task, TASK_EVENT_V1)
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        tx.commit()
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        u64::try_from(stored).map_err(|err| StepError::Failed(err.to_string()))
    }

    /// Applies the terminal event: schema verdict, blocked, or agent failure.
    async fn on_terminal(
        &mut self,
        shutdown: &CancellationToken,
        terminal: Terminal,
    ) -> Result<SuperviseOutcome, StepError> {
        // A verdict the Daimyo task already holds is a replay of the turn the lease
        // was adopted on: acknowledge it without moving the Daimyo task, so the tail
        // that follows it is the only thing that may (§8.5).
        if self.row.state == TaskState::Succeeded
            || self.row.state == TaskState::NeedsReview
            || self.row.state == TaskState::Failed
        {
            return Ok(SuperviseOutcome::Terminal(self.row.state));
        }
        let (input, patch, message) = match terminal {
            Terminal::Result(result) => {
                let bytes = serde_json::to_vec(&result)
                    .expect("result serializes")
                    .len();
                // A result over the cap fails the task and is never stored:
                // the row and the API serve only results within the §17 limit.
                if bytes > self.deps.cfg.caps.max_result_bytes {
                    let message = format!(
                        "the result is {bytes} bytes, over the {} byte limit",
                        self.deps.cfg.caps.max_result_bytes
                    );
                    (
                        TaskInput::LimitExceeded,
                        TaskPatch::default(),
                        Some(message),
                    )
                } else if !self.result_valid(&result) {
                    let message = self.schema_failure(&result);
                    (
                        TaskInput::Result { valid: false },
                        TaskPatch {
                            result: Some(result),
                            ..TaskPatch::default()
                        },
                        message,
                    )
                } else {
                    match self.grade(result, shutdown).await? {
                        Graded::Edge(edge) => *edge,
                        // The outcome loop kept the task running for another
                        // attempt in this pod (§6.4); there is no transition.
                        Graded::Resend => return Ok(SuperviseOutcome::RetryOutcome),
                        Graded::Ended(outcome) => return Ok(outcome),
                    }
                }
            }
            Terminal::Blocked(blocked) => {
                let patch = TaskPatch {
                    blocked: Some(serde_json::to_value(&blocked).expect("blocked serializes")),
                    ..TaskPatch::default()
                };
                (TaskInput::Blocked, patch, None)
            }
            Terminal::Failed { message, reason } => {
                warn!(%message, ?reason, "agent reported a failure");
                // Map structured budget and limit exits to their task machine
                // inputs; `LimitExceeded` is only legal from `Running`.
                let input = match (reason, self.row.state) {
                    (Some(FailureReason::Budget), _) => TaskInput::BudgetExceeded,
                    (Some(FailureReason::Limits), TaskState::Running) => TaskInput::LimitExceeded,
                    _ => TaskInput::AgentFailed,
                };
                let message = (!message.is_empty()).then_some(message);
                (input, TaskPatch::default(), message)
            }
            Terminal::Canceled => (
                TaskInput::AgentFailed,
                TaskPatch::default(),
                Some("the agent canceled the task unasked".to_owned()),
            ),
        };
        self.transition_noted(input, patch, message).await?;
        Ok(SuperviseOutcome::Terminal(self.row.state))
    }

    /// Grades a schema-valid result and applies the outcome loop (§6.4).
    async fn grade(
        &mut self,
        result: Value,
        shutdown: &CancellationToken,
    ) -> Result<Graded, StepError> {
        let heart = crate::outcome::Heart::Task {
            task: self.task_id()?,
            owner: self.owner.clone(),
        };
        let verdict = self
            .beside_claim(crate::outcome::judge(
                &self.deps, &self.row, &result, &heart,
            ))
            .await?;
        match &verdict {
            crate::outcome::Verdict::Canceled => {
                // The caller's cancel landed while the result was graded (§6.4):
                // the attempt is over, so the task only settles, with nothing
                // left to stop.
                self.transition(TaskInput::Cancel { deadline: false }, TaskPatch::default())
                    .await?;
                self.transition(
                    TaskInput::CancelDone { deadline: false },
                    TaskPatch::default(),
                )
                .await?;
                return Ok(Graded::Ended(SuperviseOutcome::Terminal(self.row.state)));
            }
            crate::outcome::Verdict::RetrySamePod { feedback } => {
                let task = self.task_id()?;
                let mut tx = self.claimed_tx().await?;
                crate::outcome::store_feedback_in(&mut tx, &task, feedback)
                    .await
                    .map_err(|err| StepError::Failed(err.to_string()))?;
                tx.commit()
                    .await
                    .map_err(|err| StepError::Failed(err.to_string()))?;
                self.row = crate::completion::load_row(&self.deps, &task)
                    .await
                    .ok_or_else(|| StepError::Failed(format!("task {task} disappeared")))?;
            }
            crate::outcome::Verdict::RetryFollowUp { task: follow_up } => {
                // The caller waits, non-terminal, until the follow-up ends;
                // its verdict folds back (§6.4).
                let ended = match self.await_follow_up(follow_up, shutdown).await? {
                    Awaited::Ended(row) => *row,
                    Awaited::Left(outcome) => return Ok(Graded::Ended(outcome)),
                };
                let edge = crate::outcome::fold_edge(&ended);
                return Ok(Graded::Edge(Box::new(edge)));
            }
            _ => {}
        }
        Ok(match crate::outcome::terminal_edge(&verdict, result) {
            Some(edge) => Graded::Edge(Box::new(edge)),
            None => Graded::Resend,
        })
    }
    /// Waits for the follow-up attempt to end (§6.4).
    ///
    /// The lease is renewed throughout, so no replica adopts the task while
    /// it waits. A cancel or the deadline ends the caller right here: the
    /// agent attempt already ended, so there is nothing to stop, and the
    /// follow-up is cancelled by the call cascade when the caller ends (§8.5).
    async fn await_follow_up(
        &mut self,
        follow_up: &TaskId,
        shutdown: &CancellationToken,
    ) -> Result<Awaited, StepError> {
        let mut poll = tokio::time::interval(Duration::from_millis(50));
        let mut heartbeat = tokio::time::interval(self.deps.cfg.lease_renew);
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut cancel_poll = tokio::time::interval(CANCEL_POLL);
        cancel_poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut ended: Option<(daimyo_store::tasks::TaskRow, tokio::time::Instant)> = None;
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => {
                    self.release_lease().await;
                    return Ok(Awaited::Left(SuperviseOutcome::Shutdown));
                }
                _ = heartbeat.tick() => {
                    if !self.touch_lease().await {
                        return Err(StepError::LostClaim);
                    }
                },
                _ = cancel_poll.tick() => {
                    let deadline = self.past_deadline();
                    if deadline || self.cancel_requested().await? {
                        self.transition(TaskInput::Cancel { deadline }, TaskPatch::default())
                            .await?;
                        self.transition(TaskInput::CancelDone { deadline }, TaskPatch::default())
                            .await?;
                        return Ok(Awaited::Left(SuperviseOutcome::Terminal(self.row.state)));
                    }
                }
                _ = poll.tick() => {
                    if let Some((row, at)) = &ended {
                        // The follow-up's settle writes its ledger row, which
                        // the caller's archive cost sums (§6.4).
                        if crate::outcome::settled(&self.deps, follow_up).await
                            || at.elapsed() > crate::outcome::SETTLE_GRACE
                        {
                            return Ok(Awaited::Ended(Box::new(row.clone())));
                        }
                        continue;
                    }
                    let mut tx = self
                        .deps
                        .store
                        .engine_tx()
                        .await
                        .map_err(|err| StepError::Failed(err.to_string()))?;
                    let row = tasks::get(&mut tx, follow_up)
                        .await
                        .map_err(|err| StepError::Failed(err.to_string()))?
                        .ok_or_else(|| {
                            StepError::Failed(format!("task {follow_up} disappeared"))
                        })?;
                    tx.commit()
                        .await
                        .map_err(|err| StepError::Failed(err.to_string()))?;
                    if row.state.is_terminal() {
                        ended = Some((row, tokio::time::Instant::now()));
                    }
                }
            }
        }
    }

    /// Moves the task to `canceling`, asks the agent to stop, and waits (§8.5).
    async fn begin_cancel(
        &mut self,
        client: &A2aClient,
        stream: &mut A2aStream,
        deadline: bool,
        shutdown: &CancellationToken,
    ) -> Result<SuperviseOutcome, StepError> {
        self.transition(TaskInput::Cancel { deadline }, TaskPatch::default())
            .await?;
        let grace = self.deps.cfg.cancel_grace;
        self.await_agent_stop(client, stream, deadline, grace, shutdown)
            .await
    }

    /// Continues a cancellation another supervisor began (§8.5).
    ///
    /// The agent keeps only what is left of its grace, counted from when the
    /// task entered `canceling`, and the outcome follows why it did:
    /// `timed_out` for the deadline, `canceled` otherwise. The recorded A2A
    /// task's stream is reopened to relay its last events and see it stop;
    /// the agent is never started anew, and when the stream cannot be
    /// reopened the rest of the grace is waited out all the same.
    async fn resume_cancel(
        &mut self,
        client: &A2aClient,
        recorded: Option<String>,
        shutdown: &CancellationToken,
    ) -> Result<SuperviseOutcome, StepError> {
        let (entered, deadline) = self.cancel_origin().await?;
        let elapsed = (Utc::now() - entered).to_std().unwrap_or(Duration::ZERO);
        let grace = self.deps.cfg.cancel_grace.saturating_sub(elapsed);
        let resubscribed = match recorded {
            Some(a2a_task_id) => match client.resubscribe(&a2a_task_id).await {
                Ok(stream) => Some(stream),
                Err(err) => {
                    warn!(error = %err, "resubscribe of a canceling task failed; waiting out the rest of its grace");
                    None
                }
            },
            None => None,
        };
        let mut stream: A2aStream = match resubscribed {
            Some(stream) => {
                // The replay repeats the events already stored (§8.5).
                let stored = self.stored_progress().await?;
                self.skip_replayed = stored;
                self.relayed = stored;
                stream
            }
            None => A2aStream::pending(),
        };
        self.await_agent_stop(client, &mut stream, deadline, grace, shutdown)
            .await
    }

    /// When the task entered `canceling`, and whether its deadline did it.
    async fn cancel_origin(&self) -> Result<(DateTime<Utc>, bool), StepError> {
        let task = self.task_id()?;
        let mut tx = self
            .deps
            .store
            .engine_tx()
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        let event =
            task_events::last_state_event(&mut tx, &task, &TaskState::Canceling.to_string())
                .await
                .map_err(|err| StepError::Failed(err.to_string()))?;
        tx.commit()
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        let timeout = FailureReason::Timeout.to_string();
        Ok(match event {
            Some(event) => (
                event.time,
                event.data.get("reason").and_then(Value::as_str) == Some(timeout.as_str()),
            ),
            // Every `canceling` row has its transition event; a row without
            // one gets the whole grace rather than none.
            None => (Utc::now(), self.past_deadline()),
        })
    }

    /// Asks the agent to stop, then waits up to `grace` for it (§8.5, §13.5).
    ///
    /// The lease is renewed throughout, so no replica adopts the task while
    /// its agent still has time to stop; `tasks/cancel` runs alongside the
    /// wait, so a slow agent cannot stall the renewal either. Whatever the
    /// agent sends next ends the wait: a terminal event, a closed or severed
    /// stream, or the grace running out. Shutdown hands the task, still
    /// `canceling`, to the replica that adopts it, which waits out the rest.
    async fn await_agent_stop(
        &mut self,
        client: &A2aClient,
        stream: &mut A2aStream,
        deadline: bool,
        grace: Duration,
        shutdown: &CancellationToken,
    ) -> Result<SuperviseOutcome, StepError> {
        let cancel = {
            let client = client.clone();
            let a2a_task_id = self.row.a2a_task_id.clone();
            async move {
                match a2a_task_id {
                    Some(a2a_task_id) => client.cancel(&a2a_task_id).await,
                    None => Ok(()),
                }
            }
        };
        tokio::pin!(cancel);
        let mut cancel_sent = false;
        let expired = tokio::time::sleep(grace);
        tokio::pin!(expired);
        let mut heartbeat = tokio::time::interval(self.deps.cfg.lease_renew);
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => {
                    self.release_lease().await;
                    return Ok(SuperviseOutcome::Shutdown);
                }
                _ = &mut expired => break,
                _ = heartbeat.tick() => {
                    if !self.touch_lease().await {
                        return Err(StepError::LostClaim);
                    }
                },
                sent = &mut cancel, if !cancel_sent => {
                    cancel_sent = true;
                    if let Err(err) = sent {
                        warn!(error = %err, "tasks/cancel failed; the grace period still applies");
                    }
                }
                item = stream.next() => match item {
                    Some(Ok(StreamItem::Event(event))) => self.relay(event).await?,
                    Some(Ok(StreamItem::TextDelta(_))) => {},
                    // A resubscribe opens with the replayed A2A task; one
                    // naming another A2A task belongs to a replaced instance,
                    // whose events are not this task's (§8.5).
                    Some(Ok(StreamItem::Started { task_id })) => {
                        if daimyo_store::jsonb::text_opt(self.row.a2a_task_id.as_deref())
                            != Some(daimyo_store::jsonb::text(&task_id))
                        {
                            *stream = A2aStream::pending();
                        }
                    }
                    _ => break,
                },
            }
        }
        self.transition(TaskInput::CancelDone { deadline }, TaskPatch::default())
            .await?;
        Ok(SuperviseOutcome::Terminal(self.row.state))
    }

    /// The instance is gone: a task a cancel or its deadline has ended settles
    /// with it, a durable task with budget left resumes, else it ends `lost`
    /// (§8.5, §8.7). A durable task with budget left answers
    /// [`SuperviseOutcome::Resume`] for `run` to relaunch.
    ///
    /// `relaunch` names the relaunch that failed, when the loss is one: a task
    /// with no spare budget then says why it ended instead of only that its pod
    /// disappeared. A live instance whose stream broke is reattached, never
    /// resumed from here, so an agent is never executed twice; only a
    /// confirmed-gone instance, or one that stayed silent through the sever
    /// bound, reaches this path.
    async fn lost_or_resume(
        &mut self,
        relaunch: Option<String>,
    ) -> Result<SuperviseOutcome, StepError> {
        // Nobody supervises the task's pod any more, so the requests that
        // outlived the supervisor settle the task here (§8.5): a cancel ends it
        // `canceled`, a passed deadline `timed_out`, whatever the budget says.
        if matches!(self.row.state, TaskState::Running | TaskState::Starting) {
            if self.cancel_requested().await? {
                return self.end_without_agent(false).await;
            }
            if self.past_deadline() {
                return self.end_without_agent(true).await;
            }
        }
        if self.row.state == TaskState::Running
            && self
                .compiled
                .durability
                .is_some_and(|durability| durability.resumes())
            && !self.past_deadline()
            && (self.resume_recorded || self.row.resumes_used < self.resume_budget())
            && self.instance_gone().await
        {
            return Ok(SuperviseOutcome::Resume);
        }
        self.lost(relaunch).await
    }

    /// Whether the task's instance is gone, waiting out a pod still terminating
    /// (§8.7). A deleted pod keeps answering `locate` until its containers exit,
    /// so a severed stream can outrun the loss: the first answer that still finds
    /// the instance is re-checked for up to `GONE_WAIT`. Any error, or an instance
    /// still present at the end of the wait, counts as not gone.
    async fn instance_gone(&self) -> bool {
        // The sever bound already decided this live agent is unresponsive.
        // Waiting out `GONE_WAIT` would still see the pod and refuse a resume.
        // A runner that reported a cut still answers for the run until it is
        // deleted, and nothing runs in it any more.
        if self.unresponsive || self.interruption.is_some() {
            return true;
        }
        let Some(handle) = self.row.backend_handle.clone().map(Handle) else {
            return true;
        };
        let deadline = tokio::time::Instant::now() + GONE_WAIT;
        loop {
            match self.deps.backend.locate(&handle).await {
                Ok(None) => return true,
                Ok(Some(_)) if tokio::time::Instant::now() < deadline => {
                    tokio::time::sleep(GONE_POLL).await;
                }
                _ => return false,
            }
        }
    }

    /// The runner stopped the running turn and reported why. That is a lost
    /// instance, whatever the runner still answers.
    async fn run_cut(&mut self, why: Interruption) -> Result<SuperviseOutcome, StepError> {
        // A verdict the task already holds is a replay, not a turn to lose.
        if !matches!(self.row.state, TaskState::Starting | TaskState::Running) {
            return Ok(SuperviseOutcome::Terminal(self.row.state));
        }
        if self.row.state == TaskState::Starting {
            self.transition(TaskInput::Streamed, TaskPatch::default())
                .await?;
        }
        let task = self.task_id()?;
        let mut tx = self.claimed_tx().await?;
        let recorded = resume_pending(&self.row)
            || crate::interruption::resumed_for(&mut tx, &task, &why)
                .await
                .map_err(|err| StepError::Failed(err.to_string()))?;
        drop(tx);
        self.resume_recorded = recorded;
        self.interruption = Some(why);
        self.lost_or_resume(None).await
    }

    /// Records `runner unreachable` for a run that is confirmed gone and that
    /// no report explains.
    async fn note_unreported(&mut self) {
        if self.interruption.is_some() || self.unresponsive {
            return;
        }
        if let Some(handle) = self.row.backend_handle.clone().map(Handle) {
            self.interruption =
                crate::interruption::unreported(self.deps.backend.as_ref(), &handle).await;
        }
    }

    /// The resumes the task's revision allows (§8.7).
    fn resume_budget(&self) -> i32 {
        self.compiled
            .durability
            .map(|durability| i32::from(durability.max_resumes_or_default()))
            .unwrap_or(0)
    }

    /// Relaunches a durable task on a new pod from its journal (§8.7).
    ///
    /// The task stays `running`: a resume is invisible to the §8.1 diagram,
    /// and the agent continues the conversation its journal recorded. The
    /// budget is spent in the transaction that records the resume event, so
    /// the count survives replica changes; the grants are the ones the lost
    /// pod held — same task id, token lineage and model budget — with the
    /// journal sink of the new pod on top.
    async fn resume(
        &mut self,
        shutdown: &CancellationToken,
    ) -> Result<SuperviseOutcome, StepError> {
        // The replacement pod is a new instance: a later loss checks it
        // instead of treating this bound as still in force.
        self.unresponsive = false;
        let pending = self.resume_recorded;
        if pending {
            if self.interruption.is_none() {
                let task = self.task_id()?;
                let last = {
                    let mut tx = self.claimed_tx().await?;
                    crate::interruption::last_resumed(&mut tx, &task)
                        .await
                        .map_err(|err| StepError::Failed(err.to_string()))?
                };
                self.interruption = last;
            }
        } else {
            self.note_unreported().await;
        }
        let task = self.task_id()?;
        // The handle of the lost run, and the grants it held: read and delete
        // it as soon as the reason is stored, since a runner that cut the run
        // waits for the delete.
        let old_handle = self
            .row
            .backend_handle
            .clone()
            .filter(has_real_handle)
            .map(Handle);
        let used = if std::mem::take(&mut self.resume_recorded) {
            self.row.resumes_used
        } else {
            let mut tx = self.claimed_tx().await?;
            let used = tasks::bump_resumes(&mut tx, &task)
                .await
                .map_err(|err| StepError::Failed(err.to_string()))?;
            let pending_handle = mark_resume_pending(self.row.backend_handle.as_ref());
            sqlx::query(
                "UPDATE tasks SET a2a_task_id = NULL, backend_handle = $2, updated_at = now() \
                 WHERE id = $1",
            )
            .bind(task.as_str())
            .bind(&pending_handle)
            .execute(&mut *tx)
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
            let cloud = self.events.resumed(used, self.interruption.as_ref());
            let subject = self.events.event_subject();
            task_events::append_progress(&mut tx, &task, cloud, &subject)
                .await
                .map_err(|err| StepError::Failed(err.to_string()))?;
            tx.commit()
                .await
                .map_err(|err| StepError::Failed(err.to_string()))?;
            self.row.backend_handle = Some(pending_handle);
            self.row.a2a_task_id = None;
            if let Some(why) = &self.interruption {
                crate::interruption::log_stored(&task, why);
            }
            used
        };
        self.row.resumes_used = used;
        warn!(
            task_id = %task,
            resume = used,
            "the instance is gone; resuming the durable task from its journal"
        );
        // The grants: the set the lost pod held, read back from its Secret.
        // A Secret that is gone (reaped, or a backend that cannot read it)
        // falls back to a fresh mint — a new model key with the same budget.
        let mut grants = match &old_handle {
            Some(handle) => match self.deps.backend.read_grants(handle).await {
                Ok(grants) => Some(grants),
                Err(err) => {
                    warn!(error = %err, "the minted grants were unreadable; minting a fresh set");
                    None
                }
            },
            None => None,
        };
        // Kubernetes tokens are bound to the Secret UID, so deleting the lost
        // instance also invalidates its tokens. Mint against the new reservation.
        if self
            .compiled
            .grants
            .iter()
            .any(|grant| grant.kubernetes.is_some())
        {
            grants = None;
        }
        self.confirm_claim().await?;
        if let Some(handle) = old_handle
            && let Err(err) = self.deps.backend.finish(&handle).await
        {
            warn!(error = %err, "cleaning up the lost pod failed");
        }
        // The journal: the recovery point, the call the crash interrupted,
        // and the selected restore chain. A manifest that cannot be
        // read relaunches the task without a restore: the agent starts over
        // from its input, which is what a non-durable task would have lost.
        // A segment that cannot be read ends the task lost instead (§8.7).
        let prefix = daimyo_archive::journal::task_prefix(
            &self.row.project,
            &self.row.agent,
            &self.row.id,
            self.row.created_at,
        );
        let bucket = crate::journal::org_bucket(&self.deps, &self.row.org_id)
            .await
            .map_err(StepError::Failed)?;
        let mut resume_ctx = None;
        let mut restore = None;
        let mut start_sequence = 1_u64;
        if let Some(bucket) = bucket.as_deref() {
            if let Some(manifest) = crate::journal::read_manifest(&self.deps, bucket, &prefix).await
            {
                // A journal that cannot be read leaves its open calls unknown, so
                // the task ends lost rather than running them again (§8.7).
                let interrupted = match crate::journal::interrupted_calls(
                    &self.deps, bucket, &manifest, None,
                )
                .await
                {
                    Ok(calls) => calls,
                    Err(reason) => {
                        warn!(task_id = %task, error = %reason, "the journal could not be read; not resumed");
                        let message = match &self.interruption {
                            Some(why) => {
                                format!("{}; {}", why.message(), crate::journal::UNRESUMABLE)
                            }
                            None => crate::journal::UNRESUMABLE.to_owned(),
                        };
                        self.transition(
                            TaskInput::PodGone,
                            TaskPatch {
                                failure_message: Some(message),
                                ..TaskPatch::default()
                            },
                        )
                        .await?;
                        return Ok(SuperviseOutcome::Terminal(self.row.state));
                    }
                };
                restore = crate::journal::Restore::select(bucket, &prefix, &manifest);
                start_sequence = manifest.last_sequence + 1;
                resume_ctx = Some(TaskResume {
                    last_event: manifest.last_sequence,
                    interrupted,
                    journal: prefix.clone(),
                });
            } else {
                resume_ctx = Some(TaskResume {
                    last_event: 0,
                    interrupted: Vec::new(),
                    journal: prefix.clone(),
                });
            }
        }
        let mut minted = None;
        if grants.is_none() {
            let set = self.mint_grants_set().await?;
            minted = Some(set.id);
            grants = Some(set.file);
        }
        let grants = self
            .with_journal_sink(
                grants.expect("set above"),
                start_sequence,
                resume_ctx.as_ref(),
            )
            .await;
        // The journal restore carries `/workspace`, not the dedicated read-only
        // `/workspace/inputs` volume; always re-verify and re-fetch pinned file
        // sets on relaunch, and re-fetch legacy inputs when not restoring
        // (§11c.2, §8.6).
        let files = if restore.is_none() || crate::files::has_file_set_inputs(&self.row.files) {
            match crate::files::resolve_inputs(
                &self.deps,
                &self.meta.org,
                Some(&self.meta.id),
                &self.row.files,
                &[],
                None,
            )
            .await
            {
                Ok(files) => files,
                Err(err) => {
                    if let Some(id) = &minted {
                        self.revoke_minted_set(id).await;
                    }
                    return match err {
                        crate::files::PresignInputsError::AvailabilityHold(msg) => {
                            self.fail_availability_hold(msg).await
                        }
                        other => {
                            self.fail_start(format!(
                                "presigning the file inputs for the resume failed: {other}"
                            ))
                            .await
                        }
                    };
                }
            }
        } else {
            Default::default()
        };
        let links = LaunchLinks {
            files,
            memory: Default::default(),
            journal: restore,
        };
        let mut spec = self.launch_spec(grants, crate::memory::ResolvedMounts::default());
        crate::config::configure_git_identity(&self.deps, &self.compiled, &mut spec)
            .await
            .map_err(StepError::Failed)?;
        self.resume = resume_ctx;
        let previous_a2a = self.row.a2a_task_id.clone();
        let mut draining_handoffs = 0_u32;
        let mut draining_backoff = LAUNCH_RETRY_FIRST;
        loop {
            let (handle, url) = match self
                .start_instance(&spec, &links, minted.as_deref(), shutdown)
                .await?
            {
                Launch::Started(started) => started,
                Launch::Ended(outcome) => return Ok(outcome),
            };
            // The lost instance's handle may name another host, or be cleared by
            // now: an instance that came up after the end is removed by its own.
            // Keep `durable_resume_pending` on the replacement handle until the new
            // A2A task id is stored in `set_a2a_task_id`, so a stop between launch
            // and the first `Started` event resumes from the journal instead of
            // restarting without `resume` or hitting a messageId conflict (§8.7).
            let pending_handle = Handle(mark_resume_pending(Some(&handle.0)));
            let recorded = match self.persist_handle(&pending_handle).await {
                Ok(()) => self.confirm_claim().await,
                Err(err) => Err(err),
            };
            if let Err(err) = recorded {
                return Err(self.finish_if_ended(&handle, err).await);
            }
            // The new run is its own: what lost the old one does not explain its
            // loss.
            self.interruption = None;
            let client = A2aClient::new(self.deps.a2a_http.clone(), url)
                .with_traceparent(self.trace.traceparent());
            match client.message_stream(&self.message()).await {
                Ok(stream) => return self.consume_stream(client, stream, shutdown).await,
                Err(A2aError::Rpc {
                    code: daimyo_a2a::CODE_RUNNER_DRAINING,
                    message,
                }) => {
                    warn!(task_id = %self.row.id, %message, "the runner is draining; handing off resumed task");
                    if let Some(outcome) = self
                        .hand_off_draining(
                            &handle,
                            previous_a2a.as_deref(),
                            &mut draining_handoffs,
                            &mut draining_backoff,
                            shutdown,
                        )
                        .await?
                    {
                        return Ok(outcome);
                    }
                    continue;
                }
                Err(A2aError::Rpc { code, message }) => {
                    warn!(code, %message, "the agent refused the resumed task stream");
                    self.transition_noted(
                        TaskInput::AgentFailed,
                        TaskPatch::default(),
                        Some(message),
                    )
                    .await?;
                    return Ok(SuperviseOutcome::Terminal(self.row.state));
                }
                Err(err) => return self.fail_start(&err).await,
            }
        }
    }

    /// Tears down a draining runner that refused an unstarted delivery with
    /// `CODE_RUNNER_DRAINING` (-32004), clears `backend_handle` only while
    /// `a2a_task_id` matches `expected_a2a`, and backs off after the first
    /// consecutive draining refusal so a pool-wide drain race never spins.
    async fn hand_off_draining(
        &mut self,
        handle: &Handle,
        expected_a2a: Option<&str>,
        draining_handoffs: &mut u32,
        draining_backoff: &mut Duration,
        shutdown: &CancellationToken,
    ) -> Result<Option<SuperviseOutcome>, StepError> {
        self.confirm_claim().await?;
        let task = self.task_id()?;
        let mut tx = self.claimed_tx().await?;
        let recorded_a2a: Option<Option<String>> =
            sqlx::query_scalar("SELECT a2a_task_id FROM tasks WHERE id = $1 FOR UPDATE")
                .bind(task.as_str())
                .fetch_optional(&mut *tx)
                .await
                .map_err(|err| StepError::Failed(err.to_string()))?;
        let Some(recorded_a2a) = recorded_a2a else {
            return Err(StepError::Failed(format!(
                "task {task} vanished during draining handoff"
            )));
        };
        if recorded_a2a.as_deref() != expected_a2a {
            return Err(StepError::Failed(format!(
                "refusing draining handoff for task {task}: a2a_task_id changed"
            )));
        }
        sqlx::query(
            "UPDATE tasks SET backend_handle = NULL, updated_at = now()
             WHERE id = $1 AND a2a_task_id IS NOT DISTINCT FROM $2",
        )
        .bind(task.as_str())
        .bind(expected_a2a)
        .execute(&mut *tx)
        .await
        .map_err(|err| StepError::Failed(err.to_string()))?;
        tx.commit()
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        self.row.backend_handle = None;
        if let Err(err) = self.deps.backend.finish(handle).await {
            warn!(task_id = %task, error = %err, "finishing draining runner instance failed");
        }
        if self.cancel_requested().await? {
            return self.end_without_agent(false).await.map(Some);
        }
        if self.past_deadline() {
            return self.end_without_agent(true).await.map(Some);
        }
        if *draining_handoffs >= 1 {
            let left = (self.row.deadline - Utc::now())
                .to_std()
                .unwrap_or(Duration::ZERO);
            if left.is_zero() {
                return self.end_without_agent(true).await.map(Some);
            }
            if let Some(outcome) = self
                .wait_for_capacity((*draining_backoff).min(left), shutdown)
                .await?
            {
                return Ok(Some(outcome));
            }
            *draining_backoff = (*draining_backoff * 2).min(LAUNCH_RETRY_MAX);
        }
        *draining_handoffs = draining_handoffs.saturating_add(1);
        Ok(None)
    }

    /// Attaches the journal sink to `grants` when the task's revision resumes
    /// on loss (§8.7).
    ///
    /// A sink that cannot be built — no bucket, no server storage credential —
    /// leaves the task running without a journal; a later loss then ends it
    /// `lost` with nothing to restore, which the warning names.
    async fn with_journal_sink(
        &self,
        grants: GrantsFile,
        start_sequence: u64,
        resume: Option<&TaskResume>,
    ) -> GrantsFile {
        let Some(durability) = self.compiled.durability else {
            return grants;
        };
        if !durability.resumes() {
            return grants;
        }
        let prefix = daimyo_archive::journal::task_prefix(
            &self.row.project,
            &self.row.agent,
            &self.row.id,
            self.row.created_at,
        );
        let Ok(mut tx) = self.deps.store.engine_tx().await else {
            warn!("no journal sink: the store is unreachable");
            return grants;
        };
        match self
            .deps
            .broker
            .journal_sink(
                &mut tx,
                &self.meta.org,
                prefix,
                JOURNAL_INTERVAL_SECS,
                start_sequence,
                resume
                    .map(|resume| resume.interrupted.clone())
                    .unwrap_or_default(),
            )
            .await
        {
            Ok(sink) => grants.with_journal(sink),
            Err(err) => {
                warn!(error = %err, "no journal sink for the durable task");
                grants
            }
        }
    }

    /// The backend instance is gone and no terminal event arrived (§8.5).
    ///
    /// From `admitted` the only conforming route is through `starting`, so the
    /// engine takes ownership first and then reports the start failure.
    async fn lost(&mut self, relaunch: Option<String>) -> Result<SuperviseOutcome, StepError> {
        match self.row.state {
            TaskState::Running => {
                self.note_unreported().await;
                let message = match (&self.interruption, relaunch) {
                    (Some(why), Some(relaunch)) => Some(format!("{}; {relaunch}", why.message())),
                    (Some(why), None) => Some(why.message()),
                    (None, relaunch) => relaunch,
                };
                self.transition_noted(TaskInput::PodGone, TaskPatch::default(), message)
                    .await?
            }
            TaskState::Canceling => {
                let (_, deadline) = self.cancel_origin().await?;
                self.transition(TaskInput::CancelDone { deadline }, TaskPatch::default())
                    .await?
            }
            _ => {
                warn!("task never launched and is lost");
                if self.row.state == TaskState::Admitted {
                    self.transition(TaskInput::Launched, TaskPatch::default())
                        .await?;
                }
                self.transition_noted(
                    TaskInput::StartFailed,
                    TaskPatch::default(),
                    Some("the task's pod disappeared before the agent started".to_owned()),
                )
                .await?
            }
        }
        Ok(SuperviseOutcome::Terminal(self.row.state))
    }

    /// Refuses launch because a required pinned input is missing or corrupt
    /// (§8.6, §18.4).
    async fn fail_availability_hold(
        &mut self,
        err: impl std::fmt::Display,
    ) -> Result<SuperviseOutcome, StepError> {
        let message = format!("availability hold: {err}");
        warn!(error = %message, "task refused launch due to input availability hold");
        if self.row.state == TaskState::Admitted {
            self.transition(TaskInput::Launched, TaskPatch::default())
                .await?;
        }
        let input = if self.row.state == TaskState::Running {
            TaskInput::AgentFailed
        } else {
            TaskInput::StartFailed
        };
        self.transition_noted(
            input,
            TaskPatch {
                failure_reason: Some(FailureReason::AvailabilityHold),
                ..TaskPatch::default()
            },
            Some(message),
        )
        .await?;
        Ok(SuperviseOutcome::Terminal(TaskState::Failed))
    }

    /// Records a start failure as `failed/start` with its cause (§8.3).
    async fn fail_start(
        &mut self,
        err: impl std::fmt::Display,
    ) -> Result<SuperviseOutcome, StepError> {
        let msg = err.to_string();
        if msg.contains("availability hold:") {
            return self.fail_availability_hold(msg).await;
        }
        // A task that is already running has started once: a launch of it that
        // fails is a relaunch (§8.7), and its pod never became the task's. That
        // is the loss of the task's pod, so it takes the lost-or-resume decision
        // a vanished pod gets, the failed attempt counted against the budget.
        if self.row.state == TaskState::Running {
            let message = format!("the relaunch of the task failed to start: {msg}");
            warn!(error = %msg, "the task's relaunch failed to start");
            return self.lost_or_resume(Some(message)).await;
        }
        warn!(error = %msg, "task failed to start");
        if self.row.state == TaskState::Admitted {
            self.transition(TaskInput::Launched, TaskPatch::default())
                .await?;
        }
        self.transition_noted(TaskInput::StartFailed, TaskPatch::default(), Some(msg))
            .await?;
        Ok(SuperviseOutcome::Terminal(TaskState::Failed))
    }

    /// The recorded A2A task answers from another instance: the pod the task
    /// ran on was replaced (§8.5). A running task has lost that pod; a starting
    /// one never started.
    async fn replaced_instance(&mut self) -> Result<SuperviseOutcome, StepError> {
        if self.row.state == TaskState::Running {
            return self.lost_or_resume(None).await;
        }
        self.fail_start("the backend instance was replaced").await
    }

    /// Applies one state-machine edge and persists it (§8.1).
    async fn transition(&mut self, input: TaskInput, patch: TaskPatch) -> Result<(), StepError> {
        self.transition_noted(input, patch, None).await
    }

    /// Applies one edge whose state event carries `message` (§8.1, §12.1).
    ///
    /// The message says why: the cause of a failure, or what a `starting`
    /// task waits for. A terminal edge also records it as the task's
    /// `failure_message`, which the task view serves (§14.1). A cancel a
    /// parent's end requested carries the request's message, e.g. "parent
    /// task <id> ended canceled" (§7.3).
    async fn transition_noted(
        &mut self,
        input: TaskInput,
        mut patch: TaskPatch,
        message: Option<String>,
    ) -> Result<(), StepError> {
        // The lease is refreshed on every transition this supervisor owns, so
        // a slow agent stream can never let the task look adoptable mid-turn:
        // adoption only sees tasks whose owner stopped writing.
        if !self.touch_lease().await {
            return Err(StepError::LostClaim);
        }
        let from = self.row.state;
        let message = match (message, input) {
            (
                None,
                TaskInput::Cancel { deadline: false } | TaskInput::CancelDone { deadline: false },
            ) => self.cancel_message().await?,
            (
                None,
                TaskInput::Cancel { deadline: true } | TaskInput::CancelDone { deadline: true },
            ) => Some(tasks::deadline_message(
                self.row.deadline,
                self.row.created_at,
            )),
            (message, _) => message,
        };
        // What the agent or the gateway said may name a key; the stored
        // message never does (§9.1).
        let message = message.map(|message| crate::redact::failure_message(&message));
        let (to, mut reason) = next_state(from, input)
            .map_err(|_| StepError::Failed(format!("illegal {input:?} from {from}")))?;
        // A failing grade rides the agent-failure edge, which names
        // `agent_error`; the outcome's own reason replaces it (§6.4, §8.6).
        // Likewise, missing/corrupt staged inputs report `availability_hold`.
        if matches!(
            patch.failure_reason,
            Some(FailureReason::Outcome | FailureReason::AvailabilityHold)
        ) {
            reason = patch.failure_reason;
        }
        patch.failure_reason = reason;
        patch.ended = to.is_terminal();
        let mut event = self.events.state(to, reason);
        if let Some(message) = message {
            event.data["message"] = Value::String(message.clone());
            if to.is_terminal() {
                patch.failure_message = Some(message);
            }
        }
        // A session turn names itself on every state event, the same way
        // the queued event does (§11a.7). A one-shot task has neither.
        if let Some(turn) = self.row.turn {
            event.data["turn"] = Value::from(turn);
            event.data["parentTurn"] = match self.row.parent_turn {
                Some(parent) => Value::from(parent),
                None => Value::Null,
            };
        }
        let subject = self.events.state_subject();
        let task = self.task_id()?;
        let mut tx = self
            .deps
            .store
            .engine_tx()
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        let applied =
            tasks::transition(&mut tx, &task, from, to, reason, patch, event, &subject).await;
        let transitioned = match applied {
            Ok(transitioned) => transitioned,
            Err(StoreError::StaleState) => {
                drop(tx);
                return Err(self.superseded(&task, input).await);
            }
            Err(err) => return Err(StepError::Failed(err.to_string())),
        };
        // The update locked the row, so this is the claim it was written under.
        if transitioned.task.lease_owner.as_deref() != Some(self.owner.as_str()) {
            tx.rollback().await.ok();
            return Err(StepError::LostClaim);
        }
        tx.commit()
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        // Logged at the commit: settling the task deletes the run, which is
        // what tells its runner that the reason is stored.
        if input == TaskInput::PodGone
            && let Some(why) = &self.interruption
        {
            crate::interruption::log_stored(&task, why);
        }
        let admitted = transitioned.admitted_calls;
        self.row = transitioned.task;
        // The calls the cascade flagged while still admitted end now, before any
        // of them launches (§8.5).
        crate::completion::settle_admitted_calls(&self.deps, &admitted).await;
        if to.is_terminal() {
            // The lease dies with the task: adoption must never read a terminal
            // row back as live work, and the supervisor's own renewal task
            // abdicates on the cleared owner. The expiry is pushed just past
            // now so a scan that already read the row sees it as expired.
            self.clear_lease().await;
            // Settlement includes the archive's HTTP stack. Isolate its
            // large future from the nested supervision/state-transition path.
            Box::pin(crate::completion::finish_task(&self.deps, &self.row)).await;
        }
        Ok(())
    }

    /// The row moved under this supervisor while `input` was being applied.
    ///
    /// A caller may end a task that has not launched yet straight in
    /// `canceled` (§8.1) while this supervisor is minting grants or starting
    /// the instance. The writer that ended the task already settled it —
    /// ledger, archive and metrics, exactly once — so this supervisor only
    /// releases what it may have created since: the grants are revoked and
    /// the instance finished again (both idempotent), and supervision ends on
    /// the state the row reached.
    async fn superseded(&mut self, task: &TaskId, input: TaskInput) -> StepError {
        let Some(row) = crate::completion::load_row(&self.deps, task).await else {
            return StepError::Failed(format!("task {task} could not be reread"));
        };
        if !row.state.is_terminal() {
            return StepError::Failed(format!("{input:?} raced a transition to {}", row.state));
        }
        warn!(%task, state = %row.state, "the task ended under its supervisor");
        self.row = row;
        crate::completion::release_superseded(&self.deps, &self.row).await;
        StepError::Superseded(self.row.state)
    }

    /// Mints the task's grants (§9.1).
    ///
    /// The task token carries the delegation chain the row stores (§7.3): the
    /// chain a `Task` principal extended when this task was created. The
    /// broker records each credential as it mints it, outside any
    /// transaction here, so a later failure cannot hide a live key.
    async fn mint_grants_set(&self) -> Result<daimyo_broker::MintedSet, StepError> {
        self.confirm_claim().await?;
        let mut context = self.mint_context();
        let (grant_state, accounting) = {
            let mut conn = self.deps.store.engine_conn().await.map_err(|err| {
                StepError::Failed(format!("opening connection to read grant state: {err}"))
            })?;
            daimyo_config::egress::check_placement(
                &mut conn,
                &self.row.org_id,
                &self.row.agent,
                &self.row.revision,
                &self.compiled,
            )
            .await
            .map_err(StepError::Failed)?;
            let gs = daimyo_store::grant_state::get_task(&mut conn, &self.meta.id)
                .await
                .map_err(|err| StepError::Failed(format!("reading task grant state: {err}")))?;
            let acct = daimyo_store::budgets::get_task_accounting(&mut conn, &self.meta.id)
                .await
                .map_err(|err| StepError::Failed(format!("reading task accounting: {err}")))?;
            (gs, acct)
        };
        if grant_state
            .as_ref()
            .is_some_and(|state| state.grant_revoked_epoch.is_some())
        {
            return Err(StepError::Failed(
                "task grants have been revoked; refusing to mint credentials".to_owned(),
            ));
        }
        let effective_grants = grant_state.and_then(|state| state.effective_grants);
        let grants = effective_grants
            .as_deref()
            .unwrap_or(self.compiled.grants.as_slice());
        let has_model_grant = grants.iter().any(|g| g.model.is_some());
        let budget_mint = if has_model_grant
            && let Some(budget_id) = accounting.as_ref().and_then(|a| a.budget_id.as_deref())
        {
            let mut conn = self.deps.store.engine_conn().await.map_err(|err| {
                StepError::Failed(format!("opening connection to read budget: {err}"))
            })?;
            let info = crate::budgets::active_mint_info(
                &mut conn,
                &self.meta.org,
                budget_id,
                &self.meta.id,
            )
            .await
            .map_err(|problem| {
                StepError::Failed(
                    problem
                        .detail
                        .unwrap_or_else(|| "bound budget is unavailable or exhausted".to_owned()),
                )
            })?;
            context.shared_user = Some(crate::budgets::shared_user_for_mint(&info));
            context.model_budget_cap_usd = Some(daimyo_types::budget::microusd_to_usd_f64(
                info.turn_cap_microusd,
            ));
            Some(info)
        } else {
            None
        };
        let operation = self.context_operation();
        let act = row_act(&self.row)?;
        let broker = self.deps.broker.clone();
        let minted = if grants.iter().any(|grant| grant.kubernetes.is_some()) {
            let binding = self
                .deps
                .backend
                .prepare_grants(&self.launch_target())
                .await
                .map_err(|err| StepError::Failed(format!("reserving grants Secret: {err}")))?;
            broker
                .mint_set_for_secret(
                    &self.deps.store,
                    &context,
                    Some(self.row.principal.as_str()),
                    grants,
                    &operation,
                    act,
                    &binding,
                )
                .await
        } else {
            broker
                .mint_set(
                    &self.deps.store,
                    &context,
                    Some(self.row.principal.as_str()),
                    grants,
                    &operation,
                    act,
                )
                .await
        }
        .map_err(|err| StepError::Failed(format!("minting grants: {err}")))?;
        if let Some(info) = &budget_mint {
            let mut conn = self.deps.store.engine_conn().await.map_err(|err| {
                StepError::Failed(format!(
                    "opening connection to record task budget keys: {err}"
                ))
            })?;
            let issued = daimyo_store::grants::list_unrevoked_for(&mut conn, &context.workload)
                .await
                .map_err(|err| StepError::Failed(format!("listing task model keys: {err}")))?;
            for row in issued {
                if row.kind == "model"
                    && let Some(key_id) = row.external_ref.as_deref()
                {
                    daimyo_store::budgets::record_task_key(
                        &mut conn,
                        key_id,
                        self.meta.org.as_str(),
                        &info.budget_id,
                        &self.meta.id,
                        info.period_start,
                        &info.litellm_user_id,
                    )
                    .await
                    .map_err(|err| {
                        StepError::Failed(format!("recording task budget key: {err}"))
                    })?;
                }
            }
        }
        // A resumed task retains old model keys until terminal settlement can
        // read their provisional spend; deleting them here loses that spend.
        if self.row.backend_handle.is_none() {
            // An unlaunched task cannot recover its old grants file.
            let mut conn = self.deps.store.engine_conn().await.map_err(|err| {
                StepError::Failed(format!(
                    "opening connection to revoke superseded grants: {err}"
                ))
            })?;
            broker
                .revoke_older(&mut conn, &context.workload, &minted.id)
                .await
                .map_err(|err| StepError::Failed(format!("revoking superseded grants: {err}")))?;
        }
        Ok(minted)
    }

    async fn revoke_minted_set(&self, set_id: &str) {
        let workload = Workload::Task(self.meta.id.clone());
        match self.deps.store.engine_conn().await {
            Ok(mut conn) => {
                if let Err(err) = self
                    .deps
                    .broker
                    .revoke_set(&mut conn, &workload, set_id)
                    .await
                {
                    warn!(
                        task = %self.meta.id,
                        error = %err,
                        "revoking grants after parallel launch preparation failure failed"
                    );
                }
            }
            Err(err) => {
                warn!(
                    task = %self.meta.id,
                    error = %err,
                    "opening connection to revoke grants after preparation failure failed"
                );
            }
        }
    }

    /// The task context the agent and the broker see, built from the
    /// immutable identity metadata and the current `self.row.deadline`.
    fn task_context(&self) -> TaskContext {
        TaskContext {
            id: self.meta.id.clone(),
            org: self.meta.org.clone(),
            project: self.meta.project.clone(),
            agent: self.meta.agent.clone(),
            revision: self.meta.revision.clone(),
            config_version: self.meta.config_version,
            deadline: self.row.deadline,
            trigger: self.meta.trigger.clone(),
            session: None,
            resume: None,
            model: self.meta.model.clone(),
            reasoning_effort: self.meta.reasoning_effort.clone(),
            attribution: std::collections::BTreeMap::new(),
        }
    }

    /// The mint's identity and metadata: this supervisor's one-shot task.
    fn mint_context(&self) -> MintContext {
        let meta = &self.meta;
        let operation: Option<daimyo_types::ids::OperationName> = self.row.operation.parse().ok();
        let effective_model = operation.as_ref().and_then(|op| {
            self.compiled
                .effective_harness_model(op, meta.model.as_deref())
        });
        let narrowed_models = operation.as_ref().and_then(|op| {
            self.compiled
                .harness_narrowed_models(op, meta.model.as_deref())
        });
        let model_fallbacks = self
            .compiled
            .harness_model_fallbacks(operation.as_ref(), meta.model.as_deref());
        MintContext {
            trust: self.compiled.trust,
            workload: Workload::Task(meta.id.clone()),
            org: meta.org.clone(),
            project: meta.project.clone(),
            agent: meta.agent.clone(),
            revision: meta.revision.clone(),
            deadline: self.row.deadline,
            trigger: meta.trigger.clone(),
            session: None,
            effective_model,
            narrowed_models,
            model_fallbacks,
            swarm: None,
            model_budget_cap_usd: None,
            shared_user: None,
        }
    }

    /// Persists the backend handle before the launch is acknowledged (§8.3).
    /// Atomically checks `grant_revoked_epoch IS NULL` under a `FOR UPDATE` row
    /// lock and persists `backend_handle` inside the same transaction (R3 G2).
    /// Returns `Ok(false)` without persisting if grants were revoked concurrently.
    async fn persist_handle_if_not_revoked(&mut self, handle: &Handle) -> Result<bool, StepError> {
        let value = handle.0.clone();
        let task = self.task_id()?;
        let mut tx = self.claimed_tx().await?;
        let gs = daimyo_store::grant_state::get_task_for_update(&mut tx, &task)
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        if gs.is_none_or(|s| s.grant_revoked_epoch.is_some()) {
            return Ok(false);
        }
        tasks::set_backend_handle(&mut tx, &task, &value)
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        tx.commit()
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        self.row.backend_handle = Some(handle.0.clone());
        Ok(true)
    }

    async fn abort_revoked_launch(
        &mut self,
        handle: &Handle,
        minted_id: &str,
        workload: Workload,
    ) -> Result<SuperviseOutcome, StepError> {
        self.confirm_claim().await?;
        let empty = daimyo_types::grants::GrantsFile::revoked(workload);
        let replace_res = self.deps.backend.replace_grants(handle, &empty).await;
        let finish_res = self.deps.backend.finish(handle).await;
        self.revoke_minted_set(minted_id).await;
        // Honor teardown errors: only mark drained if fencing OR pod
        // deletion succeeded (or the pod already vanished, R2 §2.3).
        let fence_confirmed = matches!(
            replace_res,
            Ok(()) | Err(daimyo_launcher::LaunchError::PodVanished(_))
        ) || matches!(
            finish_res,
            Ok(()) | Err(daimyo_launcher::LaunchError::PodVanished(_))
        );
        if fence_confirmed {
            self.mark_drained().await?;
        } else {
            // Pod is still alive and unfenced: persist its handle so the
            // background grant-revocation reconciler keeps retrying fence/teardown
            // instead of treating the terminal task as drained (R2 §2.3, R3 G2).
            let _ = self.persist_handle(handle).await;
        }
        self.fail_start("task grants were revoked during launch")
            .await
    }

    /// Records that nothing holds the task's revoked grants any more.
    ///
    /// Only the claim that saw its own pod gone may say so: the reconciler
    /// stops fencing a drained task, and a newer claim's pod may be running.
    /// A store that does not answer leaves the task `revoking`, so the
    /// reconciler goes on.
    async fn mark_drained(&self) -> Result<(), StepError> {
        let mut tx = match self.claimed_tx().await {
            Ok(tx) => tx,
            Err(StepError::Failed(detail)) => {
                warn!(task_id = %self.row.id, error = %detail, "the drained grants could not be recorded");
                return Ok(());
            }
            Err(lost) => return Err(lost),
        };
        let marked = daimyo_store::grant_state::mark_task_drained(&mut tx, &self.meta.id).await;
        let saved = match marked {
            Ok(_) => tx.commit().await.map_err(StoreError::from),
            Err(err) => Err(err),
        };
        if let Err(err) = saved {
            warn!(task_id = %self.row.id, error = %err, "the drained grants could not be recorded");
        }
        Ok(())
    }

    async fn persist_handle(&mut self, handle: &Handle) -> Result<(), StepError> {
        let value = handle.0.clone();
        let task = self.task_id()?;
        let mut tx = self.claimed_tx().await?;
        tasks::set_backend_handle(&mut tx, &task, &value)
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        tx.commit()
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        self.row.backend_handle = Some(handle.0.clone());
        Ok(())
    }

    /// Persists the agent-side task id before the task reaches `running` (§8.5).
    /// Also removes any `durable_resume_pending` marker from `backend_handle`
    /// so a later real loss of the replacement spends a resume (§8.7).
    async fn set_a2a_task_id(&mut self, a2a_task_id: &str) -> Result<(), StepError> {
        let task = self.task_id()?;
        let a2a_task_id = daimyo_store::jsonb::text(a2a_task_id);
        let mut tx = self.claimed_tx().await?;
        let updated_handle: Option<Value> = sqlx::query_scalar(
            "UPDATE tasks \
             SET a2a_task_id = $2, \
                 backend_handle = backend_handle - 'durable_resume_pending', \
                 updated_at = now() \
             WHERE id = $1 \
             RETURNING backend_handle",
        )
        .bind(task.as_str())
        .bind(a2a_task_id.as_ref())
        .fetch_one(&mut *tx)
        .await
        .map_err(|err| StepError::Failed(err.to_string()))?;
        tx.commit()
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        self.row.a2a_task_id = Some(a2a_task_id.into_owned());
        self.row.backend_handle = updated_handle;
        Ok(())
    }

    /// Whether a caller asked for cancellation.
    async fn cancel_requested(&self) -> Result<bool, StepError> {
        let task = self.task_id()?;
        let mut tx = self
            .deps
            .store
            .engine_tx()
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        let requested = tasks::cancel_requested(&mut tx, &task)
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        tx.commit()
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        Ok(requested)
    }

    /// Why the cancel was requested, when a parent's end requested it (§8.5).
    async fn cancel_message(&self) -> Result<Option<String>, StepError> {
        let task = self.task_id()?;
        let mut tx = self
            .deps
            .store
            .engine_tx()
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        let message = tasks::cancel_message(&mut tx, &task)
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        tx.commit()
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        Ok(message)
    }

    /// Runs one launch step while renewing the lease.
    ///
    /// A step that outlasts the lease would let the claim loop hand the task to
    /// a second supervisor, and both would launch it. The step always runs to
    /// its end, so credentials it mints can still be revoked; the caller then
    /// confirms the claim.
    ///
    /// Both are polled all the time: a step that stood still with a database
    /// connection while its renewal waited for one could empty the pool.
    async fn holding_lease<T>(&self, step: impl Future<Output = T>) -> T {
        let renewing = async {
            let mut heartbeat = tokio::time::interval(self.deps.cfg.lease_renew);
            heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                heartbeat.tick().await;
                self.touch_lease().await;
            }
        };
        tokio::select! {
            done = step => done,
            never = renewing => never,
        }
    }

    /// Runs a step that uses the store itself, renewing the lease beside it,
    /// and drops it as soon as a renewal is refused.
    ///
    /// Both are polled all the time: a step that stood still with the task's
    /// row locked, or with the pool's last connection, would keep the renewal
    /// it stands still for from ever ending.
    async fn beside_claim<T>(&self, step: impl Future<Output = T>) -> Result<T, StepError> {
        let lost = async {
            let mut heartbeat = tokio::time::interval(self.deps.cfg.lease_renew);
            heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                heartbeat.tick().await;
                if !self.touch_lease().await {
                    return;
                }
            }
        };
        tokio::select! {
            biased;
            () = lost => Err(StepError::LostClaim),
            done = step => Ok(done),
        }
    }

    /// Runs a step that must not outlive the claim: it is dropped as soon as a
    /// renewal is refused.
    ///
    /// The step stands still during each renewal, and for as long as the store
    /// has not answered for a whole lease: another claim may have been made by
    /// then, and its instance has the same name as this one's. So the step must
    /// not use the store; one that does goes through [`Self::beside_claim`].
    async fn while_claimed<T>(&self, step: impl Future<Output = T>) -> Result<T, StepError> {
        tokio::pin!(step);
        self.claimed_until(step).await
    }

    /// [`Self::while_claimed`] for a step the caller keeps when the claim is
    /// lost.
    async fn claimed_until<T>(
        &self,
        mut step: std::pin::Pin<&mut impl Future<Output = T>>,
    ) -> Result<T, StepError> {
        let mut confirmed = tokio::time::Instant::now();
        self.confirm_claim().await?;
        let mut heartbeat = tokio::time::interval(self.deps.cfg.lease_renew);
        heartbeat.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        heartbeat.reset();
        loop {
            tokio::select! {
                biased;
                _ = heartbeat.tick() => loop {
                    let asked = tokio::time::Instant::now();
                    match self.renew().await {
                        Ok(true) => {
                            confirmed = asked;
                            break;
                        }
                        Ok(false) => return Err(StepError::LostClaim),
                        Err(err) if confirmed.elapsed() >= self.deps.cfg.lease_ttl => {
                            warn!(task_id = %self.row.id, error = %err, "the lease may have run out; waiting for the store");
                            tokio::time::sleep(self.deps.cfg.lease_renew).await;
                        }
                        Err(_) => break,
                    }
                },
                done = &mut step => return Ok(done),
            }
        }
    }

    /// Whether the task is over, so that no claim will ever follow.
    async fn ended(&self) -> bool {
        match self.task_id() {
            Ok(task) => crate::completion::load_row(&self.deps, &task)
                .await
                .is_some_and(|row| row.state.is_terminal()),
            Err(_) => false,
        }
    }

    /// Removes an instance no row records when `err` is the end of its task.
    async fn finish_if_ended(&self, handle: &Handle, err: StepError) -> StepError {
        if matches!(err, StepError::LostClaim) && self.ended().await {
            self.finish_ended(handle).await;
        }
        err
    }

    /// Removes an instance that came up after its task had ended.
    async fn finish_ended(&self, handle: &Handle) {
        if let Err(err) = self.deps.backend.finish(handle).await {
            warn!(task_id = %self.row.id, error = %err, "the ended task's instance could not be finished; the sweep reaps it");
        }
    }

    /// Whether the task's instance was recorded after its row was loaded; the
    /// row then says so too.
    async fn recorded_meanwhile(&mut self) -> Result<bool, StepError> {
        let task = self.task_id()?;
        let failed = |err: StoreError| StepError::Failed(err.to_string());
        let mut tx = self.claimed_tx().await?;
        let row = tasks::get(&mut tx, &task).await.map_err(failed)?;
        tx.commit()
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        match row {
            Some(row) if row.backend_handle.is_some() => {
                self.row = row;
                Ok(true)
            }
            _ => Ok(false),
        }
    }

    /// Renews the lease and fails unless the store says it is still this
    /// claim's: the check before anything the store cannot fence, such as a
    /// pod. Nobody else can claim the task for a whole lease from here.
    async fn confirm_claim(&self) -> Result<(), StepError> {
        match self.renew().await {
            Ok(true) => Ok(()),
            Ok(false) => Err(StepError::LostClaim),
            Err(err) => Err(StepError::Failed(err.to_string())),
        }
    }

    /// A transaction that holds the claim: every write a supervisor makes to
    /// its task goes through one, or through [`Self::transition`].
    async fn claimed_tx(&self) -> Result<sqlx::Transaction<'_, sqlx::Postgres>, StepError> {
        let task = self.task_id()?;
        let failed = |err: StoreError| StepError::Failed(err.to_string());
        let mut tx = self.deps.store.engine_tx().await.map_err(failed)?;
        if tasks::hold_claim(&mut tx, &task, &self.owner)
            .await
            .map_err(failed)?
        {
            Ok(tx)
        } else {
            tx.rollback().await.ok();
            Err(StepError::LostClaim)
        }
    }

    /// Extends the lease by its TTL; `false` when it is not this claim's.
    async fn renew(&self) -> Result<bool, StoreError> {
        let Ok(task) = self.task_id() else {
            return Ok(false);
        };
        let expires = Utc::now() + chrono_duration(self.deps.cfg.lease_ttl);
        let mut tx = self.deps.store.engine_tx().await?;
        let held = tasks::renew_lease(&mut tx, &task, &self.owner, expires).await?;
        tx.commit().await?;
        Ok(held)
    }

    /// Extends the task's lease while this supervisor owns it.
    ///
    /// `false` means the claim is gone — a newer claim, a release, or a
    /// terminal clear — so the caller must stop. A store that cannot answer
    /// counts as held: one failed read must not hand the task to another
    /// replica while this one still runs it.
    async fn touch_lease(&self) -> bool {
        let Ok(task) = self.task_id() else {
            return true;
        };
        let held = self.renew().await.unwrap_or(true);
        if held
            && self.row.state == TaskState::Running
            && let Some(handle) = self.row.backend_handle.clone().map(Handle)
            && let Err(err) = self
                .deps
                .refresh_tool_policies(&handle, &self.mint_context())
                .await
        {
            warn!(task_id = %task, error = %err, "refreshing the task's tool policies failed");
        }
        held
    }

    /// Clears the lease by owner, so the row can never read as supervised
    /// again and the renewal task observes the abdication on its next tick.
    async fn clear_lease(&self) {
        // Terminal rows carry no lease: adoption scans only non-terminal
        // states, so clearing by the claimed owner can never strand the task,
        // and the supervisor's own renewal task abdicates on the next tick.
        let Ok(task) = self.task_id() else { return };
        let Ok(mut tx) = self.deps.store.engine_tx().await else {
            return;
        };
        let _ = tasks::release_lease(&mut tx, &task, &self.owner).await;
        let _ = tx.commit().await;
    }

    /// Drops the lease so another replica adopts the task on shutdown.
    async fn release_lease(&self) {
        // The lease this supervisor claimed dies here: the row keeps the
        // latest expiry any replica wrote, and clearing by the claimed owner
        // lets the next replica's adoption scan see an unleased task instead
        // of a live one it must leave alone.
        let Ok(task) = self.task_id() else { return };
        let Ok(mut tx) = self.deps.store.engine_tx().await else {
            return;
        };
        let _ = tasks::release_lease(&mut tx, &task, &self.owner).await;
        let _ = tx.commit().await;
    }

    /// The operation this task executes.
    fn context_operation(&self) -> daimyo_types::ids::OperationName {
        // The row's operation is validated when the task is admitted.
        self.row.operation.parse().expect("operation name is valid")
    }

    /// A future that completes at the task's deadline.
    fn sleep_until_deadline(&self) -> tokio::time::Sleep {
        let now = Utc::now();
        let left = (self.row.deadline - now).to_std().unwrap_or(Duration::ZERO);
        tokio::time::sleep(left)
    }

    /// Whether the deadline has passed.
    fn past_deadline(&self) -> bool {
        Utc::now() >= self.row.deadline
    }

    /// The message the agent receives (§13.2).
    fn message(&self) -> TaskMessage {
        let mut task = self.task_context();
        task.resume = self.resume.clone();
        TaskMessage {
            operation: self.context_operation(),
            input: self.row.input.clone(),
            task,
        }
    }

    /// The task id, parsed from the row.
    fn task_id(&self) -> Result<TaskId, StepError> {
        self.row
            .id
            .parse()
            .map_err(|err: daimyo_types::ids::IdError| StepError::Failed(err.to_string()))
    }

    /// Whether `result` satisfies the operation's output schema.
    fn result_valid(&self, result: &Value) -> bool {
        let operation = self.context_operation();
        let Some(operation) = self
            .compiled
            .operations
            .iter()
            .find(|op| op.name == operation)
        else {
            return false;
        };
        jsonschema::validate(&operation.output_schema, result).is_ok()
    }

    /// The message of a result that breaks the output schema (§8.6).
    fn schema_failure(&self, result: &Value) -> Option<String> {
        let operation = self.context_operation();
        let operation = self
            .compiled
            .operations
            .iter()
            .find(|op| op.name == operation)?;
        crate::completion::schema_failure(&operation.output_schema, result)
    }
    fn launch_target(&self) -> LaunchTarget {
        LaunchTarget {
            workload: Workload::Task(self.meta.id.clone()),
            org: self.meta.org.clone(),
            project: self.meta.project.clone(),
            agent: self.meta.agent.clone(),
        }
    }

    /// The launch spec for this task.
    fn launch_spec(&self, grants: GrantsFile, memory: crate::memory::ResolvedMounts) -> LaunchSpec {
        // The sidecar journals through a read-only workspace mount; a pod
        // with a journal sink always gets it (§8.7).
        let journalled = grants.journal.is_some();
        let context = self.task_context();
        let mut env = agent_env(&context, &grants, &memory.pod, &self.trace);
        mounts_env(&mut env, &self.compiled.mounts);
        let grants = match memory.sync {
            Some(sync) => grants.with_memory(sync),
            None => grants,
        };
        let grants = if grants.sandboxes.is_empty()
            && !self.compiled.sandboxes.is_empty()
            && self.compiled.trust != daimyo_types::crd::AgentTrust::External
        {
            grants.with_sandboxes(self.compiled.sandboxes.clone())
        } else {
            grants
        };
        LaunchSpec {
            runtime: launch_runtime(&self.compiled),
            target: self.launch_target(),
            image: self.compiled.image.clone(),
            resources: self.compiled.resources.clone(),
            env,
            grants,
            config_bundle: self.compiled.config_contents.clone(),
            deadline: self.row.deadline,
            sidecar_image: self.deps.cfg.sidecar_image.clone(),
            namespace: daimyo_types::crd::tasks_namespace(&self.meta.org),
            restore: None,
            journal_restore: None,
            files: None,
            memory_fetch: None,
            workspace_readonly_in_sidecar: journalled,
            readonly_input_slots: crate::files::file_set_slots(&self.row.files),
            mounts: self.compiled.mounts.clone(),
            workspace: daimyo_launcher::WorkspaceVolume::EmptyDir,
            cache_affinity: self.cache_affinity.clone(),
        }
    }
}

/// Names the claims mounted under `/mnt` in the agent's environment as
/// `DAIMYO_MOUNTS` (§11c.4, §13.3); no variable when there are none.
pub(crate) fn mounts_env(
    vars: &mut BTreeMap<String, String>,
    mounts: &[daimyo_types::mounts::AgentMount],
) {
    if let Some(mounts) = daimyo_types::mounts::mounts_json(mounts) {
        vars.insert(env::MOUNTS.to_owned(), mounts);
    }
}

/// Where a revision's launches run: the molecule runner pool for a molecule
/// harness, a pod for everything else (SPEC-0003).
pub(crate) fn launch_runtime(compiled: &CompiledRevision) -> daimyo_launcher::Runtime {
    if compiled.harness.is_some_and(|kind| kind.is_molecule()) {
        daimyo_launcher::Runtime::Molecule
    } else {
        daimyo_launcher::Runtime::Pod
    }
}

/// Abstraction over workflow-step lookup so workflow cache-affinity resolution
/// can be unit tested without a database.
trait WorkflowStepLookup {
    async fn workflow_run_id(&mut self, task_id: &str) -> Option<String>;
}

impl WorkflowStepLookup for PgConnection {
    async fn workflow_run_id(&mut self, task_id: &str) -> Option<String> {
        match daimyo_store::workflow_steps::find_by_task(self, task_id).await {
            Ok(Some(step)) => Some(step.workflow_run_id),
            Ok(None) => None,
            Err(err) => {
                warn!(task_id = %task_id, error = %err, "failed to look up workflow run for cache affinity");
                None
            }
        }
    }
}

/// Resolves the owning workflow run id as `cache_affinity` for workflow-spawned
/// tasks so every step in a run shares provider-level `prompt_cache_key` /
/// affinity headers.
///
/// Prefers `trigger.workflow_run_id` (persisted atomically in `tasks.trigger`
/// at admission, avoiding any race with `workflow_steps` insertion), falling
/// back to `workflow_steps::find_by_task` only for pre-deploy tasks.
/// Note: Moira currently pins routing by `principal + session`, so sibling
/// tasks carrying distinct task principals do not yet share a Moira routing pin.
async fn resolve_workflow_cache_affinity<L: WorkflowStepLookup + ?Sized>(
    lookup: &mut L,
    task: &TaskId,
    trigger: &TriggerInfo,
) -> Option<String> {
    if trigger.kind != daimyo_types::task::TriggerKind::Workflow {
        return None;
    }
    if let Some(run_id) = trigger
        .workflow_run_id
        .as_deref()
        .filter(|id| !id.trim().is_empty())
    {
        return Some(run_id.to_owned());
    }
    lookup
        .workflow_run_id(task.as_str())
        .await
        .filter(|id| !id.trim().is_empty())
}

/// Loads and parses the revision a task pins.
async fn load_compiled(
    conn: &mut PgConnection,
    row: &tasks::TaskRow,
) -> Result<CompiledRevision, String> {
    let stored = revisions::get(conn, &row.org_id, &row.agent, &row.revision)
        .await
        .map_err(|err| err.to_string())?
        .ok_or_else(|| format!("revision {} of {} is gone", row.revision, row.agent))?;
    serde_json::from_value(stored.compiled).map_err(|err| err.to_string())
}

/// The immutable task metadata loaded once for a one-shot task.
fn task_meta(row: &tasks::TaskRow, config_version: u32) -> Result<TaskMeta, String> {
    Ok(TaskMeta {
        id: row.task_id().map_err(|err| err.to_string())?,
        org: row.org().map_err(|err| err.to_string())?,
        project: parse_id(row.project.as_str())?,
        agent: parse_id(row.agent.as_str())?,
        revision: parse_id(row.revision.as_str())?,
        config_version,
        trigger: serde_json::from_value(row.trigger.clone()).map_err(|err| err.to_string())?,
        model: row.model.clone(),
        reasoning_effort: row.reasoning_effort.clone(),
    })
}
/// The delegation chain minted into the task token (§7.3).
///
/// A task acts for whoever started it, so the creator heads the chain the
/// row stored; the file read rule (§11c.2) walks it to the ultimate caller.
/// A malformed stored chain fails supervision like any other unreadable row
/// invariant.
fn row_act(row: &tasks::TaskRow) -> Result<Option<daimyo_types::principal::Actor>, StepError> {
    let stored: Option<daimyo_types::principal::Actor> = row
        .act
        .clone()
        .map(|act| serde_json::from_value(act).map_err(|err| StepError::Failed(err.to_string())))
        .transpose()?;
    // A task creator's stored chain already heads with that creator's `sub`
    // (`act_chain` names the acting principal first), so it is kept as it is;
    // a user or service creator stores no chain, and is named here so the
    // token always carries the caller the file rules walk to (§11c.2).
    Ok(Some(match stored {
        Some(actor) if actor.sub == row.principal => actor,
        Some(actor) => daimyo_types::principal::Actor::new(row.principal.clone(), Some(actor)),
        None => daimyo_types::principal::Actor::new(row.principal.clone(), None),
    }))
}

/// Parses one identifier stored on the task row.
fn parse_id<T>(value: &str) -> Result<T, String>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    T::from_str(value).map_err(|err: T::Err| err.to_string())
}

/// The non-secret environment the agent container receives (§13.3).
fn agent_env(
    context: &TaskContext,
    grants: &GrantsFile,
    memory: &[daimyo_types::memory::PodMount],
    trace: &crate::TraceContext,
) -> BTreeMap<String, String> {
    let mut vars = BTreeMap::new();
    vars.insert(env::TASK_ID.to_owned(), context.id.to_string());
    vars.insert(
        env::MODEL_BASE_URL.to_owned(),
        format!("http://127.0.0.1:{}/v1", ports::MODEL),
    );
    vars.insert(
        env::GIT_BASE_URL.to_owned(),
        format!("http://127.0.0.1:{}", ports::GIT),
    );
    vars.insert(
        env::API_URL.to_owned(),
        format!("http://127.0.0.1:{}", ports::API),
    );
    vars.insert(env::WORKSPACE.to_owned(), "/workspace".to_owned());
    vars.insert(env::CONFIG.to_owned(), "/run/config/bundle.json".to_owned());
    // The task's root span (§15.4), the same on every launch and adoption.
    vars.insert(env::TRACEPARENT.to_owned(), trace.traceparent());
    // The task's local MCP endpoints (§9.1, §13.3).
    let mut names: Vec<&str> = grants
        .grants
        .iter()
        .filter_map(|grant| match grant {
            IssuedGrant::Mcp { name, .. } => Some(name.as_str()),
            _ => None,
        })
        .chain((!grants.calls.is_empty()).then_some("agents"))
        .collect();
    // Every task gets ask_user, and memory_search when it has memory mounts.
    // The memory agents get neither: they mount no store, and nobody is
    // there to answer one, so a dreamer that asks has failed its dream. Told
    // not to ask, two of 120 observers on 2026-11-24 still did.
    if !daimyo_config::is_memory_agent(context.agent.as_str()) {
        names.push(daimyo_types::contract::BUILTIN_MCP_SERVER);
    }
    if let Some(servers) = env::mcp_servers_json(&names) {
        vars.insert(env::MCP_SERVERS.to_owned(), servers);
    }
    if let Some(mounts) = daimyo_types::memory::pod_mounts_json(memory) {
        vars.insert(env::MEMORY.to_owned(), mounts);
    }
    // One local reverse-proxy URL per `http` grant (§9.1, §13.3).
    vars.extend(env::http_grant_vars(&grants.grants));
    // An `s3` grant points the AWS SDK at the sidecar (§9.1). The
    // credentials are dummies the sidecar strips; the real key stays server-side.
    if grants
        .grants
        .iter()
        .any(|grant| matches!(grant, IssuedGrant::S3 { .. }))
    {
        let region = grants.grants.iter().find_map(|grant| match grant {
            IssuedGrant::S3 { region, .. } => Some(region.clone()),
            _ => None,
        });
        vars.insert(
            env::AWS_ENDPOINT_URL.to_owned(),
            format!("http://127.0.0.1:{}", ports::S3),
        );
        vars.insert(
            env::AWS_ACCESS_KEY_ID.to_owned(),
            env::S3_DUMMY_KEY.to_owned(),
        );
        vars.insert(
            env::AWS_SECRET_ACCESS_KEY.to_owned(),
            env::S3_DUMMY_SECRET.to_owned(),
        );
        if let Some(region) = region {
            vars.insert(env::AWS_REGION.to_owned(), region);
        }
    }
    if grants.journal.is_some() {
        vars.insert(env::JOURNAL.to_owned(), "1".to_owned());
    }
    vars
}

fn chrono_duration(duration: Duration) -> chrono::Duration {
    chrono::Duration::from_std(duration).unwrap_or(chrono::Duration::MAX)
}

/// How starting the backend instance ended.
enum Launch {
    /// The instance is up: its handle and the agent's base URL.
    Started((Handle, url::Url)),
    /// Supervision ended before an instance started.
    Ended(SuperviseOutcome),
}

/// A step the supervisor could not complete.
enum StepError {
    /// The step failed for the reason given.
    Failed(String),
    /// Another writer moved the task to the terminal state given (§8.1).
    Superseded(TaskState),
    /// The lease is no longer this supervision's claim.
    LostClaim,
}

#[cfg(test)]
mod tests {
    use super::{
        RUNNER_BACKOFF_MAX, SEVER_BACKOFF_MAX, SEVER_UNRESPONSIVE, resume_backoff, sever_backoff,
        sever_unresponsive,
    };
    use daimyo_types::contract::TaskContext;
    use daimyo_types::grants::{GrantsFile, IssuedGrant, SecretString};
    use daimyo_types::ids::{AgentName, OrgName, ProjectName, RevisionId, TaskId};
    use daimyo_types::task::{TriggerInfo, TriggerKind};
    use daimyo_types::workload::Workload;
    use std::time::Duration;

    #[test]
    fn mounted_claims_are_named_in_the_agents_environment() {
        let mut vars = std::collections::BTreeMap::new();
        super::mounts_env(&mut vars, &[]);
        assert!(vars.is_empty(), "no mounts, no variable");
        let mounts: Vec<daimyo_types::mounts::AgentMount> =
            serde_json::from_value(serde_json::json!([
                {"name": "media", "claim": "media-library"},
                {"name": "exports", "claim": "agent-exports", "readOnly": false},
            ]))
            .unwrap();
        super::mounts_env(&mut vars, &mounts);
        assert_eq!(
            vars.get(daimyo_types::contract::env::MOUNTS)
                .map(String::as_str),
            Some(
                r#"[{"name":"media","path":"/mnt/media","readOnly":true},{"name":"exports","path":"/mnt/exports","readOnly":false}]"#
            )
        );
    }

    #[test]
    fn the_resume_backoff_doubles_from_one_second_to_its_cap() {
        assert_eq!(resume_backoff(0), Duration::from_secs(1));
        assert_eq!(resume_backoff(1), Duration::from_secs(1));
        assert_eq!(resume_backoff(2), Duration::from_secs(2));
        assert_eq!(resume_backoff(3), Duration::from_secs(4));
        assert_eq!(resume_backoff(7), Duration::from_secs(60));
        assert_eq!(resume_backoff(i32::MAX), Duration::from_secs(60));
    }

    /// The waits through the unresponsive bound cover about ten minutes, and
    /// the schedule saturates at its cap instead of overflowing (§8.5).
    #[test]
    fn the_sever_backoff_doubles_from_half_a_second_to_its_cap() {
        assert_eq!(
            sever_backoff(1, SEVER_BACKOFF_MAX),
            Duration::from_millis(500)
        );
        assert_eq!(sever_backoff(2, SEVER_BACKOFF_MAX), Duration::from_secs(1));
        assert_eq!(sever_backoff(3, SEVER_BACKOFF_MAX), Duration::from_secs(2));
        assert_eq!(sever_backoff(7, SEVER_BACKOFF_MAX), Duration::from_secs(30));
        assert_eq!(
            sever_backoff(u32::MAX, SEVER_BACKOFF_MAX),
            Duration::from_secs(30)
        );
        let window: Duration = (1..SEVER_UNRESPONSIVE)
            .map(|attempt| sever_backoff(attempt, SEVER_BACKOFF_MAX))
            .sum();
        // A molecule run reopens sooner and waits just as long in total.
        let molecule: Duration = (1..sever_unresponsive(RUNNER_BACKOFF_MAX))
            .map(|attempt| sever_backoff(attempt, RUNNER_BACKOFF_MAX))
            .sum();
        assert!(molecule >= window && molecule < window + RUNNER_BACKOFF_MAX);
        assert!(
            window >= Duration::from_secs(10 * 60) && window < Duration::from_secs(11 * 60),
            "the unresponsive window is about ten minutes, got {window:?}"
        );
    }

    /// Every `http` grant reaches the agent as `DAIMYO_HTTP_<GRANT>_URL`, the
    /// sidecar's local proxy for it (§13.3).
    #[test]
    fn the_agent_env_names_each_http_grant() {
        let task = TaskId::generate();
        let context = TaskContext {
            id: task.clone(),
            org: OrgName::new("seven30").unwrap(),
            project: ProjectName::new("marrow").unwrap(),
            agent: AgentName::new("marrow").unwrap(),
            revision: RevisionId::from_number(1).unwrap(),
            config_version: 1,
            deadline: chrono::Utc::now(),
            trigger: TriggerInfo {
                kind: TriggerKind::Api,
                by: "user:test".to_owned(),
                workflow_run_id: None,
            },
            session: None,
            resume: None,
            model: None,
            reasoning_effort: None,
            attribution: std::collections::BTreeMap::new(),
        };
        let grants = GrantsFile::new(
            Workload::Task(task),
            vec![IssuedGrant::Http {
                name: "gitlab-issues".into(),
                upstream: url::Url::parse("https://gitlab.home.shdr.ch/api/v4").unwrap(),
                path_prefixes: vec!["/projects".into()],
                credential: Some(daimyo_types::grants::GrantCredential {
                    header: "PRIVATE-TOKEN".into(),
                    token: SecretString::new("glpat-issues"),
                }),
                internal: false,
            }],
        );
        let env = super::agent_env(
            &context,
            &grants,
            &[],
            &crate::TraceContext::for_task(&context.id),
        );
        assert_eq!(
            env.get("DAIMYO_HTTP_GITLAB_ISSUES_URL").map(String::as_str),
            Some("http://127.0.0.1:15004/gitlab-issues")
        );
        assert!(
            !env.values().any(|value| value.contains("glpat")),
            "no secret in the env"
        );
        assert_eq!(
            env.get("DAIMYO_MCP_SERVERS").map(String::as_str),
            Some(r#"[{"name":"daimyo","url":"http://127.0.0.1:15006/daimyo/mcp"}]"#),
            "every task gets the built-in server, which serves ask_user"
        );
        let observer = TaskContext {
            agent: AgentName::new(daimyo_config::OBSERVER_AGENT).unwrap(),
            ..context.clone()
        };
        let env = super::agent_env(
            &observer,
            &grants,
            &[],
            &crate::TraceContext::for_task(&observer.id),
        );
        assert_eq!(
            env.get("DAIMYO_MCP_SERVERS"),
            None,
            "a memory agent is not offered ask_user: nobody answers a dream"
        );
        let mut grants = grants;
        grants.calls.push(daimyo_types::grants::GrantedCall {
            call: "worker.ask".into(),
            org: "seven30".into(),
            project: "marrow".into(),
            agent: "worker".into(),
            operation: "ask".into(),
            description: "Worker".into(),
            input_schema: daimyo_types::crd::HarnessSpec::ask_input_schema(),
            deadline: "2h".into(),
        });
        let env = super::agent_env(
            &context,
            &grants,
            &[],
            &crate::TraceContext::for_task(&context.id),
        );
        assert_eq!(
            env.get("DAIMYO_MCP_SERVERS").map(String::as_str),
            Some(
                r#"[{"name":"agents","url":"http://127.0.0.1:15006/agents/mcp"},{"name":"daimyo","url":"http://127.0.0.1:15006/daimyo/mcp"}]"#
            )
        );
    }

    #[tokio::test]
    async fn resolve_workflow_cache_affinity_uses_workflow_run_id_only_for_workflow_tasks() {
        use daimyo_types::task::TriggerKind;

        struct StubLookup {
            run_id: Option<String>,
            calls: usize,
        }

        impl super::WorkflowStepLookup for StubLookup {
            async fn workflow_run_id(&mut self, _task_id: &str) -> Option<String> {
                self.calls += 1;
                self.run_id.clone()
            }
        }

        let task = TaskId::generate();
        let api_trigger = TriggerInfo::new(TriggerKind::Api, "user:test");
        let mut api_lookup = StubLookup {
            run_id: Some("01JRUN".to_owned()),
            calls: 0,
        };
        assert_eq!(
            super::resolve_workflow_cache_affinity(&mut api_lookup, &task, &api_trigger).await,
            None
        );
        assert_eq!(
            api_lookup.calls, 0,
            "non-workflow tasks skip the step lookup"
        );

        let wf_direct =
            TriggerInfo::new(TriggerKind::Workflow, "user:test").with_workflow_run_id("01JDIRECT");
        let mut direct_lookup = StubLookup {
            run_id: Some("01JFALLBACK".to_owned()),
            calls: 0,
        };
        assert_eq!(
            super::resolve_workflow_cache_affinity(&mut direct_lookup, &task, &wf_direct)
                .await
                .as_deref(),
            Some("01JDIRECT")
        );
        assert_eq!(
            direct_lookup.calls, 0,
            "admitted workflow_run_id avoids racing workflow_steps insertion"
        );

        let wf_legacy = TriggerInfo::new(TriggerKind::Workflow, "user:test");
        let mut wf_lookup = StubLookup {
            run_id: Some("01JRUN".to_owned()),
            calls: 0,
        };
        assert_eq!(
            super::resolve_workflow_cache_affinity(&mut wf_lookup, &task, &wf_legacy)
                .await
                .as_deref(),
            Some("01JRUN")
        );
        assert_eq!(wf_lookup.calls, 1);

        let mut blank_lookup = StubLookup {
            run_id: Some("   ".to_owned()),
            calls: 0,
        };
        assert_eq!(
            super::resolve_workflow_cache_affinity(&mut blank_lookup, &task, &wf_legacy).await,
            None
        );

        let mut missing_lookup = StubLookup {
            run_id: None,
            calls: 0,
        };
        assert_eq!(
            super::resolve_workflow_cache_affinity(&mut missing_lookup, &task, &wf_legacy).await,
            None
        );
    }
}
