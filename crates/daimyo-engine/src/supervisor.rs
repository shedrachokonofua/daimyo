//! Supervision of one task: launch, stream, completion, cancellation (§8.3–8.5).
//!
//! A supervisor holds the task's lease and is the only thing that moves it. It
//! ends every terminal transition by revoking the grants and finishing the
//! backend instance, and it stops the moment the lease is no longer its own,
//! so a replica that lost the task cannot keep writing it.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use daimyo_a2a::{A2aClient, A2aStream, StreamItem, Terminal};
use daimyo_config::CompiledRevision;
use daimyo_launcher::{Handle, LaunchSpec};
use daimyo_store::tasks::{self, TaskPatch};
use daimyo_store::{StoreError, revisions, task_events};
use daimyo_types::contract::{TaskContext, TaskMessage, env, ports};
use daimyo_types::events::TASK_EVENT_V1;
use daimyo_types::grants::{GrantsFile, IssuedGrant};
use daimyo_types::ids::TaskId;
use daimyo_types::task::TaskState;
use futures::StreamExt;
use serde_json::Value;
use sqlx::postgres::PgConnection;
use tokio_util::sync::CancellationToken;
use tracing::{Instrument, warn};

use crate::deps::EngineDeps;
use crate::events::TaskEvents;
use crate::machine::{TaskInput, next_state};

/// How often a supervisor looks for a cancellation request while streaming.
const CANCEL_POLL: Duration = Duration::from_millis(250);

/// Outcome of supervising one task.
#[derive(Debug)]
pub enum SuperviseOutcome {
    /// The task reached a terminal state.
    Terminal(TaskState),
    /// This replica lost the lease; another one owns the task now.
    LostLease,
    /// The replica is shutting down; the lease is released for adoption.
    Shutdown,
    /// An adoption stream was severed while the retry is still unspent.
    ///
    /// Internal to [`Supervisor::reattach`]: the loop re-locates the instance
    /// and opens a fresh resubscribe. Never escapes a single supervision.
    RetryReattach,
}

impl SuperviseOutcome {
    /// The terminal state the task reached, when it did.
    pub fn terminal_state(&self) -> Option<TaskState> {
        match self {
            Self::Terminal(state) => Some(*state),
            Self::LostLease | Self::Shutdown | Self::RetryReattach => None,
        }
    }
}

/// Supervises `task` until it terminates, the lease is lost, or shutdown is asked.
pub async fn supervise(
    deps: Arc<EngineDeps>,
    task: TaskId,
    shutdown: CancellationToken,
) -> SuperviseOutcome {
    let mut supervisor = match Supervisor::load(&deps, &task).await {
        Ok(supervisor) => supervisor,
        Err(err) => {
            warn!(task_id = %task, error = %err, "supervision could not load the task");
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
        supervisor.context.org.as_str(),
        supervisor.context.project.as_str(),
        supervisor.context.agent.as_str(),
    );
    supervisor.run(&shutdown).instrument(span).await
}

/// One task's supervision state.
struct Supervisor {
    deps: Arc<EngineDeps>,
    events: TaskEvents,
    row: tasks::TaskRow,
    compiled: CompiledRevision,
    context: TaskContext,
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
    /// Reattach attempts already spent on this supervision (§8.5).
    ///
    /// The adopter retries a severed resubscribe stream exactly once when the
    /// backend still reports the instance alive; steady-state consumption
    /// never retries and treats a break as the instance being gone.
    reattached: u8,
}

impl Supervisor {
    /// Loads everything supervision needs and checks the lease is still ours.
    async fn load(deps: &Arc<EngineDeps>, task: &TaskId) -> Result<Self, String> {
        let mut tx = deps
            .store
            .engine_tx()
            .await
            .map_err(|err| err.to_string())?;
        let row = tasks::get(&mut tx, task)
            .await
            .map_err(|err| err.to_string())?
            .ok_or_else(|| format!("task {task} not found"))?;
        if row.lease_owner.as_deref() != Some(deps.cfg.replica_id.as_str()) {
            return Err(format!(
                "task {task} is leased to {:?}, not this replica",
                row.lease_owner
            ));
        }
        let compiled = load_compiled(&mut tx, &row).await?;
        let context = task_context(&row, compiled.config_version())?;
        let org = row.org().map_err(|err| err.to_string())?;
        let events = TaskEvents::new(&org, &context.project, &context.agent, task);
        Ok(Self {
            deps: deps.clone(),
            events,
            row,
            compiled,
            context,
            trace: crate::TraceContext::for_task(task),
            relayed: 0,
            skip_replayed: 0,
            reattached: 0,
        })
    }

    /// Drives the task from whatever active state the row is in.
    async fn run(&mut self, shutdown: &CancellationToken) -> SuperviseOutcome {
        let outcome = match self.row.state {
            TaskState::Admitted => self.start(shutdown).await,
            TaskState::Starting | TaskState::Running | TaskState::Canceling => {
                self.reattach(shutdown).await
            }
            other => Ok(SuperviseOutcome::Terminal(other)),
        };
        match outcome {
            Ok(outcome) => outcome,
            Err(StepError::Superseded(state)) => SuperviseOutcome::Terminal(state),
            Err(StepError::Failed(detail)) => {
                warn!(error = %detail, "supervision failed");
                SuperviseOutcome::LostLease
            }
        }
    }

    /// Starts an admitted task, unless it must never launch.
    ///
    /// A cancel requested before launch ends the task in `canceled` without
    /// minting grants or starting an instance (§8.1). A task adopted after its
    /// deadline never launches either: there is no pod to reattach to and no
    /// time left to start one.
    async fn start(&mut self, shutdown: &CancellationToken) -> Result<SuperviseOutcome, StepError> {
        if self.cancel_requested().await? {
            self.transition(TaskInput::Cancel { deadline: false }, TaskPatch::default())
                .await?;
            return Ok(SuperviseOutcome::Terminal(self.row.state));
        }
        if self.past_deadline() {
            return self.lost().await;
        }
        self.launch(shutdown).await
    }

    /// Mints grants, starts the backend and streams the task (§8.3).
    async fn launch(
        &mut self,
        shutdown: &CancellationToken,
    ) -> Result<SuperviseOutcome, StepError> {
        let grants = self.mint_grants().await?;
        let spec = self.launch_spec(grants);
        let (handle, url) = match self.deps.backend.start(&spec).await {
            Ok(started) => started,
            Err(err) => return self.fail_start(&err).await,
        };
        self.persist_handle(&handle).await?;
        self.transition(TaskInput::Launched, TaskPatch::default())
            .await?;

        let client = A2aClient::new(self.deps.a2a_http.clone(), url)
            .with_traceparent(self.trace.traceparent());
        match client.message_stream(&self.message()).await {
            Ok(stream) => {
                let outcome = self.consume_stream(client, stream, shutdown).await?;
                // A severed tail with a committed task id and a live instance
                // diverts into the reattach loop, which re-locates and
                // resubscribes the recorded task (with the identity check)
                // instead of opening a second agent task. Anything else flows
                // through unchanged.
                if matches!(outcome, SuperviseOutcome::RetryReattach) {
                    return self.reattach(shutdown).await;
                }
                Ok(outcome)
            }
            Err(err) => self.fail_start(&err).await,
        }
    }

    /// Adopts a task whose instance is still there (§8.5).
    ///
    /// A stream severed while the backend still reports the instance alive
    /// is retried exactly once, by reopening the recorded A2A task's stream
    /// (never a fresh `message_stream`, which would execute the agent twice).
    /// The resubscribe identity check guards against split-brain replay, so
    /// reopening distinguishes a transient RST from a dead agent. A second
    /// severing, a missing instance, or an unknown task id means `lost` as
    /// before. `consume_stream` reports a severed tail back here through
    /// [`SuperviseOutcome::RetryReattach`] only when the retry is still
    /// unspent.
    async fn reattach(
        &mut self,
        shutdown: &CancellationToken,
    ) -> Result<SuperviseOutcome, StepError> {
        // The counter survives across the retry: a second severing means the
        // instance is really gone, not flapping.
        loop {
            let outcome = self.reattach_once(shutdown).await?;
            if !matches!(outcome, SuperviseOutcome::RetryReattach) {
                return Ok(outcome);
            }
        }
    }

    /// One reattach attempt: open, identity-check, then consume.
    async fn reattach_once(
        &mut self,
        shutdown: &CancellationToken,
    ) -> Result<SuperviseOutcome, StepError> {
        let Some(handle) = self.row.backend_handle.clone().map(Handle) else {
            return self.lost().await;
        };
        let url = match self.deps.backend.locate(&handle).await {
            Ok(Some(url)) => url,
            Ok(None) => return self.lost().await,
            Err(err) => return Err(StepError::Failed(err.to_string())),
        };
        let client = A2aClient::new(self.deps.a2a_http.clone(), url)
            .with_traceparent(self.trace.traceparent());
        // The adopter verifies the resubscribe names the recorded A2A task before
        // the tail is consumed: a stream whose opening names a different A2A task
        // belongs to a replaced backend instance, never to this Daimyo task (§8.5).
        let recorded = self.row.a2a_task_id.clone();
        let opened = match recorded.clone() {
            Some(a2a_task_id) => client.resubscribe(&a2a_task_id).await,
            None => client.message_stream(&self.message()).await,
        };
        let mut opened = match opened {
            Ok(stream) => stream,
            Err(err) => {
                warn!(error = %err, "reattach failed; the instance is treated as gone");
                return self.lost().await;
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
            let same = matches!(first, Some(Ok(StreamItem::Started { task_id: ref a2a_task_id })) if a2a_task_id == &recorded);
            if !same {
                return self.fail_start("the backend instance was replaced").await;
            }
            let Some(Ok(StreamItem::Started {
                task_id: a2a_task_id,
            })) = first
            else {
                return self.fail_start("the backend instance was replaced").await;
            };
            let replayed: A2aStream = Box::pin(
                futures::stream::iter(vec![Ok(StreamItem::Started {
                    task_id: a2a_task_id,
                })])
                .chain(opened),
            );
            opened = replayed;
            // The replay repeats every event the A2A task produced; the ones
            // already stored are skipped, and the cap keeps counting each
            // agent event once (§8.5).
            let stored = self.stored_progress().await?;
            self.skip_replayed = stored;
            self.relayed = stored;
        }
        self.consume_stream(client, opened, shutdown).await
    }

    /// Relays the stream until a terminal event, a cap, a cancel, or shutdown.
    ///
    /// A resubscribe replays the events the A2A task already produced and then the
    /// Daimyo task's current state (§8.5): only the tail's terminal event may move
    /// the Daimyo task, and a verdict the Daimyo task already holds is acknowledged
    /// without moving it. A severed tail with a committed A2A task id and a live
    /// instance reports [`SuperviseOutcome::RetryReattach`] once; callers divert that
    /// into [`Self::reattach`], which reopens the recorded A2A task's stream.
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
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => {
                    self.release_lease().await;
                    return Ok(SuperviseOutcome::Shutdown);
                }
                _ = heartbeat.tick() => {
                    self.touch_lease().await;
                }
                _ = &mut deadline_sleep, if self.row.state == TaskState::Running => {
                    return self.begin_cancel(&client, &mut stream, true).await;
                }
                _ = cancel_poll.tick(), if matches!(self.row.state, TaskState::Starting | TaskState::Running) => {
                    if self.cancel_requested().await? {
                        return self.begin_cancel(&client, &mut stream, false).await;
                    }
                }
                item = stream.next() => {
                    match item {
                        Some(Ok(item)) => {
                            // The tail arrives on the resubscribe's terminal
                            // event at the latest: a terminal event is the
                            // A2A task's final verdict, so it moves the Daimyo task even
                            // when the replay never caught up (§8.5).
                            if let Some(outcome) = self.on_item(&client, item).await? {
                                return Ok(outcome);
                            }
                        }
                        Some(Err(err)) => {
                            return self.stream_severed(err).await;
                        }
                        None => return self.lost().await,
                    }
                }
            }
        }
    }

    /// Handles a severed tail: retry once when the instance is alive and the
    /// task id is known, else `lost` as before.
    ///
    /// `relayed` counts the replay events already persisted, so the log shows
    /// whether the open and replay worked before the break: a nonzero count
    /// means the severing is mid-tail (pod restart or network RST), not a bad
    /// open. The retry reopens the RECORDED task's stream — never a fresh
    /// `message_stream` — so the agent is not executed twice. It fires for
    /// any consumer (launch or adoption) because a launch stream whose task
    /// id is already committed is observationally identical to a resubscribe:
    /// same task, same replay, same identity check on reopen.
    async fn stream_severed(
        &mut self,
        err: daimyo_a2a::A2aError,
    ) -> Result<SuperviseOutcome, StepError> {
        let relayed = self.relayed;
        if self.reattached > 0 {
            warn!(error = %err, relayed, "stream failed; the instance is treated as gone");
            return self.lost().await;
        }
        if self.row.a2a_task_id.is_none() {
            warn!(error = %err, relayed, "stream failed before the A2A task id was recorded; the instance is treated as gone");
            return self.lost().await;
        }
        let alive = match self.row.backend_handle.clone().map(Handle) {
            Some(handle) => self.deps.backend.locate(&handle).await,
            None => return self.lost().await,
        };
        match alive {
            Ok(Some(_)) => {
                self.reattached += 1;
                warn!(error = %err, relayed, attempt = self.reattached, "stream severed but the instance is alive; reopening the recorded task's stream once");
                Ok(SuperviseOutcome::RetryReattach)
            }
            Ok(None) => {
                warn!(error = %err, relayed, "stream failed and the instance is gone");
                self.lost().await
            }
            Err(locate_err) => Err(StepError::Failed(locate_err.to_string())),
        }
    }

    /// Handles one stream item. `Some` ends supervision.
    async fn on_item(
        &mut self,
        client: &A2aClient,
        item: StreamItem,
    ) -> Result<Option<SuperviseOutcome>, StepError> {
        if self.row.state == TaskState::Canceling {
            // A replica adopted a task that was already cancelling; the stream is
            // still open, so wait out the grace period on it.
            let mut empty: A2aStream = Box::pin(futures::stream::empty());
            return Ok(Some(
                self.begin_cancel(client, &mut empty, self.deadline_cancel())
                    .await?,
            ));
        }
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
            StreamItem::Event(event) => {
                self.relay(event).await?;
                Ok(None)
            }
            StreamItem::Terminal(terminal) => {
                // `on_terminal` no-ops a verdict the Daimyo task already holds, so a
                // resubscribed tail replays its history without forking the
                // Daimyo task's outcome (§8.5).
                Ok(Some(self.on_terminal(terminal).await?))
            }
        }
    }

    /// Relays one agent event, failing the task when a cap is exceeded (§8.5).
    ///
    /// An event a resubscribe replays that is already stored is dropped: it
    /// was relayed before the stream was reopened.
    async fn relay(&mut self, event: daimyo_types::contract::AgentEvent) -> Result<(), StepError> {
        if self.skip_replayed > 0 {
            self.skip_replayed -= 1;
            return Ok(());
        }
        self.relayed += 1;
        let data = serde_json::to_value(&event).expect("agent event serializes");
        let bytes = serde_json::to_vec(&data)
            .expect("agent event serializes")
            .len();
        if bytes > self.deps.cfg.caps.max_event_bytes
            || self.relayed > self.deps.cfg.caps.max_events
        {
            self.transition(TaskInput::LimitExceeded, TaskPatch::default())
                .await?;
            return Err(StepError::Failed(format!(
                "output cap exceeded after {} events ({} bytes)",
                self.relayed, bytes
            )));
        }
        let cloud = self.events.progress(&data);
        let subject = self.events.event_subject();
        let task = self.task_id()?;
        let mut tx = self
            .deps
            .store
            .engine_tx()
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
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
    async fn on_terminal(&mut self, terminal: Terminal) -> Result<SuperviseOutcome, StepError> {
        // A verdict the Daimyo task already holds is a replay of the turn the lease
        // was adopted on: acknowledge it without moving the Daimyo task, so the tail
        // that follows it is the only thing that may (§8.5).
        if self.row.state == TaskState::Succeeded
            || self.row.state == TaskState::NeedsReview
            || self.row.state == TaskState::Failed
        {
            return Ok(SuperviseOutcome::Terminal(self.row.state));
        }
        let (input, patch) = match terminal {
            Terminal::Result(result) => {
                let bytes = serde_json::to_vec(&result)
                    .expect("result serializes")
                    .len();
                let input = if bytes > self.deps.cfg.caps.max_result_bytes {
                    TaskInput::LimitExceeded
                } else {
                    TaskInput::Result {
                        valid: self.result_valid(&result),
                    }
                };
                let patch = TaskPatch {
                    result: Some(result),
                    ..TaskPatch::default()
                };
                (input, patch)
            }
            Terminal::Blocked(blocked) => {
                let patch = TaskPatch {
                    blocked: Some(serde_json::to_value(&blocked).expect("blocked serializes")),
                    ..TaskPatch::default()
                };
                (TaskInput::Blocked, patch)
            }
            Terminal::Failed { message } => {
                warn!(%message, "agent reported a failure");
                (TaskInput::AgentFailed, TaskPatch::default())
            }
            Terminal::Canceled => (TaskInput::AgentFailed, TaskPatch::default()),
        };
        self.transition(input, patch).await?;
        Ok(SuperviseOutcome::Terminal(self.row.state))
    }

    /// Moves the task to `canceling`, asks the agent to stop, and waits (§8.5).
    async fn begin_cancel(
        &mut self,
        client: &A2aClient,
        stream: &mut A2aStream,
        deadline: bool,
    ) -> Result<SuperviseOutcome, StepError> {
        if self.row.state != TaskState::Canceling {
            self.transition(TaskInput::Cancel { deadline }, TaskPatch::default())
                .await?;
        }
        if let Some(a2a_task_id) = self.row.a2a_task_id.clone()
            && let Err(err) = client.cancel(&a2a_task_id).await
        {
            warn!(error = %err, "tasks/cancel failed; the grace period still applies");
        }
        self.await_agent_stop(stream, deadline).await
    }

    /// Waits out the grace period for the agent's terminal event (§13.5).
    async fn await_agent_stop(
        &mut self,
        stream: &mut A2aStream,
        deadline: bool,
    ) -> Result<SuperviseOutcome, StepError> {
        let grace = tokio::time::Instant::now() + self.deps.cfg.cancel_grace;
        loop {
            let remaining = grace.saturating_duration_since(tokio::time::Instant::now());
            if remaining.is_zero() {
                break;
            }
            // Whatever the agent sends next ends the wait: a terminal event, a
            // closed stream, or the grace period running out.
            match tokio::time::timeout(remaining, stream.next()).await {
                Ok(Some(Ok(StreamItem::Event(event)))) => self.relay(event).await?,
                _ => break,
            }
        }
        self.transition(TaskInput::CancelDone { deadline }, TaskPatch::default())
            .await?;
        Ok(SuperviseOutcome::Terminal(self.row.state))
    }

    /// The backend instance is gone and no terminal event arrived (§8.5).
    ///
    /// From `admitted` the only conforming route is through `starting`, so the
    /// engine takes ownership first and then reports the start failure.
    async fn lost(&mut self) -> Result<SuperviseOutcome, StepError> {
        match self.row.state {
            TaskState::Running => {
                self.transition(TaskInput::PodGone, TaskPatch::default())
                    .await?
            }
            TaskState::Canceling => {
                let deadline = self.deadline_cancel();
                self.transition(TaskInput::CancelDone { deadline }, TaskPatch::default())
                    .await?
            }
            _ => {
                warn!("task never launched and is lost");
                self.transition(TaskInput::Launched, TaskPatch::default())
                    .await?;
                self.transition(TaskInput::StartFailed, TaskPatch::default())
                    .await?
            }
        }
        Ok(SuperviseOutcome::Terminal(self.row.state))
    }

    /// Records a start failure as `failed/start` (§8.3).
    async fn fail_start(
        &mut self,
        err: impl std::fmt::Display,
    ) -> Result<SuperviseOutcome, StepError> {
        warn!(error = %err, "task failed to start");
        if self.row.state == TaskState::Admitted {
            self.transition(TaskInput::Launched, TaskPatch::default())
                .await?;
        }
        self.transition(TaskInput::StartFailed, TaskPatch::default())
            .await?;
        Ok(SuperviseOutcome::Terminal(TaskState::Failed))
    }

    /// Applies one state-machine edge and persists it (§8.1).
    async fn transition(
        &mut self,
        input: TaskInput,
        mut patch: TaskPatch,
    ) -> Result<(), StepError> {
        // The lease is refreshed on every transition this supervisor owns, so
        // a slow agent stream can never let the task look adoptable mid-turn:
        // adoption only sees tasks whose owner stopped writing.
        self.touch_lease().await;
        let from = self.row.state;
        let (to, reason) = next_state(from, input)
            .map_err(|_| StepError::Failed(format!("illegal {input:?} from {from}")))?;
        patch.failure_reason = reason;
        patch.ended = to.is_terminal();
        let event = self.events.state(to, reason);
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
        tx.commit()
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        self.row = transitioned.task;
        if to.is_terminal() {
            // The lease dies with the task: adoption must never read a terminal
            // row back as live work, and the supervisor's own renewal task
            // abdicates on the cleared owner. The expiry is pushed just past
            // now so a scan that already read the row sees it as expired.
            self.clear_lease().await;
            crate::completion::finish_task(&self.deps, &self.row).await;
        }
        Ok(())
    }

    /// The row moved under this supervisor while `input` was being applied.
    ///
    /// A caller may end a task that has not launched yet straight in
    /// `canceled` (§8.1) while this supervisor is minting grants or starting
    /// the instance. Whatever it created since is settled again (settling is
    /// idempotent), so the grants are revoked and the instance finished, and
    /// supervision ends on the state the row reached.
    async fn superseded(&mut self, task: &TaskId, input: TaskInput) -> StepError {
        let Some(row) = crate::completion::load_row(&self.deps, task).await else {
            return StepError::Failed(format!("task {task} could not be reread"));
        };
        if !row.state.is_terminal() {
            return StepError::Failed(format!("{input:?} raced a transition to {}", row.state));
        }
        warn!(%task, state = %row.state, "the task ended under its supervisor");
        self.row = row;
        crate::completion::finish_task(&self.deps, &self.row).await;
        StepError::Superseded(self.row.state)
    }

    /// Mints the task's grants (§9.1).
    ///
    /// The task token carries the delegation chain the row stores (§7.3): the
    /// chain a `Task` principal extended when this task was created.
    async fn mint_grants(&self) -> Result<GrantsFile, StepError> {
        let context = self.context.clone();
        let grants = self.compiled.grants.clone();
        let operation = self.context_operation();
        let act = row_act(&self.row)?;
        let broker = self.deps.broker.clone();
        let mut tx = self
            .deps
            .store
            .engine_tx()
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        let file = broker
            .mint(&mut tx, &context, &grants, &operation, act)
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        tx.commit()
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        Ok(file)
    }

    /// Persists the backend handle before the launch is acknowledged (§8.3).
    async fn persist_handle(&mut self, handle: &Handle) -> Result<(), StepError> {
        let value = handle.0.clone();
        let task = self.task_id()?;
        let mut tx = self
            .deps
            .store
            .engine_tx()
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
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
    async fn set_a2a_task_id(&mut self, a2a_task_id: &str) -> Result<(), StepError> {
        let task = self.task_id()?;
        let mut tx = self
            .deps
            .store
            .engine_tx()
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        tasks::set_a2a_task_id(&mut tx, &task, a2a_task_id)
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        tx.commit()
            .await
            .map_err(|err| StepError::Failed(err.to_string()))?;
        self.row.a2a_task_id = Some(a2a_task_id.to_owned());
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

    /// Extends the task's lease while this supervisor owns it.
    async fn touch_lease(&self) {
        // The heartbeat extends only the claim this supervisor wrote: the row
        // is reread first, and a lease that left this replica's hands — to a
        // newer claim, a release, or a terminal clear — is left alone instead
        // of being revived.
        let owner = self.row.lease_owner.clone().unwrap_or_default();
        let Ok(task) = self.task_id() else { return };
        let Ok(mut tx) = self.deps.store.engine_tx().await else {
            return;
        };
        let held = tasks::get(&mut tx, &task)
            .await
            .ok()
            .flatten()
            .is_some_and(|row| row.lease_owner.as_deref() == Some(owner.as_str()));
        if held {
            let expires = Utc::now() + chrono_duration(self.deps.cfg.lease_ttl);
            let _ = tasks::renew_lease(&mut tx, &task, &owner, expires).await;
        }
        let _ = tx.commit().await;
    }

    /// Clears the lease by owner, so the row can never read as supervised
    /// again and the renewal task observes the abdication on its next tick.
    async fn clear_lease(&self) {
        // Terminal rows carry no lease: adoption scans only non-terminal
        // states, so clearing by the claimed owner can never strand the task,
        // and the supervisor's own renewal task abdicates on the next tick.
        let owner = self.row.lease_owner.clone().unwrap_or_default();
        let Ok(task) = self.task_id() else { return };
        let Ok(mut tx) = self.deps.store.engine_tx().await else {
            return;
        };
        let _ = tasks::release_lease(&mut tx, &task, &owner).await;
        let _ = tx.commit().await;
    }

    /// Drops the lease so another replica adopts the task on shutdown.
    async fn release_lease(&self) {
        // The lease this supervisor claimed dies here: the row keeps the
        // latest expiry any replica wrote, and clearing by the claimed owner
        // lets the next replica's adoption scan see an unleased task instead
        // of a live one it must leave alone.
        let owner = self.row.lease_owner.clone().unwrap_or_default();
        let Ok(task) = self.task_id() else { return };
        let Ok(mut tx) = self.deps.store.engine_tx().await else {
            return;
        };
        let _ = tasks::release_lease(&mut tx, &task, &owner).await;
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

    /// Whether the cancel was triggered by the deadline rather than a caller.
    fn deadline_cancel(&self) -> bool {
        self.past_deadline()
    }

    /// Whether the deadline has passed.
    fn past_deadline(&self) -> bool {
        Utc::now() >= self.row.deadline
    }

    /// The message the agent receives (§13.2).
    fn message(&self) -> TaskMessage {
        TaskMessage {
            operation: self.context_operation(),
            input: self.row.input.clone(),
            task: self.context.clone(),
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

    /// The launch spec for this task.
    fn launch_spec(&self, grants: GrantsFile) -> LaunchSpec {
        LaunchSpec {
            task: self.context.clone(),
            image: self.compiled.image.clone(),
            resources: self.compiled.resources.clone(),
            env: agent_env(&self.context, &grants, &self.trace),
            grants,
            config_bundle: self.compiled.config_contents.clone(),
            deadline: self.row.deadline,
            sidecar_image: self.deps.cfg.sidecar_image.clone(),
            namespace: daimyo_types::crd::tasks_namespace(&self.context.org),
            restore: None,
            workspace_readonly_in_sidecar: false,
        }
    }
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

/// The task context the agent and the broker see.
fn task_context(row: &tasks::TaskRow, config_version: u32) -> Result<TaskContext, String> {
    Ok(TaskContext {
        id: row.task_id().map_err(|err| err.to_string())?,
        org: row.org().map_err(|err| err.to_string())?,
        project: parse_id(row.project.as_str())?,
        agent: parse_id(row.agent.as_str())?,
        revision: parse_id(row.revision.as_str())?,
        config_version,
        deadline: row.deadline,
        trigger: serde_json::from_value(row.trigger.clone()).map_err(|err| err.to_string())?,
        session: None,
    })
}
/// The delegation chain the task row stores, minted into the task token (§7.3).
///
/// A task created by a user or service carries no chain; a malformed stored
/// chain fails supervision like any other unreadable row invariant.
fn row_act(row: &tasks::TaskRow) -> Result<Option<daimyo_types::principal::Actor>, StepError> {
    row.act
        .clone()
        .map(|act| serde_json::from_value(act).map_err(|err| StepError::Failed(err.to_string())))
        .transpose()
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
    // The task's local MCP endpoints (§9.1, §13.3): absent when it has no
    // `mcp` grants.
    let names: Vec<&str> = grants
        .grants
        .iter()
        .filter_map(|grant| match grant {
            IssuedGrant::Mcp { name, .. } => Some(name.as_str()),
            _ => None,
        })
        .collect();
    if let Some(servers) = env::mcp_servers_json(&names) {
        vars.insert(env::MCP_SERVERS.to_owned(), servers);
    }
    vars
}

fn chrono_duration(duration: Duration) -> chrono::Duration {
    chrono::Duration::from_std(duration).unwrap_or(chrono::Duration::MAX)
}

/// A step the supervisor could not complete.
enum StepError {
    /// The step failed for the reason given.
    Failed(String),
    /// Another writer moved the task to the terminal state given (§8.1).
    Superseded(TaskState),
}
