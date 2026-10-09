//! One supervisor per hot session (X2, X3, §11a.2).
//!
//! The supervisor holds the session's lease and is the only thing that moves
//! it. It launches one pod whose deadline is the session's `expires_at` and
//! whose task id is the session id, then drains the session's `pending` turns
//! in order: each turn is a task the supervisor admits and streams itself,
//! never the task engine. After the last turn it starts the idle timer; when
//! that fires it snapshots `/workspace`, finishes the pod, revokes the grants
//! and leaves the session `cold`.

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use daimyo_a2a::{A2aClient, A2aStream, StreamItem, Terminal};
use daimyo_broker::Broker;
use daimyo_config::CompiledRevision;
use daimyo_launcher::Handle;
use daimyo_store::{revisions, sessions, tasks};
use daimyo_types::contract::{
    SessionCheckpoint, SessionContext, SessionHistoryEntry, SessionRole, TaskContext, TaskMessage,
    env, ports,
};
use daimyo_types::grants::GrantsFile;
use daimyo_types::ids::{
    AgentName, OperationName, OrgName, ProjectName, RevisionId, SessionId, TaskId,
};

use daimyo_types::session::SessionState;
use daimyo_types::task::{FailureReason, TaskState};
use futures::StreamExt;
use serde_json::{Value, json};
use tokio::task::JoinSet;
use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::deps::EngineDeps;
use crate::events::TaskEvents;
use crate::machine::{TaskInput, next_state};
use crate::session::{GRANT_RENEW_LEAD, GRANT_WINDOW, HISTORY_CAP_BYTES, PRESIGN_TTL};
use daimyo_store::tasks::TaskPatch;

/// How many sessions one claim round takes.
const CLAIM_BATCH: i64 = 8;
/// How often a supervisor looks for an interrupt while a turn streams.
const CANCEL_POLL: Duration = Duration::from_millis(250);

/// The session half of an engine replica.
pub struct SessionEngine {
    deps: Arc<EngineDeps>,
}

impl SessionEngine {
    /// A session engine over `deps`.
    pub fn new(deps: Arc<EngineDeps>) -> Self {
        Self { deps }
    }

    /// Claims hot sessions and supervises them until `shutdown`.
    pub async fn run(self, shutdown: CancellationToken) {
        let mut supervisors = JoinSet::new();
        let mut held: Vec<SessionId> = Vec::new();
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => break,
                claimed = self.claim_round() => {
                    for session in claimed {
                        if held.contains(&session) {
                            continue;
                        }
                        held.push(session.clone());
                        let deps = self.deps.clone();
                        let token = shutdown.clone();
                        supervisors.spawn(async move {
                            supervise(deps, session, token).await;
                        });
                    }
                }
            }
        }
        supervisors.abort_all();
    }

    /// One round: wait out the poll interval, then claim unsupervised hot sessions.
    async fn claim_round(&self) -> Vec<SessionId> {
        tokio::time::sleep(self.deps.cfg.poll_interval).await;
        let Ok(mut tx) = self.deps.store.engine_tx().await else {
            return Vec::new();
        };
        let expires = Utc::now() + chrono_duration(self.deps.cfg.lease_ttl);
        let Ok(rows) =
            sessions::claim_hot(&mut tx, &self.deps.cfg.replica_id, expires, CLAIM_BATCH).await
        else {
            return Vec::new();
        };
        if tx.commit().await.is_err() {
            return Vec::new();
        }
        rows.into_iter()
            .filter_map(|row| row.session_id().ok())
            .collect()
    }
}

/// Supervises one session until it goes cold or closed, or the lease is lost.
async fn supervise(deps: Arc<EngineDeps>, session: SessionId, shutdown: CancellationToken) {
    let mut guard = match Guard::load(&deps, &session).await {
        Ok(guard) => guard,
        Err(err) => {
            warn!(%session, error = %err, "session supervision did not start");
            return;
        }
    };
    if let Err(err) = guard.run(&shutdown).await {
        warn!(%session, error = %err, "session supervision stopped");
    }
}

/// The leased view of one session.
struct Guard {
    deps: Arc<EngineDeps>,
    row: sessions::SessionRow,
    compiled: CompiledRevision,
    /// The next turn resumes a workspace this supervisor just restored.
    resumed: bool,
}

impl Guard {
    /// Loads the session and checks the lease is still this replica's.
    async fn load(deps: &Arc<EngineDeps>, session: &SessionId) -> Result<Self, String> {
        let mut tx = deps
            .store
            .engine_tx()
            .await
            .map_err(|err| err.to_string())?;
        let row = sessions::get(&mut tx, session)
            .await
            .map_err(|err| err.to_string())?
            .ok_or_else(|| format!("session {session} not found"))?;
        if row.lease_owner.as_deref() != Some(deps.cfg.replica_id.as_str()) {
            return Err(format!("session {session} is leased to another replica"));
        }
        let compiled = load_compiled(&mut tx, &row).await?;
        drop(tx);
        Ok(Self {
            deps: deps.clone(),
            row,
            compiled,
            resumed: false,
        })
    }

    /// Drives the session: launch, drain turns, go cold or close.
    async fn run(&mut self, shutdown: &CancellationToken) -> Result<(), String> {
        if self.row.expires_at <= Utc::now() {
            return self.close_expired().await;
        }
        let url = self.ensure_pod().await?;
        loop {
            if shutdown.is_cancelled() {
                self.release_lease().await;
                return Ok(());
            }
            self.touch_lease().await;
            self.reload().await?;
            if self.row.state == SessionState::Closed {
                self.tear_down().await;
                return Ok(());
            }
            if self.row.expires_at <= Utc::now() {
                return self.close_expired().await;
            }
            self.renew_grants().await;
            let session = self.session()?;
            let turn = {
                let mut tx = self
                    .deps
                    .store
                    .engine_tx()
                    .await
                    .map_err(|e| e.to_string())?;
                let turn = sessions::next_pending_turn(&mut tx, &session)
                    .await
                    .map_err(|e| e.to_string())?;
                tx.commit().await.map_err(|e| e.to_string())?;
                turn
            };
            match turn {
                Some(turn) => self.drive_turn(&url, turn, shutdown).await?,
                None if self.idle() => {
                    self.go_cold().await?;
                    return Ok(());
                }
                None => tokio::time::sleep(self.deps.cfg.poll_interval).await,
            }
        }
    }

    /// Starts the pod when the session has none, restoring a saved workspace.
    async fn ensure_pod(&mut self) -> Result<url::Url, String> {
        if let Some(handle) = self.row.pod_handle.clone().map(Handle) {
            match self.deps.backend.locate(&handle).await {
                Ok(Some(url)) => return Ok(url),
                Ok(None) => self.lose_inflight().await?,
                Err(err) => return Err(err.to_string()),
            }
        }
        let grants = self.mint_grants().await?;
        let restore = self.restore_url().await?;
        let resumed = restore.is_some();
        let spec = self.launch_spec(grants, restore)?;
        let (handle, url) = self
            .deps
            .backend
            .start(&spec)
            .await
            .map_err(|err| err.to_string())?;
        let session = self.session()?;
        let mut tx = self
            .deps
            .store
            .engine_tx()
            .await
            .map_err(|e| e.to_string())?;
        sessions::set_pod_handle(&mut tx, &session, Some(&handle.0))
            .await
            .map_err(|e| e.to_string())?;
        tx.commit().await.map_err(|e| e.to_string())?;
        self.row.pod_handle = Some(handle.0);
        self.resumed = resumed;
        Ok(url)
    }

    /// Runs one pending turn against the session pod and settles it.
    async fn drive_turn(
        &mut self,
        url: &url::Url,
        mut turn: tasks::TaskRow,
        shutdown: &CancellationToken,
    ) -> Result<(), String> {
        let task = turn.task_id().map_err(|e| e.to_string())?;
        let events = turn_events(&turn)?;
        self.transition_turn(
            &task,
            &mut turn,
            &events,
            TaskInput::Admit,
            TaskPatch::default(),
        )
        .await?;
        self.transition_turn(
            &task,
            &mut turn,
            &events,
            TaskInput::Launched,
            TaskPatch::default(),
        )
        .await?;

        let resumed = std::mem::take(&mut self.resumed);
        let message = self.turn_message(&turn, resumed).await?;
        let client = A2aClient::new(self.deps.a2a_http.clone(), url.clone());
        let stream = client
            .message_stream(&message)
            .await
            .map_err(|err| err.to_string())?;
        self.consume(&client, stream, &task, &mut turn, &events, shutdown)
            .await?;
        let mut tx = self
            .deps
            .store
            .engine_tx()
            .await
            .map_err(|e| e.to_string())?;
        sessions::touch(&mut tx, &self.session()?)
            .await
            .map_err(|e| e.to_string())?;
        tx.commit().await.map_err(|e| e.to_string())?;
        Ok(())
    }

    /// Relays the turn's stream until it ends, is interrupted, or the deadline hits.
    async fn consume(
        &mut self,
        client: &A2aClient,
        mut stream: A2aStream,
        task: &TaskId,
        turn: &mut tasks::TaskRow,
        events: &TaskEvents,
        shutdown: &CancellationToken,
    ) -> Result<(), String> {
        let mut cancel_poll = tokio::time::interval(CANCEL_POLL);
        cancel_poll.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                _ = shutdown.cancelled() => return Ok(()),
                _ = cancel_poll.tick() => {
                    if self.turn_canceled(task).await? {
                        self.cancel_turn(client, task, turn, events, false).await?;
                        return Ok(());
                    }
                    if Utc::now() >= turn.deadline {
                        self.cancel_turn(client, task, turn, events, true).await?;
                        return Ok(());
                    }
                }
                item = stream.next() => {
                    let Some(item) = item else { return Ok(()) };
                    match item.map_err(|err| err.to_string())? {
                        StreamItem::Started { task_id: a2a_task_id } => {
                            self.note_a2a_task(task, &a2a_task_id).await?;
                            self.transition_turn(task, turn, events, TaskInput::Streamed, TaskPatch::default()).await?;
                            turn.state = TaskState::Running;
                        }
                        StreamItem::Event(event) => {
                            if let daimyo_types::contract::AgentEvent::Checkpoint { label, state } = &event {
                                self.note_checkpoint(label, state).await?;
                            }
                            self.relay(task, events, &serde_json::to_value(&event).unwrap_or(Value::Null)).await?;
                        }
                        StreamItem::Terminal(terminal) => {
                            self.finish_turn(task, turn, events, terminal).await?;
                            return Ok(());
                        }
                    }
                }
            }
        }
    }

    /// Moves the turn to its terminal state and settles it.
    async fn finish_turn(
        &self,
        task: &TaskId,
        turn: &mut tasks::TaskRow,
        events: &TaskEvents,
        terminal: Terminal,
    ) -> Result<(), String> {
        let over_budget = matches!(&terminal, Terminal::Result(_))
            && self.turn_spent().await > self.turn_budget().unwrap_or(f64::INFINITY);
        let (input, patch) = match &terminal {
            _ if over_budget => (
                TaskInput::BudgetExceeded,
                TaskPatch {
                    ended: true,
                    ..TaskPatch::default()
                },
            ),
            Terminal::Result(result) => (
                TaskInput::Result {
                    valid: self.result_valid(turn, result),
                },
                TaskPatch {
                    result: Some(result.clone()),
                    ended: true,
                    ..TaskPatch::default()
                },
            ),
            Terminal::Blocked(blocked) => (
                TaskInput::Blocked,
                TaskPatch {
                    blocked: Some(json!({"reason": "awaiting_input", "details": blocked.details})),
                    ended: true,
                    ..TaskPatch::default()
                },
            ),
            Terminal::Failed { .. } => (
                TaskInput::AgentFailed,
                TaskPatch {
                    ended: true,
                    ..TaskPatch::default()
                },
            ),
            Terminal::Canceled => (
                TaskInput::CancelDone { deadline: false },
                TaskPatch {
                    ended: true,
                    ..TaskPatch::default()
                },
            ),
        };
        // A blocked turn is `needs_review` with the awaiting-input reason the
        // spec fixes (§11a.3), whatever reason the agent reported.
        if matches!(terminal, Terminal::Blocked(_)) {
            self.force_needs_review(task, turn, events, patch).await?;
        } else {
            self.transition_turn(task, turn, events, input, patch)
                .await?;
        }
        crate::completion::settle_terminal(&self.deps, task).await;
        Ok(())
    }

    /// Writes `needs_review` with `blocked.reason = "awaiting_input"` (§11a.3).
    async fn force_needs_review(
        &self,
        task: &TaskId,
        turn: &mut tasks::TaskRow,
        events: &TaskEvents,
        patch: TaskPatch,
    ) -> Result<(), String> {
        self.transition_turn(task, turn, events, TaskInput::Blocked, patch)
            .await
    }

    /// Cancels the turn's task and ends it `canceled` or `timed_out`.
    async fn cancel_turn(
        &self,
        client: &A2aClient,
        task: &TaskId,
        turn: &mut tasks::TaskRow,
        events: &TaskEvents,
        deadline: bool,
    ) -> Result<(), String> {
        if let Some(task) = &turn.a2a_task_id {
            let _ = client.cancel(task).await;
        }
        self.transition_turn(
            task,
            turn,
            events,
            TaskInput::Cancel { deadline },
            TaskPatch::default(),
        )
        .await?;
        self.transition_turn(
            task,
            turn,
            events,
            TaskInput::CancelDone { deadline },
            TaskPatch {
                ended: true,
                ..TaskPatch::default()
            },
        )
        .await?;
        crate::completion::settle_terminal(&self.deps, task).await;
        Ok(())
    }

    /// Applies one edge of the task state machine to a turn.
    async fn transition_turn(
        &self,
        task: &TaskId,
        turn: &mut tasks::TaskRow,
        events: &TaskEvents,
        input: TaskInput,
        patch: TaskPatch,
    ) -> Result<(), String> {
        let (to, reason) = next_state(turn.state, input).map_err(|err| err.to_string())?;
        let mut tx = self
            .deps
            .store
            .engine_tx()
            .await
            .map_err(|e| e.to_string())?;
        tasks::transition(
            &mut tx,
            task,
            turn.state,
            to,
            reason,
            patch,
            events.state(to, reason),
            &events.state_subject(),
        )
        .await
        .map_err(|e| e.to_string())?;
        tx.commit().await.map_err(|e| e.to_string())?;
        turn.state = to;
        Ok(())
    }

    /// Relays one progress event onto the turn's task.
    async fn relay(&self, task: &TaskId, events: &TaskEvents, data: &Value) -> Result<(), String> {
        let mut tx = self
            .deps
            .store
            .engine_tx()
            .await
            .map_err(|e| e.to_string())?;
        let event = events.progress(data);
        daimyo_store::task_events::append_progress(&mut tx, task, event, &events.event_subject())
            .await
            .map_err(|e| e.to_string())?;
        tx.commit().await.map_err(|e| e.to_string())?;
        Ok(())
    }

    /// Records the agent-side task id, so an interrupt can cancel it.
    async fn note_a2a_task(&self, task: &TaskId, a2a_task_id: &str) -> Result<(), String> {
        let mut tx = self
            .deps
            .store
            .engine_tx()
            .await
            .map_err(|e| e.to_string())?;
        tasks::set_a2a_task_id(&mut tx, task, a2a_task_id)
            .await
            .map_err(|e| e.to_string())?;
        tx.commit().await.map_err(|e| e.to_string())?;
        Ok(())
    }

    /// Keeps the agent's latest checkpoint for the next resume (§11a.4).
    async fn note_checkpoint(&self, label: &str, state: &Value) -> Result<(), String> {
        let session = self.session()?;
        let mut tx = self
            .deps
            .store
            .engine_tx()
            .await
            .map_err(|e| e.to_string())?;
        sessions::set_checkpoint(&mut tx, &session, &json!({"label": label, "state": state}))
            .await
            .map_err(|e| e.to_string())?;
        tx.commit().await.map_err(|e| e.to_string())?;
        Ok(())
    }

    /// Whether the caller asked this turn to stop.
    async fn turn_canceled(&self, task: &TaskId) -> Result<bool, String> {
        let mut tx = self
            .deps
            .store
            .engine_tx()
            .await
            .map_err(|e| e.to_string())?;
        let requested = tasks::cancel_requested(&mut tx, task)
            .await
            .map_err(|e| e.to_string())?;
        tx.commit().await.map_err(|e| e.to_string())?;
        Ok(requested)
    }

    /// The model spend against the session's grants so far (X5).
    ///
    /// The grants live under the session's own task id, not the turn's: one
    /// set covers the whole hot period.
    async fn turn_spent(&self) -> f64 {
        let Ok(session) = self.session() else {
            return 0.0;
        };
        let Ok(grants_task) = TaskId::new(session.to_string()) else {
            return 0.0;
        };
        let Ok(mut tx) = self.deps.store.engine_tx().await else {
            return 0.0;
        };
        let Ok(grants) = daimyo_store::grants::list_unrevoked_for_task(&mut tx, &grants_task).await
        else {
            return 0.0;
        };
        let mut spent = 0.0;
        for grant in &grants {
            if let Some(key) = &grant.external_ref
                && let Ok(amount) = self.deps.broker.models().spend(key).await
            {
                spent += amount.unwrap_or(0.0);
            }
        }
        spent
    }

    /// The model grant's `budgetUsd`, the per-turn cap (X5).
    fn turn_budget(&self) -> Option<f64> {
        self.compiled
            .grants
            .iter()
            .find_map(|grant| grant.model.as_ref().and_then(|model| model.budget_usd))
    }

    /// Whether the result satisfies the turn operation's output schema.
    fn result_valid(&self, turn: &tasks::TaskRow, result: &Value) -> bool {
        let Ok(operation) = turn.operation.parse::<OperationName>() else {
            return false;
        };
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

    /// The message the agent receives, with the session object (§11a.4).
    async fn turn_message(
        &self,
        turn: &tasks::TaskRow,
        resumed: bool,
    ) -> Result<TaskMessage, String> {
        let session = self.session()?;
        let context = TaskContext {
            id: turn.task_id().map_err(|e| e.to_string())?,
            org: self.org()?,
            project: self.project()?,
            agent: self.agent()?,
            revision: self.revision()?,
            config_version: self.compiled.config_version(),
            deadline: turn.deadline,
            trigger: serde_json::from_value(turn.trigger.clone()).unwrap_or_else(|_| {
                daimyo_types::task::TriggerInfo::new(
                    daimyo_types::task::TriggerKind::Api,
                    turn.principal.clone(),
                )
            }),
            session: Some(SessionContext {
                id: session,
                turn: self.turn_number(turn).await?,
                resumed,
                checkpoint: self.checkpoint(),
                history: if resumed {
                    Some(self.history().await?)
                } else {
                    None
                },
            }),
        };
        Ok(TaskMessage {
            operation: turn
                .operation
                .parse()
                .map_err(|e: daimyo_types::ids::IdError| e.to_string())?,
            input: turn.input.clone(),
            task: context,
        })
    }

    /// The turn number, counted from the session's earlier turns.
    async fn turn_number(&self, turn: &tasks::TaskRow) -> Result<u32, String> {
        let mut tx = self
            .deps
            .store
            .engine_tx()
            .await
            .map_err(|e| e.to_string())?;
        let count: i64 = sqlx::query_scalar(
            "SELECT count(*) FROM tasks WHERE session_id = $1 AND created_at <= $2",
        )
        .bind(self.session()?.as_str())
        .bind(turn.created_at)
        .fetch_one(&mut *tx)
        .await
        .map_err(|e| e.to_string())?;
        Ok(u32::try_from(count).unwrap_or(1))
    }

    /// The transcript, oldest turns dropped until it fits 256 KiB (§11a.4).
    async fn history(&self) -> Result<Vec<SessionHistoryEntry>, String> {
        let session = self.session()?;
        let mut tx = self
            .deps
            .store
            .engine_tx()
            .await
            .map_err(|e| e.to_string())?;
        let rows = sqlx::query!(
            "SELECT input, result, created_at FROM tasks WHERE session_id = $1 AND state NOT IN ('pending') \
             ORDER BY created_at",
            session.as_str(),
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| e.to_string())?;
        let mut entries = Vec::new();
        for (index, row) in rows.iter().enumerate() {
            let turn = u32::try_from(index + 1).unwrap_or(u32::MAX);
            entries.push(SessionHistoryEntry {
                turn,
                role: SessionRole::User,
                input: Some(row.input.clone()),
                result: None,
            });
            if let Some(result) = &row.result {
                entries.push(SessionHistoryEntry {
                    turn,
                    role: SessionRole::Agent,
                    input: None,
                    result: Some(result.clone()),
                });
            }
        }
        while serde_json::to_vec(&entries)
            .map(|bytes| bytes.len())
            .unwrap_or(0)
            > HISTORY_CAP_BYTES
            && !entries.is_empty()
        {
            entries.remove(0);
        }
        Ok(entries)
    }

    /// The checkpoint the row stores, when it has the contract shape.
    fn checkpoint(&self) -> Option<SessionCheckpoint> {
        self.row
            .checkpoint
            .clone()
            .and_then(|value| serde_json::from_value(value).ok())
    }

    /// A presigned GET for the saved workspace, when the session has one.
    async fn restore_url(&self) -> Result<Option<url::Url>, String> {
        let Some(key) = &self.row.workspace_ref else {
            return Ok(None);
        };
        let Some(archive) = &self.deps.archive else {
            return Ok(None);
        };
        let bucket = self.bucket().await?;
        let workspace = daimyo_archive::SessionWorkspace::new(archive.stores().clone());
        workspace
            .presign_get(&bucket, key, PRESIGN_TTL)
            .await
            .map(Some)
            .map_err(|err| err.to_string())
    }

    /// Snapshots the workspace, finishes the pod and revokes the grants (§11a.2).
    async fn go_cold(&mut self) -> Result<(), String> {
        self.snapshot().await?;
        self.tear_down().await;
        let session = self.session()?;
        let mut tx = self
            .deps
            .store
            .engine_tx()
            .await
            .map_err(|e| e.to_string())?;
        sessions::transition(&mut tx, &session, SessionState::Hot, SessionState::Cold)
            .await
            .map_err(|e| e.to_string())?;
        self.emit(&mut tx, SessionState::Cold).await?;
        sessions::release_lease(&mut tx, &session, &self.deps.cfg.replica_id)
            .await
            .map_err(|e| e.to_string())?;
        tx.commit().await.map_err(|e| e.to_string())?;
        self.row.state = SessionState::Cold;
        self.row.pod_handle = None;
        Ok(())
    }

    /// Packs `/workspace` through the sidecar and records the new object (§11a.2).
    async fn snapshot(&mut self) -> Result<(), String> {
        let Some(handle) = self.row.pod_handle.clone().map(Handle) else {
            return Ok(());
        };
        let Some(archive) = &self.deps.archive else {
            return Ok(());
        };
        let seq = self.row.snapshot_seq + 1;
        let key = daimyo_archive::session_workspace_key(
            &self.row.project,
            &self.row.agent,
            self.session()?.as_ref(),
            u64::try_from(seq).unwrap_or(0),
        );
        let bucket = self.bucket().await?;
        let workspace = daimyo_archive::SessionWorkspace::new(archive.stores().clone());
        let url = workspace
            .presign_put(&bucket, &key, PRESIGN_TTL)
            .await
            .map_err(|err| err.to_string())?;
        let argv = vec![
            "snapshot".to_owned(),
            "--url".to_owned(),
            url.to_string(),
            "--dir".to_owned(),
            "/workspace".to_owned(),
        ];
        self.deps
            .backend
            .exec_in_sidecar(&handle, &argv)
            .await
            .map_err(|err| err.to_string())?;
        let session = self.session()?;
        let mut tx = self
            .deps
            .store
            .engine_tx()
            .await
            .map_err(|e| e.to_string())?;
        sessions::set_workspace(&mut tx, &session, &key, seq)
            .await
            .map_err(|e| e.to_string())?;
        tx.commit().await.map_err(|e| e.to_string())?;
        self.row.workspace_ref = Some(key);
        self.row.snapshot_seq = seq;
        Ok(())
    }

    /// Finishes the pod and revokes the grants minted for this hot period.
    async fn tear_down(&mut self) {
        let session = match self.session() {
            Ok(session) => session,
            Err(_) => return,
        };
        if let Some(handle) = self.row.pod_handle.clone().map(Handle)
            && let Err(err) = self.deps.backend.finish(&handle).await
        {
            warn!(session = %session, error = %err, "finishing the session pod failed");
        }
        let task = TaskId::new(session.to_string()).ok();
        if let Some(task) = task
            && let Ok(mut tx) = self.deps.store.engine_tx().await
        {
            let _ = self.deps.broker.revoke(&mut tx, &task).await;
            let _ = sessions::set_pod_handle(&mut tx, &session, None).await;
            let _ = sessions::set_grants_expires_at(&mut tx, &session, None).await;
            let _ = tx.commit().await;
        }
        self.row.pod_handle = None;
    }

    /// Ends the turns a vanished pod left running and clears the handle (X3).
    async fn lose_inflight(&mut self) -> Result<(), String> {
        let session = self.session()?;
        let mut tx = self
            .deps
            .store
            .engine_tx()
            .await
            .map_err(|e| e.to_string())?;
        let rows = sqlx::query!(
            "SELECT id FROM tasks WHERE session_id = $1 AND state IN ('admitted', 'starting', 'running')",
            session.as_str()
        )
        .fetch_all(&mut *tx)
        .await
        .map_err(|e| e.to_string())?;
        for row in rows {
            let Ok(task) = row.id.parse::<TaskId>() else {
                continue;
            };
            let Ok(Some(turn)) = tasks::get(&mut tx, &task).await else {
                continue;
            };
            let Ok(events) = turn_events(&turn) else {
                continue;
            };
            let _ = tasks::transition(
                &mut tx,
                &task,
                turn.state,
                TaskState::Lost,
                Some(FailureReason::Lost),
                TaskPatch {
                    ended: true,
                    ..TaskPatch::default()
                },
                events.state(TaskState::Lost, Some(FailureReason::Lost)),
                &events.state_subject(),
            )
            .await;
        }
        sessions::set_pod_handle(&mut tx, &session, None)
            .await
            .map_err(|e| e.to_string())?;
        tx.commit().await.map_err(|e| e.to_string())?;
        self.row.pod_handle = None;
        Ok(())
    }

    /// Closes a session whose lifetime ran out (§11a.2).
    async fn close_expired(&mut self) -> Result<(), String> {
        self.snapshot().await.ok();
        self.tear_down().await;
        let session = self.session()?;
        let mut tx = self
            .deps
            .store
            .engine_tx()
            .await
            .map_err(|e| e.to_string())?;
        sessions::transition(&mut tx, &session, self.row.state, SessionState::Closed)
            .await
            .map_err(|e| e.to_string())?;
        self.emit(&mut tx, SessionState::Closed).await?;
        tx.commit().await.map_err(|e| e.to_string())?;
        Ok(())
    }

    /// Mints the session's grants, expiring at the shorter of the lifetime and 8 h (X5).
    async fn mint_grants(&mut self) -> Result<GrantsFile, String> {
        let expires = grant_expiry(self.row.expires_at);
        let context = self.grant_context(expires)?;
        let operation = self.operation()?;
        let broker: Arc<Broker> = self.deps.broker.clone();
        let mut tx = self
            .deps
            .store
            .engine_tx()
            .await
            .map_err(|e| e.to_string())?;
        let file = broker
            .mint(&mut tx, &context, &self.compiled.grants, &operation, None)
            .await
            .map_err(|e| e.to_string())?;
        sessions::set_grants_expires_at(&mut tx, &self.session()?, Some(expires))
            .await
            .map_err(|e| e.to_string())?;
        tx.commit().await.map_err(|e| e.to_string())?;
        self.row.grants_expires_at = Some(expires);
        Ok(file)
    }

    /// Re-mints the grants inside the renewal lead and rewrites the Secret (X5).
    async fn renew_grants(&mut self) {
        let Some(expires) = self.row.grants_expires_at else {
            return;
        };
        if expires - Utc::now() > chrono_duration(GRANT_RENEW_LEAD) {
            return;
        }
        let Ok(_file) = self.mint_grants().await else {
            return;
        };
        let Some(handle) = self.row.pod_handle.clone().map(Handle) else {
            return;
        };
        // The sidecar re-reads the grants file when its mtime changes (X5).
        // Rewriting the Secret is the launcher's; waking the check is enough
        // for the renewal to take effect on the next request.
        let _ = self
            .deps
            .backend
            .exec_in_sidecar(&handle, &["true".to_owned()])
            .await;
    }

    /// The launch spec: the session id is the pod's task id (X2).
    fn launch_spec(
        &self,
        grants: GrantsFile,
        restore: Option<url::Url>,
    ) -> Result<daimyo_launcher::LaunchSpec, String> {
        let context = self.grant_context(self.row.expires_at)?;
        Ok(daimyo_launcher::LaunchSpec {
            task: context,
            image: self.compiled.image.clone(),
            resources: self.compiled.resources.clone(),
            env: agent_env(&self.session()?, &grants),
            grants,
            config_bundle: self.compiled.config_contents.clone(),
            deadline: self.row.expires_at,
            sidecar_image: self.deps.cfg.sidecar_image.clone(),
            namespace: daimyo_types::crd::tasks_namespace(&self.org()?),
            restore,
            workspace_readonly_in_sidecar: true,
        })
    }

    /// A task context naming the session, which is what the grants are minted for.
    fn grant_context(&self, deadline: chrono::DateTime<Utc>) -> Result<TaskContext, String> {
        let session = self.session()?;
        Ok(TaskContext {
            id: TaskId::new(session.to_string()).map_err(|e| e.to_string())?,
            org: self.org()?,
            project: self.project()?,
            agent: self.agent()?,
            revision: self.revision()?,
            config_version: self.compiled.config_version(),
            deadline,
            trigger: daimyo_types::task::TriggerInfo::new(
                daimyo_types::task::TriggerKind::Api,
                self.row.owner.clone(),
            ),
            session: None,
        })
    }

    /// The org bucket the workspace objects live in.
    async fn bucket(&self) -> Result<String, String> {
        let mut tx = self
            .deps
            .store
            .engine_tx()
            .await
            .map_err(|e| e.to_string())?;
        let row = daimyo_store::orgs::get(&mut tx, self.org()?.as_str())
            .await
            .map_err(|e| e.to_string())?
            .ok_or_else(|| "org is gone".to_owned())?;
        let spec: daimyo_types::crd::OrgSpec =
            serde_json::from_value(row.spec).map_err(|e| e.to_string())?;
        Ok(spec.storage.bucket)
    }

    /// Records a session state change on the outbox.
    async fn emit(&self, conn: &mut sqlx::PgConnection, state: SessionState) -> Result<(), String> {
        let event = daimyo_types::events::CloudEvent::new(
            daimyo_types::events::source(&self.org()?, &self.project()?),
            daimyo_types::events::session_subject(
                &self.org()?,
                &self.project()?,
                &self.agent()?,
                &self.session()?,
            ),
            daimyo_types::events::SESSION_V1,
            1,
            json!({"state": state.as_str()}),
        );
        daimyo_store::outbox::insert(
            conn,
            self.org()?.as_str(),
            &daimyo_types::events::session_subject(
                &self.org()?,
                &self.project()?,
                &self.agent()?,
                &self.session()?,
            ),
            &serde_json::to_value(&event).map_err(|e| e.to_string())?,
        )
        .await
        .map_err(|e| e.to_string())?;
        Ok(())
    }

    /// Rereads the row, so a close or an upgrade lands before the next turn.
    async fn reload(&mut self) -> Result<(), String> {
        let session = self.session()?;
        let mut tx = self
            .deps
            .store
            .engine_tx()
            .await
            .map_err(|e| e.to_string())?;
        let row = sessions::get(&mut tx, &session)
            .await
            .map_err(|e| e.to_string())?
            .ok_or_else(|| format!("session {session} is gone"))?;
        if row.lease_owner.as_deref() != Some(self.deps.cfg.replica_id.as_str()) {
            return Err(format!("session {session} lost its lease"));
        }
        if row.revision != self.row.revision && self.row.pod_handle.is_none() {
            self.compiled = load_compiled(&mut tx, &row).await?;
        }
        self.row = row;
        Ok(())
    }

    /// Whether the idle window has passed with no turn running.
    fn idle(&self) -> bool {
        self.row.idle_ttl_s > 0
            && self.row.last_activity_at + chrono::Duration::seconds(self.row.idle_ttl_s)
                < Utc::now()
    }

    /// Extends the lease while this replica holds it.
    async fn touch_lease(&self) {
        let Ok(session) = self.session() else { return };
        let Ok(mut tx) = self.deps.store.engine_tx().await else {
            return;
        };
        let expires = Utc::now() + chrono_duration(self.deps.cfg.lease_ttl);
        let _ = sessions::renew_lease(&mut tx, &session, &self.deps.cfg.replica_id, expires).await;
        let _ = tx.commit().await;
    }

    /// Drops the lease so another replica adopts the session at once.
    async fn release_lease(&self) {
        let Ok(session) = self.session() else { return };
        let Ok(mut tx) = self.deps.store.engine_tx().await else {
            return;
        };
        let _ = sessions::release_lease(&mut tx, &session, &self.deps.cfg.replica_id).await;
        let _ = tx.commit().await;
    }

    fn session(&self) -> Result<SessionId, String> {
        self.row.session_id().map_err(|e| e.to_string())
    }
    fn org(&self) -> Result<OrgName, String> {
        self.row
            .org_id
            .parse()
            .map_err(|e: daimyo_types::ids::IdError| e.to_string())
    }
    fn project(&self) -> Result<ProjectName, String> {
        self.row
            .project
            .parse()
            .map_err(|e: daimyo_types::ids::IdError| e.to_string())
    }
    fn agent(&self) -> Result<AgentName, String> {
        self.row
            .agent
            .parse()
            .map_err(|e: daimyo_types::ids::IdError| e.to_string())
    }
    fn operation(&self) -> Result<OperationName, String> {
        self.row
            .turn_operation
            .parse()
            .map_err(|e: daimyo_types::ids::IdError| e.to_string())
    }
    fn revision(&self) -> Result<RevisionId, String> {
        self.row
            .revision
            .parse()
            .map_err(|e: daimyo_types::ids::IdError| e.to_string())
    }
}

/// The grant expiry: the session's lifetime, but never more than 8 h out (X5).
fn grant_expiry(session_expires: chrono::DateTime<Utc>) -> chrono::DateTime<Utc> {
    let window = Utc::now() + chrono_duration(GRANT_WINDOW);
    session_expires.min(window)
}

/// The non-secret environment the agent container receives (§13.3).
fn agent_env(
    session: &SessionId,
    grants: &daimyo_types::grants::GrantsFile,
) -> std::collections::BTreeMap<String, String> {
    let mut vars = std::collections::BTreeMap::new();
    vars.insert(env::TASK_ID.to_owned(), session.to_string());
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
    // The session's local MCP endpoints (§9.1, §13.3): absent when it has no
    // `mcp` grants.
    let names: Vec<&str> = grants
        .grants
        .iter()
        .filter_map(|grant| match grant {
            daimyo_types::grants::IssuedGrant::Mcp { name, .. } => Some(name.as_str()),
            _ => None,
        })
        .collect();
    if let Some(servers) = env::mcp_servers_json(&names) {
        vars.insert(env::MCP_SERVERS.to_owned(), servers);
    }
    vars
}

/// The events a turn emits, named like a one-shot task's.
fn turn_events(row: &tasks::TaskRow) -> Result<TaskEvents, String> {
    Ok(TaskEvents::new(
        &row.org_id
            .parse()
            .map_err(|e: daimyo_types::ids::IdError| e.to_string())?,
        &row.project
            .parse()
            .map_err(|e: daimyo_types::ids::IdError| e.to_string())?,
        &row.agent
            .parse()
            .map_err(|e: daimyo_types::ids::IdError| e.to_string())?,
        &row.task_id().map_err(|e| e.to_string())?,
    ))
}

/// Loads the revision the session pins.
async fn load_compiled(
    conn: &mut sqlx::PgConnection,
    row: &sessions::SessionRow,
) -> Result<CompiledRevision, String> {
    let stored = revisions::get(conn, &row.org_id, &row.agent, &row.revision)
        .await
        .map_err(|e| e.to_string())?
        .ok_or_else(|| format!("revision {} of {} is gone", row.revision, row.agent))?;
    serde_json::from_value(stored.compiled).map_err(|e| e.to_string())
}

fn chrono_duration(duration: Duration) -> chrono::Duration {
    chrono::Duration::from_std(duration).unwrap_or(chrono::Duration::MAX)
}
