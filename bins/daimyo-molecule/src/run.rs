//! One run: a task's or a session's workspace, grants and A2A agent, and
//! the turns executed on it (SPEC-0003 §5, §7).
//!
//! A run is what a pod is for a container agent: it exists from the
//! engine's `POST /v1/runs` to its `DELETE`, serves the agent contract
//! (§13.1) at a capability URL, and executes each `message/stream` as one
//! fresh wasm instance of the molecule agent. Between turns nothing runs;
//! the session state and the workspace wait on disk.

use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use chrono::Utc;
use daimyo_a2a::{
    KIND_MESSAGE, KIND_STATUS_UPDATE, KIND_TASK, Message, Part, Role, StreamResult, Task,
    TaskState, TaskStatus, TaskStatusUpdateEvent,
};
use daimyo_launcher::LaunchSpec;
use daimyo_sidecar::journal::{IncomingEvent, Journal};
use daimyo_types::contract::{AgentEvent, SessionContext, SessionRole, TaskMessage};
use daimyo_types::grants::IssuedGrant;
use molecule_host::hooks::{
    ActionSpace, AgentConfig, AgentLimits, HostConfig, Outcome, RunRequest, SpawnPolicy, Status,
};
use molecule_host::limits::Limits;
use molecule_host::registry::Registry;
use molecule_host::run::Host;
use molecule_host::workspace::{Workspace, WorkspaceMode};
use serde_json::{Value, json};
use tokio::sync::{Mutex, RwLock, broadcast, mpsc, watch};

use crate::bindings::{Events, GrantGit, McpTools, Policy, RunControl};
use crate::grants::GrantsCell;
use crate::harness::{HarnessDoc, render_prompt, result_of};

/// Where a run keeps molecule's serialized session state, inside its
/// workspace so the journal and snapshots carry it (SPEC-0003 §7).
pub const STATE_DIR: &str = ".daimyo/molecule/turns";

/// How long a canceled turn may take to stop on its own before its store is
/// dropped (molecule §2.3).
const CANCEL_GRACE: Duration = Duration::from_secs(10);

/// Default model turns per run when the harness sets no `maxTurns`.
const DEFAULT_MAX_TURNS: u32 = 100;

/// Terminal A2A tasks a run keeps for `tasks/get` and `tasks/resubscribe`.
const KEPT_TASKS: usize = 8;

/// The directories of one run.
#[derive(Clone, Debug)]
pub struct RunDirs {
    /// The run's own directory, removed at teardown.
    pub root: PathBuf,
    /// The workspace, molecule's `/work`.
    pub work: PathBuf,
    /// Staging for the journal, snapshots and restores; never the workspace.
    pub spool: PathBuf,
    /// The bundle's skills, molecule's read-only `/skills`.
    pub skills: Option<PathBuf>,
}

impl RunDirs {
    /// The directories of a run rooted at `root`.
    pub fn at(root: PathBuf) -> Self {
        Self {
            work: root.join("work"),
            spool: root.join("spool"),
            skills: None,
            root,
        }
    }
}

/// What the runner shares with every run: the engine and its precompiled
/// commands, and the settings every request carries.
#[derive(Clone)]
pub struct Shared {
    /// The precompiled command components, and the engine runs execute on.
    pub registry: Registry,
    /// The model context window the agent manages against.
    pub context_window: u32,
    /// Subagent depth and concurrency (molecule §2.4).
    pub spawn: SpawnPolicy,
    /// HTTP client for model calls (no total timeout: generations stream).
    pub model_client: molecule_reqwest::Client,
    /// HTTP client for git remotes (never follows redirects).
    pub git_client: molecule_reqwest::Client,
}

/// One A2A task of a run: one turn's events, kept for replay.
struct TaskRecord {
    task: Task,
    /// Every durable event so far (deltas are live-only), replayed by
    /// `tasks/resubscribe`.
    events: Vec<StreamResult>,
    live: broadcast::Sender<StreamResult>,
    cancel: watch::Sender<bool>,
}

/// The session state a hot run carries between turns.
struct SessionState {
    /// The last turn whose outcome carried state, and that state.
    latest: Option<(u32, Vec<u8>)>,
}

/// One run.
pub struct Run {
    /// The workload id (task or session).
    pub workload: String,
    /// The capability segment of the run's A2A URL.
    pub secret: String,
    /// When the run must be finished by; the reaper removes it 5 min later.
    pub deadline: chrono::DateTime<Utc>,
    /// The run's directories.
    pub dirs: RunDirs,
    /// The grants the run holds.
    pub grants: Arc<GrantsCell>,
    spec: LaunchSpec,
    doc: HarnessDoc,
    agent: Arc<[u8]>,
    shared: Shared,
    mcp: Arc<McpTools>,
    journal: Option<Arc<Mutex<Journal>>>,
    state: Mutex<SessionState>,
    tasks: RwLock<Vec<TaskRecord>>,
    /// One turn at a time: a session's turns are sequential (§11a.3).
    turn: Mutex<()>,
    /// Set once the run is being torn down: a turn still finishing must not
    /// journal the workspace its teardown is about to delete.
    removed: std::sync::atomic::AtomicBool,
}

/// A request the run refused before any turn ran.
#[derive(Debug, thiserror::Error)]
pub enum RunError {
    /// The message is not a contract message for this run.
    #[error("{0}")]
    Invalid(String),
    /// No such A2A task.
    #[error("task not found")]
    NotFound,
    /// The task already ended.
    #[error("task cannot be canceled")]
    NotCancelable,
}

impl Run {
    /// A run over prepared `dirs`.
    #[allow(clippy::too_many_arguments)]
    pub fn new(
        spec: LaunchSpec,
        doc: HarnessDoc,
        agent: Arc<[u8]>,
        shared: Shared,
        dirs: RunDirs,
        journal: Option<Journal>,
        secret: String,
    ) -> Self {
        let grants = Arc::new(GrantsCell::new(spec.grants.clone()));
        Self {
            workload: spec.target.workload.to_string(),
            secret,
            deadline: spec.deadline,
            mcp: Arc::new(McpTools::new(grants.clone())),
            grants,
            doc,
            agent,
            shared,
            dirs,
            journal: journal.map(|journal| Arc::new(Mutex::new(journal))),
            state: Mutex::new(SessionState { latest: None }),
            tasks: RwLock::new(Vec::new()),
            turn: Mutex::new(()),
            removed: std::sync::atomic::AtomicBool::new(false),
            spec,
        }
    }

    /// The run's journal, when its grants carry a sink.
    pub fn journal(&self) -> Option<&Arc<Mutex<Journal>>> {
        self.journal.as_ref()
    }

    /// The agent the run serves, for its agent card.
    pub fn agent_name(&self) -> String {
        self.spec.target.agent.to_string()
    }

    /// The operations the run serves, for its agent card.
    pub fn operations(&self) -> Vec<String> {
        self.doc
            .operations
            .iter()
            .map(|operation| operation.name.clone())
            .collect()
    }

    /// Whether a turn is running now (`GET /status`).
    pub async fn busy(&self) -> bool {
        self.tasks
            .read()
            .await
            .iter()
            .any(|record| !record.task.status.state.is_terminal())
    }

    /// Cancels every running turn; the store is dropped after the grace.
    pub async fn cancel_all(&self) {
        for record in self.tasks.read().await.iter() {
            record.cancel.send(true).ok();
        }
    }

    /// Tears the run down: cancels its turn and waits until the turn is over
    /// (its cooperative stop, else the hard kill after [`CANCEL_GRACE`]), so
    /// the caller can delete the directory with no turn left writing to it or
    /// journaling it.
    pub async fn retire(&self) {
        self.removed
            .store(true, std::sync::atomic::Ordering::SeqCst);
        self.cancel_all().await;
        let bound = CANCEL_GRACE + Duration::from_secs(10);
        if tokio::time::timeout(bound, self.turn.lock()).await.is_err() {
            tracing::warn!(workload = %self.workload, "a turn outlived its cancel; removing the run anyway");
        }
    }

    /// Whether the run is being torn down.
    fn retired(&self) -> bool {
        self.removed.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// `message/stream`: starts the turn and returns its live stream.
    pub async fn start_turn(
        self: &Arc<Self>,
        message: Message,
    ) -> Result<broadcast::Receiver<StreamResult>, RunError> {
        let data = message
            .parts
            .iter()
            .find_map(Part::data_value)
            .cloned()
            .ok_or_else(|| RunError::Invalid("message needs one data part".to_owned()))?;
        let task_message: TaskMessage = serde_json::from_value(Value::Object(data))
            .map_err(|error| RunError::Invalid(error.to_string()))?;
        let operation = self
            .doc
            .operation(task_message.operation.as_str())
            .cloned()
            .ok_or_else(|| {
                RunError::Invalid(format!("unknown operation {}", task_message.operation))
            })?;

        let task_id = ulid::Ulid::generate().to_string();
        let context_id = task_message
            .task
            .session
            .as_ref()
            .map(|session| session.id.to_string())
            .unwrap_or_else(|| task_message.task.id.to_string());
        let (live, receiver) = broadcast::channel(1024);
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let task = Task {
            kind: KIND_TASK.to_owned(),
            id: task_id.clone(),
            context_id: context_id.clone(),
            status: status_of(TaskState::Submitted, None),
            history: Some(vec![message]),
            artifacts: None,
            metadata: None,
        };
        let opening = StreamResult::Task(task.clone());
        {
            let mut tasks = self.tasks.write().await;
            prune(&mut tasks);
            tasks.push(TaskRecord {
                task,
                events: vec![opening.clone()],
                live: live.clone(),
                cancel: cancel_tx,
            });
        }
        live.send(opening).ok();

        let run = Arc::clone(self);
        tokio::spawn(async move {
            let turn = Turn {
                run: Arc::clone(&run),
                task_id,
                context_id,
            };
            let terminal = turn.execute(task_message, operation, cancel_rx).await;
            turn.emit(terminal).await;
        });
        Ok(receiver)
    }

    /// `tasks/get`.
    pub async fn task(&self, id: &str) -> Result<Task, RunError> {
        self.tasks
            .read()
            .await
            .iter()
            .find(|record| record.task.id == id)
            .map(|record| record.task.clone())
            .ok_or(RunError::NotFound)
    }

    /// `tasks/cancel`: the running turn stops at its next step.
    pub async fn cancel(&self, id: &str) -> Result<Task, RunError> {
        let tasks = self.tasks.read().await;
        let record = tasks
            .iter()
            .find(|record| record.task.id == id)
            .ok_or(RunError::NotFound)?;
        if record.task.status.state.is_terminal() {
            return Err(RunError::NotCancelable);
        }
        record.cancel.send(true).ok();
        Ok(record.task.clone())
    }

    /// `tasks/resubscribe`: the events so far, then the live tail.
    pub async fn resubscribe(
        &self,
        id: &str,
    ) -> Result<(Vec<StreamResult>, Option<broadcast::Receiver<StreamResult>>), RunError> {
        let tasks = self.tasks.read().await;
        let record = tasks
            .iter()
            .find(|record| record.task.id == id)
            .ok_or(RunError::NotFound)?;
        // Recording takes the write lock this read lock excludes, so the
        // replay and the live tail are disjoint and gapless.
        let live = (!record.task.status.state.is_terminal()).then(|| record.live.subscribe());
        Ok((record.events.clone(), live))
    }

    /// Records `result` on task `id` and sends it live; deltas are only sent.
    async fn record(&self, id: &str, result: StreamResult, durable: bool) {
        let mut tasks = self.tasks.write().await;
        let Some(record) = tasks.iter_mut().find(|record| record.task.id == id) else {
            return;
        };
        if let StreamResult::StatusUpdate(update) = &result {
            record.task.status = update.status.clone();
        }
        if durable {
            record.events.push(result.clone());
        }
        record.live.send(result).ok();
    }

    /// The session state a turn starts from, and the history to replay when
    /// no saved state covers it (SPEC-0003 §7).
    async fn session_start(
        &self,
        session: Option<&SessionContext>,
    ) -> (
        Option<Vec<u8>>,
        Vec<daimyo_types::contract::SessionHistoryEntry>,
    ) {
        let Some(session) = session else {
            return (None, Vec::new());
        };
        if !session.resumed {
            let state = self.state.lock().await;
            return (
                state.latest.as_ref().map(|(_, bytes)| bytes.clone()),
                Vec::new(),
            );
        }
        let history = session.history.clone().unwrap_or_default();
        let last = history
            .iter()
            .filter(|entry| entry.role == SessionRole::Agent)
            .map(|entry| entry.turn)
            .max();
        let Some(last) = last else {
            return (None, Vec::new());
        };
        let work = self.dirs.work.clone();
        let read = tokio::task::spawn_blocking(move || {
            let root = crate::files::open_root(&work)?;
            crate::files::read_beneath(&root, &state_path(last), "session state")
                .map_err(std::io::Error::other)
        })
        .await;
        match read {
            Ok(Ok(bytes)) => (Some(bytes), Vec::new()),
            _ => (None, history),
        }
    }

    /// Saves a turn's outcome state, on disk for the journal and in memory
    /// for the next hot turn. Written beneath the workspace root, so a
    /// `.daimyo` link the guest planted cannot redirect it.
    async fn save_state(&self, turn: u32, bytes: &[u8]) -> std::io::Result<()> {
        let work = self.dirs.work.clone();
        let contents = bytes.to_vec();
        tokio::task::spawn_blocking(move || {
            let root = crate::files::open_root(&work)?;
            let path = state_path(turn);
            let partial = path.with_extension("partial");
            crate::files::write_beneath(&root, &partial, &contents)
                .map_err(std::io::Error::other)?;
            cap_primitives::fs::rename(&root, &partial, &root, &path)
        })
        .await
        .map_err(std::io::Error::other)??;
        self.state.lock().await.latest = Some((turn, bytes.to_vec()));
        Ok(())
    }

    /// The system prompt: a short frame naming the workspace and the git
    /// remotes the grants allow, then the agent's own prompt.
    fn system_prompt(&self) -> String {
        let mut prompt = String::from(
            "You are an agent running in Daimyo. Your workspace is /work; files you create there persist for this task or session.",
        );
        let remotes: Vec<String> = self
            .grants
            .current()
            .file
            .grants
            .iter()
            .filter_map(|grant| match grant {
                IssuedGrant::Git {
                    upstream,
                    repo,
                    access,
                    ..
                } => Some(format!(
                    "- {}/{}.git ({})",
                    upstream.as_str().trim_end_matches('/'),
                    repo.replace('*', "<project>"),
                    match access {
                        daimyo_types::crd::GitAccess::Read => "read",
                        daimyo_types::crd::GitAccess::Write => "read and push",
                    }
                )),
                _ => None,
            })
            .collect();
        if !remotes.is_empty() {
            prompt.push_str(
                "\n\nGit remotes you may use with the `git` command (clone, fetch, pull, push over https):\n",
            );
            prompt.push_str(&remotes.join("\n"));
        }
        if let Some(own) = &self.doc.system_prompt {
            prompt.push_str("\n\n");
            prompt.push_str(own);
        }
        prompt
    }

    /// The environment the agent starts with: git attribution only, never a
    /// credential. A per-agent identity's launch env sets it (§9.1); without
    /// one, commits name the agent so `git commit` works at all.
    fn agent_env(&self) -> Vec<(String, String)> {
        let target = &self.spec.target;
        let name = format!("daimyo-{}-{}", target.org, target.agent);
        let email = format!("{}.{}@daimyo.invalid", target.agent, target.org);
        [
            ("GIT_AUTHOR_NAME", &name),
            ("GIT_COMMITTER_NAME", &name),
            ("GIT_AUTHOR_EMAIL", &email),
            ("GIT_COMMITTER_EMAIL", &email),
        ]
        .into_iter()
        .map(|(key, default)| {
            let value = self
                .spec
                .env
                .get(key)
                .cloned()
                .unwrap_or_else(|| default.clone());
            (key.to_owned(), value)
        })
        .collect()
    }
}

/// The run's model provider, noting when the agent first calls it: the
/// instance has started and the agent loop is up by then. The time is set
/// at runtime, once, so a `OnceLock` holds it.
struct TimedModel {
    inner: Arc<dyn molecule_host::hooks::ModelProvider>,
    started: Instant,
    first_call: Arc<std::sync::OnceLock<Duration>>,
}

#[async_trait::async_trait]
impl molecule_host::hooks::ModelProvider for TimedModel {
    async fn complete(
        &self,
        request: molecule_host::hooks::ChatRequest,
    ) -> anyhow::Result<Box<dyn molecule_host::hooks::ModelCompletionStream>> {
        let _ = self.first_call.set(self.started.elapsed());
        self.inner.complete(request).await
    }
}

/// `.daimyo/molecule/turns/<turn>.bin`, relative to the workspace.
pub fn state_path(turn: u32) -> PathBuf {
    Path::new(STATE_DIR).join(format!("{turn}.bin"))
}

/// Runs journal I/O (packing, compression, S3 PUTs) off the async workers
/// the runner's runs share, so one run's large sync cannot stall every other
/// run's streams and health checks. The runner runs a multi-threaded runtime.
fn offload<F: Future>(work: F) -> F::Output {
    tokio::task::block_in_place(|| tokio::runtime::Handle::current().block_on(work))
}

/// Drops the oldest terminal records past [`KEPT_TASKS`].
fn prune(tasks: &mut Vec<TaskRecord>) {
    let terminal = tasks
        .iter()
        .filter(|record| record.task.status.state.is_terminal())
        .count();
    let mut excess = terminal.saturating_sub(KEPT_TASKS);
    tasks.retain(|record| {
        if excess > 0 && record.task.status.state.is_terminal() {
            excess -= 1;
            false
        } else {
            true
        }
    });
}

/// How a turn ended, as its final A2A status.
enum Terminal {
    Completed(Value),
    Canceled,
    Failed { message: String, budget: bool },
}

/// One turn in flight.
struct Turn {
    run: Arc<Run>,
    task_id: String,
    context_id: String,
}

impl Turn {
    /// Runs the agent once and returns how the turn ended.
    async fn execute(
        &self,
        message: TaskMessage,
        operation: crate::harness::Operation,
        mut cancel: watch::Receiver<bool>,
    ) -> Terminal {
        let run = &self.run;
        let _one_at_a_time = run.turn.lock().await;
        let started = Instant::now();
        let session = message.task.session.as_ref();
        let turn_number = session.map(|session| session.turn);

        if let (Some(journal), Some(turn)) = (&run.journal, turn_number)
            && let Err(error) = offload(async { journal.lock().await.begin_turn(turn).await })
        {
            return failed(format!("the journal could not start turn {turn}: {error}"));
        }

        let (state, history) = run.session_start(session).await;
        let input = match render_prompt(&operation, &message.input, &history) {
            Ok(prompt) => prompt,
            Err(error) => return failed(error),
        };
        let remaining = (message.task.deadline - Utc::now())
            .to_std()
            .unwrap_or(Duration::ZERO);
        if remaining.is_zero() {
            return failed("the task deadline has passed".to_owned());
        }
        let current = run.grants.current();
        let Some((model_url, model_key)) = current.model() else {
            return failed("the run holds no model grant".to_owned());
        };
        let request = RunRequest {
            input,
            config: AgentConfig {
                system_prompt: run.system_prompt(),
                action_space: if run.doc.files_enabled() {
                    ActionSpace::Tools
                } else {
                    ActionSpace::Bash
                },
                limits: AgentLimits {
                    max_turns: run.doc.max_turns.unwrap_or(DEFAULT_MAX_TURNS),
                    deadline_ms: u64::try_from(remaining.as_millis()).unwrap_or(u64::MAX),
                    context_window: run.shared.context_window,
                    spawn_depth_remaining: run.shared.spawn.max_depth,
                    spawn_max_concurrency: run.shared.spawn.max_concurrency,
                },
                answer_schema: operation
                    .structured
                    .then(|| operation.output_schema.as_ref().map(Value::to_string))
                    .flatten(),
                plan: true,
            },
            session: state,
        };

        let control = RunControl::new();
        let (events_tx, mut events_rx) = mpsc::unbounded_channel();
        let first_call = Arc::new(std::sync::OnceLock::new());
        let memory_bytes = daimyo_types::quantity::value(&run.spec.resources.memory)
            .map(|bytes| bytes as usize)
            .unwrap_or(2 << 30);
        let mut config = HostConfig::new(run.shared.registry.clone())
            .limits(Limits {
                epoch_deadline: remaining,
                memory_bytes,
            })
            .model_provider(Arc::new(TimedModel {
                inner: molecule_cli::model::provider_with_key(
                    run.shared.model_client.clone(),
                    model_url.as_str(),
                    molecule_cli::config::Api::Openai,
                    Some(run.doc.model.clone()),
                    Some(model_key.expose().to_owned()),
                ),
                started,
                first_call: first_call.clone(),
            }))
            .policy_hook(Arc::new(Policy::new(run.grants.clone(), control.clone())))
            .event_sink(Arc::new(Events::new(events_tx)))
            .git_remote(Arc::new(GrantGit::new(
                run.grants.clone(),
                run.shared.git_client.clone(),
            )))
            .spawn_policy(run.shared.spawn)
            .agent_env(run.agent_env());
        if run.mcp.any() {
            config = config.tool_provider(run.mcp.clone());
        }
        if let Some(skills) = &run.dirs.skills {
            config = config.skills_dir(skills.clone());
        }
        let workspace = Workspace::new(run.dirs.work.clone(), WorkspaceMode::ReadWrite);
        let mut handle = Host::new(config).run_agent_with_control(
            &run.agent,
            workspace,
            request,
            Some(Arc::new(control) as Arc<dyn molecule_host::hooks::ControlSource>),
        );
        handle.set_grace_period(CANCEL_GRACE);
        self.emit_status(TaskState::Working, None).await;
        tracing::info!(workload = %run.workload, task = %self.task_id, turn = ?turn_number,
            start_ms = started.elapsed().as_millis() as u64, "turn started");

        // The handle's own event queue closes when the run's store is gone,
        // which is the completion signal; events themselves arrive through
        // the run's sink, which never drops one.
        let mut done = handle.events();
        let mut first_event = None;
        loop {
            tokio::select! {
                tagged = done.recv() => if tagged.is_none() { break },
                Some(event) = events_rx.recv() => {
                    first_event.get_or_insert_with(|| started.elapsed());
                    self.forward(event, turn_number).await;
                }
                changed = cancel.changed() => {
                    if changed.is_ok() && *cancel.borrow() {
                        handle.cancel("canceled by daimyo");
                    }
                }
            }
        }
        let outcome = handle.join().await;
        while let Ok(event) = events_rx.try_recv() {
            self.forward(event, turn_number).await;
        }
        // `agent_ready_ms`: message to the agent's first model request, i.e.
        // instance start plus the agent's own setup (SPEC-0003 §12).
        tracing::info!(workload = %run.workload, task = %self.task_id,
            agent_ready_ms = first_call.get().map(|elapsed: &Duration| elapsed.as_millis() as u64),
            first_event_ms = first_event.map(|elapsed| elapsed.as_millis() as u64),
            total_ms = started.elapsed().as_millis() as u64, "turn ended");

        let terminal = match outcome {
            Ok(outcome) => self.settle(outcome, turn_number, &operation).await,
            Err(error) if *cancel.borrow() => {
                tracing::info!(workload = %run.workload, %error, "the canceled turn was stopped");
                Terminal::Canceled
            }
            Err(error) => failed(format!("{error:#}")),
        };
        if let Some(journal) = &run.journal
            && !run.retired()
            && let Err(error) = offload(async { journal.lock().await.sync().await })
        {
            return failed(format!(
                "the turn's workspace could not be journaled: {error}"
            ));
        }
        terminal
    }

    /// Saves the outcome's session state and maps its status.
    async fn settle(
        &self,
        outcome: Outcome,
        turn: Option<u32>,
        operation: &crate::harness::Operation,
    ) -> Terminal {
        if let Some(turn) = turn
            && !outcome.session.is_empty()
            && let Err(error) = self.run.save_state(turn, &outcome.session).await
        {
            return failed(format!("the session state could not be saved: {error}"));
        }
        match outcome.status {
            Status::Completed => Terminal::Completed(json!({
                "result": result_of(operation, &outcome.answer),
            })),
            Status::Stuck => Terminal::Completed(json!({
                "blocked": {"reason": "stuck", "details": {"answer": outcome.answer}},
            })),
            Status::Canceled => Terminal::Canceled,
            Status::Failed => failed(if outcome.answer.is_empty() {
                "the agent failed".to_owned()
            } else {
                outcome.answer
            }),
        }
    }

    /// Relays one agent event: durable events go to the journal and the
    /// task's replay record; deltas only live.
    async fn forward(&self, event: AgentEvent, turn: Option<u32>) {
        let delta = matches!(event, AgentEvent::TextDelta { .. });
        if !delta
            && !self.run.retired()
            && let Some(journal) = &self.run.journal
        {
            let appended = offload(async {
                journal
                    .lock()
                    .await
                    .append(vec![IncomingEvent {
                        turn,
                        event: event.clone(),
                    }])
                    .await
            });
            if let Err(error) = appended {
                tracing::warn!(workload = %self.run.workload, %error, "an event could not be journaled");
            }
        }
        let data = serde_json::to_value(&event).expect("an agent event is JSON");
        let update = status_event(
            &self.task_id,
            &self.context_id,
            TaskState::Working,
            Some(data),
            false,
        );
        self.run.record(&self.task_id, update, !delta).await;
    }

    async fn emit_status(&self, state: TaskState, data: Option<Value>) {
        let update = status_event(&self.task_id, &self.context_id, state, data, false);
        self.run.record(&self.task_id, update, true).await;
    }

    /// Sends the turn's final status.
    async fn emit(&self, terminal: Terminal) {
        let (state, data) = match terminal {
            Terminal::Completed(data) => (TaskState::Completed, Some(data)),
            Terminal::Canceled => (TaskState::Canceled, None),
            Terminal::Failed { message, budget } => {
                let mut data = json!({ "message": message });
                if budget {
                    data["reason"] = json!("budget");
                }
                (TaskState::Failed, Some(data))
            }
        };
        let update = status_event(&self.task_id, &self.context_id, state, data, true);
        self.run.record(&self.task_id, update, true).await;
    }
}

/// A failure, `budget` when the model gateway refused for spent budget
/// (LiteLLM: "Budget has been exceeded").
fn failed(message: String) -> Terminal {
    let budget = message.to_ascii_lowercase().contains("budget");
    Terminal::Failed { message, budget }
}

fn status_of(state: TaskState, data: Option<Value>) -> TaskStatus {
    TaskStatus {
        state,
        message: data.map(|data| Message {
            kind: KIND_MESSAGE.to_owned(),
            role: Role::Agent,
            parts: vec![Part::data(data).expect("status data is a json object")],
            message_id: ulid::Ulid::generate().to_string(),
            task_id: None,
            context_id: None,
            metadata: None,
            extensions: Vec::new(),
            reference_task_ids: Vec::new(),
        }),
        timestamp: Some(Utc::now().to_rfc3339()),
    }
}

fn status_event(
    task_id: &str,
    context_id: &str,
    state: TaskState,
    data: Option<Value>,
    is_final: bool,
) -> StreamResult {
    StreamResult::StatusUpdate(TaskStatusUpdateEvent {
        kind: KIND_STATUS_UPDATE.to_owned(),
        task_id: task_id.to_owned(),
        context_id: context_id.to_owned(),
        status: status_of(state, data),
        is_final,
        metadata: None,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn budget_refusals_fail_with_reason_budget() {
        let Terminal::Failed { budget, .. } = failed(
            "agent error: model: 400 Budget has been exceeded! Current cost: 1.2".to_owned(),
        ) else {
            panic!("a failure");
        };
        assert!(budget);
        let Terminal::Failed { budget, .. } = failed("agent error: model: 502".to_owned()) else {
            panic!("a failure");
        };
        assert!(!budget);
    }
}
