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
    Artifact, KIND_ARTIFACT_UPDATE, KIND_MESSAGE, KIND_STATUS_UPDATE, KIND_TASK, Message, Part,
    Role, StreamResult, Task, TaskArtifactUpdateEvent, TaskState, TaskStatus,
    TaskStatusUpdateEvent,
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

use crate::artifacts::UploadedArtifact;
use crate::bindings::{
    CodeModeContext, Events, GrantGit, McpTools, Policy, RunControl, SharedMcpTools,
};
use crate::grants::GrantsCell;
use crate::harness::{HarnessDoc, render_prompt, result_of};
use crate::http_egress::{GrantHttpHandler, http_grant_env};
use crate::mcp_cache::{McpToolCache, scope_of};
use crate::memory::{
    IndexShown, MoleculeMemorySyncer, ResolvedMemoryMount, ResolvedPvcMount, SyncResult,
    memory_env_var, render_memory_brief, resolve_memory_mounts,
};

/// Where a run keeps molecule's serialized session state, inside its
/// workspace so the journal and snapshots carry it (SPEC-0003 §7).
pub const STATE_DIR: &str = ".daimyo/molecule/turns";

/// How long a canceled turn may take to stop on its own before its store is
/// dropped (molecule §2.3).
const CANCEL_GRACE: Duration = Duration::from_secs(10);

/// The job registry a session run holds across turns, or none.
///
/// Jobs exist only when the revision's compiled `sessions.backgroundJobs` is
/// on: a session with jobs off must not advertise or accept
/// `run_in_background`. A task workload never holds a registry.
fn session_jobs(spec: &LaunchSpec, doc: &HarnessDoc) -> Option<molecule_host::jobs::SessionJobs> {
    (doc.jobs_enabled() && spec.target.workload.session().is_some())
        .then(molecule_host::jobs::SessionJobs::new)
}

/// Posts native snapshots to the engine through the run's own API grant.
struct JobReporter {
    session: daimyo_types::ids::SessionId,
    generation: String,
    grants: Arc<GrantsCell>,
    client: reqwest::Client,
    seen: Arc<Mutex<std::collections::BTreeMap<String, String>>>,
    pending: Arc<Mutex<std::collections::BTreeMap<String, daimyo_types::jobs::JobReport>>>,
    registration: Arc<Mutex<()>>,
    reserved: Arc<Mutex<std::collections::BTreeSet<String>>>,
    spool: PathBuf,
    journal: Option<Arc<Mutex<Journal>>>,
    turn: Arc<Mutex<()>>,
    dirty: Arc<std::sync::atomic::AtomicBool>,
    /// Engine job id for each native id, recorded from an accepted report.
    ids: Arc<Mutex<std::collections::BTreeMap<String, String>>>,
}

impl Clone for JobReporter {
    fn clone(&self) -> Self {
        Self {
            session: self.session.clone(),
            generation: self.generation.clone(),
            grants: Arc::clone(&self.grants),
            client: self.client.clone(),
            seen: Arc::clone(&self.seen),
            pending: Arc::clone(&self.pending),
            registration: Arc::clone(&self.registration),
            reserved: Arc::clone(&self.reserved),
            spool: self.spool.clone(),
            journal: self.journal.clone(),
            turn: self.turn.clone(),
            dirty: self.dirty.clone(),
            ids: Arc::clone(&self.ids),
        }
    }
}

impl JobReporter {
    fn from_spec(
        spec: &LaunchSpec,
        work: &Path,
        journal: Option<Arc<Mutex<Journal>>>,
        turn: Arc<Mutex<()>>,
        grants: Arc<GrantsCell>,
    ) -> Option<Self> {
        let session = spec.target.workload.session()?.clone();
        let generation = spec.env.get("DAIMYO_JOB_GENERATION")?.clone();
        grants.current().daimyo_api()?;
        let spool = work.join(".daimyo/molecule/job-reports.json");
        let pending: std::collections::BTreeMap<String, daimyo_types::jobs::JobReport> =
            match std::fs::read(&spool) {
                Ok(bytes) => serde_json::from_slice(&bytes).ok()?,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Default::default(),
                Err(_) => return None,
            };
        if pending.len() > 512 {
            return None;
        }
        let pending = pending
            .into_iter()
            .filter(|(_, report)| report.generation == generation)
            .collect();
        Some(Self {
            pending: Arc::new(Mutex::new(pending)),
            registration: Arc::new(Mutex::new(())),
            reserved: Arc::new(Mutex::new(std::collections::BTreeSet::new())),
            spool,
            journal,
            turn,
            dirty: Arc::new(std::sync::atomic::AtomicBool::new(true)),
            session,
            generation,
            grants,
            client: reqwest::Client::builder()
                .timeout(Duration::from_secs(10))
                .build()
                .expect("job report HTTP client"),
            seen: Arc::new(Mutex::new(std::collections::BTreeMap::new())),
            ids: Arc::new(Mutex::new(std::collections::BTreeMap::new())),
        })
    }

    async fn persist(
        &self,
        reports: &std::collections::BTreeMap<String, daimyo_types::jobs::JobReport>,
    ) -> Result<(), String> {
        self.persist_at(&self.spool, reports).await
    }

    async fn persist_at(
        &self,
        path: &Path,
        reports: &std::collections::BTreeMap<String, daimyo_types::jobs::JobReport>,
    ) -> Result<(), String> {
        let bytes = serde_json::to_vec(reports).map_err(|error| error.to_string())?;
        std::fs::create_dir_all(path.parent().expect("spool parent"))
            .map_err(|error| error.to_string())?;
        let temporary = path.with_extension("tmp");
        use std::io::Write;
        let mut file = std::fs::File::create(&temporary).map_err(|error| error.to_string())?;
        file.write_all(&bytes)
            .and_then(|_| file.sync_all())
            .map_err(|error| error.to_string())?;
        std::fs::rename(temporary, path).map_err(|error| error.to_string())?;
        std::fs::File::open(path.parent().expect("spool parent"))
            .and_then(|directory| directory.sync_all())
            .map_err(|error| error.to_string())?;
        self.dirty.store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(())
    }

    async fn enqueue(
        &self,
        key: String,
        report: daimyo_types::jobs::JobReport,
    ) -> Result<(), String> {
        let mut pending = self.pending.lock().await;
        if pending.len() >= 512 && !pending.contains_key(&key) {
            return Err("background job report spool is full".to_owned());
        }
        if pending.get(&key).is_some_and(|prior| {
            prior.consumed_by.is_none()
                && (prior.job.state.is_terminal() && !report.job.state.is_terminal()
                    || prior.job.output_cursor > report.job.output_cursor)
        }) {
            return Ok(());
        }
        pending.insert(key, report);
        self.persist(&pending).await
    }

    fn retry(&self, period: Duration) -> tokio::task::JoinHandle<()> {
        let reporter = self.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(period);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            loop {
                interval.tick().await;
                reporter.flush().await;
                // Foreground turns own journal segmentation. Archive only
                // changed idle spool state, not every timer tick or POST.
                if let Ok(_idle) = reporter.turn.try_lock()
                    && reporter
                        .dirty
                        .swap(false, std::sync::atomic::Ordering::SeqCst)
                    && let Some(journal) = &reporter.journal
                    && let Err(error) = journal.lock().await.sync().await
                {
                    reporter
                        .dirty
                        .store(true, std::sync::atomic::Ordering::SeqCst);
                    tracing::warn!(%error, "could not journal background reports");
                }
            }
        })
    }

    async fn flush(&self) {
        self.flush_for_task(None).await;
    }

    async fn flush_for_task(&self, task: Option<&str>) {
        let reports: Vec<_> = self
            .pending
            .lock()
            .await
            .iter()
            .filter(|(_, report)| {
                task.is_none_or(|task| report.consumed_by.as_deref() == Some(task))
            })
            .map(|(key, report)| (key.clone(), report.clone()))
            .collect();
        for (key, report) in reports {
            let sent = match (
                report.consumed_by.as_ref(),
                report.job.delivery_error.as_ref(),
            ) {
                (Some(_), Some(error)) => Err(error.clone()),
                _ => self.send_report(&report).await,
            };
            if let Err(error) = sent {
                if report.consumed_by.is_some() && error.starts_with("job report refused: 409") {
                    // A released/reassigned claim must not be stolen by a
                    // stale receipt. Retain the refusal for inspection, but
                    // do not keep retrying a definitive engine decision.
                    let mut pending = self.pending.lock().await;
                    if let Some(current) = pending.get_mut(&key) {
                        current.job.delivery_error = Some(error.clone());
                    }
                    let path = self.spool.with_extension("rejected.json");
                    let rejected = match std::fs::read(&path) {
                        Ok(bytes) => serde_json::from_slice::<
                            std::collections::BTreeMap<String, daimyo_types::jobs::JobReport>,
                        >(&bytes)
                        .map_err(|error| error.to_string()),
                        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {
                            Ok(Default::default())
                        }
                        Err(error) => Err(error.to_string()),
                    };
                    let archived = match rejected {
                        Ok(mut rejected) => {
                            if let Some(current) = pending.get(&key) {
                                rejected.insert(key.clone(), current.clone());
                            }
                            while rejected.len() > 256 {
                                rejected.pop_first();
                            }
                            self.persist_at(&path, &rejected).await
                        }
                        Err(error) => Err(error),
                    };
                    match archived {
                        Ok(()) => {
                            pending.remove(&key);
                            if let Err(error) = self.persist(&pending).await {
                                tracing::error!(%error, "could not journal archived receipt removal");
                            }
                        }
                        Err(error) => {
                            tracing::error!(%error, "could not journal refused completion receipt")
                        }
                    }
                }
                tracing::warn!(%error, event_id = %report.event_id, "retaining background job report");
                continue;
            }
            let mut pending = self.pending.lock().await;
            if pending
                .get(&key)
                .is_some_and(|current| current.event_id == report.event_id)
            {
                pending.remove(&key);
                if let Err(error) = self.persist(&pending).await {
                    tracing::warn!(%error, "could not journal acknowledged background reports");
                }
            }
        }
    }

    fn generation(&self) -> &str {
        &self.generation
    }
}

impl JobReporter {
    async fn publish(
        &self,
        snapshot: molecule_host::bindings::molecule::agent::types::JobSnapshot,
        task: &str,
        turn: u32,
    ) -> Result<Option<String>, String> {
        let Some(report) = self.report(snapshot, task, turn).await? else {
            return Ok(None);
        };
        self.send_report(&report).await.map(Some)
    }

    async fn report(
        &self,
        snapshot: molecule_host::bindings::molecule::agent::types::JobSnapshot,
        task: &str,
        turn: u32,
    ) -> Result<Option<daimyo_types::jobs::JobReport>, String> {
        let signature = format!(
            "{}:{:?}:{}",
            job_state(snapshot.state).as_str(),
            snapshot.exit_code,
            snapshot.output_cursor
        );
        {
            let seen = self.seen.lock().await;
            if seen
                .get(&snapshot.native_id)
                .is_some_and(|prior| prior == &signature)
            {
                return Ok(None);
            }
        }
        let now = Utc::now();
        let terminal = !matches!(
            snapshot.state,
            molecule_host::bindings::molecule::agent::types::JobState::Running
                | molecule_host::bindings::molecule::agent::types::JobState::Stopping
        );
        let job = daimyo_types::jobs::BackgroundJob {
            id: format!("native:{}:{}", self.generation, snapshot.native_id),
            session: self.session.clone(),
            generation: self.generation.clone(),
            native_id: snapshot.native_id.clone(),
            revision: 1,
            kind: match snapshot.kind {
                molecule_host::bindings::molecule::agent::types::JobKind::Agent => {
                    daimyo_types::jobs::JobKind::Subagent
                }
                molecule_host::bindings::molecule::agent::types::JobKind::Command => {
                    daimyo_types::jobs::JobKind::Command
                }
            },
            mode: job_mode(snapshot.mode),
            origin_task: task.to_string(),
            origin_turn: turn,
            parent_tool_call_id: snapshot.parent_tool_call_id,
            parent_job_id: match snapshot.parent_native_id {
                Some(native) => Some(
                    self.ids
                        .lock()
                        .await
                        .get(&native)
                        .cloned()
                        .ok_or_else(|| format!("parent job {native} is not registered"))?,
                ),
                None => None,
            },
            label: snapshot.label,
            state: match snapshot.state {
                molecule_host::bindings::molecule::agent::types::JobState::Running => {
                    daimyo_types::jobs::JobState::Running
                }
                molecule_host::bindings::molecule::agent::types::JobState::Stopping => {
                    daimyo_types::jobs::JobState::Stopping
                }
                molecule_host::bindings::molecule::agent::types::JobState::Succeeded => {
                    daimyo_types::jobs::JobState::Succeeded
                }
                molecule_host::bindings::molecule::agent::types::JobState::Failed => {
                    daimyo_types::jobs::JobState::Failed
                }
                molecule_host::bindings::molecule::agent::types::JobState::Canceled => {
                    daimyo_types::jobs::JobState::Canceled
                }
                molecule_host::bindings::molecule::agent::types::JobState::Lost => {
                    daimyo_types::jobs::JobState::Lost
                }
            },
            created_at: now,
            started_at: Some(now),
            ended_at: terminal.then_some(now),
            command: snapshot.command,
            cwd: snapshot.cwd,
            exit_code: snapshot.exit_code,
            summary: snapshot.summary,
            result: snapshot
                .result_json
                .as_deref()
                .and_then(|text| serde_json::from_str(text).ok()),
            output_cursor: Some(snapshot.output_cursor),
            output_snapshot: snapshot.output_snapshot.map(job_output_snapshot),
            delivery_error: None,
            child_task: None,
        };
        let report = daimyo_types::jobs::JobReport {
            generation: self.generation.clone(),
            event_id: format!("{}:{}:{signature}", self.generation, job.native_id),
            job,
            consumed_by: None,
        };
        Ok(Some(report))
    }

    async fn send_report(&self, report: &daimyo_types::jobs::JobReport) -> Result<String, String> {
        let current = self.grants.current();
        let (upstream, token) = current
            .daimyo_api()
            .ok_or_else(|| "the run holds no Daimyo API grant".to_owned())?;
        let url = upstream
            .join(&format!("v1/sessions/{}/job-events", self.session))
            .expect("session job URL");
        let response = self
            .client
            .post(url)
            .bearer_auth(token.expose())
            .json(&report)
            .send()
            .await;
        let response = response.map_err(|error| format!("job report failed: {error}"))?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            return Err(format!("job report refused: {status} {body}"));
        }
        let stored = response
            .json::<daimyo_types::jobs::BackgroundJob>()
            .await
            .map_err(|error| format!("job report response: {error}"))?;
        if report.consumed_by.is_none() {
            let signature = format!(
                "{}:{:?}:{}",
                report.job.state.as_str(),
                report.job.exit_code,
                report.job.output_cursor.unwrap_or(0)
            );
            self.seen
                .lock()
                .await
                .insert(report.job.native_id.clone(), signature);
            self.ids
                .lock()
                .await
                .insert(report.job.native_id.clone(), stored.id.clone());
            if report.job.state.is_terminal() {
                self.reserved.lock().await.remove(&report.job.native_id);
            }
        }
        Ok(stored.id)
    }

    /// Acknowledges deliveries the admitted turn placed in model context.
    /// The report names the admitted task as `consumedBy`; the engine resolves
    /// the stored job id and refuses a delivery that task did not claim. The
    /// event id is stable per task and delivery, so a retried turn is
    /// idempotent rather than a second receipt.
    async fn receipts(
        &self,
        deliveries: &[daimyo_types::jobs::JobDelivery],
        task: &str,
    ) -> Result<(), String> {
        if deliveries.is_empty() {
            return Ok(());
        }
        let mut pending = self.pending.lock().await;
        let additional = deliveries
            .iter()
            .filter(|delivery| !pending.contains_key(&format!("receipt:{}", delivery.id)))
            .count();
        if pending.len() + additional > 512 {
            return Err("background job report spool is full".to_owned());
        }
        for delivery in deliveries {
            pending.insert(
                format!("receipt:{}", delivery.id),
                daimyo_types::jobs::JobReport {
                    generation: self.generation.clone(),
                    event_id: format!("{}:receipt:{task}:{}", self.generation, delivery.id),
                    job: delivery.job.clone(),
                    consumed_by: Some(task.to_string()),
                },
            );
        }
        self.persist(&pending).await
    }

    async fn snapshot(
        &self,
        native: molecule_host::bindings::molecule::agent::types::JobSnapshot,
        origin: molecule_host::jobs::JobOrigin,
    ) -> daimyo_types::jobs::BackgroundJob {
        let now = Utc::now();
        let terminal = !matches!(
            native.state,
            molecule_host::bindings::molecule::agent::types::JobState::Running
                | molecule_host::bindings::molecule::agent::types::JobState::Stopping
        );
        daimyo_types::jobs::BackgroundJob {
            id: format!("native:{}:{}", self.generation, native.native_id),
            session: self.session.clone(),
            generation: self.generation.clone(),
            native_id: native.native_id,
            revision: 1,
            kind: match native.kind {
                molecule_host::bindings::molecule::agent::types::JobKind::Agent => {
                    daimyo_types::jobs::JobKind::Subagent
                }
                molecule_host::bindings::molecule::agent::types::JobKind::Command => {
                    daimyo_types::jobs::JobKind::Command
                }
            },
            mode: job_mode(native.mode),
            origin_task: origin.task,
            origin_turn: origin.turn,
            parent_tool_call_id: native.parent_tool_call_id,
            // The registered engine id of the parent, never its native id:
            // an unregistered parent means this job was never reported either.
            parent_job_id: match native.parent_native_id {
                Some(parent) => self.ids.lock().await.get(&parent).cloned(),
                None => None,
            },
            label: native.label,
            state: job_state(native.state),
            created_at: now,
            started_at: Some(now),
            ended_at: terminal.then_some(now),
            command: native.command,
            cwd: native.cwd,
            exit_code: native.exit_code,
            summary: native.summary,
            result: native
                .result_json
                .as_deref()
                .and_then(|text| serde_json::from_str(text).ok()),
            output_cursor: Some(native.output_cursor),
            output_snapshot: native.output_snapshot.map(job_output_snapshot),
            delivery_error: None,
            child_task: None,
        }
    }
}
struct ReportingObserver {
    reporter: JobReporter,
}

#[async_trait::async_trait]
impl molecule_host::jobs::JobObserver for ReportingObserver {
    async fn registered(
        &self,
        origin: molecule_host::jobs::JobOrigin,
        snapshot: molecule_host::bindings::molecule::agent::types::JobSnapshot,
    ) -> Result<(), String> {
        let _registration = self.reporter.registration.lock().await;
        if self.reporter.reserved.lock().await.len() + self.reporter.pending.lock().await.len()
            >= 256
        {
            return Err("background job report retention limit reached".to_owned());
        }
        let native_id = snapshot.native_id.clone();
        self.reporter
            .publish(snapshot, &origin.task, origin.turn)
            .await?;
        self.reporter.reserved.lock().await.insert(native_id);
        Ok(())
    }

    /// A terminal snapshot reported here is what lets the engine claim and
    /// deliver the completion after the reply that started the job has ended.
    /// The origin is the one the registry captured at registration; the
    /// engine keeps that task and turn unchanged for the job's lifetime.
    async fn changed(
        &self,
        origin: molecule_host::jobs::JobOrigin,
        snapshot: molecule_host::bindings::molecule::agent::types::JobSnapshot,
    ) -> Result<(), String> {
        if let Some(report) = self
            .reporter
            .report(snapshot, &origin.task, origin.turn)
            .await?
        {
            self.reporter
                .enqueue(format!("job:{}", report.job.native_id), report)
                .await?;
        }
        Ok(())
    }
}

fn job_state(
    state: molecule_host::bindings::molecule::agent::types::JobState,
) -> daimyo_types::jobs::JobState {
    use daimyo_types::jobs::JobState;
    use molecule_host::bindings::molecule::agent::types::JobState as Native;
    match state {
        Native::Running => JobState::Running,
        Native::Stopping => JobState::Stopping,
        Native::Succeeded => JobState::Succeeded,
        Native::Failed => JobState::Failed,
        Native::Canceled => JobState::Canceled,
        Native::Lost => JobState::Lost,
    }
}

/// A named service keeps `mode: service`; finite commands and agents omit it.
fn job_mode(
    mode: molecule_host::bindings::molecule::agent::types::JobMode,
) -> Option<daimyo_types::jobs::JobMode> {
    match mode {
        molecule_host::bindings::molecule::agent::types::JobMode::Service => {
            Some(daimyo_types::jobs::JobMode::Service)
        }
        molecule_host::bindings::molecule::agent::types::JobMode::Finite => None,
    }
}

/// A snapshot travels with its retained tail: `baseCursor` is the absolute
/// offset of the tail's first byte and `eof` is monotone, so a reader can tell
/// a partial tail from the whole output without paging the log.
fn job_output_snapshot(
    tail: molecule_host::bindings::molecule::agent::types::JobOutputSnapshot,
) -> daimyo_types::jobs::JobOutputSnapshot {
    daimyo_types::jobs::JobOutputSnapshot {
        base_cursor: tail.base_cursor,
        text: tail.text,
        eof: tail.eof,
    }
}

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
    /// Hydrated attached memory stores (`/memory/<store>`), strictly outside `/work`.
    pub memory: PathBuf,
    /// The bundle's skills, molecule's read-only `/skills`.
    pub skills: Option<PathBuf>,
}

impl RunDirs {
    /// The directories of a run rooted at `root`.
    pub fn at(root: PathBuf) -> Self {
        Self {
            work: root.join("work"),
            spool: root.join("spool"),
            memory: root.join("memory"),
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
    /// Streaming HTTP client for `$file`/`$out` tool transfers (§9.6).
    pub files_client: daimyo_sidecar::files::FilesClient,
    /// MCP tool lists shared by every session of this runner process.
    pub mcp_tools: Arc<McpToolCache>,
    /// Gateway-reported model context windows cached across runs.
    pub model_limits: Arc<crate::model_limits::ModelLimitsCache>,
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

impl TaskRecord {
    fn apply(&mut self, result: &StreamResult) {
        match result {
            StreamResult::StatusUpdate(update) => {
                self.task.status = update.status.clone();
            }
            StreamResult::ArtifactUpdate(update) => {
                let artifacts = self.task.artifacts.get_or_insert_with(Vec::new);
                if let Some(existing) = artifacts
                    .iter_mut()
                    .find(|item| item.artifact_id == update.artifact.artifact_id)
                {
                    *existing = update.artifact.clone();
                } else {
                    artifacts.push(update.artifact.clone());
                }
            }
            _ => {}
        }
    }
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
    turn: Arc<Mutex<()>>,
    /// Jobs that survive a turn's Wasmtime store. Absent on a task run.
    jobs: Option<molecule_host::jobs::SessionJobs>,
    /// Posts job snapshots through the run's Daimyo API grant.
    reporter: Option<JobReporter>,
    report_retry: Option<tokio::task::JoinHandle<()>>,
    /// Validated read-only PVC mounts (`/mnt/<name>`).
    pvc_mounts: Vec<ResolvedPvcMount>,
    /// Tracks which memory store indexes were already injected into the prompt.
    memory_shown: Mutex<IndexShown>,
    /// Direct S3 + Daimyo API memory store syncer, resolving stores from live grants.
    memory_syncer: Arc<Mutex<MoleculeMemorySyncer>>,
    /// Periodic background sync handle for attached memory stores.
    memory_sync_task: Option<tokio::task::JoinHandle<()>>,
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

impl Drop for Run {
    fn drop(&mut self) {
        if let Some(retry) = &self.report_retry {
            retry.abort();
        }
        if let Some(sync_task) = &self.memory_sync_task {
            sync_task.abort();
        }
    }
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
        pvc_mounts: Vec<ResolvedPvcMount>,
    ) -> Result<Self, crate::pool::CreateError> {
        let grants = Arc::new(GrantsCell::new(spec.grants.clone()));
        let jobs = session_jobs(&spec, &doc);
        let journal = journal.map(|journal| Arc::new(Mutex::new(journal)));
        let turn = Arc::new(Mutex::new(()));
        let reporter = JobReporter::from_spec(
            &spec,
            &dirs.work,
            journal.clone(),
            turn.clone(),
            grants.clone(),
        );
        match (&jobs, &reporter) {
            (Some(jobs), Some(reporter)) => {
                // The observer is installed once, before any turn. Each job's
                // origin is captured at insertion from the reply that started
                // it and carried on every later report unchanged.
                jobs.set_observer(Arc::new(ReportingObserver {
                    reporter: reporter.clone(),
                }));
            }
            (Some(_), None) => {
                return Err(crate::pool::CreateError::Invalid(
                    "session background jobs need the engine job report grant".to_owned(),
                ));
            }
            (None, _) => {}
        }
        let report_retry = reporter
            .as_ref()
            .filter(|_| jobs.is_some())
            .map(|reporter| reporter.retry(Duration::from_secs(2)));
        let file_mount_roots = pvc_mounts
            .iter()
            .map(ResolvedPvcMount::to_file_root)
            .collect();
        let memory_syncer = Arc::new(Mutex::new(MoleculeMemorySyncer::new(
            dirs.memory.clone(),
            grants.clone(),
        )));
        let memory_sync_task = {
            let syncer = memory_syncer.clone();
            let grants_for_task = grants.clone();
            Some(tokio::spawn(async move {
                loop {
                    let period = syncer.lock().await.interval();
                    tokio::time::sleep(period).await;
                    if grants_for_task.current().file.memory.is_some() {
                        let _ = syncer.lock().await.sync_once().await;
                    }
                }
            }))
        };

        Ok(Self {
            report_retry,
            pvc_mounts,
            memory_shown: Mutex::new(IndexShown::default()),
            memory_syncer,
            memory_sync_task,
            workload: spec.target.workload.to_string(),
            secret,
            deadline: spec.deadline,
            mcp: Arc::new(
                McpTools::new(
                    grants.clone(),
                    scope_of(&spec.target),
                    shared.mcp_tools.clone(),
                )
                .with_files(
                    shared.files_client.clone(),
                    daimyo_sidecar::files::FileRoots::new(
                        Some(dirs.work.clone()),
                        file_mount_roots,
                    ),
                )
                .with_dirs(dirs.work.clone(), dirs.skills.clone())
                .with_agent_name(spec.target.agent.to_string()),
            ),
            grants,
            doc,
            agent,
            shared,
            dirs,
            journal,
            state: Mutex::new(SessionState { latest: None }),
            tasks: RwLock::new(Vec::new()),
            turn,
            jobs,
            reporter,
            removed: std::sync::atomic::AtomicBool::new(false),
            spec,
        })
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
        if let Some(jobs) = &self.jobs {
            jobs.stop_session().await;
        }
        if let Some(retry) = &self.report_retry {
            retry.abort();
        }
        if let Some(sync_task) = &self.memory_sync_task {
            sync_task.abort();
        }
        self.cancel_all().await;
        let bound = CANCEL_GRACE + Duration::from_secs(10);
        if tokio::time::timeout(bound, self.turn.lock()).await.is_err() {
            tracing::warn!(workload = %self.workload, "a turn outlived its cancel; removing the run anyway");
        }
        // Final memory flush once no turn is writing to /memory.
        if self.grants.current().file.memory.is_some() {
            let _ = self.sync_memory().await;
        }
    }

    /// Synchronizes all attached writable memory stores to S3 and reports
    /// updates to the Daimyo API.
    pub async fn sync_memory(&self) -> SyncResult {
        self.memory_syncer.lock().await.sync_once().await
    }

    /// Whether the run is being torn down.
    fn retired(&self) -> bool {
        self.removed.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Launch generation for this run's jobs, when the engine set one.
    pub fn generation(&self) -> Option<&str> {
        self.reporter.as_ref().map(|reporter| reporter.generation())
    }

    /// What this runtime can actually do with session jobs, for the engine's
    /// fail-closed handshake. Agent and command kinds. A command launched
    /// with a name and a stdout readiness pattern is a service: readiness is
    /// reported on its snapshot, distinct from exit.
    pub fn job_capability(&self) -> daimyo_types::jobs::BackgroundJobCapability {
        match &self.jobs {
            Some(_) => daimyo_types::jobs::BackgroundJobCapability {
                supported: true,
                kinds: vec![
                    daimyo_types::jobs::JobKind::Subagent,
                    daimyo_types::jobs::JobKind::Command,
                ],
            },
            None => daimyo_types::jobs::BackgroundJobCapability {
                supported: false,
                kinds: Vec::new(),
            },
        }
    }

    /// Native jobs of this generation. Control uses this instead of a model turn.
    pub async fn list_jobs(&self) -> Vec<daimyo_types::jobs::BackgroundJob> {
        let Some(jobs) = &self.jobs else {
            return Vec::new();
        };
        let Some(reporter) = &self.reporter else {
            return Vec::new();
        };
        let mut out = Vec::new();
        for snapshot in jobs.list().await {
            let origin = jobs.origin(&snapshot.native_id).await.unwrap_or_default();
            out.push(reporter.snapshot(snapshot, origin).await);
        }
        out
    }

    /// Output retained for one native job.
    pub async fn job_output(
        &self,
        native_id: &str,
        cursor: u64,
        limit: u64,
    ) -> Option<daimyo_types::jobs::JobOutput> {
        let jobs = self.jobs.as_ref()?;
        let output = jobs.output(native_id, cursor, limit).await?;
        Some(daimyo_types::jobs::JobOutput {
            text: output.text,
            cursor: output.cursor,
            next_cursor: output.next_cursor,
            eof: output.eof,
            gap: match (output.gap_from, output.gap_to) {
                (Some(from), Some(to)) => Some(daimyo_types::jobs::JobOutputGap { from, to }),
                _ => None,
            },
        })
    }

    /// Stop one native job. A foreground reply cancel does not call this.
    pub async fn stop_job(&self, native_id: &str) -> Option<daimyo_types::jobs::BackgroundJob> {
        let jobs = self.jobs.as_ref()?;
        let reporter = self.reporter.as_ref()?;
        let origin = jobs.origin(native_id).await.unwrap_or_default();
        let snapshot = jobs.stop(native_id).await?;
        reporter
            .publish(snapshot.clone(), &origin.task, origin.turn)
            .await
            .ok();
        Some(reporter.snapshot(snapshot, origin).await)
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
        record.apply(&result);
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
                .or_else(|_| {
                    crate::files::read_beneath(&root, &checkpoint_path(last), "session checkpoint")
                })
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

    /// The system prompt: replaces the built-in frame when `systemPromptMode:
    /// replace` is set; otherwise prepends a short frame naming `/work` and
    /// any granted git remotes before the agent's own prompt.
    fn system_prompt(&self) -> String {
        if self.doc.system_prompt_mode == daimyo_types::crd::SystemPromptMode::Replace
            && let Some(own) = &self.doc.system_prompt
        {
            return own.clone();
        }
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
    fn agent_env(&self, mem_mounts: &[ResolvedMemoryMount]) -> Vec<(String, String)> {
        let target = &self.spec.target;
        let name = format!("daimyo-{}-{}", target.org, target.agent);
        let email = format!("{}.{}@daimyo.invalid", target.agent, target.org);
        let mut env: Vec<(String, String)> = [
            ("HOME", "/work"),
            ("TMPDIR", "/work/tmp"),
            ("PI_CODING_AGENT_DIR", "/"),
            ("DAIMYO_WORKSPACE", "/workspace"),
        ]
        .into_iter()
        .map(|(k, v)| (k.to_owned(), v.to_owned()))
        .collect();
        if let Some(tz) = &self.doc.timezone {
            env.push(("TZ".to_owned(), tz.clone()));
        }
        for (key, default) in [
            ("GIT_AUTHOR_NAME", &name),
            ("GIT_COMMITTER_NAME", &name),
            ("GIT_AUTHOR_EMAIL", &email),
            ("GIT_COMMITTER_EMAIL", &email),
        ] {
            let value = self
                .spec
                .env
                .get(key)
                .cloned()
                .unwrap_or_else(|| default.clone());
            env.push((key.to_owned(), value));
        }
        let current = self.grants.current();
        env.extend(http_grant_env(&current.file));
        if let Some((k, v)) = memory_env_var(mem_mounts) {
            env.push((k, v));
        }
        env
    }
}

/// The run's model provider, noting when the agent first calls it: the
/// instance has started and the agent loop is up by then. The time is set
/// at runtime, once, so a `OnceLock` holds it.
struct DeliveryAdmission {
    reporter: Option<JobReporter>,
    deliveries: Vec<daimyo_types::jobs::JobDelivery>,
    task: daimyo_types::ids::TaskId,
    admitted: tokio::sync::OnceCell<()>,
    seen: std::sync::atomic::AtomicBool,
}

impl DeliveryAdmission {
    async fn accept(&self) {
        self.seen.store(true, std::sync::atomic::Ordering::SeqCst);
        self.admitted.get_or_init(|| async {
            let task = self.task.to_string();
            if let Some(reporter) = &self.reporter {
                if let Err(error) = reporter.receipts(&self.deliveries, &task).await {
                    tracing::error!(%error, "completions were admitted; retaining their receipts for retry");
                }
                // Only this batch gets an immediate attempt. Slow reports
                // cannot hold the admitted model stream indefinitely.
                let _ = tokio::time::timeout(Duration::from_secs(2), reporter.flush_for_task(Some(&task))).await;
            }
        }).await;
    }
}

struct TimedModel {
    inner: Arc<dyn molecule_host::hooks::ModelProvider>,
    started: Instant,
    first_call: Arc<std::sync::OnceLock<Duration>>,
    admission: Arc<DeliveryAdmission>,
}

#[async_trait::async_trait]
impl molecule_host::hooks::ModelProvider for TimedModel {
    async fn complete(
        &self,
        request: molecule_host::hooks::ChatRequest,
    ) -> anyhow::Result<Box<dyn molecule_host::hooks::ModelCompletionStream>> {
        let _ = self.first_call.set(self.started.elapsed());
        let stream = self.inner.complete(request).await?;
        // No receipt may precede actual provider context admission. Every
        // completion in this prompt is seen before any individual receipt.
        self.admission.accept().await;
        Ok(stream)
    }
}

/// `.daimyo/molecule/turns/<turn>.bin`, relative to the workspace.
pub fn state_path(turn: u32) -> PathBuf {
    Path::new(STATE_DIR).join(format!("{turn}.bin"))
}

/// `.daimyo/molecule/turns/<turn>.checkpoint.bin`, relative to the workspace.
pub fn checkpoint_path(turn: u32) -> PathBuf {
    Path::new(STATE_DIR).join(format!("{turn}.checkpoint.bin"))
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
    async fn publish_jobs(&self, jobs: &molecule_host::jobs::SessionJobs) {
        let Some(reporter) = &self.run.reporter else {
            return;
        };
        for snapshot in jobs.list().await {
            let origin = jobs.origin(&snapshot.native_id).await.unwrap_or_default();
            if let Err(error) = reporter.publish(snapshot, &origin.task, origin.turn).await {
                tracing::warn!(%error, "job snapshot was not accepted; it remains registered");
            }
        }
    }

    /// Records that this admitted turn placed these completions in model
    /// context. The engine claims a completion for one task; the registry
    /// refuses a second placement, so one completion never enters two model
    /// contexts. A refusal is a contract fault, not something to paper over.
    async fn place_deliveries(
        &self,
        deliveries: &[daimyo_types::jobs::JobDelivery],
        engine_task: &daimyo_types::ids::TaskId,
    ) -> Result<(), String> {
        // Only native jobs (command, subagent) live in SessionJobs. Engine-owned
        // `agent_call` deliveries are admitted directly in the prompt and receipted
        // through DeliveryAdmission without touching SessionJobs.
        let native: Vec<_> = deliveries
            .iter()
            .filter(|delivery| delivery.job.kind != daimyo_types::jobs::JobKind::AgentCall)
            .map(
                |delivery| molecule_host::bindings::molecule::agent::types::JobDelivery {
                    id: delivery.id.clone(),
                    native_id: delivery.job.native_id.clone(),
                },
            )
            .collect();
        if native.is_empty() {
            return Ok(());
        }
        let Some(jobs) = &self.run.jobs else {
            return Err(
                "background job deliveries arrived on a run without session jobs".to_string(),
            );
        };
        jobs.deliver(&native, engine_task.as_ref())
            .await
            .map(|_| ())
    }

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
        let deliveries: &[daimyo_types::jobs::JobDelivery] = session
            .and_then(|session| session.background_jobs.as_ref())
            .map(|context| context.deliveries.as_slice())
            .unwrap_or(&[]);
        // A delivery batch is bound to the generation the engine admitted it
        // under. Refuse one from another generation before it reaches the
        // registry or a prompt, even if the engine's own check is bypassed.
        if let Some(context) = session.and_then(|session| session.background_jobs.as_ref()) {
            let expected = run.reporter.as_ref().map(JobReporter::generation);
            if expected != Some(context.generation.as_str()) {
                return failed(
                    "background job deliveries belong to another generation".to_string(),
                );
            }
        }
        let job_origin = message.task.trigger.kind == daimyo_types::task::TriggerKind::Job;
        if let (Some(journal), Some(turn)) = (&run.journal, turn_number)
            && let Err(error) = offload(async { journal.lock().await.begin_turn(turn).await })
        {
            return failed(format!("the journal could not start turn {turn}: {error}"));
        }

        let (state, history) = run.session_start(session).await;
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
        // Resolve attached memory stores dynamically on every turn from live grants,
        // never fixed at pool or session creation.
        let mem_mounts = match resolve_memory_mounts(&run.dirs.memory, &current.file) {
            Ok(mounts) => mounts,
            Err(error) => return failed(format!("resolving memory mounts: {error}")),
        };
        for m in &mem_mounts {
            if let Err(error) = std::fs::create_dir_all(&m.host_dir) {
                return failed(format!(
                    "creating memory mount directory {}: {error}",
                    m.guest_path
                ));
            }
        }
        let mut extra_mounts = Vec::with_capacity(mem_mounts.len() + run.pvc_mounts.len());
        for m in &mem_mounts {
            match m.to_extra_mount() {
                Ok(em) => extra_mounts.push(em),
                Err(error) => return failed(format!("memory mount {}: {error}", m.guest_path)),
            }
        }
        for pvc in &run.pvc_mounts {
            match pvc.to_extra_mount() {
                Ok(em) => extra_mounts.push(em),
                Err(error) => return failed(format!("pvc mount /mnt/{}: {error}", pvc.name)),
            }
        }
        let base_input =
            match render_prompt(&operation, &message.input, &history, deliveries, job_origin) {
                Ok(prompt) => prompt,
                Err(error) => return failed(error),
            };
        if let Err(error) = self.place_deliveries(deliveries, &message.task.id).await {
            return failed(error);
        }
        let admission = Arc::new(DeliveryAdmission {
            reporter: run.reporter.clone(),
            deliveries: deliveries.to_vec(),
            task: message.task.id.clone(),
            admitted: tokio::sync::OnceCell::new(),
            seen: std::sync::atomic::AtomicBool::new(false),
        });
        let control = RunControl::new();
        let (events_tx, mut events_rx) = mpsc::unbounded_channel();
        let (artifact_tx, mut artifact_rx) = mpsc::unbounded_channel::<UploadedArtifact>();
        let (checkpoint_tx, mut checkpoint_rx) = mpsc::unbounded_channel::<Vec<u8>>();
        let first_call = Arc::new(std::sync::OnceLock::new());
        let memory_bytes = daimyo_types::quantity::value(&run.spec.resources.memory)
            .map(|bytes| bytes as usize)
            .unwrap_or(2 << 30);
        let limits = Limits {
            epoch_deadline: remaining,
            memory_bytes,
        };
        let policy: Arc<dyn molecule_host::hooks::PolicyHook> =
            Arc::new(Policy::new(run.grants.clone(), control.clone()));
        let control_source: Arc<dyn molecule_host::hooks::ControlSource> =
            Arc::new(control.clone());
        let http_handler = Arc::new(GrantHttpHandler::new(run.grants.clone()));
        let agent_env = run.agent_env(&mem_mounts);
        let code_mode = (run.shared.registry.get("js").is_some() && run.doc.tools.bash.enabled())
            .then(|| CodeModeContext {
                registry: run.shared.registry.clone(),
                work_dir: run.dirs.work.clone(),
                extra_mounts: extra_mounts.clone(),
                env: agent_env.clone(),
                limits,
                policy: policy.clone(),
                control: control_source.clone(),
                http_handler: http_handler.clone(),
                workspace_alias: true,
            });
        let traceparent = run
            .spec
            .env
            .get(daimyo_types::contract::env::TRACEPARENT)
            .cloned();
        let turn_ask = Arc::new(crate::agents::TurnAskState::new());
        let turn_cancel = tokio_util::sync::CancellationToken::new();
        let elicit_ask = turn_ask.clone();
        let elicitation_cb: crate::bindings::ElicitationCallback = Arc::new(move |pending| {
            elicit_ask.record_elicitation(pending);
        });
        run.mcp.set_turn_context(
            Some(events_tx.clone()),
            traceparent,
            code_mode,
            Some(elicitation_cb),
        );
        run.mcp.set_turn_extras(
            message.task.id.to_string(),
            turn_cancel.clone(),
            turn_ask.clone(),
        );
        run.mcp.set_turn_artifacts(Some(artifact_tx));

        // If the previous turn paused on an MCP MRTR / task elicitation, resume it
        // host-side with the user's reply before starting this turn's model call.
        let resumed_note = if !job_origin
            && let Some(pending) = crate::mcp_ext::load_pending_mrtr(&run.dirs.work)
        {
            crate::mcp_ext::clear_pending_mrtr(&run.dirs.work);
            match run.mcp.resume_pending_mrtr(&pending, &message.input).await {
                Ok(out) => Some(format!(
                    "[Resumed MCP tool call {}/{} with the user's elicitation response]\n{}",
                    pending.server, pending.tool, out.text
                )),
                Err(err) => Some(format!(
                    "[Resuming MCP tool call {}/{} after elicitation failed: {err}]",
                    pending.server, pending.tool
                )),
            }
        } else {
            None
        };

        let mut input = base_input;
        if let Some(note) = resumed_note {
            input = format!("{note}\n\n{input}");
        }
        {
            let mut shown = run.memory_shown.lock().await;
            if let Some(brief) = render_memory_brief(&mem_mounts, &mut shown) {
                input = format!("{brief}\n\n{input}");
            }
        }

        let context_window = run
            .shared
            .model_limits
            .resolve_context_window(
                &run.shared.model_client,
                model_url.as_str(),
                model_key.expose(),
                &run.doc.model,
                run.shared.context_window,
            )
            .await;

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
                    context_window,
                    spawn_depth_remaining: run.shared.spawn.max_depth,
                    spawn_max_concurrency: run.shared.spawn.max_concurrency,
                },
                answer_schema: operation
                    .structured
                    .then(|| operation.output_schema.as_ref().map(Value::to_string))
                    .flatten(),
                plan: true,
                reasoning_effort: None,
            },
            session: state,
        };

        let js_caps = molecule_host::hooks::CommandCapabilities {
            http_outgoing: true,
            tools_call: true,
            ..Default::default()
        };
        let mut config = HostConfig::new(run.shared.registry.clone())
            .limits(limits)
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
                admission: admission.clone(),
            }))
            .policy_hook(policy)
            .event_sink(Arc::new(
                Events::new(events_tx, run.jobs.clone()).with_checkpoints(checkpoint_tx),
            ))
            .git_remote(Arc::new(GrantGit::new(
                run.grants.clone(),
                run.shared.git_client.clone(),
            )))
            .http_handler(http_handler)
            .command_capability("js", js_caps)
            .command_capability("bun", js_caps)
            .command_capability("node", js_caps)
            .command_capability("tool", js_caps)
            .spawn_policy(run.shared.spawn)
            .agent_env(agent_env);
        let foreground = Arc::new(std::sync::atomic::AtomicBool::new(false));
        config = config.foreground_cancel(foreground.clone());
        let job_deadline = (run.deadline - Utc::now())
            .to_std()
            .map(|left| Instant::now() + left)
            .unwrap_or_else(|_| Instant::now());
        config = config.job_deadline(job_deadline);
        if let Some(generation) = run.generation() {
            config = config.job_generation(generation);
        }
        if let Some(jobs) = &run.jobs {
            config = config.jobs(jobs.clone());
        }
        if run.mcp.any() {
            config = config.tool_provider(Arc::new(SharedMcpTools(run.mcp.clone())));
        }
        if let Some(skills) = &run.dirs.skills {
            config = config.skills_dir(skills.clone());
        }
        if let Some(jobs) = &run.jobs {
            jobs.begin_reply(
                foreground.clone(),
                molecule_host::jobs::JobOrigin {
                    task: message.task.id.to_string(),
                    turn: turn_number.unwrap_or(0),
                },
            );
        }
        let workspace = Workspace::new(run.dirs.work.clone(), WorkspaceMode::ReadWrite)
            .with_workspace_alias(true)
            .with_mounts(extra_mounts);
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

        // Detached children retain the event sink, so queue closure does
        // not identify the root reply's completion. Drain its duplicate
        // events, but finish on the root execution signal instead.
        let mut done = handle.events();
        let mut first_event = None;
        if let Some(jobs) = &run.jobs {
            self.publish_jobs(jobs).await;
        }
        loop {
            tokio::select! {
                _ = handle.finished() => break,
                Some(_) = done.recv() => {},
                Some(event) = events_rx.recv() => {
                    first_event.get_or_insert_with(|| started.elapsed());
                    self.forward(event, turn_number).await;
                    if let Some(jobs) = &run.jobs {
                        self.publish_jobs(jobs).await;
                    }
                }
                Some(uploaded) = artifact_rx.recv() => {
                    self.emit_artifact(uploaded).await;
                }
                Some(bytes) = checkpoint_rx.recv() => {
                    if let Some(turn) = turn_number {
                        let work = run.dirs.work.clone();
                        let _ = tokio::task::spawn_blocking(move || {
                            if let Ok(root) = crate::files::open_root(&work) {
                                let path = checkpoint_path(turn);
                                let partial = path.with_extension("partial");
                                if crate::files::write_beneath(&root, &partial, &bytes).is_ok() {
                                    let _ = cap_primitives::fs::rename(&root, &partial, &root, &path);
                                }
                            }
                        }).await;
                    }
                }
                changed = cancel.changed() => {
                    if changed.is_ok() && *cancel.borrow() {
                        foreground.store(true, std::sync::atomic::Ordering::SeqCst);
                        turn_cancel.cancel();
                        handle.cancel("canceled by daimyo");
                        if let Some(jobs) = &run.jobs {
                            jobs.end_reply().await;
                        }
                    }
                }
            }
        }
        if let Some(jobs) = &run.jobs {
            jobs.end_reply().await;
            self.publish_jobs(jobs).await;
        }
        let outcome = handle.join().await;
        run.mcp.clear_turn_context();
        if !mem_mounts.is_empty() && !run.retired() {
            let _ = run.sync_memory().await;
        }
        if !admission.seen.load(std::sync::atomic::Ordering::SeqCst)
            && let Some(jobs) = &run.jobs
        {
            let placed: Vec<_> = deliveries
                .iter()
                .filter(|delivery| delivery.job.kind != daimyo_types::jobs::JobKind::AgentCall)
                .map(
                    |delivery| molecule_host::bindings::molecule::agent::types::JobDelivery {
                        id: delivery.id.clone(),
                        native_id: delivery.job.native_id.clone(),
                    },
                )
                .collect();
            if !placed.is_empty() {
                jobs.unplace(&placed, message.task.id.as_ref()).await;
            }
        }
        while let Ok(event) = events_rx.try_recv() {
            self.forward(event, turn_number).await;
        }
        while let Ok(uploaded) = artifact_rx.try_recv() {
            self.emit_artifact(uploaded).await;
        }
        // `agent_ready_ms`: message to the agent's first model request, i.e.
        // instance start plus the agent's own setup (SPEC-0003 §12).
        tracing::info!(workload = %run.workload, task = %self.task_id,
            agent_ready_ms = first_call.get().map(|elapsed: &Duration| elapsed.as_millis() as u64),
            first_event_ms = first_event.map(|elapsed| elapsed.as_millis() as u64),
            total_ms = started.elapsed().as_millis() as u64, "turn ended");

        let terminal = match outcome {
            Ok(outcome) => {
                self.settle(outcome, turn_number, &operation, &turn_ask)
                    .await
            }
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
        turn_ask: &crate::agents::TurnAskState,
    ) -> Terminal {
        if let Some(turn) = turn
            && !outcome.session.is_empty()
            && let Err(error) = self.run.save_state(turn, &outcome.session).await
        {
            return failed(format!("the session state could not be saved: {error}"));
        }
        match outcome.status {
            Status::Completed => {
                if let Some(details) = turn_ask.take_blocked_details() {
                    Terminal::Completed(json!({
                        "blocked": { "reason": "awaiting_input", "details": details },
                    }))
                } else {
                    Terminal::Completed(json!({
                        "result": result_of(operation, &outcome.answer),
                    }))
                }
            }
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

    async fn emit_artifact(&self, uploaded: UploadedArtifact) {
        let update = artifact_event(&self.task_id, &self.context_id, uploaded);
        self.run.record(&self.task_id, update, true).await;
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

fn artifact_event(task_id: &str, context_id: &str, uploaded: UploadedArtifact) -> StreamResult {
    let data = json!({
        "name": uploaded.name,
        "uri": uploaded.uri,
        "key": uploaded.key,
        "size": uploaded.size,
        "archived": uploaded.archived,
    });
    StreamResult::ArtifactUpdate(TaskArtifactUpdateEvent {
        kind: KIND_ARTIFACT_UPDATE.to_owned(),
        task_id: task_id.to_owned(),
        context_id: context_id.to_owned(),
        artifact: Artifact {
            artifact_id: uploaded.name.clone(),
            name: Some(uploaded.name),
            description: None,
            parts: vec![Part::data(data).expect("artifact metadata is a json object")],
            metadata: None,
            extensions: Vec::new(),
        },
        append: Some(false),
        last_chunk: Some(true),
        metadata: None,
    })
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

    fn report_fixture(native: &str) -> daimyo_types::jobs::JobReport {
        serde_json::from_value(json!({
            "generation": "generation-1", "eventId": format!("terminal:{native}"),
            "job": {
                "id": format!("engine:{native}"), "session": "01J9Z8GYB2M3N4P5Q6R7S8T9V0",
                "generation": "generation-1", "nativeId": native, "revision": 1,
                "kind": "command", "originTask": "origin", "originTurn": 1,
                "parentToolCallId": "tool-1", "label": native, "state": "succeeded",
                "createdAt": "2026-10-06T21:15:00Z", "outputCursor": 5,
                "outputSnapshot": {"baseCursor": 0, "text": "done!", "eof": true}
            }
        }))
        .unwrap()
    }

    #[tokio::test]
    async fn refused_receipt_is_journaled_without_retrying_or_consuming_live_capacity() {
        let (reporter, reports, server) = reporter_fixture().await;
        let mut report = report_fixture("one");
        report.consumed_by = Some("old-task".to_owned());
        report.job.delivery_error =
            Some("job report refused: 409 Conflict released claim".to_owned());
        reporter
            .enqueue("receipt:one".to_owned(), report.clone())
            .await
            .unwrap();
        reporter.flush().await;
        assert!(reporter.pending.lock().await.is_empty());
        assert!(reports.lock().await.is_empty());
        let rejected: std::collections::BTreeMap<String, daimyo_types::jobs::JobReport> =
            serde_json::from_slice(
                &std::fs::read(reporter.spool.with_extension("rejected.json")).unwrap(),
            )
            .unwrap();
        assert_eq!(rejected["receipt:one"], report);
        reporter.flush().await;
        assert!(reports.lock().await.is_empty());
        server.abort();
        std::fs::remove_dir_all(reporter.spool.parent().unwrap()).unwrap();
    }

    async fn reporter_fixture() -> (
        JobReporter,
        Arc<Mutex<Vec<daimyo_types::jobs::JobReport>>>,
        tokio::task::JoinHandle<()>,
    ) {
        let reports = Arc::new(Mutex::new(Vec::<daimyo_types::jobs::JobReport>::new()));
        let captured = reports.clone();
        let app = axum::Router::new().route(
            "/v1/sessions/{session}/job-events",
            axum::routing::post(
                move |axum::Json(report): axum::Json<daimyo_types::jobs::JobReport>| {
                    let captured = captured.clone();
                    async move {
                        let mut reports = captured.lock().await;
                        reports.push(report.clone());
                        // First lifecycle POST, or first receipt for delivery two,
                        // fails. Stable retries must retain both records.
                        let fail = (report.consumed_by.is_none() && reports.len() == 1)
                            || (report.event_id.ends_with(":two")
                                && reports
                                    .iter()
                                    .filter(|prior| prior.event_id == report.event_id)
                                    .count()
                                    == 1);
                        if fail {
                            (
                                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                                axum::Json(json!({"error": "retry"})),
                            )
                        } else {
                            (
                                axum::http::StatusCode::OK,
                                axum::Json(serde_json::to_value(report.job).unwrap()),
                            )
                        }
                    }
                },
            ),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let address = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.unwrap();
        });
        let session_id = daimyo_types::ids::SessionId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap();
        let test_grants = Arc::new(GrantsCell::new(daimyo_types::grants::GrantsFile::new(
            daimyo_types::workload::Workload::Session(session_id.clone()),
            vec![IssuedGrant::DaimyoApi {
                name: "daimyo_api".to_owned(),
                upstream: format!("http://{address}/").parse().unwrap(),
                token: daimyo_types::grants::SecretString::new("test-token"),
            }],
        )));
        let reporter = JobReporter {
            session: session_id,
            generation: "generation-1".to_owned(),
            grants: test_grants,
            client: reqwest::Client::new(),
            seen: Arc::new(Mutex::new(Default::default())),
            ids: Arc::new(Mutex::new(Default::default())),
            pending: Arc::new(Mutex::new(Default::default())),
            registration: Arc::new(Mutex::new(())),
            reserved: Arc::new(Mutex::new(Default::default())),
            spool: std::env::temp_dir()
                .join(format!("molecule-reports-{}", ulid::Ulid::generate()))
                .join("reports.json"),
            journal: None,
            turn: Arc::new(Mutex::new(())),
            dirty: Arc::new(std::sync::atomic::AtomicBool::new(true)),
        };
        (reporter, reports, server)
    }

    #[tokio::test]
    async fn idle_terminal_report_retries_after_503_without_a_turn() {
        let (reporter, reports, server) = reporter_fixture().await;
        let report = report_fixture("one");
        reporter
            .enqueue("job:one".to_owned(), report.clone())
            .await
            .unwrap();
        reporter.flush().await;
        assert_eq!(reports.lock().await.len(), 1);
        let durable: std::collections::BTreeMap<String, daimyo_types::jobs::JobReport> =
            serde_json::from_slice(&std::fs::read(&reporter.spool).unwrap()).unwrap();
        assert_eq!(durable["job:one"], report);
        let worker = reporter.retry(Duration::from_millis(1));
        tokio::time::timeout(Duration::from_secs(5), async {
            while !reporter.pending.lock().await.is_empty() {
                tokio::task::yield_now().await;
            }
        })
        .await
        .unwrap();
        let received = reports.lock().await;
        assert_eq!(received.len(), 2);
        assert_eq!(received[0], received[1]);
        assert_eq!(
            received[1].job.output_snapshot.as_ref().unwrap().text,
            "done!"
        );
        drop(received);
        worker.abort();
        server.abort();
        std::fs::remove_dir_all(reporter.spool.parent().unwrap()).unwrap();
    }

    struct AdmissionProvider {
        accept: bool,
    }
    struct EmptyModelStream;

    #[async_trait::async_trait]
    impl molecule_host::hooks::ModelCompletionStream for EmptyModelStream {
        async fn next_delta(&mut self) -> anyhow::Result<Option<molecule_host::hooks::ModelDelta>> {
            Ok(None)
        }
        async fn finish(&mut self) -> anyhow::Result<molecule_host::hooks::Completion> {
            anyhow::bail!("empty test stream has no completion")
        }
    }

    #[async_trait::async_trait]
    impl molecule_host::hooks::ModelProvider for AdmissionProvider {
        async fn complete(
            &self,
            request: molecule_host::hooks::ChatRequest,
        ) -> anyhow::Result<Box<dyn molecule_host::hooks::ModelCompletionStream>> {
            assert_eq!(
                request.messages[0].content,
                "completion one; completion two"
            );
            if !self.accept {
                anyhow::bail!("provider refused context");
            }
            Ok(Box::new(EmptyModelStream))
        }
    }

    #[tokio::test]
    async fn receipts_follow_context_admission_and_partial_failure_retries_only_unaccepted() {
        use molecule_host::hooks::ModelProvider;
        let (reporter, reports, server) = reporter_fixture().await;
        // The engine admission and A2A transport task are deliberately
        // distinct: only the engine identity may claim a delivery.
        let engine_task = daimyo_types::ids::TaskId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V1").unwrap();
        let transport_task = "01J9Z8GYB2M3N4P5Q6R7S8T9V2";
        let admission = Arc::new(DeliveryAdmission {
            reporter: Some(reporter.clone()),
            task: engine_task.clone(),
            deliveries: ["one", "two"]
                .into_iter()
                .map(|id| daimyo_types::jobs::JobDelivery {
                    id: id.to_owned(),
                    job: report_fixture(id).job,
                })
                .collect(),
            admitted: tokio::sync::OnceCell::new(),
            seen: std::sync::atomic::AtomicBool::new(false),
        });
        let request = || molecule_host::hooks::ChatRequest {
            messages: vec![molecule_host::hooks::Message {
                role: molecule_host::hooks::Role::User,
                content: "completion one; completion two".to_owned(),
                blocks: Vec::new(),
                reasoning: None,
                tool_calls: Vec::new(),
                tool_call_id: None,
            }],
            tools: Vec::new(),
            max_tokens: None,
            tool_choice: molecule_host::hooks::ToolChoice::Auto,
            reasoning_effort: None,
        };
        let mut model = TimedModel {
            inner: Arc::new(AdmissionProvider { accept: false }),
            started: Instant::now(),
            first_call: Arc::new(std::sync::OnceLock::new()),
            admission: admission.clone(),
        };
        assert!(model.complete(request()).await.is_err());
        assert!(reports.lock().await.is_empty());
        assert!(reporter.pending.lock().await.is_empty());
        assert!(!admission.seen.load(std::sync::atomic::Ordering::SeqCst));
        model.inner = Arc::new(AdmissionProvider { accept: true });
        assert!(model.complete(request()).await.is_ok());
        assert!(admission.seen.load(std::sync::atomic::Ordering::SeqCst));
        assert_eq!(reporter.pending.lock().await.len(), 1);
        reporter.flush().await;
        assert!(reporter.pending.lock().await.is_empty());
        let received = reports.lock().await;
        assert_eq!(received.len(), 3);
        assert!(
            received
                .iter()
                .all(|report| report.consumed_by.as_deref() == Some(engine_task.as_str()))
        );
        assert!(
            received
                .iter()
                .all(|report| report.consumed_by.as_deref() != Some(transport_task))
        );
        assert!(
            received
                .iter()
                .all(|report| report.event_id.contains(engine_task.as_str())
                    && !report.event_id.contains(transport_task))
        );
        assert_eq!(received[1], received[2]);
        assert_ne!(received[0].event_id, received[1].event_id);
        drop(received);
        server.abort();
        std::fs::remove_dir_all(reporter.spool.parent().unwrap()).unwrap();
    }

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

    #[test]
    fn artifact_event_builds_a2a_artifact_update_with_metadata() {
        let update = artifact_event(
            "a2a-task-1",
            "ctx-1",
            UploadedArtifact {
                name: "report.json".to_owned(),
                uri: "/v1/tasks/01J9Z8GYB2M3N4P5Q6R7S8T9V0/artifacts/report.json".to_owned(),
                key: "tasks/p/a/2026/11/01J9Z8GYB2M3N4P5Q6R7S8T9V0/artifacts/report.json"
                    .to_owned(),
                size: 42,
                archived: false,
            },
        );
        let StreamResult::ArtifactUpdate(ev) = update else {
            panic!("expected ArtifactUpdate");
        };
        assert_eq!(ev.kind, KIND_ARTIFACT_UPDATE);
        assert_eq!(ev.task_id, "a2a-task-1");
        assert_eq!(ev.context_id, "ctx-1");
        assert_eq!(ev.artifact.artifact_id, "report.json");
        assert_eq!(ev.artifact.name.as_deref(), Some("report.json"));
        assert_eq!(ev.append, Some(false));
        assert_eq!(ev.last_chunk, Some(true));
        let data = ev.artifact.parts[0].data_value().expect("data part");
        assert_eq!(data["name"], json!("report.json"));
        assert_eq!(data["size"], json!(42));
        assert_eq!(data["archived"], json!(false));
    }

    #[test]
    fn recording_artifact_updates_populates_and_deduplicates_task_artifacts() {
        let (live, _rx) = broadcast::channel(16);
        let (cancel, _) = watch::channel(false);
        let mut record = TaskRecord {
            task: Task {
                kind: KIND_TASK.to_owned(),
                id: "t1".to_owned(),
                context_id: "c1".to_owned(),
                status: status_of(TaskState::Working, None),
                history: None,
                artifacts: None,
                metadata: None,
            },
            events: Vec::new(),
            live,
            cancel,
        };
        assert!(record.task.artifacts.is_none());

        let apply = |record: &mut TaskRecord, uploaded: UploadedArtifact| {
            let result = artifact_event(&record.task.id, &record.task.context_id, uploaded);
            record.apply(&result);
            record.events.push(result);
        };

        apply(
            &mut record,
            UploadedArtifact {
                name: "report.json".to_owned(),
                uri: "/v1/tasks/t1/artifacts/report.json".to_owned(),
                key: "k1".to_owned(),
                size: 10,
                archived: false,
            },
        );
        apply(
            &mut record,
            UploadedArtifact {
                name: "report.json".to_owned(),
                uri: "/v1/tasks/t1/artifacts/report.json".to_owned(),
                key: "k1".to_owned(),
                size: 25,
                archived: false,
            },
        );
        apply(
            &mut record,
            UploadedArtifact {
                name: "dist.tar".to_owned(),
                uri: "/v1/tasks/t1/artifacts/dist.tar".to_owned(),
                key: "k2".to_owned(),
                size: 2048,
                archived: true,
            },
        );

        let artifacts = record.task.artifacts.as_ref().expect("artifacts recorded");
        assert_eq!(artifacts.len(), 2);
        assert_eq!(artifacts[0].artifact_id, "report.json");
        assert_eq!(
            artifacts[0].parts[0].data_value().unwrap()["size"],
            json!(25)
        );
        assert_eq!(artifacts[1].artifact_id, "dist.tar");
        assert_eq!(
            artifacts[1].parts[0].data_value().unwrap()["archived"],
            json!(true)
        );
        assert_eq!(record.events.len(), 3);
    }
}
