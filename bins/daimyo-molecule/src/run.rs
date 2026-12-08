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
use daimyo_a2a::server::{status_event, status_of};
use daimyo_a2a::{
    Artifact, KIND_ARTIFACT_UPDATE, KIND_TASK, Message, Part, StreamResult, Task,
    TaskArtifactUpdateEvent, TaskState,
};
use daimyo_launcher::LaunchSpec;
use daimyo_sidecar::journal::{IncomingEvent, Journal};
use daimyo_types::contract::{AgentEvent, SessionContext, SessionRole, TaskMessage, TaskResume};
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
use crate::harness::{HarnessDoc, render_prompt, render_resume_prompt, result_of};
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

type SteerReceipt = watch::Receiver<Option<(bool, bool)>>;

/// One A2A task of a run: one turn's events, kept for replay.
struct TaskRecord {
    task: Task,
    /// Every durable event so far (deltas are live-only), replayed by
    /// `tasks/resubscribe`.
    events: Vec<StreamResult>,
    live: broadcast::Sender<StreamResult>,
    cancel: watch::Sender<bool>,
    control: RunControl,
    steers: std::collections::HashMap<String, (Value, SteerReceipt)>,
    accepting_steers: bool,
    turn_number: Option<u32>,
    operation: crate::harness::Operation,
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
    /// Monotonic counter bumped on every workspace mutation (turn start, file
    /// PUT, live inputs) to fence `snapshot_key` against concurrent edits.
    workspace_mutation_seq: std::sync::atomic::AtomicU64,
    /// Canonical S3 object path (`url.path()`) of the last snapshot matching
    /// `/work`, paired with the `workspace_mutation_seq` at capture time.
    snapshot_key: std::sync::Mutex<Option<(u64, String)>>,
    /// Journal manifest SHA-256 restored during `prepare()`, if any.
    initial_restored_manifest_sha256: Option<String>,
    /// Whether `spec.files` wrote initial input files into `/work/inputs`
    /// during `prepare()`.
    had_initial_files: bool,
}

/// Initial workspace cache metadata carried from `prepare()` into [`Run::new`].
#[derive(Clone, Debug, Default)]
pub struct RunCacheSeed {
    /// Journal manifest SHA-256 restored during `prepare()`, if any.
    pub restored_manifest_sha256: Option<String>,
    /// Canonical snapshot object path restored during `prepare()`, if any.
    pub restored_snapshot_key: Option<String>,
    /// Whether `spec.files` wrote initial input files during `prepare()`.
    pub had_initial_files: bool,
}

/// A request the run refused before any turn ran.
#[derive(Debug, thiserror::Error)]
pub enum RunError {
    /// The message is not a contract message for this run.
    #[error("{0}")]
    Invalid(String),
    /// A different operation cannot steer this turn.
    #[error("task is not steerable for this operation")]
    NotSteerable,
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
        cache_seed: RunCacheSeed,
    ) -> Result<Self, crate::pool::CreateError> {
        let grants = Arc::new(GrantsCell::new(spec.grants.clone()));
        let jobs = session_jobs(&spec, &doc);
        let journal_annotations = journal.as_ref().map(Journal::annotations);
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

        let mut mcp = McpTools::new(
            grants.clone(),
            scope_of(&spec.target),
            shared.mcp_tools.clone(),
        )
        .with_files(
            shared.files_client.clone(),
            daimyo_sidecar::files::FileRoots::new(Some(dirs.work.clone()), file_mount_roots),
        )
        .with_dirs(dirs.work.clone(), dirs.skills.clone())
        .with_timezone(doc.timezone.clone())
        .with_agent_name(spec.target.agent.to_string());
        if let (Some(journal_handle), Some(annotations)) = (&journal, journal_annotations) {
            mcp = mcp.with_journal(journal_handle.clone(), annotations);
        }

        Ok(Self {
            report_retry,
            pvc_mounts,
            memory_shown: Mutex::new(IndexShown::default()),
            memory_syncer,
            memory_sync_task,
            workload: spec.target.workload.to_string(),
            secret,
            deadline: spec.deadline,
            mcp: Arc::new(mcp),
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
            workspace_mutation_seq: std::sync::atomic::AtomicU64::new(0),
            snapshot_key: std::sync::Mutex::new(
                (!cache_seed.had_initial_files)
                    .then_some(cache_seed.restored_snapshot_key)
                    .flatten()
                    .map(|key| (0, key)),
            ),
            initial_restored_manifest_sha256: cache_seed.restored_manifest_sha256,
            had_initial_files: cache_seed.had_initial_files,
            spec,
        })
    }

    /// Organization that owns this run.
    pub fn org(&self) -> &str {
        self.spec.target.org.as_ref()
    }

    /// Whether this run serves a long-lived session (`Workload::Session`).
    pub fn is_session(&self) -> bool {
        self.spec.target.workload.session().is_some()
    }

    /// Current workspace mutation sequence number (used to fence snapshots).
    pub fn workspace_mutation_seq(&self) -> u64 {
        self.workspace_mutation_seq
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Records that `/work` is being mutated, invalidating any previously
    /// captured snapshot key.
    pub fn mark_workspace_mutated(&self) {
        self.workspace_mutation_seq
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        *self.snapshot_key.lock().expect("snapshot_key lock") = None;
    }

    /// Records `key` as the canonical snapshot path matching `/work`, provided
    /// no mutation occurred since `expected_seq`.
    pub fn record_snapshot_key(&self, expected_seq: u64, key: String) {
        let mut slot = self.snapshot_key.lock().expect("snapshot_key lock");
        if self
            .workspace_mutation_seq
            .load(std::sync::atomic::Ordering::SeqCst)
            == expected_seq
        {
            *slot = Some((expected_seq, key));
        }
    }

    /// Canonical S3 snapshot object path matching `/work`, if unchanged since
    /// the last restore or clean snapshot upload.
    pub fn last_snapshot_key(&self) -> Option<String> {
        let slot = self.snapshot_key.lock().expect("snapshot_key lock");
        let current = self.workspace_mutation_seq();
        slot.as_ref()
            .filter(|(seq, _)| *seq == current)
            .map(|(_, key)| key.clone())
    }

    /// Returns `(manifest_sha256, snapshot_key)` proving `/work` matches the
    /// remote state after [`Run::retire`], suitable for warm-caching.
    pub async fn cache_keys(&self) -> (Option<String>, Option<String>) {
        let snapshot_key = self.last_snapshot_key();
        let manifest_sha256 = if let Some(journal) = &self.journal {
            let sha = journal
                .lock()
                .await
                .committed_manifest_sha256_if_clean()
                .await;
            match sha {
                Some(sha)
                    if self.had_initial_files
                        && self.initial_restored_manifest_sha256.as_deref()
                            == Some(sha.as_str()) =>
                {
                    None
                }
                other => other,
            }
        } else if !self.had_initial_files && self.workspace_mutation_seq() == 0 {
            self.initial_restored_manifest_sha256.clone()
        } else {
            None
        };
        (manifest_sha256, snapshot_key)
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
        let control = RunControl::new();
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
                control: control.clone(),
                steers: std::collections::HashMap::new(),
                accepting_steers: true,
                turn_number: task_message
                    .task
                    .session
                    .as_ref()
                    .map(|session| session.turn),
                operation: operation.clone(),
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
            let mut terminal = turn
                .execute(task_message, operation, cancel_rx, control.clone())
                .await;
            let mut receipts = {
                let mut tasks = run.tasks.write().await;
                let record = tasks
                    .iter_mut()
                    .find(|record| record.task.id == turn.task_id)
                    .expect("turn record");
                record.accepting_steers = false;
                record
                    .steers
                    .iter()
                    .map(|(id, (_, receipt))| (id.clone(), receipt.clone()))
                    .collect::<Vec<_>>()
            };
            control.close().await;
            let mut queued = Vec::new();
            for (id, receipt) in &mut receipts {
                while receipt.borrow_and_update().is_none() {
                    if receipt.changed().await.is_err() {
                        break;
                    }
                }
                match *receipt.borrow() {
                    Some((true, false)) => {
                        terminal = failed("the steering delivery could not be journaled".to_owned())
                    }
                    Some((true, true)) => {}
                    _ => queued.push(id.clone()),
                }
            }
            if !receipts.is_empty()
                && let Some(journal) = &run.journal
                && !run.retired()
                && let Err(error) = offload(async { journal.lock().await.sync().await })
            {
                terminal = failed(format!("the steering journal could not be synced: {error}"));
            }
            turn.emit(terminal, queued).await;
        });
        Ok(receiver)
    }

    /// Queue a stable-id user message for a running turn.
    pub async fn steer(
        self: &Arc<Self>,
        id: &str,
        message_id: String,
        operation: &str,
        input: Value,
    ) -> Result<&'static str, RunError> {
        let mut tasks = self.tasks.write().await;
        let record = tasks
            .iter_mut()
            .find(|record| record.task.id == id)
            .ok_or(RunError::NotFound)?;
        if record.operation.name != operation {
            return Err(RunError::NotSteerable);
        }
        let mut result = if let Some((previous, result)) = record.steers.get(&message_id) {
            if previous != &input {
                return Err(RunError::Invalid(
                    "messageId was already used with different input".to_owned(),
                ));
            }
            result.clone()
        } else {
            if !record.accepting_steers || record.task.status.state.is_terminal() {
                return Err(RunError::NotCancelable);
            }
            let text = render_prompt(&record.operation, &input, &[], &[], false)
                .map_err(RunError::Invalid)?;
            let receipt = record.control.steer(text.clone());
            let (tx, result) = watch::channel(None);
            record
                .steers
                .insert(message_id.clone(), (input, result.clone()));
            let run = Arc::clone(self);
            let task_id = id.to_owned();
            let context_id = record.task.context_id.clone();
            let turn_number = record.turn_number;
            tokio::spawn(async move {
                let accepted = receipt.await.is_ok();
                let mut journaled = true;
                if accepted {
                    let mut tasks = run.tasks.write().await;
                    if let Some(record) = tasks.iter_mut().find(|record| record.task.id == task_id)
                    {
                        let message = Message {
                            kind: daimyo_a2a::KIND_MESSAGE.to_owned(),
                            role: daimyo_a2a::Role::User,
                            parts: vec![Part::Text {
                                text,
                                metadata: None,
                            }],
                            message_id: message_id.clone(),
                            task_id: Some(task_id.clone()),
                            context_id: Some(context_id.clone()),
                            metadata: None,
                            extensions: Vec::new(),
                            reference_task_ids: Vec::new(),
                        };
                        record
                            .task
                            .history
                            .get_or_insert_with(Vec::new)
                            .push(message);
                    }
                    drop(tasks);
                    journaled = Turn {
                        run: run.clone(),
                        task_id,
                        context_id,
                    }
                    .forward(
                        AgentEvent::Checkpoint {
                            label: "steer_delivered".to_owned(),
                            state: json!({"messageId": message_id}),
                        },
                        turn_number,
                    )
                    .await;
                }
                let _ = tx.send(Some((accepted, journaled)));
            });
            result
        };
        let state = match *result.borrow_and_update() {
            Some((true, _)) => "delivered",
            Some((false, _)) | None => "queued",
        };
        Ok(state)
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

    /// Resolves the molecule session state a turn or one-shot task starts from,
    /// any transcript history to replay on cold resume without saved state, and
    /// whether the state came from an in-flight mid-turn checkpoint (SPEC-0003 §7, §8.7).
    async fn start_state(
        &self,
        session: Option<&SessionContext>,
        resume: Option<&TaskResume>,
    ) -> StartState {
        let in_memory_latest = if resume.is_none() && session.is_some_and(|s| !s.resumed) {
            self.state
                .lock()
                .await
                .latest
                .as_ref()
                .map(|(_, bytes)| bytes.clone())
        } else {
            None
        };
        let work = self.dirs.work.clone();
        let session = session.cloned();
        let is_resume = resume.is_some();
        tokio::task::spawn_blocking(move || {
            load_start_state(&work, in_memory_latest, session.as_ref(), is_resume)
        })
        .await
        .unwrap_or(StartState {
            session: None,
            history: Vec::new(),
            from_mid_turn_checkpoint: false,
        })
    }

    /// Saves a turn's outcome state, on disk for the journal and in memory
    /// for the next hot turn. Written beneath the workspace root, so a
    /// `.daimyo` link the guest planted cannot redirect it. Removes any
    /// superseded mid-turn checkpoint for `turn` on a best-effort basis.
    async fn save_state(&self, turn: u32, bytes: &[u8]) -> std::io::Result<()> {
        let work = self.dirs.work.clone();
        let contents = bytes.to_vec();
        tokio::task::spawn_blocking(move || {
            let root = crate::files::open_root(&work)?;
            let path = state_path(turn);
            let partial = path.with_extension("partial");
            crate::files::write_beneath(&root, &partial, &contents)
                .map_err(std::io::Error::other)?;
            cap_primitives::fs::rename(&root, &partial, &root, &path)?;
            let _ = cap_primitives::fs::remove_file(&root, &checkpoint_path(turn));
            Ok::<_, std::io::Error>(())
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
        if let Some(s3_note) = crate::s3::s3_prompt_section(&self.grants.current().file) {
            prompt.push_str("\n\n");
            prompt.push_str(&s3_note);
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
            ("DAIMYO_SKILLS_DIR", "/skills"),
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
        env.extend(crate::s3::s3_grant_env(&current.file));
        if let Some((k, v)) = memory_env_var(mem_mounts) {
            env.push((k, v));
        }
        if self.journal.is_some() {
            env.push(("DAIMYO_JOURNAL".to_owned(), "1".to_owned()));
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

/// Loopback HTTP forwarder for OpenAI `/chat/completions` that injects an
/// optional pinned `temperature` and transparently fails over across
/// `fallbackModels` on retryable upstream errors (429/5xx/quota, never task
/// budget exhaustion).
///
/// Spawned only when `temperature` or `fallbacks` is set; aborted automatically
/// when dropped at the end of the turn.
struct TemperatureProxy {
    base_url: String,
    task: tokio::task::JoinHandle<()>,
}

struct ModelProxyState {
    client: molecule_reqwest::Client,
    upstream_endpoint: String,
    temperature: Option<f64>,
    fallbacks: std::collections::BTreeMap<String, Vec<String>>,
    cooldowns: std::sync::Mutex<std::collections::HashMap<String, Instant>>,
}

impl Drop for TemperatureProxy {
    fn drop(&mut self) {
        self.task.abort();
    }
}

impl TemperatureProxy {
    async fn start(
        client: molecule_reqwest::Client,
        upstream_base: String,
        temperature: Option<f64>,
        fallbacks: std::collections::BTreeMap<String, Vec<String>>,
    ) -> Result<Self, std::io::Error> {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let upstream_endpoint = format!("{}/chat/completions", upstream_base.trim_end_matches('/'));
        let state = Arc::new(ModelProxyState {
            client,
            upstream_endpoint,
            temperature,
            fallbacks,
            cooldowns: std::sync::Mutex::new(std::collections::HashMap::new()),
        });
        let app = axum::Router::new()
            .route(
                "/chat/completions",
                axum::routing::post(forward_chat_completions),
            )
            .layer(axum::extract::DefaultBodyLimit::max(32 * 1024 * 1024))
            .with_state(state);
        let task = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Ok(Self {
            base_url: format!("http://{addr}"),
            task,
        })
    }
}

fn molecule_budget_exhausted(body: &[u8]) -> bool {
    let lower = String::from_utf8_lossy(body).to_ascii_lowercase();
    lower.contains("budget has been exceeded")
        || lower.contains("exceededbudget")
        || lower.contains("exceededtokenbudget")
        || lower.contains("budget_exceeded")
}

fn molecule_fallback_cooldown(status: u16, body: &[u8]) -> Option<Duration> {
    if molecule_budget_exhausted(body) {
        return None;
    }
    match status {
        429 => Some(Duration::from_secs(60)),
        500 | 502..=504 | 529 => Some(Duration::from_secs(15)),
        401..=403 => Some(Duration::from_secs(300)),
        _ => None,
    }
}

fn molecule_ordered_candidates(
    primary: &str,
    fallbacks: &[String],
    cooldowns: &std::sync::Mutex<std::collections::HashMap<String, Instant>>,
) -> Vec<String> {
    let mut chain = Vec::with_capacity(1 + fallbacks.len());
    chain.push(primary.to_owned());
    for alias in fallbacks {
        if !chain.iter().any(|existing| existing == alias) {
            chain.push(alias.clone());
        }
    }
    let now = Instant::now();
    let guard = cooldowns.lock().unwrap_or_else(|e| e.into_inner());
    let mut active = Vec::new();
    let mut benched: Vec<(Instant, String)> = Vec::new();
    for alias in chain {
        match guard.get(&alias).copied() {
            Some(until) if until > now => benched.push((until, alias)),
            _ => active.push(alias),
        }
    }
    benched.sort_by_key(|(until, _)| *until);
    active.extend(benched.into_iter().map(|(_, alias)| alias));
    active
}

async fn forward_chat_completions(
    axum::extract::State(state): axum::extract::State<Arc<ModelProxyState>>,
    headers: http::HeaderMap,
    body: bytes::Bytes,
) -> axum::response::Response {
    use axum::response::IntoResponse;

    let mut base_doc = serde_json::from_slice::<Value>(&body).ok();
    if let (Some(Value::Object(map)), Some(temp)) = (base_doc.as_mut(), state.temperature) {
        map.insert("temperature".to_owned(), json!(temp));
    }
    let requested_model = base_doc
        .as_ref()
        .and_then(|v| v.get("model"))
        .and_then(Value::as_str)
        .map(str::to_owned);
    let candidates = match requested_model
        .as_deref()
        .and_then(|m| state.fallbacks.get(m).map(|fb| (m, fb)))
    {
        Some((primary, fb)) if !fb.is_empty() => {
            molecule_ordered_candidates(primary, fb, &state.cooldowns)
        }
        _ => vec![String::new()],
    };

    let total = candidates.len();
    for (idx, candidate) in candidates.iter().enumerate() {
        let is_last = idx + 1 == total;
        let payload = match base_doc.clone() {
            Some(Value::Object(mut map)) => {
                if !candidate.is_empty() {
                    map.insert("model".to_owned(), Value::String(candidate.clone()));
                }
                match serde_json::to_vec(&Value::Object(map)) {
                    Ok(bytes) => bytes,
                    Err(error) => {
                        return (
                            http::StatusCode::INTERNAL_SERVER_ERROR,
                            format!("serializing model request: {error}"),
                        )
                            .into_response();
                    }
                }
            }
            _ => body.to_vec(),
        };
        let mut req = state
            .client
            .post(&state.upstream_endpoint)
            .header("content-type", "application/json")
            .body(payload);
        if let Some(auth) = headers.get(http::header::AUTHORIZATION) {
            req = req.header(http::header::AUTHORIZATION.as_str(), auth.as_bytes());
        }
        if let Some(accept) = headers.get(http::header::ACCEPT) {
            req = req.header(http::header::ACCEPT.as_str(), accept.as_bytes());
        }
        match req.send().await {
            Ok(resp) => {
                let code = resp.status().as_u16();
                let status =
                    http::StatusCode::from_u16(code).unwrap_or(http::StatusCode::BAD_GATEWAY);
                if code < 400 || is_last {
                    let mut builder = axum::response::Response::builder().status(status);
                    if let Some(ct) = resp.headers().get("content-type")
                        && let Ok(val) = http::HeaderValue::from_bytes(ct.as_bytes())
                    {
                        builder = builder.header(http::header::CONTENT_TYPE, val);
                    }
                    return builder
                        .body(axum::body::Body::from_stream(resp.bytes_stream()))
                        .unwrap_or_else(|_| http::StatusCode::BAD_GATEWAY.into_response());
                }
                let ct = resp.headers().get("content-type").cloned();
                let err_bytes = resp.bytes().await.unwrap_or_default();
                if let Some(cooldown) = molecule_fallback_cooldown(code, &err_bytes) {
                    if !candidate.is_empty() {
                        let until = Instant::now() + cooldown;
                        let mut guard = state.cooldowns.lock().unwrap_or_else(|e| e.into_inner());
                        let entry = guard.entry(candidate.clone()).or_insert(until);
                        if until > *entry {
                            *entry = until;
                        }
                    }
                    tracing::warn!(
                        model = %candidate,
                        status = code,
                        next = %candidates[idx + 1],
                        "molecule model call failed; failing over to fallback model"
                    );
                    continue;
                }
                let mut builder = axum::response::Response::builder().status(status);
                if let Some(ct) = ct
                    && let Ok(val) = http::HeaderValue::from_bytes(ct.as_bytes())
                {
                    builder = builder.header(http::header::CONTENT_TYPE, val);
                }
                return builder
                    .body(axum::body::Body::from(err_bytes))
                    .unwrap_or_else(|_| http::StatusCode::BAD_GATEWAY.into_response());
            }
            Err(error) => {
                if !is_last {
                    if !candidate.is_empty() {
                        let until = Instant::now() + Duration::from_secs(15);
                        let mut guard = state.cooldowns.lock().unwrap_or_else(|e| e.into_inner());
                        guard.insert(candidate.clone(), until);
                    }
                    tracing::warn!(
                        model = %candidate,
                        next = %candidates[idx + 1],
                        error = %error,
                        "molecule upstream transport error; failing over to fallback model"
                    );
                    continue;
                }
                return (
                    http::StatusCode::BAD_GATEWAY,
                    format!("forwarding chat completion: {error}"),
                )
                    .into_response();
            }
        }
    }
    http::StatusCode::BAD_GATEWAY.into_response()
}

async fn build_model_provider(
    client: molecule_reqwest::Client,
    model_url: &str,
    model_name: String,
    api_key: String,
    temperature: Option<f64>,
    fallbacks: std::collections::BTreeMap<String, Vec<String>>,
) -> Result<
    (
        Arc<dyn molecule_host::hooks::ModelProvider>,
        Option<TemperatureProxy>,
    ),
    String,
> {
    let (effective_url, proxy) = if temperature.is_some() || !fallbacks.is_empty() {
        let proxy =
            TemperatureProxy::start(client.clone(), model_url.to_owned(), temperature, fallbacks)
                .await
                .map_err(|error| format!("starting model proxy: {error}"))?;
        let url = proxy.base_url.clone();
        (url, Some(proxy))
    } else {
        (model_url.to_owned(), None)
    };
    let inner = molecule_cli::model::provider_with_key(
        client,
        &effective_url,
        molecule_cli::config::Api::Openai,
        Some(model_name),
        Some(api_key),
    );
    Ok((inner, proxy))
}

struct TimedModel {
    inner: Arc<dyn molecule_host::hooks::ModelProvider>,
    _temperature_proxy: Option<TemperatureProxy>,
    started: Instant,
    first_call: Arc<std::sync::OnceLock<Duration>>,
    admission: Arc<DeliveryAdmission>,
}

struct TracedModelStream {
    inner: Box<dyn molecule_host::hooks::ModelCompletionStream>,
    span: tracing::Span,
}

#[async_trait::async_trait]
impl molecule_host::hooks::ModelCompletionStream for TracedModelStream {
    async fn next_delta(&mut self) -> anyhow::Result<Option<molecule_host::hooks::ModelDelta>> {
        self.inner.next_delta().await
    }

    async fn finish(&mut self) -> anyhow::Result<molecule_host::hooks::Completion> {
        let completion = self.inner.finish().await?;
        self.span
            .record("input_tokens", completion.usage.input_tokens);
        self.span
            .record("output_tokens", completion.usage.output_tokens);
        if let Some(cached) = completion.usage.cached_input_tokens {
            self.span.record("cached_input_tokens", cached);
        }
        Ok(completion)
    }
}

#[async_trait::async_trait]
impl molecule_host::hooks::ModelProvider for TimedModel {
    fn model_name(&self) -> Option<&str> {
        self.inner.model_name()
    }

    async fn complete(
        &self,
        request: molecule_host::hooks::ChatRequest,
    ) -> anyhow::Result<Box<dyn molecule_host::hooks::ModelCompletionStream>> {
        let _ = self.first_call.set(self.started.elapsed());
        let span = tracing::info_span!(
            "model_call",
            model = self.inner.model_name(),
            input_tokens = tracing::field::Empty,
            output_tokens = tracing::field::Empty,
            cached_input_tokens = tracing::field::Empty
        );
        let stream = self.inner.complete(request).await?;
        // No receipt may precede actual provider context admission. Every
        // completion in this prompt is seen before any individual receipt.
        self.admission.accept().await;
        Ok(Box::new(TracedModelStream {
            inner: stream,
            span,
        }))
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

/// `.daimyo/molecule/turns/task.checkpoint.bin`, relative to the workspace,
/// used by durable one-shot tasks (`durability.onLost: resume`).
pub fn task_checkpoint_path() -> PathBuf {
    Path::new(STATE_DIR).join("task.checkpoint.bin")
}

/// The mid-turn checkpoint path for a session turn or one-shot task.
pub fn checkpoint_path_for(turn: Option<u32>) -> PathBuf {
    turn.map(checkpoint_path)
        .unwrap_or_else(task_checkpoint_path)
}

/// Atomically writes a mid-turn checkpoint beneath the workspace root so a
/// `.daimyo` symlink planted by the guest cannot redirect it.
fn write_checkpoint(work: &Path, turn: Option<u32>, bytes: &[u8]) -> std::io::Result<()> {
    let root = crate::files::open_root(work)?;
    let path = checkpoint_path_for(turn);
    let partial = path.with_extension("partial");
    crate::files::write_beneath(&root, &partial, bytes).map_err(std::io::Error::other)?;
    cap_primitives::fs::rename(&root, &partial, &root, &path)
}

/// Resolved molecule starting state for one task or session turn.
#[derive(Debug, PartialEq)]
struct StartState {
    session: Option<Vec<u8>>,
    history: Vec<daimyo_types::contract::SessionHistoryEntry>,
    from_mid_turn_checkpoint: bool,
}

fn read_non_empty(root: &std::fs::File, path: &Path, what: &str) -> Option<Vec<u8>> {
    crate::files::read_beneath(root, path, what)
        .ok()
        .filter(|bytes| !bytes.is_empty())
}

fn load_start_state(
    work: &Path,
    in_memory_latest: Option<Vec<u8>>,
    session: Option<&SessionContext>,
    is_resume: bool,
) -> StartState {
    if is_resume {
        let root = crate::files::open_root(work).ok();
        let current_ckpt = root.as_ref().and_then(|root| {
            read_non_empty(
                root,
                &checkpoint_path_for(session.map(|s| s.turn)),
                "mid-turn checkpoint",
            )
        });
        if let Some(bytes) = current_ckpt {
            return StartState {
                session: Some(bytes),
                history: Vec::new(),
                from_mid_turn_checkpoint: true,
            };
        }
        let Some(session) = session else {
            return StartState {
                session: None,
                history: Vec::new(),
                from_mid_turn_checkpoint: false,
            };
        };
        let history = session.history.clone().unwrap_or_default();
        let last = history
            .iter()
            .filter(|entry| entry.role == SessionRole::Agent)
            .map(|entry| entry.turn)
            .max();
        if let (Some(root), Some(last)) = (root.as_ref(), last)
            && let Some(bytes) = read_non_empty(root, &state_path(last), "session state")
                .or_else(|| read_non_empty(root, &checkpoint_path(last), "session checkpoint"))
        {
            return StartState {
                session: Some(bytes),
                history: Vec::new(),
                from_mid_turn_checkpoint: false,
            };
        }
        return StartState {
            session: None,
            history,
            from_mid_turn_checkpoint: false,
        };
    }

    let Some(session) = session else {
        return StartState {
            session: None,
            history: Vec::new(),
            from_mid_turn_checkpoint: false,
        };
    };
    if !session.resumed {
        return StartState {
            session: in_memory_latest,
            history: Vec::new(),
            from_mid_turn_checkpoint: false,
        };
    }
    let history = session.history.clone().unwrap_or_default();
    let last = history
        .iter()
        .filter(|entry| entry.role == SessionRole::Agent)
        .map(|entry| entry.turn)
        .max();
    let Some(last) = last else {
        return StartState {
            session: None,
            history: Vec::new(),
            from_mid_turn_checkpoint: false,
        };
    };
    let loaded = crate::files::open_root(work).ok().and_then(|root| {
        read_non_empty(&root, &state_path(last), "session state")
            .or_else(|| read_non_empty(&root, &checkpoint_path(last), "session checkpoint"))
    });
    match loaded {
        Some(bytes) => StartState {
            session: Some(bytes),
            history: Vec::new(),
            from_mid_turn_checkpoint: false,
        },
        None => StartState {
            session: None,
            history,
            from_mid_turn_checkpoint: false,
        },
    }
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
    Failed {
        message: String,
        budget: bool,
    },
    Limit {
        reason: &'static str,
        partial: String,
    },
}

fn cache_key<'a>(session_id: Option<&'a str>, task_id: &'a str) -> &'a str {
    session_id.unwrap_or(task_id)
}

fn limit_result(status: Status, answer: String) -> Terminal {
    let reason = match status {
        Status::MaxTurns => "max_turns",
        Status::Deadline => "deadline",
        _ => unreachable!("not a limit status"),
    };
    Terminal::Limit {
        reason,
        partial: answer,
    }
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
            .filter(|delivery| delivery.job.kind.is_native())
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
        control: RunControl,
    ) -> Terminal {
        let run = &self.run;
        let _one_at_a_time = run.turn.lock().await;
        run.mark_workspace_mutated();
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

        let start = run.start_state(session, message.task.resume.as_ref()).await;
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
        let base_input = match message.task.resume.as_ref() {
            Some(resume) => render_resume_prompt(
                &operation,
                &message.input,
                &start.history,
                deliveries,
                job_origin,
                resume,
                start.from_mid_turn_checkpoint,
            ),
            None => render_prompt(
                &operation,
                &message.input,
                &start.history,
                deliveries,
                job_origin,
            ),
        };
        let base_input = match base_input {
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

        // Stage raw task input JSON at /work/.daimyo/input.json so tools/scripts can read
        // structured inputs directly without asking the model to re-emit large payloads.
        let daimyo_meta_dir = run.dirs.work.join(".daimyo");
        if std::fs::create_dir_all(&daimyo_meta_dir).is_ok()
            && let Ok(bytes) = serde_json::to_vec(&message.input)
        {
            let _ = std::fs::write(daimyo_meta_dir.join("input.json"), bytes);
        }

        let mut input = base_input;
        if let Some(note) = resumed_note {
            input = format!("{note}\n\n{input}");
        }
        if !start.from_mid_turn_checkpoint {
            let mut shown = run.memory_shown.lock().await;
            if let Some(brief) = render_memory_brief(&mem_mounts, &mut shown) {
                input = format!("{brief}\n\n{input}");
            }
        }

        let effective = run.doc.effective(&operation, &message.task);
        let context_window = run
            .shared
            .model_limits
            .resolve_context_window(
                &run.shared.model_client,
                model_url.as_str(),
                model_key.expose(),
                &effective.model,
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
                    max_turns: effective.max_turns.unwrap_or(DEFAULT_MAX_TURNS),
                    deadline_ms: u64::try_from(remaining.as_millis()).unwrap_or(u64::MAX),
                    child_max_turns: effective.child_max_turns,
                    context_window,
                    spawn_depth_remaining: run.shared.spawn.max_depth,
                    spawn_max_concurrency: run.shared.spawn.max_concurrency,
                },
                answer_schema: operation
                    .structured
                    .then(|| operation.output_schema.as_ref().map(Value::to_string))
                    .flatten(),
                plan: true,
                reasoning_effort: effective.reasoning_effort.clone(),
                cache_key: Some(
                    cache_key(
                        session.map(|session| session.id.as_ref()),
                        message.task.id.as_ref(),
                    )
                    .to_owned(),
                ),
                answer_repair_attempts: effective.answer_repair_attempts,
                max_identical_failures: effective.max_identical_failures,
            },
            session: start.session,
        };

        let (model_inner, temperature_proxy) = match build_model_provider(
            run.shared.model_client.clone(),
            model_url.as_str(),
            effective.model.clone(),
            model_key.expose().to_owned(),
            effective.temperature,
            current.model_fallbacks(),
        )
        .await
        {
            Ok(pair) => pair,
            Err(error) => return failed(error),
        };

        let js_caps = molecule_host::hooks::CommandCapabilities {
            http_outgoing: true,
            tools_call: true,
            ..Default::default()
        };
        let mut config = HostConfig::new(run.shared.registry.clone())
            .limits(limits)
            .model_provider(Arc::new(TimedModel {
                inner: model_inner,
                _temperature_proxy: temperature_proxy,
                started,
                first_call: first_call.clone(),
                admission: admission.clone(),
            }))
            .policy_hook(policy)
            .event_sink(Arc::new(
                Events::new(events_tx, run.jobs.clone())
                    .with_checkpoints(checkpoint_tx)
                    .with_work_dir(run.dirs.work.clone()),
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
        if effective.narrowed_skills {
            if !effective.skills.is_empty() {
                let op_skills_dir = run
                    .dirs
                    .root
                    .join("op-skills")
                    .join(operation.name.as_str());
                let _ = std::fs::remove_dir_all(&op_skills_dir);
                if let Err(error) = crate::pool::write_skills_map(&op_skills_dir, &effective.skills)
                {
                    return failed(format!("writing operation skills: {error}"));
                }
                config = config.skills_dir(op_skills_dir);
            }
        } else if let Some(skills) = &run.dirs.skills {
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
        let mut journal_tick = run
            .journal
            .as_ref()
            .and_then(|_| run.spec.grants.journal.as_ref())
            .map(|sink| {
                let period = Duration::from_secs(sink.interval_secs.max(1));
                let mut tick =
                    tokio::time::interval_at(tokio::time::Instant::now() + period, period);
                tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                tick
            });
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
                    if !bytes.is_empty() && !run.retired() {
                        let work = run.dirs.work.clone();
                        match tokio::task::spawn_blocking(move || {
                            write_checkpoint(&work, turn_number, &bytes)
                        }).await {
                            Ok(Ok(())) => {
                                if let Some(journal) = &run.journal
                                    && !run.retired()
                                    && let Err(error) =
                                        offload(async { journal.lock().await.sync().await })
                                {
                                    tracing::warn!(
                                        workload = %run.workload,
                                        %error,
                                        "checkpoint journal sync failed"
                                    );
                                }
                            }
                            Ok(Err(error)) => {
                                tracing::warn!(
                                    workload = %run.workload,
                                    %error,
                                    "checkpoint could not be saved"
                                );
                            }
                            Err(error) => {
                                tracing::warn!(
                                    workload = %run.workload,
                                    %error,
                                    "checkpoint task failed"
                                );
                            }
                        }
                    }
                }
                _ = async {
                    match &mut journal_tick {
                        Some(tick) => tick.tick().await,
                        None => std::future::pending::<tokio::time::Instant>().await,
                    }
                } => {
                    if let Some(journal) = &run.journal
                        && !run.retired()
                        && let Err(error) = offload(async { journal.lock().await.sync().await })
                    {
                        tracing::warn!(
                            workload = %run.workload,
                            %error,
                            "periodic journal sync failed"
                        );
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
                .filter(|delivery| delivery.job.kind.is_native())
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
        let mut last_checkpoint = None;
        while let Ok(bytes) = checkpoint_rx.try_recv() {
            if !bytes.is_empty() {
                last_checkpoint = Some(bytes);
            }
        }
        if outcome.is_err()
            && !run.retired()
            && let Some(bytes) = last_checkpoint
        {
            let work = run.dirs.work.clone();
            let _ =
                tokio::task::spawn_blocking(move || write_checkpoint(&work, turn_number, &bytes))
                    .await;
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
        if let Some(turn) = turn {
            if !outcome.session.is_empty()
                && let Err(error) = self.run.save_state(turn, &outcome.session).await
            {
                return failed(format!("the session state could not be saved: {error}"));
            }
        } else if self.run.journal.is_some() && !self.run.retired() && !outcome.session.is_empty() {
            let work = self.run.dirs.work.clone();
            let bytes = outcome.session.clone();
            if let Err(error) =
                tokio::task::spawn_blocking(move || write_checkpoint(&work, None, &bytes))
                    .await
                    .map_err(std::io::Error::other)
                    .and_then(|res| res)
            {
                tracing::warn!(
                    workload = %self.run.workload,
                    %error,
                    "final task checkpoint could not be saved"
                );
            }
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
            Status::MaxTurns | Status::Deadline => limit_result(outcome.status, outcome.answer),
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
    async fn forward(&self, event: AgentEvent, turn: Option<u32>) -> bool {
        let delta = matches!(event, AgentEvent::TextDelta { .. });
        let mut journaled = true;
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
                journaled = false;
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
        journaled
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
    async fn emit(&self, terminal: Terminal, queued: Vec<String>) {
        let (state, mut data) = match terminal {
            Terminal::Completed(data) => (TaskState::Completed, Some(data)),
            Terminal::Canceled => (TaskState::Canceled, None),
            Terminal::Limit { reason, partial } => {
                let message = format!("{reason}: {partial}");
                (
                    TaskState::Failed,
                    Some(json!({"message": message, "reason": reason, "partial": partial})),
                )
            }
            Terminal::Failed { message, budget } => {
                let mut data = json!({ "message": message });
                if budget {
                    data["reason"] = json!("budget");
                }
                (TaskState::Failed, Some(data))
            }
        };
        if !queued.is_empty() {
            data.get_or_insert_with(|| json!({}))["queuedSteerIds"] = json!(queued);
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cache_key_prefers_session_over_task() {
        assert_eq!(cache_key(Some("session-1"), "task-1"), "session-1");
        assert_eq!(cache_key(None, "task-1"), "task-1");
    }

    #[test]
    fn limit_statuses_preserve_partial_answer_with_distinct_reasons() {
        for (status, expected) in [
            (Status::MaxTurns, "max_turns"),
            (Status::Deadline, "deadline"),
        ] {
            let Terminal::Limit { reason, partial } = limit_result(status, "partial".to_owned())
            else {
                panic!("expected limit failure");
            };
            assert_eq!(reason, expected);
            assert_eq!(partial, "partial");
        }
    }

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
            cache_key: None,
        };
        let mut model = TimedModel {
            inner: Arc::new(AdmissionProvider { accept: false }),
            _temperature_proxy: None,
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
            control: RunControl::new(),
            steers: std::collections::HashMap::new(),
            accepting_steers: true,
            turn_number: None,
            operation: serde_json::from_value(json!({"name": "test"})).unwrap(),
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

    fn test_session(
        turn: u32,
        resumed: bool,
        history: Option<Vec<daimyo_types::contract::SessionHistoryEntry>>,
    ) -> SessionContext {
        SessionContext {
            id: daimyo_types::ids::SessionId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap(),
            turn,
            resumed,
            history,
            checkpoint: None,
            background_jobs: None,
        }
    }

    fn agent_history_entry(turn: u32) -> daimyo_types::contract::SessionHistoryEntry {
        daimyo_types::contract::SessionHistoryEntry {
            turn,
            role: SessionRole::Agent,
            input: None,
            result: Some(json!({"text": format!("reply {turn}")})),
            provenance: None,
        }
    }

    #[test]
    fn load_start_state_handles_one_shot_and_session_resumes() {
        let dir = std::env::temp_dir().join(format!("molecule-resume-{}", ulid::Ulid::generate()));
        std::fs::create_dir_all(&dir).unwrap();

        // 1. Fresh one-shot task ignores any checkpoint on disk.
        write_checkpoint(&dir, None, b"task-ckpt").unwrap();
        let fresh = load_start_state(&dir, None, None, false);
        assert_eq!(fresh.session, None);
        assert!(!fresh.from_mid_turn_checkpoint);

        // 2. Resumed one-shot task loads task.checkpoint.bin as mid-turn checkpoint.
        let resumed = load_start_state(&dir, None, None, true);
        assert_eq!(resumed.session.as_deref(), Some(b"task-ckpt".as_slice()));
        assert!(resumed.from_mid_turn_checkpoint);

        // 3. Resumed one-shot task without checkpoint (or empty) starts fresh.
        write_checkpoint(&dir, None, b"").unwrap();
        let resumed_empty = load_start_state(&dir, None, None, true);
        assert_eq!(resumed_empty.session, None);
        assert!(!resumed_empty.from_mid_turn_checkpoint);

        // 4. Resumed session turn 1 with empty history & turn 1 checkpoint loads mid-turn checkpoint.
        write_checkpoint(&dir, Some(1), b"turn-1-ckpt").unwrap();
        let s1 = test_session(1, true, Some(Vec::new()));
        let resumed_s1 = load_start_state(&dir, None, Some(&s1), true);
        assert_eq!(
            resumed_s1.session.as_deref(),
            Some(b"turn-1-ckpt".as_slice())
        );
        assert!(resumed_s1.from_mid_turn_checkpoint);

        // 5. Resumed session turn 2 without turn-2 checkpoint falls back to turn-1 saved state,
        //    with from_mid_turn_checkpoint = false so turn 2's prompt is still delivered.
        let root = crate::files::open_root(&dir).unwrap();
        crate::files::write_beneath(&root, &state_path(1), b"turn-1-final").unwrap();
        let history = vec![agent_history_entry(1)];
        let s2 = test_session(2, true, Some(history.clone()));
        let resumed_s2_fallback = load_start_state(&dir, None, Some(&s2), true);
        assert_eq!(
            resumed_s2_fallback.session.as_deref(),
            Some(b"turn-1-final".as_slice())
        );
        assert!(!resumed_s2_fallback.from_mid_turn_checkpoint);
        assert!(resumed_s2_fallback.history.is_empty());

        // 6. Resumed session turn 2 WITH turn-2 checkpoint prefers turn-2 mid-turn checkpoint.
        write_checkpoint(&dir, Some(2), b"turn-2-ckpt").unwrap();
        let resumed_s2_ckpt = load_start_state(&dir, None, Some(&s2), true);
        assert_eq!(
            resumed_s2_ckpt.session.as_deref(),
            Some(b"turn-2-ckpt".as_slice())
        );
        assert!(resumed_s2_ckpt.from_mid_turn_checkpoint);

        // 7. Non-resume cold rewind/fork (is_resume = false) ignores turn-2 checkpoint and loads turn-1 state.
        let cold_rewind = load_start_state(&dir, None, Some(&s2), false);
        assert_eq!(
            cold_rewind.session.as_deref(),
            Some(b"turn-1-final".as_slice())
        );
        assert!(!cold_rewind.from_mid_turn_checkpoint);

        // 8. Resumed session turn 2 when neither turn-2 checkpoint nor turn-1 state exist replays history.
        let empty_dir =
            std::env::temp_dir().join(format!("molecule-resume-empty-{}", ulid::Ulid::generate()));
        std::fs::create_dir_all(&empty_dir).unwrap();
        let fallback_history = load_start_state(&empty_dir, None, Some(&s2), true);
        assert_eq!(fallback_history.session, None);
        assert!(!fallback_history.from_mid_turn_checkpoint);
        assert_eq!(fallback_history.history.len(), 1);

        let _ = std::fs::remove_dir_all(&dir);
        let _ = std::fs::remove_dir_all(&empty_dir);
    }

    #[cfg(unix)]
    #[test]
    fn write_checkpoint_refuses_symlink_escape() {
        let base =
            std::env::temp_dir().join(format!("molecule-ckpt-escape-{}", ulid::Ulid::generate()));
        let work = base.join("work");
        let outside = base.join("outside");
        std::fs::create_dir_all(&work).unwrap();
        std::fs::create_dir_all(&outside).unwrap();
        std::os::unix::fs::symlink(&outside, work.join(".daimyo")).unwrap();

        let err = write_checkpoint(&work, None, b"secret-state")
            .expect_err("symlinked .daimyo must be refused");
        assert!(
            !outside.join("molecule/turns/task.checkpoint.bin").exists(),
            "nothing written outside work: {err}"
        );
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn s3_journal_round_trips_workspace_and_mid_turn_checkpoint() {
        use axum::extract::{Path as AxumPath, State};
        use axum::http::StatusCode;
        use axum::routing::get;
        use std::collections::HashMap;

        type BucketStore = Arc<Mutex<HashMap<String, Vec<u8>>>>;

        async fn get_obj(
            State(store): State<BucketStore>,
            AxumPath(key): AxumPath<String>,
        ) -> Result<bytes::Bytes, StatusCode> {
            store
                .lock()
                .await
                .get(&key)
                .cloned()
                .map(bytes::Bytes::from)
                .ok_or(StatusCode::NOT_FOUND)
        }

        async fn put_obj(
            State(store): State<BucketStore>,
            AxumPath(key): AxumPath<String>,
            body: bytes::Bytes,
        ) -> StatusCode {
            store.lock().await.insert(key, body.to_vec());
            StatusCode::OK
        }

        let objects: BucketStore = Arc::new(Mutex::new(HashMap::new()));
        let app = axum::Router::new()
            .route("/{*key}", get(get_obj).put(put_obj))
            .with_state(objects.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });

        let root1 = std::env::temp_dir().join(format!("molecule-j1-{}", ulid::Ulid::generate()));
        let work1 = root1.join("work");
        let spool1 = root1.join("spool");
        std::fs::create_dir_all(&work1).unwrap();
        std::fs::create_dir_all(&spool1).unwrap();

        let sink = daimyo_types::grants::JournalSink {
            endpoint: format!("http://{addr}").parse().unwrap(),
            region: "us-east-1".to_owned(),
            bucket: "org-bucket".to_owned(),
            prefix: "tasks/p/a/2026/11/t1/journal/".to_owned(),
            access_key_id: "ak".to_owned(),
            secret_access_key: daimyo_types::grants::SecretString::new("sk"),
            interval_secs: 5,
            start_sequence: 1,
            resume_guard: Vec::new(),
            event_only: false,
        };

        // First pod: write workspace artifact + mid-turn task checkpoint, journal event + sync.
        let mut journal1 = Journal::open(sink.clone(), work1.clone(), spool1.clone())
            .await
            .unwrap();
        std::fs::write(work1.join("draft.txt"), b"partial progress").unwrap();
        write_checkpoint(&work1, None, b"serialized-react-state-v1").unwrap();
        journal1
            .append(vec![IncomingEvent {
                turn: None,
                event: AgentEvent::ToolCall {
                    id: "call-1".to_owned(),
                    name: "mcp__ops__deploy".to_owned(),
                    args: json!({"env": "prod"}),
                    server: Some("ops".to_owned()),
                },
            }])
            .await
            .unwrap();
        journal1.sync().await.unwrap();
        let manifest_bytes = serde_json::to_vec(journal1.manifest()).unwrap();
        let committed_chain = journal1
            .manifest()
            .restore_chain()
            .expect("committed chain");
        let mut presigned: Vec<url::Url> = Vec::new();
        presigned.push(
            format!("http://{addr}/org-bucket/{}", committed_chain.base.key)
                .parse()
                .unwrap(),
        );
        for inc in &committed_chain.increments {
            presigned.push(
                format!("http://{addr}/org-bucket/{}", inc.key)
                    .parse()
                    .unwrap(),
            );
        }
        drop(journal1);
        // Simulate pod eviction: wipe local workspace entirely.
        std::fs::remove_dir_all(&root1).unwrap();

        // Second pod: restore from S3 journal into a brand-new workspace and verify state.
        let root2 = std::env::temp_dir().join(format!("molecule-j2-{}", ulid::Ulid::generate()));
        let work2 = root2.join("work");
        let spool2 = root2.join("spool");
        std::fs::create_dir_all(&work2).unwrap();
        std::fs::create_dir_all(&spool2).unwrap();

        let manifest_url: url::Url =
            format!("http://{addr}/org-bucket/{}manifest.json", sink.prefix)
                .parse()
                .unwrap();
        daimyo_sidecar::journal::restore_journal(&manifest_url, &presigned, &work2, &spool2)
            .await
            .unwrap();

        assert_eq!(
            std::fs::read(work2.join("draft.txt")).unwrap(),
            b"partial progress"
        );
        let start = load_start_state(&work2, None, None, true);
        assert!(start.from_mid_turn_checkpoint);
        assert_eq!(
            start.session.as_deref(),
            Some(b"serialized-react-state-v1".as_slice())
        );
        assert!(!manifest_bytes.is_empty());

        // Opening the journal on pod 2 adopts the restored baseline and continues sequence.
        let mut sink2 = sink.clone();
        sink2.start_sequence = 2;
        let journal2 = Journal::open(sink2, work2.clone(), spool2.clone())
            .await
            .unwrap();
        assert_eq!(journal2.manifest().last_sequence, 1);

        server.abort();
        let _ = std::fs::remove_dir_all(&root2);
    }

    #[tokio::test]
    async fn model_provider_passes_temperature_and_reasoning_effort_to_upstream() {
        use axum::Router;
        use axum::extract::State;
        use axum::routing::post;

        #[derive(Clone)]
        struct Seen {
            bodies: Arc<Mutex<Vec<Value>>>,
            auths: Arc<Mutex<Vec<Option<String>>>>,
        }

        async fn completions(
            State(seen): State<Seen>,
            headers: http::HeaderMap,
            axum::Json(body): axum::Json<Value>,
        ) -> axum::response::Response {
            seen.bodies.lock().await.push(body);
            seen.auths.lock().await.push(
                headers
                    .get(http::header::AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned),
            );
            let sse = concat!(
                "data: {\"choices\":[{\"delta\":{\"content\":\"ok\"},\"finish_reason\":null}]}\n\n",
                "data: {\"choices\":[{\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":3,\"completion_tokens\":1}}\n\n",
                "data: [DONE]\n\n",
            );
            axum::response::Response::builder()
                .status(http::StatusCode::OK)
                .header(http::header::CONTENT_TYPE, "text/event-stream")
                .body(axum::body::Body::from(sse))
                .unwrap()
        }

        let seen = Seen {
            bodies: Arc::new(Mutex::new(Vec::new())),
            auths: Arc::new(Mutex::new(Vec::new())),
        };
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let seen_state = seen.clone();
        let server = tokio::spawn(async move {
            let app = Router::new()
                .route("/v1/chat/completions", post(completions))
                .with_state(seen_state);
            let _ = axum::serve(listener, app).await;
        });

        let base_url = format!("http://{addr}/v1");
        let client = molecule_cli::model::client().unwrap();
        let make_req = |effort: Option<&str>| molecule_host::hooks::ChatRequest {
            messages: vec![molecule_host::hooks::Message {
                role: molecule_host::hooks::Role::User,
                content: "review".to_owned(),
                blocks: Vec::new(),
                reasoning: None,
                tool_calls: Vec::new(),
                tool_call_id: None,
            }],
            tools: Vec::new(),
            max_tokens: None,
            tool_choice: molecule_host::hooks::ToolChoice::Auto,
            reasoning_effort: effort.map(str::to_owned),
            cache_key: None,
        };

        // 1) Both temperature = 0.0 and reasoning_effort = "high" arrive on the wire.
        let (provider, _proxy) = build_model_provider(
            client.clone(),
            &base_url,
            "foundry/judge".to_owned(),
            "sk-test-1".to_owned(),
            Some(0.0),
            Default::default(),
        )
        .await
        .unwrap();
        assert!(_proxy.is_some());
        let mut stream = provider.complete(make_req(Some("high"))).await.unwrap();
        let mut text = String::new();
        while let Some(delta) = stream.next_delta().await.unwrap() {
            text.push_str(&delta.text);
        }
        let completion = stream.finish().await.unwrap();
        assert_eq!(text, "ok");
        assert_eq!(completion.message.content, "ok");

        // 2) temperature = None bypasses the proxy and omits `temperature` on the wire.
        let (direct, no_proxy) = build_model_provider(
            client,
            &base_url,
            "foundry/judge".to_owned(),
            "sk-test-2".to_owned(),
            None,
            Default::default(),
        )
        .await
        .unwrap();
        assert!(no_proxy.is_none());
        let mut stream2 = direct.complete(make_req(None)).await.unwrap();
        while stream2.next_delta().await.unwrap().is_some() {}
        assert_eq!(stream2.finish().await.unwrap().message.content, "ok");

        let bodies = seen.bodies.lock().await;
        assert_eq!(bodies.len(), 2);
        assert_eq!(bodies[0]["model"], "foundry/judge");
        assert_eq!(bodies[0]["temperature"], json!(0.0));
        assert_eq!(bodies[0]["reasoning_effort"], "high");
        assert!(bodies[1].get("temperature").is_none());
        assert!(bodies[1].get("reasoning_effort").is_none());

        let auths = seen.auths.lock().await;
        assert_eq!(auths[0].as_deref(), Some("Bearer sk-test-1"));
        assert_eq!(auths[1].as_deref(), Some("Bearer sk-test-2"));

        server.abort();
    }
}
