//! One run: a task's or a session's workspace, grants and A2A agent, and
//! the turns executed on it (SPEC-0003 §5, §7).
//!
//! A run is what a pod is for a container agent: it exists from the
//! engine's `POST /v1/runs` to its `DELETE`, serves the agent contract
//! (§13.1) at a capability URL, and executes each `message/stream` as one
//! fresh wasm instance of the molecule agent. Between turns nothing runs;
//! the session state and the workspace wait on disk.

use std::collections::{BTreeMap, HashMap, VecDeque};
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
use daimyo_types::grants::{IssuedGrant, JournalSink};
use molecule_host::hooks::{
    ActionSpace, AgentConfig, AgentLimits, HostConfig, Outcome, RunRequest, SpawnPolicy, Status,
};
use molecule_host::limits::Limits;
use molecule_host::registry::Registry;
use molecule_host::run::Host;
use molecule_host::workspace::{Workspace, WorkspaceMode};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::{Mutex, RwLock, broadcast, mpsc, watch};
use tracing::Instrument as _;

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
use crate::metrics::RunnerMetrics;
use crate::model::{
    ModelCallIds, ModelCooldowns, ProviderConfig, ResilientOpenAiProvider, RetryTiming,
    ServedModelInfo, ServedModelTracker,
};

mod cut;

pub(crate) use cut::TIDY_BOUND;
use cut::{CutMark, CutState};

/// Where a run keeps molecule's serialized session state, inside its
/// workspace so the journal and snapshots carry it (SPEC-0003 §7).
pub const STATE_DIR: &str = ".daimyo/molecule/turns";

/// Host-only directory beneath `run.dirs.spool` storing background job reports
/// and rejected receipt evidence (never exposed inside guest-writable `/work`).
pub(crate) const HOST_JOB_REPORTS_DIR: &str = "job-reports";
/// Durable S3 object suffix beneath `JournalSink.prefix` for host job reports.
pub(crate) const HOST_JOB_REPORTS_OBJECT: &str = "host-job-reports.json";
/// Durable S3 object suffix beneath `JournalSink.prefix` for rejected receipts.
pub(crate) const HOST_JOB_REPORTS_REJECTED_OBJECT: &str = "host-job-reports.rejected.json";

/// Maximum serialized JSON size of a single forwarded A2A `AgentEvent` (320 KiB),
/// leaving comfortable headroom below `daimyo-engine`'s 384 KiB event cap after
/// A2A JSON-RPC and CloudEvent framing.
pub const MAX_FORWARDED_EVENT_BYTES: usize = 320 * 1024;

/// Maximum number of `(delivery_id -> task_id, payload_hash)` entries retained
/// per run across the task prune horizon for idempotent `message/stream` retries.
const MAX_DELIVERY_RECORDS: usize = 1024;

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

/// Restores durable host-only job reports from S3 (`<sink.prefix>host-job-reports.json`)
/// into `spool/job-reports/` during `prepare()`, strictly outside guest `/work`.
pub(crate) async fn restore_host_job_reports(
    client: &reqwest::Client,
    sink: &JournalSink,
    spool: &Path,
) -> Result<(), String> {
    let dir = spool.join(HOST_JOB_REPORTS_DIR);
    for (object, filename) in [
        (HOST_JOB_REPORTS_OBJECT, "job-reports.json"),
        (
            HOST_JOB_REPORTS_REJECTED_OBJECT,
            "job-reports.rejected.json",
        ),
    ] {
        if let Some(bytes) = fetch_host_spool_object(client, sink, object).await? {
            let target = dir.join(filename);
            write_host_spool_file_atomic(&target, &bytes)?;
        }
    }
    Ok(())
}

fn host_spool_s3_route(sink: &JournalSink) -> daimyo_sidecar::s3::S3Route {
    daimyo_sidecar::s3::S3Route {
        bucket: sink.bucket.clone(),
        region: sink.region.clone(),
        prefixes: Vec::new(),
        access_key_id: sink.access_key_id.clone(),
        secret_access_key: sink.secret_access_key.clone(),
    }
}

async fn fetch_host_spool_object(
    client: &reqwest::Client,
    sink: &JournalSink,
    object_name: &str,
) -> Result<Option<Vec<u8>>, String> {
    let endpoint_uri: http::Uri = sink
        .endpoint
        .as_str()
        .parse()
        .map_err(|error: http::uri::InvalidUri| error.to_string())?;
    let route = host_spool_s3_route(sink);
    let key = format!("{}{object_name}", sink.prefix);
    let headers = http::HeaderMap::new();
    let (signed_uri, signed_headers) = daimyo_sidecar::s3::sign_upstream_headers(
        &endpoint_uri,
        &route,
        &http::Method::GET,
        &key,
        "",
        &headers,
    )
    .ok_or_else(|| format!("signing GET for host spool {key}"))?;
    let mut req = client.get(signed_uri.to_string());
    for (name, value) in &signed_headers {
        if *name == http::header::HOST {
            continue;
        }
        req = req.header(name, value);
    }
    let resp = req
        .send()
        .await
        .map_err(|error| format!("fetching host spool {key}: {error}"))?;
    if resp.status() == reqwest::StatusCode::NOT_FOUND {
        return Ok(None);
    }
    if !resp.status().is_success() {
        return Err(format!(
            "fetching host spool {key} returned {}",
            resp.status()
        ));
    }
    let bytes = resp
        .bytes()
        .await
        .map_err(|error| format!("reading host spool {key}: {error}"))?;
    Ok(Some(bytes.to_vec()))
}

async fn upload_host_spool_object(
    client: &reqwest::Client,
    sink: &JournalSink,
    object_name: &str,
    bytes: Vec<u8>,
) -> Result<(), String> {
    let endpoint_uri: http::Uri = sink
        .endpoint
        .as_str()
        .parse()
        .map_err(|error: http::uri::InvalidUri| error.to_string())?;
    let route = host_spool_s3_route(sink);
    let key = format!("{}{object_name}", sink.prefix);
    let mut headers = http::HeaderMap::new();
    headers.insert(
        http::header::CONTENT_TYPE,
        http::HeaderValue::from_static("application/json"),
    );
    let (signed_uri, signed_headers) = daimyo_sidecar::s3::sign_upstream_headers(
        &endpoint_uri,
        &route,
        &http::Method::PUT,
        &key,
        "",
        &headers,
    )
    .ok_or_else(|| format!("signing PUT for host spool {key}"))?;
    let mut req = client.put(signed_uri.to_string());
    for (name, value) in &signed_headers {
        if *name == http::header::HOST {
            continue;
        }
        req = req.header(name, value);
    }
    let resp = req
        .body(bytes)
        .send()
        .await
        .map_err(|error| format!("uploading host spool {key}: {error}"))?;
    if !resp.status().is_success() {
        return Err(format!(
            "uploading host spool {key} returned {}",
            resp.status()
        ));
    }
    Ok(())
}

fn write_host_spool_file_atomic(path: &Path, bytes: &[u8]) -> Result<(), String> {
    let parent = path
        .parent()
        .ok_or_else(|| "spool has no parent".to_owned())?;
    std::fs::create_dir_all(parent).map_err(|error| error.to_string())?;
    let temporary = path.with_extension(format!("{}.tmp", ulid::Ulid::generate()));
    use std::io::Write;
    let mut file = std::fs::File::create(&temporary).map_err(|error| error.to_string())?;
    if let Err(error) = file.write_all(bytes).and_then(|_| file.sync_all()) {
        drop(file);
        let _ = std::fs::remove_file(&temporary);
        return Err(error.to_string());
    }
    drop(file);
    std::fs::rename(&temporary, path).map_err(|error| {
        let _ = std::fs::remove_file(&temporary);
        error.to_string()
    })?;
    std::fs::File::open(parent)
        .and_then(|directory| directory.sync_all())
        .map_err(|error| error.to_string())?;
    Ok(())
}

impl JobReporter {
    fn from_spec(
        spec: &LaunchSpec,
        spool_dir: &Path,
        journal: Option<Arc<Mutex<Journal>>>,
        turn: Arc<Mutex<()>>,
        grants: Arc<GrantsCell>,
    ) -> Option<Self> {
        let session = spec.target.workload.session()?.clone();
        let generation = spec.env.get("DAIMYO_JOB_GENERATION")?.clone();
        grants.current().daimyo_api()?;
        // Host-only spool strictly outside guest-writable `/work`: prevents
        // both cross-tenant symlink writes and receipt tampering by the guest.
        let spool = spool_dir
            .join(HOST_JOB_REPORTS_DIR)
            .join("job-reports.json");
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
            dirty: Arc::new(std::sync::atomic::AtomicBool::new(false)),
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
        let bytes = self.persist_at(&self.spool, reports).await?;
        if let Some(sink) = self.grants.current().file.journal.clone() {
            match upload_host_spool_object(&self.client, &sink, HOST_JOB_REPORTS_OBJECT, bytes)
                .await
            {
                Ok(()) => {
                    self.dirty.store(false, std::sync::atomic::Ordering::SeqCst);
                }
                Err(error) => {
                    tracing::warn!(%error, "could not replicate host job reports to S3; will retry");
                }
            }
        }
        Ok(())
    }

    async fn persist_at(
        &self,
        path: &Path,
        reports: &std::collections::BTreeMap<String, daimyo_types::jobs::JobReport>,
    ) -> Result<Vec<u8>, String> {
        let bytes = serde_json::to_vec(reports).map_err(|error| error.to_string())?;
        write_host_spool_file_atomic(path, &bytes)?;
        self.dirty.store(true, std::sync::atomic::Ordering::SeqCst);
        Ok(bytes)
    }

    async fn sync_remote_if_dirty(&self) {
        if !self.dirty.swap(false, std::sync::atomic::Ordering::SeqCst) {
            return;
        }
        let Some(sink) = self.grants.current().file.journal.clone() else {
            return;
        };
        let bytes = {
            let pending = self.pending.lock().await;
            match serde_json::to_vec(&*pending) {
                Ok(bytes) => bytes,
                Err(_) => return,
            }
        };
        if let Err(error) =
            upload_host_spool_object(&self.client, &sink, HOST_JOB_REPORTS_OBJECT, bytes).await
        {
            self.dirty.store(true, std::sync::atomic::Ordering::SeqCst);
            tracing::warn!(%error, "could not replicate host job reports to S3");
        }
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
                // Replicate changed host-only spool state to S3 without
                // writing into guest `/work` or splitting foreground journals.
                let _ = &reporter.turn;
                let _ = &reporter.journal;
                reporter.sync_remote_if_dirty().await;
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
            let sent = match report.job.delivery_error.as_ref() {
                Some(error) => Err(error.clone()),
                None => self.send_report(&report).await,
            };
            if let Err(error) = sent {
                let refused_receipt =
                    report.consumed_by.is_some() && error.starts_with("job report refused: 409");
                if refused_receipt || is_closed_session_refusal(&error) {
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
                            let saved = self.persist_at(&path, &rejected).await;
                            if let Ok(bytes) = &saved
                                && let Some(sink) = self.grants.current().file.journal.clone()
                            {
                                let _ = upload_host_spool_object(
                                    &self.client,
                                    &sink,
                                    HOST_JOB_REPORTS_REJECTED_OBJECT,
                                    bytes.clone(),
                                )
                                .await;
                            }
                            saved.map(|_| ())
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

fn is_closed_session_refusal(error: &str) -> bool {
    error.starts_with("job report refused: 409") && error.contains(" is closed")
}

impl JobReporter {
    async fn publish(
        &self,
        snapshot: molecule_host::bindings::molecule::agent::types::JobSnapshot,
        task: &str,
        turn: u32,
    ) -> Result<Option<String>, String> {
        let signature = format!(
            "{}:{:?}:{}",
            job_state(snapshot.state).as_str(),
            snapshot.exit_code,
            snapshot.output_cursor
        );
        let native_id = snapshot.native_id.clone();
        let Some(report) = self.report(snapshot, task, turn).await? else {
            return Ok(None);
        };
        match self.send_report(&report).await {
            Ok(id) => Ok(Some(id)),
            Err(error) if is_closed_session_refusal(&error) => {
                self.seen.lock().await.insert(native_id, signature);
                tracing::warn!(%error, event_id = %report.event_id, "dropping background job snapshot for closed session");
                Ok(None)
            }
            Err(error) => Err(error),
        }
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

/// Resolves the model turn limit for a run. Unset `maxTurns` maps to `u32::MAX`,
/// which Molecule treats as unbounded (governed by deadline and budget instead).
fn resolve_max_turns(configured: Option<u32>) -> u32 {
    configured.unwrap_or(u32::MAX)
}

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
    /// HTTP client for gateway model calls (no redirects, no automatic retries).
    pub gateway_model_client: molecule_reqwest::Client,
    /// HTTP client for git remotes (never follows redirects).
    pub git_client: molecule_reqwest::Client,
    /// Streaming HTTP client for `$file`/`$out` tool transfers (§9.6).
    pub files_client: daimyo_sidecar::files::FilesClient,
    /// MCP tool lists shared by every session of this runner process.
    pub mcp_tools: Arc<McpToolCache>,
    /// Gateway-reported model context windows cached across runs.
    pub model_limits: Arc<crate::model_limits::ModelLimitsCache>,
    /// Process-wide scoped model cooldown registry.
    pub cooldowns: RoleCooldowns,
    /// Runner-wide Prometheus metrics collectors.
    pub metrics: Arc<RunnerMetrics>,
    /// Optional runner-wide WebAssembly memory ledger shared across all runs,
    /// subagents, commands, and Code Mode scripts.
    pub memory_budget: Option<molecule_host::limits::SharedMemoryBudget>,
    /// Shared drain flag set when the runner begins graceful shutdown; checked
    /// atomically at fresh-turn admission after idempotent delivery lookup.
    pub draining: Arc<std::sync::atomic::AtomicBool>,
}

type SteerReceipt = watch::Receiver<Option<(bool, bool)>>;

/// Retained idempotency record for one `message/stream` delivery id.
struct DeliveryRecord {
    task_id: String,
    payload_hash: [u8; 32],
    /// Opening `Task` plus final status retained past `KEPT_TASKS` pruning.
    fallback_events: Vec<StreamResult>,
}

/// All tasks and delivery-id registrations held by a run under one lock so
/// `(delivery_id -> task_id, payload_hash)` registration and task creation are
/// strictly atomic.
#[derive(Default)]
struct TasksState {
    tasks: Vec<TaskRecord>,
    deliveries: HashMap<String, DeliveryRecord>,
    delivery_order: VecDeque<String>,
}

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
    /// The engine task the turn works on.
    engine_task: String,
    cut: Option<CutMark>,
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
    tasks: RwLock<TasksState>,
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
    cut: CutState,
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
    /// A duplicate `messageId` arrived with a conflicting payload (`409 Conflict`).
    #[error("{0}")]
    Conflict(String),
    /// The runner is draining for shutdown and refuses fresh turns (`503 Service Unavailable`).
    #[error("the runner is draining and not accepting new turns")]
    Draining,
    /// A different operation cannot steer this turn.
    #[error("task is not steerable for this operation")]
    NotSteerable,
    /// No such A2A task.
    #[error("task not found")]
    NotFound,
    /// The task already ended.
    #[error("task cannot be canceled")]
    NotCancelable,
    /// The runner is cutting the run: it takes no new turn or steer.
    #[error("the run is being cut")]
    Cut,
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
            &dirs.spool,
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
        .with_agent_name(spec.target.agent.to_string())
        .with_ask_user(doc.tools.ask_user.unwrap_or(true))
        .with_on_demand(doc.on_demand_mcp_servers.clone());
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
            tasks: RwLock::new(TasksState::default()),
            turn,
            jobs,
            reporter,
            removed: std::sync::atomic::AtomicBool::new(false),
            cut: CutState::default(),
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

    #[cfg(test)]
    pub(crate) fn turn_lock(&self) -> &Arc<Mutex<()>> {
        &self.turn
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

    /// Inserts an active (non-terminal) synthetic task record so tests can
    /// exercise cancel, resubscribe, and drain behavior deterministically.
    #[cfg(test)]
    pub(crate) async fn insert_active_test_task(
        &self,
        delivery_id: &str,
        payload_hash: [u8; 32],
    ) -> (String, watch::Receiver<bool>) {
        let task_id = ulid::Ulid::generate().to_string();
        let (live, _) = broadcast::channel(16);
        let (cancel_tx, cancel_rx) = watch::channel(false);
        let operation = self.doc.operations[0].clone();
        let task = Task {
            kind: KIND_TASK.to_owned(),
            id: task_id.clone(),
            context_id: "test-ctx".to_owned(),
            status: status_of(TaskState::Working, None),
            history: None,
            artifacts: None,
            metadata: None,
        };
        let opening = StreamResult::Task(task.clone());
        let mut state = self.tasks.write().await;
        state.tasks.push(TaskRecord {
            task,
            events: vec![opening.clone()],
            live,
            cancel: cancel_tx,
            control: RunControl::new(),
            steers: HashMap::new(),
            accepting_steers: true,
            turn_number: Some(1),
            operation,
            engine_task: task_id.clone(),
            cut: None,
        });
        if !delivery_id.is_empty() {
            state.delivery_order.push_back(delivery_id.to_owned());
            state.deliveries.insert(
                delivery_id.to_owned(),
                DeliveryRecord {
                    task_id: task_id.clone(),
                    payload_hash,
                    fallback_events: vec![opening],
                },
            );
        }
        (task_id, cancel_rx)
    }

    /// Exposes the turn serialization mutex to unit tests simulating slow retirements.
    #[cfg(test)]
    pub(crate) fn turn_mutex(&self) -> &Arc<Mutex<()>> {
        &self.turn
    }

    /// Whether a turn is running now (`GET /status`).
    pub async fn busy(&self) -> bool {
        self.tasks
            .read()
            .await
            .tasks
            .iter()
            .any(|record| !record.task.status.state.is_terminal())
    }

    /// Cancels every running turn; the store is dropped after the grace.
    pub async fn cancel_all(&self) {
        for record in self.tasks.read().await.tasks.iter() {
            record.cancel.send(true).ok();
        }
    }

    /// Flushes durable state (memory stores, journal, host job reports) during
    /// graceful runner shutdown once no turn is active.
    pub async fn flush_for_shutdown(&self) {
        if let Some(reporter) = &self.reporter {
            reporter.flush().await;
            reporter.sync_remote_if_dirty().await;
        }
        if self.grants.current().file.memory.is_some() {
            let _ = self.sync_memory().await;
        }
        if let Err(error) = self.sync_journal() {
            tracing::warn!(workload = %self.workload, %error, "shutdown journal sync failed");
        }
    }

    /// Syncs the journal of a run that is neither cut nor being torn down:
    /// a cut run's journal is synced by the cut alone.
    fn sync_journal(&self) -> Result<(), daimyo_sidecar::error::Error> {
        let Some(journal) = &self.journal else {
            return Ok(());
        };
        if self.retired() || self.is_cut() {
            return Ok(());
        }
        offload(async {
            tokio::select! {
                biased;
                () = self.cut.abandoned.cancelled() => Ok(()),
                result = async { journal.lock().await.sync().await } => result,
            }
        })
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
        crate::tool_calls::run_removed(&self.workload);
        let bound = if self.is_cut() {
            Duration::ZERO
        } else {
            CANCEL_GRACE + Duration::from_secs(10)
        };
        if tokio::time::timeout(bound, self.turn.lock()).await.is_err() {
            tracing::warn!(workload = %self.workload, "a turn outlived its cancel; removing the run anyway");
        }
        if let Some(reporter) = &self.reporter {
            reporter.sync_remote_if_dirty().await;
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

    /// `message/stream`: starts the turn (or replays an existing turn when
    /// `message.message_id` was already accepted with an identical payload) and
    /// returns `(replay_events, live_tail)`.
    pub async fn start_turn(
        self: &Arc<Self>,
        message: Message,
    ) -> Result<(Vec<StreamResult>, Option<broadcast::Receiver<StreamResult>>), RunError> {
        let data = message
            .parts
            .iter()
            .find_map(Part::data_value)
            .cloned()
            .ok_or_else(|| RunError::Invalid("message needs one data part".to_owned()))?;
        let payload_hash = canonical_json_hash(&Value::Object(data.clone()));
        let task_message: TaskMessage = serde_json::from_value(Value::Object(data))
            .map_err(|error| RunError::Invalid(error.to_string()))?;
        let operation = self
            .doc
            .operation(task_message.operation.as_str())
            .cloned()
            .ok_or_else(|| {
                RunError::Invalid(format!("unknown operation {}", task_message.operation))
            })?;

        let delivery_id = message.message_id.trim().to_owned();
        let context_id = task_message
            .task
            .session
            .as_ref()
            .map(|session| session.id.to_string())
            .unwrap_or_else(|| task_message.task.id.to_string());

        let (task_id, opening, receiver, cancel_rx, control) = {
            let mut state = self.tasks.write().await;
            if !delivery_id.is_empty()
                && let Some(existing) = state.deliveries.get(&delivery_id)
            {
                if existing.payload_hash != payload_hash {
                    return Err(RunError::Conflict(
                        "messageId was already used with a different payload".to_owned(),
                    ));
                }
                if let Some(record) = state
                    .tasks
                    .iter()
                    .find(|record| record.task.id == existing.task_id)
                {
                    let live =
                        (!record.task.status.state.is_terminal()).then(|| record.live.subscribe());
                    return Ok((record.events.clone(), live));
                }
                return Ok((existing.fallback_events.clone(), None));
            }

            if self.is_cut() {
                return Err(RunError::Cut);
            }
            if self
                .shared
                .draining
                .load(std::sync::atomic::Ordering::SeqCst)
            {
                return Err(RunError::Draining);
            }
            let task_id = ulid::Ulid::generate().to_string();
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
            prune(&mut state.tasks);
            state.tasks.push(TaskRecord {
                task,
                events: vec![opening.clone()],
                live,
                cancel: cancel_tx,
                control: control.clone(),
                steers: HashMap::new(),
                accepting_steers: true,
                turn_number: task_message
                    .task
                    .session
                    .as_ref()
                    .map(|session| session.turn),
                operation: operation.clone(),
                engine_task: task_message.task.id.to_string(),
                cut: None,
            });
            if !delivery_id.is_empty() {
                while state.delivery_order.len() >= MAX_DELIVERY_RECORDS {
                    if let Some(oldest) = state.delivery_order.pop_front() {
                        state.deliveries.remove(&oldest);
                    }
                }
                state.delivery_order.push_back(delivery_id.clone());
                state.deliveries.insert(
                    delivery_id,
                    DeliveryRecord {
                        task_id: task_id.clone(),
                        payload_hash,
                        fallback_events: vec![opening.clone()],
                    },
                );
            }
            (task_id, opening, receiver, cancel_rx, control)
        };

        let run = Arc::clone(self);
        tokio::spawn(async move {
            let turn = Turn {
                run: Arc::clone(&run),
                task_id,
                context_id,
            };
            let served = ServedModelTracker::new();
            let mut terminal = turn
                .execute(
                    task_message,
                    operation,
                    cancel_rx,
                    control.clone(),
                    served.clone(),
                )
                .await;
            let mut receipts = {
                let mut state = run.tasks.write().await;
                let record = state
                    .tasks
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
                && let Err(error) = run.sync_journal()
            {
                terminal = failed(format!("the steering journal could not be synced: {error}"));
            }
            turn.emit(terminal, queued, served.latest()).await;
        });
        Ok((vec![opening], Some(receiver)))
    }

    /// Queue a stable-id user message for a running turn.
    pub async fn steer(
        self: &Arc<Self>,
        id: &str,
        message_id: String,
        operation: &str,
        input: Value,
    ) -> Result<&'static str, RunError> {
        let mut state = self.tasks.write().await;
        let record = state
            .tasks
            .iter_mut()
            .find(|record| record.task.id == id)
            .ok_or(RunError::NotFound)?;
        if record.operation.name != operation {
            return Err(RunError::NotSteerable);
        }
        if self.is_cut() {
            return Err(RunError::Cut);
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
            let text = match daimyo_types::session::plain_text_steer(&input) {
                Some(note) => note.to_owned(),
                None => render_prompt(&record.operation, &input, &[], &[], false)
                    .map_err(RunError::Invalid)?,
            };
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
                    let mut state = run.tasks.write().await;
                    if let Some(record) = state
                        .tasks
                        .iter_mut()
                        .find(|record| record.task.id == task_id)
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
                    drop(state);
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
            .tasks
            .iter()
            .find(|record| record.task.id == id)
            .map(|record| record.task.clone())
            .ok_or(RunError::NotFound)
    }

    /// `tasks/cancel`: the running turn stops at its next step.
    pub async fn cancel(&self, id: &str) -> Result<Task, RunError> {
        let state = self.tasks.read().await;
        let record = state
            .tasks
            .iter()
            .find(|record| record.task.id == id)
            .ok_or(RunError::NotFound)?;
        if record.task.status.state.is_terminal() {
            return Err(RunError::NotCancelable);
        }
        record.cancel.send(true).ok();
        crate::tool_calls::turn_canceled(id);
        Ok(record.task.clone())
    }

    /// `tasks/resubscribe`: the events so far, then the live tail.
    pub async fn resubscribe(
        &self,
        id: &str,
    ) -> Result<(Vec<StreamResult>, Option<broadcast::Receiver<StreamResult>>), RunError> {
        let state = self.tasks.read().await;
        let record = state
            .tasks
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
        let mut state = self.tasks.write().await;
        let is_final = matches!(&result, StreamResult::StatusUpdate(ev) if ev.is_final);
        if let Some(record) = state.tasks.iter_mut().find(|record| record.task.id == id) {
            if CutMark::withholds(record, &result) {
                return;
            }
            record.apply(&result);
            if durable {
                record.events.push(result.clone());
            }
            record.live.send(result.clone()).ok();
        }
        if is_final {
            for delivery in state.deliveries.values_mut() {
                if delivery.task_id == id {
                    delivery.fallback_events.push(result.clone());
                }
            }
        }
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
    /// any granted git remotes before the agent's own prompt. When `op_prompt`
    /// is set, appends it after the shared agent prompt so prefix caching
    /// stays intact across operations.
    fn system_prompt_for(&self, op_prompt: Option<&str>) -> String {
        let mut prompt = if self.doc.system_prompt_mode
            == daimyo_types::crd::SystemPromptMode::Replace
            && let Some(own) = &self.doc.system_prompt
        {
            own.clone()
        } else {
            let mut base = String::from(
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
                base.push_str(
                    "\n\nGit remotes you may use with the `git` command (clone, fetch, pull, push over https):\n",
                );
                base.push_str(&remotes.join("\n"));
            }
            if let Some(s3_note) = crate::s3::s3_prompt_section(&self.grants.current().file) {
                base.push_str("\n\n");
                base.push_str(&s3_note);
            }
            if let Some(own) = &self.doc.system_prompt {
                base.push_str("\n\n");
                base.push_str(own);
            }
            base
        };
        if let Some(op_text) = op_prompt.map(str::trim).filter(|s| !s.is_empty()) {
            prompt.push_str("\n\n");
            prompt.push_str(op_text);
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
            ("TMPDIR", "/tmp"),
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

/// Computes a key-order-independent SHA-256 digest of a JSON value for
/// idempotent delivery payload verification.
pub(crate) fn canonical_json_hash(value: &Value) -> [u8; 32] {
    fn write_canonical(value: &Value, hasher: &mut Sha256) {
        match value {
            Value::Null => hasher.update(b"null"),
            Value::Bool(b) => hasher.update(if *b {
                b"true".as_slice()
            } else {
                b"false".as_slice()
            }),
            Value::Number(n) => hasher.update(n.to_string().as_bytes()),
            Value::String(s) => {
                hasher.update(
                    serde_json::to_string(s)
                        .expect("string serializes")
                        .as_bytes(),
                );
            }
            Value::Array(items) => {
                hasher.update(b"[");
                for (idx, item) in items.iter().enumerate() {
                    if idx > 0 {
                        hasher.update(b",");
                    }
                    write_canonical(item, hasher);
                }
                hasher.update(b"]");
            }
            Value::Object(map) => {
                let mut keys: Vec<&String> = map.keys().collect();
                keys.sort();
                hasher.update(b"{");
                for (idx, key) in keys.into_iter().enumerate() {
                    if idx > 0 {
                        hasher.update(b",");
                    }
                    hasher.update(
                        serde_json::to_string(key)
                            .expect("key serializes")
                            .as_bytes(),
                    );
                    hasher.update(b":");
                    write_canonical(&map[key], hasher);
                }
                hasher.update(b"}");
            }
        }
    }

    let mut hasher = Sha256::new();
    write_canonical(value, &mut hasher);
    hasher.finalize().into()
}

/// Stages raw task input JSON atomically beneath `work` at `.daimyo/input.json`
/// via `cap-primitives`, refusing any symlink along `.daimyo` or `input.json`.
fn stage_input_json(work: &Path, input: &Value) -> Result<(), String> {
    let bytes = serde_json::to_vec(input).map_err(|error| error.to_string())?;
    let root = crate::files::open_root(work).map_err(|error| error.to_string())?;
    crate::files::write_atomic_beneath(&root, Path::new(".daimyo/input.json"), &bytes)
        .map_err(|error| error.to_string())
}

/// Ensures a forwarded A2A `AgentEvent` serializes comfortably below `max_bytes`
/// (384 KiB supervisor limit). When oversized, spools the full payload beneath
/// `work/.daimyo/outputs/` using `cap-primitives` and replaces oversized fields
/// with a bounded preview and concise pointer.
fn cap_forwarded_event(work: &Path, event: AgentEvent, max_bytes: usize) -> AgentEvent {
    let Ok(raw) = serde_json::to_vec(&event) else {
        return event;
    };
    if raw.len() <= max_bytes {
        return event;
    }

    let raw_len = raw.len();
    let rel_path = format!(".daimyo/outputs/event-{}.json", ulid::Ulid::generate());
    let spooled_note = match crate::files::open_root(work)
        .map_err(|e| e.to_string())
        .and_then(|root| {
            crate::files::write_atomic_beneath(&root, Path::new(&rel_path), &raw)
                .map_err(|e| e.to_string())
        }) {
        Ok(()) => {
            format!("\n... [truncated {raw_len} bytes; full event spooled at /work/{rel_path}]")
        }
        Err(error) => {
            tracing::warn!(%error, raw_len, "could not spool oversized A2A event");
            format!("\n... [truncated {raw_len} bytes]")
        }
    };

    let preview_budget = max_bytes
        .saturating_sub(spooled_note.len())
        .saturating_sub(4096)
        .min(64 * 1024);

    let clip_text = |text: &str, budget: usize| -> String {
        let mut end = text.len().min(budget);
        while end > 0 && !text.is_char_boundary(end) {
            end -= 1;
        }
        format!("{}{spooled_note}", &text[..end])
    };

    let mut bounded = match event {
        AgentEvent::Text { text, msg, block } => AgentEvent::Text {
            text: clip_text(&text, preview_budget),
            msg,
            block,
        },
        AgentEvent::Reasoning { text, msg, block } => AgentEvent::Reasoning {
            text: clip_text(&text, preview_budget),
            msg,
            block,
        },
        AgentEvent::TextDelta {
            msg,
            block,
            kind,
            offset,
            text,
        } => AgentEvent::TextDelta {
            msg,
            block,
            kind,
            offset,
            text: clip_text(&text, preview_budget),
        },
        AgentEvent::ToolCall {
            id,
            name,
            server,
            msg,
            ..
        } => AgentEvent::ToolCall {
            id,
            name,
            server,
            msg,
            args: json!({
                "truncated": true,
                "bytes": raw_len,
                "outputPath": format!("/work/{rel_path}"),
            }),
        },
        AgentEvent::ToolResult {
            id, ok, summary, ..
        } => AgentEvent::ToolResult {
            id,
            ok,
            summary: clip_text(&summary, 4096.min(preview_budget)),
            result: Some(json!([{
                "type": "text",
                "text": clip_text(&summary, preview_budget),
            }])),
            result_truncated: true,
        },
        AgentEvent::Checkpoint { label, .. } => AgentEvent::Checkpoint {
            label,
            state: json!({
                "truncated": true,
                "bytes": raw_len,
                "outputPath": format!("/work/{rel_path}"),
            }),
        },
        other => other,
    };

    // Final safety guarantee: never exceed `max_bytes` even for exotic payloads.
    if serde_json::to_vec(&bounded)
        .map(|b| b.len() > max_bytes)
        .unwrap_or(true)
    {
        bounded = AgentEvent::Checkpoint {
            label: "event_truncated".to_owned(),
            state: json!({
                "truncated": true,
                "bytes": raw_len,
                "outputPath": format!("/work/{rel_path}"),
            }),
        };
    }
    bounded
}

/// One guest checkpoint covers the model response and all tool receipts
/// seen so far. Never coalesce an intent with its result.
async fn persist_boundary(
    run: &Run,
    turn: Option<u32>,
    bytes: Vec<u8>,
    member: Option<&crate::swarm_sandbox::SwarmSandbox>,
    mut cancel: watch::Receiver<bool>,
) -> anyhow::Result<()> {
    if run.retired() || bytes.is_empty() {
        return Ok(());
    }
    // Keep the previous continuation visible throughout the remote sync.
    // Transient failures leave the workspace dirty but still save receipts.
    if let Some(member) = member {
        tokio::select! {
            biased;
            _ = cancel.wait_for(|c| *c) => return Ok(()),
            result = member.checkpoint() => if let Err(error) = result {
                tracing::warn!(%error, "member workspace sync unconfirmed; saving continuation and retrying sync at next boundary");
            }
        }
        if run.retired() || *cancel.borrow() {
            return Ok(());
        }
    }
    let work = run.dirs.work.clone();
    tokio::task::spawn_blocking(move || write_checkpoint(&work, turn, &bytes)).await??;
    run.sync_journal()?;
    Ok(())
}

/// Cooldowns persist across turns but stay isolated by model role.
#[derive(Default, Clone)]
pub struct RoleCooldowns {
    primary: Arc<ModelCooldowns>,
    compaction: Arc<ModelCooldowns>,
    subagent: Arc<ModelCooldowns>,
    decision: Arc<ModelCooldowns>,
}

struct TimedModel {
    role: &'static str,
    inner: Arc<dyn molecule_host::hooks::ModelProvider>,
    started: Instant,
    first_call: Arc<std::sync::OnceLock<Duration>>,
    primary_calls: Arc<std::sync::atomic::AtomicU32>,
    admission: Arc<DeliveryAdmission>,
}

struct TracedModelStream {
    inner: Box<dyn molecule_host::hooks::ModelCompletionStream>,
    span: tracing::Span,
}

#[async_trait::async_trait]
impl molecule_host::hooks::ModelCompletionStream for TracedModelStream {
    fn reported_usage(&self) -> Option<molecule_host::hooks::Usage> {
        self.inner.reported_usage()
    }

    fn usage_reported(&self) -> bool {
        self.inner.usage_reported()
    }

    fn cache_write_tokens(&self) -> Option<u64> {
        self.inner.cache_write_tokens()
    }

    async fn next_delta(&mut self) -> anyhow::Result<Option<molecule_host::hooks::ModelDelta>> {
        self.inner.next_delta().await
    }

    async fn finish(&mut self) -> anyhow::Result<molecule_host::hooks::Completion> {
        let completion = self.inner.finish().await?;
        if !completion.id.is_empty() {
            self.span.record("response_id", completion.id.as_str());
        }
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
        if self.role == "primary" {
            self.primary_calls
                .fetch_add(1, std::sync::atomic::Ordering::Relaxed);
        }
        let span = tracing::info_span!(
            "model_call",
            molecule.model.role = self.role,
            model = self.inner.model_name(),
            requested_model = self.inner.model_name(),
            served_model = tracing::field::Empty,
            was_fallback = tracing::field::Empty,
            response_id = tracing::field::Empty,
            input_tokens = tracing::field::Empty,
            output_tokens = tracing::field::Empty,
            cached_input_tokens = tracing::field::Empty
        );
        let stream = self
            .inner
            .complete(request)
            .instrument(span.clone())
            .await?;
        // No receipt may precede actual provider context admission. Every
        // completion in this prompt is seen before any individual receipt.
        if self.role == "primary" {
            self.admission.accept().await;
        }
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

// A completed turn may fall back to an old conversation checkpoint.
// Never import a pending model invocation as the *next* turn.
fn is_continuation(bytes: &[u8]) -> bool {
    serde_json::from_slice::<serde_json::Value>(bytes)
        .is_ok_and(|v| !v["state"]["progress"].is_null())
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
            && let Some(bytes) =
                read_non_empty(root, &state_path(last), "session state").or_else(|| {
                    read_non_empty(root, &checkpoint_path(last), "session checkpoint")
                        .filter(|b| !is_continuation(b))
                })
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
        read_non_empty(&root, &state_path(last), "session state").or_else(|| {
            read_non_empty(&root, &checkpoint_path(last), "session checkpoint")
                .filter(|b| !is_continuation(b))
        })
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

fn cache_key<'a>(
    cache_affinity: Option<&'a str>,
    session_id: Option<&'a str>,
    task_id: &'a str,
) -> &'a str {
    cache_affinity
        .filter(|s| !s.trim().is_empty())
        .or_else(|| session_id.filter(|s| !s.trim().is_empty()))
        .unwrap_or(task_id)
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

    /// Records that this admitted turn placed current-generation native
    /// completions in `SessionJobs` and returns only the entries placed so an
    /// aborted pre-model turn unplaces exactly what it recorded.
    async fn place_deliveries(
        &self,
        deliveries: &[daimyo_types::jobs::JobDelivery],
        engine_task: &daimyo_types::ids::TaskId,
    ) -> Result<Vec<molecule_host::bindings::molecule::agent::types::JobDelivery>, String> {
        place_native_deliveries(
            self.run.jobs.as_ref(),
            self.run.spec.target.workload.session(),
            self.run.reporter.as_ref().map(JobReporter::generation),
            deliveries,
            engine_task,
        )
        .await
    }

    /// Runs the agent once inside a trace-linked span and returns how the turn ended.
    async fn execute(
        &self,
        message: TaskMessage,
        operation: crate::harness::Operation,
        cancel: watch::Receiver<bool>,
        control: RunControl,
        served: ServedModelTracker,
    ) -> Terminal {
        let turn_number = message.task.session.as_ref().map(|session| session.turn);
        let turn_span = tracing::info_span!(
            "molecule_turn",
            workload = %self.run.workload,
            task_id = %message.task.id,
            a2a_task_id = %self.task_id,
            org = %self.run.org(),
            agent = %self.run.spec.target.agent,
            turn = ?turn_number,
        );
        let mut span_attrs = message.task.attribution.clone();
        span_attrs.insert("org".to_owned(), self.run.org().to_owned());
        span_attrs.insert("task_id".to_owned(), message.task.id.to_string());
        let tp = self
            .run
            .spec
            .env
            .get(daimyo_types::contract::env::TRACEPARENT)
            .map(String::as_str);
        daimyo_telemetry::init_span_context(&turn_span, tp, span_attrs);
        self.execute_inner(message, operation, cancel, control, served)
            .instrument(turn_span)
            .await
    }

    async fn execute_inner(
        &self,
        message: TaskMessage,
        operation: crate::harness::Operation,
        mut cancel: watch::Receiver<bool>,
        control: RunControl,
        served: ServedModelTracker,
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
        let effective = run.doc.effective(&operation, &message.task);
        let Some(primary_grant) = current.model_grant_named(
            run.doc
                .model_grants
                .get(&effective.model)
                .map(String::as_str),
        ) else {
            return failed("the run holds no model grant".to_owned());
        };
        if !primary_grant.allows_model(&effective.model) {
            return failed(format!(
                "requested model {} is not permitted by this gateway grant",
                effective.model
            ));
        }
        let (model_url, model_key, primary_gateway) = (
            primary_grant.upstream,
            primary_grant.token,
            primary_grant.gateway,
        );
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
        if let Err(message) = run.mcp.check_servers(&run.doc.required_mcp_servers).await {
            return Terminal::Failed {
                message,
                budget: false,
            };
        }
        let placed = match self.place_deliveries(deliveries, &message.task.id).await {
            Ok(placed) => placed,
            Err(error) => return failed(error),
        };
        let admission = Arc::new(DeliveryAdmission {
            reporter: run.reporter.clone(),
            deliveries: deliveries.to_vec(),
            task: message.task.id.clone(),
            admitted: tokio::sync::OnceCell::new(),
            seen: std::sync::atomic::AtomicBool::new(false),
        });
        let (events_tx, mut events_rx) = mpsc::unbounded_channel();
        let (artifact_tx, mut artifact_rx) = mpsc::unbounded_channel::<UploadedArtifact>();
        let (checkpoint_tx, mut checkpoint_rx) = mpsc::unbounded_channel();
        let first_call = Arc::new(std::sync::OnceLock::new());
        let primary_calls = Arc::new(std::sync::atomic::AtomicU32::new(0));
        let memory_bytes = daimyo_types::quantity::value(&run.spec.resources.memory)
            .map(|bytes| bytes as usize)
            .unwrap_or(2 << 30);
        let limits = Limits {
            epoch_deadline: remaining,
            memory_bytes,
        };
        let workload_budget = match &run.shared.memory_budget {
            Some(parent) => {
                molecule_host::limits::SharedMemoryBudget::with_parent(memory_bytes, parent.clone())
            }
            None => molecule_host::limits::SharedMemoryBudget::new(memory_bytes),
        };
        let policy: Arc<dyn molecule_host::hooks::PolicyHook> =
            Arc::new(Policy::new(run.grants.clone(), control.clone()));
        let control_source: Arc<dyn molecule_host::hooks::ControlSource> =
            Arc::new(control.clone());
        let http_handler = Arc::new(GrantHttpHandler::new(run.grants.clone()));
        // Probe the member's remote swarm sandbox BEFORE building `code_mode`
        // so remote sessions never silently mount blind local `/work`.
        let swarm_sandbox = crate::swarm_sandbox::for_run(
            run.grants.clone(),
            run.reporter
                .as_ref()
                .map(|reporter| reporter.generation().to_owned()),
            Arc::clone(&run.shared.metrics),
        )
        .await;
        struct TunnelGuard(tokio_util::sync::CancellationToken);
        impl Drop for TunnelGuard {
            fn drop(&mut self) {
                self.0.cancel();
            }
        }
        let tunnel_guard = TunnelGuard(tokio_util::sync::CancellationToken::new());
        let _tunnel_task = swarm_sandbox
            .as_ref()
            .map(|member| member.spawn_tunnel(run.grants.clone(), tunnel_guard.0.clone()));
        let agent_env = run.agent_env(&mem_mounts);
        let code_mode = code_mode_enabled(
            run.shared.registry.get("js").is_some(),
            swarm_sandbox.is_some(),
        )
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
        run.mcp.set_memory_budget(Some(workload_budget.clone()));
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

        // Stage raw task input JSON atomically beneath /work/.daimyo/input.json
        // via cap-primitives (refusing symlink escapes) and fail the turn on error.
        {
            let work = run.dirs.work.clone();
            let raw_input = message.input.clone();
            let staged = tokio::task::spawn_blocking(move || stage_input_json(&work, &raw_input))
                .await
                .map_err(|error| error.to_string())
                .and_then(|res| res);
            if let Err(error) = staged {
                return failed(format!("staging /work/.daimyo/input.json: {error}"));
            }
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

        let context_window = run
            .shared
            .model_limits
            .resolve_context_window(
                if primary_gateway {
                    &run.shared.gateway_model_client
                } else {
                    &run.shared.model_client
                },
                model_url.as_str(),
                model_key.expose(),
                &effective.model,
                run.shared.context_window,
            )
            .await;

        let request = RunRequest {
            input,
            config: AgentConfig {
                system_prompt: run.system_prompt_for(effective.system_prompt.as_deref()),
                action_space: if run.doc.files_enabled() {
                    ActionSpace::Tools
                } else {
                    ActionSpace::Bash
                },
                shell_enabled: run.doc.tools.bash.enabled(),
                limits: AgentLimits {
                    max_turns: resolve_max_turns(effective.max_turns),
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
                plan: run.doc.plan_enabled(),
                reasoning_effort: effective.reasoning_effort.clone(),
                cache_key: Some(
                    cache_key(
                        run.spec.cache_affinity.as_deref(),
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

        let call_ids = ModelCallIds::new();
        let primary_chain = if run.doc.fallback_models.is_empty() {
            current
                .model_fallbacks()
                .remove(&effective.model)
                .unwrap_or_default()
        } else {
            run.doc.fallback_models.clone()
        };
        let deadline = Instant::now() + remaining;
        let provider = |role: &'static str,
                        alias: &str,
                        fallbacks: &[String],
                        cooldowns: &Arc<ModelCooldowns>| {
            let primary = role == "primary";
            let grant_name = run.doc.model_grants.get(alias).map(String::as_str);
            let (role_url, role_key, gateway) = match current.model_grant_named(grant_name) {
                Some(grant) => (grant.upstream, grant.token, grant.gateway),
                None => (model_url, model_key, primary_gateway),
            };
            let inner = ResilientOpenAiProvider::new(ProviderConfig {
                gateway,
                client: if gateway {
                    run.shared.gateway_model_client.clone()
                } else {
                    run.shared.model_client.clone()
                },
                upstream_base: role_url.as_str().to_owned(),
                primary_model: alias.to_owned(),
                api_key: role_key.expose().to_owned(),
                org: run.org().to_owned(),
                temperature: effective.temperature,
                // A gateway grant has no host-side fallback chain, even when an
                // older grants file still carries one.
                fallbacks: if gateway {
                    BTreeMap::new()
                } else {
                    [(alias.to_owned(), fallbacks.to_vec())].into()
                },
                cooldowns: cooldowns.clone(),
                model_limits: run.shared.model_limits.clone(),
                primary_context_window: context_window,
                default_context_window: run.shared.context_window,
                deadline,
                metrics: run.shared.metrics.clone(),
                served: if primary {
                    served.clone()
                } else {
                    ServedModelTracker::new()
                },
                call_ids: call_ids.clone(),
                timing: RetryTiming::default(),
            })
            .with_grants(run.grants.clone(), run.doc.model_grants.clone(), !primary);
            Arc::new(TimedModel {
                role,
                inner: Arc::new(inner),
                started,
                first_call: first_call.clone(),
                primary_calls: primary_calls.clone(),
                admission: admission.clone(),
            })
        };
        let cooldowns = &run.shared.cooldowns;
        let primary = provider(
            "primary",
            &effective.model,
            &primary_chain,
            &cooldowns.primary,
        );
        let secondary = |role, route: Option<&daimyo_types::crd::ModelRoute>, cooldown| {
            let (model, fallbacks) =
                run.doc
                    .secondary_chain(role, route, &effective.model, &primary_chain);
            provider(role, model, fallbacks, cooldown)
        };
        let compaction = secondary(
            "compaction",
            run.doc.models.compaction.as_ref(),
            &cooldowns.compaction,
        );
        let subagent = secondary(
            "subagent",
            run.doc.models.subagent.as_ref(),
            &cooldowns.subagent,
        );

        let js_caps = molecule_host::hooks::CommandCapabilities {
            http_outgoing: true,
            tools_call: true,
            ..Default::default()
        };
        let mut config = HostConfig::new(run.shared.registry.clone())
            .limits(limits)
            .memory_budget(workload_budget)
            .shell_enabled(run.doc.tools.bash.enabled())
            .model_provider(primary)
            .compaction_provider(compaction)
            .subagent_provider(subagent)
            .policy_hook(policy)
            .event_sink(Arc::new(
                Events::new(events_tx, run.jobs.clone())
                    .with_checkpoints(checkpoint_tx)
                    .with_work_dir(run.dirs.work.clone())
                    .with_model_call_ids(call_ids),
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
        // A swarm member of a role in the swarm sandbox works in its own
        // container of the swarm's pod (roadmap #17).
        if let Some(member) = &swarm_sandbox {
            config = config.remote_workspace(member.clone());
            run.mcp.set_turn_remote_workspace(Some(
                Arc::clone(member) as Arc<dyn molecule_host::hooks::RemoteWorkspace>
            ));
        }
        if let Some(router) =
            crate::decision::router(&run.doc, &run.grants, cooldowns.decision.clone())
        {
            config = config.skill_router(router);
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
        tracing::info!(workload = %run.workload, task_id = %message.task.id, a2a_task_id = %self.task_id, turn = ?turn_number,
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
        let mut checkpoint_failure = None;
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
                Some((bytes, ack)) = checkpoint_rx.recv() => {
                    // These events were emitted on the way to the boundary.
                    while let Ok(event) = events_rx.try_recv() {
                        self.forward(event, turn_number).await;
                    }
                    if checkpoint_failure.is_none()
                        && !*cancel.borrow()
                        && let Err(error) = persist_boundary(
                            run, turn_number, bytes, swarm_sandbox.as_deref(), cancel.clone(),
                        ).await
                        && !run.retired() && !*cancel.borrow()
                    {
                        turn_cancel.cancel();
                        crate::tool_calls::turn_canceled(&self.task_id);
                        handle.cancel("checkpoint failed");
                        checkpoint_failure = Some(error);
                    }
                    let _ = ack.send(());
                }
                _ = async {
                    match &mut journal_tick {
                        Some(tick) => tick.tick().await,
                        None => std::future::pending::<tokio::time::Instant>().await,
                    }
                } => {
                    if let Err(error) = run.sync_journal() {
                        tracing::warn!(%error, "periodic journal sync failed");
                    }
                }
                changed = cancel.changed() => {
                    if changed.is_ok() && *cancel.borrow() {
                        foreground.store(true, std::sync::atomic::Ordering::SeqCst);
                        turn_cancel.cancel();
                        crate::tool_calls::turn_canceled(&self.task_id);
                        if run.is_cut() {
                            handle.set_grace_period(cut::CANCEL_GRACE);
                        }
                        handle.cancel("canceled by daimyo");
                        if let Some(jobs) = &run.jobs {
                            jobs.end_reply().await;
                        }
                    }
                }
            }
        }
        drop(checkpoint_rx);
        if let Some(jobs) = &run.jobs {
            jobs.end_reply().await;
            self.publish_jobs(jobs).await;
        }
        let outcome = handle.join().await;
        tunnel_guard.0.cancel();
        run.mcp.clear_turn_context();
        if !mem_mounts.is_empty() && !run.retired() {
            let _ = run.sync_memory().await;
        }
        // The end of a turn is a sync point of the member's workspace in
        // its container.
        if let Some(member) = &swarm_sandbox
            && !run.retired()
            && let Err(error) = member.end_turn().await
        {
            tracing::warn!(%error, "syncing the member's workspace from its container failed");
        }
        if !admission.seen.load(std::sync::atomic::Ordering::SeqCst)
            && !placed.is_empty()
            && let Some(jobs) = &run.jobs
        {
            jobs.unplace(&placed, message.task.id.as_ref()).await;
        }
        while let Ok(event) = events_rx.try_recv() {
            self.forward(event, turn_number).await;
        }
        while let Ok(uploaded) = artifact_rx.try_recv() {
            self.emit_artifact(uploaded).await;
        }
        if let Some(error) = checkpoint_failure {
            return failed(format!("cannot persist model continuation: {error}"));
        }
        // `agent_ready_ms`: message to the agent's first model request, i.e.
        // instance start plus the agent's own setup (SPEC-0003 §12).
        let exit_status = match &outcome {
            Ok(out) => match out.status {
                Status::Completed => "completed",
                Status::Stuck => "stuck",
                Status::MaxTurns => "max_turns",
                Status::Deadline => "deadline",
                Status::Canceled => "canceled",
                Status::Failed => "failed",
            },
            Err(_) if *cancel.borrow() => "canceled",
            Err(_) => "runner_error",
        };
        let primary_model_calls = primary_calls.load(std::sync::atomic::Ordering::Relaxed);
        tracing::info!(
            workload = %run.workload,
            task_id = %message.task.id,
            a2a_task_id = %self.task_id,
            operation = %operation.name,
            exit_status,
            max_turns = ?effective.max_turns,
            child_max_turns = ?effective.child_max_turns,
            primary_model_calls,
            agent_ready_ms = first_call.get().map(|elapsed: &Duration| elapsed.as_millis() as u64),
            first_event_ms = first_event.map(|elapsed| elapsed.as_millis() as u64),
            total_ms = started.elapsed().as_millis() as u64,
            "turn ended"
        );
        if matches!(exit_status, "max_turns" | "deadline") {
            tracing::warn!(
                workload = %run.workload,
                task_id = %message.task.id,
                a2a_task_id = %self.task_id,
                operation = %operation.name,
                exit_status,
                max_turns = ?effective.max_turns,
                child_max_turns = ?effective.child_max_turns,
                primary_model_calls,
                "turn stopped by execution limit"
            );
        }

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
        if let Err(error) = run.sync_journal() {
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
        let snapshot = self
            .run
            .mcp
            .capabilities_snapshot(
                self.run.doc.tools.bash.enabled(),
                self.run.doc.files_enabled(),
                false,
            )
            .await;
        self.emit_capabilities_snapshot(snapshot).await;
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
            Status::MaxTurns => settle_max_turns(operation, outcome.answer),
            Status::Deadline => limit_result(outcome.status, outcome.answer),
            Status::Canceled => Terminal::Canceled,
            Status::Failed => failed(if outcome.answer.is_empty() {
                "the agent failed".to_owned()
            } else {
                outcome.answer
            }),
        }
    }

    /// Relays one agent event: durable events go to the journal and the
    /// task's replay record; deltas only live. Oversized events are spooled
    /// beneath `/work/.daimyo/outputs/` so nothing exceeds the supervisor cap.
    async fn forward(&self, event: AgentEvent, turn: Option<u32>) -> bool {
        let needs_cap = serde_json::to_vec(&event)
            .map(|b| b.len() > MAX_FORWARDED_EVENT_BYTES)
            .unwrap_or(false);
        let event = if needs_cap {
            let work = self.run.dirs.work.clone();
            tokio::task::spawn_blocking(move || {
                cap_forwarded_event(&work, event, MAX_FORWARDED_EVENT_BYTES)
            })
            .await
            .unwrap_or_else(|_| AgentEvent::Checkpoint {
                label: "event_truncated".to_owned(),
                state: json!({ "truncated": true }),
            })
        } else {
            event
        };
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

    async fn emit_capabilities_snapshot(&self, snapshot: Value) {
        let update = capabilities_snapshot_event(&self.task_id, &self.context_id, snapshot);
        self.run.record(&self.task_id, update, true).await;
    }

    async fn emit_status(&self, state: TaskState, data: Option<Value>) {
        let update = status_event(&self.task_id, &self.context_id, state, data, false);
        self.run.record(&self.task_id, update, true).await;
    }

    /// Sends the turn's final status.
    async fn emit(&self, terminal: Terminal, queued: Vec<String>, served: Option<ServedModelInfo>) {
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
        if let Some(info) = &served
            && let Some(obj) = data.as_mut().and_then(Value::as_object_mut)
        {
            obj.insert(
                "requestedModel".to_owned(),
                Value::String(info.requested.clone()),
            );
            obj.insert("servedModel".to_owned(), Value::String(info.served.clone()));
            obj.insert("wasFallback".to_owned(), Value::Bool(info.was_fallback));
        }
        let mut update = status_event(&self.task_id, &self.context_id, state, data, true);
        if let (Some(info), StreamResult::StatusUpdate(ev)) = (served, &mut update) {
            let mut meta = BTreeMap::new();
            meta.insert("requestedModel".to_owned(), Value::String(info.requested));
            meta.insert("servedModel".to_owned(), Value::String(info.served));
            meta.insert("wasFallback".to_owned(), Value::Bool(info.was_fallback));
            ev.metadata = Some(meta);
        }
        self.run.record(&self.task_id, update, true).await;
    }
}

/// Settles `Status::MaxTurns`: always returns `Terminal::Limit` preserving the
/// wrap-up text as `partial`. Exhausted runs must never masquerade as
/// `Terminal::Completed`, even when wrap-up text happens to match
/// `operation.output_schema`. Genuine answers produced on the final allowed
/// turn already settle with `Status::Completed` in Molecule.
fn settle_max_turns(_operation: &crate::harness::Operation, answer: String) -> Terminal {
    limit_result(Status::MaxTurns, answer)
}

/// A failure, `budget` when the model gateway refused for spent budget
/// (LiteLLM: "Budget has been exceeded").
fn failed(message: String) -> Terminal {
    let budget = message.to_ascii_lowercase().contains("budget");
    Terminal::Failed { message, budget }
}

fn capabilities_snapshot_event(task_id: &str, context_id: &str, snapshot: Value) -> StreamResult {
    StreamResult::ArtifactUpdate(TaskArtifactUpdateEvent {
        kind: KIND_ARTIFACT_UPDATE.to_owned(),
        task_id: task_id.to_owned(),
        context_id: context_id.to_owned(),
        artifact: Artifact {
            artifact_id: "capabilities_snapshot".to_owned(),
            name: Some("capabilities_snapshot".to_owned()),
            description: Some(
                "Secret-free effective capability summary for this task run.".to_owned(),
            ),
            parts: vec![Part::data(snapshot).expect("capabilities_snapshot is a json object")],
            metadata: None,
            extensions: Vec::new(),
        },
        append: Some(false),
        last_chunk: Some(true),
        metadata: None,
    })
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

/// Places current-generation native job deliveries into the session's live
/// `SessionJobs` registry and returns the exact subset placed.
///
/// Only native jobs (`command`, `subagent`) owned by `runtime_generation` live
/// in `SessionJobs`. Engine-owned kinds (`agent_call`, `swarm_*`,
/// `session_alarm`), engine-owned durable remote commands (`generation ==
/// ENGINE_GENERATION`), and terminal completions owed from an older runtime
/// generation (`job.generation != runtime_generation`) are admitted directly
/// from their durable snapshots and receipted via `DeliveryAdmission` (the
/// engine settles non-current generations via `AckPath::Older`). Passing their
/// `native_id` (e.g. `job-1`) into the current generation's registry would
/// either fail with `names unknown job` or silently alias an unrelated job of
/// the new generation.
///
/// Current-generation native jobs that are no longer in `SessionJobs` (for
/// example after terminal-job eviction past `MAX_RETAINED_TERMINAL_JOBS` or an
/// in-place restart under the same generation) are likewise admitted from
/// their durable snapshot while still enforcing `placed_in` against duplicate
/// placement in another task.
async fn place_native_deliveries(
    jobs: Option<&molecule_host::jobs::SessionJobs>,
    run_session: Option<&daimyo_types::ids::SessionId>,
    runtime_generation: Option<&str>,
    deliveries: &[daimyo_types::jobs::JobDelivery],
    engine_task: &daimyo_types::ids::TaskId,
) -> Result<Vec<molecule_host::bindings::molecule::agent::types::JobDelivery>, String> {
    let mut placed = Vec::new();
    for delivery in deliveries {
        if run_session != Some(&delivery.job.session) {
            if let Some(jobs) = jobs {
                jobs.unplace(&placed, engine_task.as_ref()).await;
            }
            return Err(format!(
                "delivery {} belongs to session {}, not this run",
                delivery.id, delivery.job.session
            ));
        }
        if !delivery.job.kind.is_native() {
            continue;
        }
        if delivery.job.generation == daimyo_types::jobs::ENGINE_GENERATION
            || runtime_generation != Some(delivery.job.generation.as_str())
        {
            tracing::info!(
                delivery_id = %delivery.id,
                job_id = %delivery.job.id,
                job_generation = %delivery.job.generation,
                runtime_generation = ?runtime_generation,
                native_id = %delivery.job.native_id,
                "admitting non-current-generation native job delivery without SessionJobs placement"
            );
            continue;
        }
        let Some(jobs) = jobs else {
            return Err(
                "background job deliveries arrived on a run without session jobs".to_string(),
            );
        };
        let native = molecule_host::bindings::molecule::agent::types::JobDelivery {
            id: delivery.id.clone(),
            native_id: delivery.job.native_id.clone(),
        };
        match jobs
            .deliver(std::slice::from_ref(&native), engine_task.as_ref())
            .await
        {
            Ok(_) => placed.push(native),
            Err(error)
                if error
                    == format!(
                        "delivery {} names unknown job {}",
                        native.id, native.native_id
                    ) =>
            {
                if let Some(prior) = jobs.placed_in(&delivery.id).await
                    && prior != engine_task.as_ref()
                {
                    jobs.unplace(&placed, engine_task.as_ref()).await;
                    return Err(format!(
                        "delivery {} was already placed in task {prior}",
                        delivery.id
                    ));
                }
                tracing::warn!(
                    delivery_id = %delivery.id,
                    job_id = %delivery.job.id,
                    generation = %delivery.job.generation,
                    native_id = %delivery.job.native_id,
                    "native job is absent from in-memory SessionJobs (evicted or runner restarted); admitting durable snapshot directly"
                );
            }
            Err(error) => {
                jobs.unplace(&placed, engine_task.as_ref()).await;
                return Err(error);
            }
        }
    }
    Ok(placed)
}

/// Whether harness-side `code_mode` (`js.wasm`) mounts the local workspace.
/// Decoupled from `tools.bash.enabled()`, and disabled when the run's files
/// live in a remote sandbox so it never silently mounts blind local `/work`.
fn code_mode_enabled(has_js: bool, has_remote_workspace: bool) -> bool {
    has_js && !has_remote_workspace
}

#[cfg(test)]
mod code_mode_tests {
    #[test]
    fn code_mode_is_decoupled_from_bash_and_refuses_blind_local_work_when_remote() {
        assert!(super::code_mode_enabled(true, false));
        assert!(!super::code_mode_enabled(false, false));
        assert!(!super::code_mode_enabled(true, true));
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use axum::response::IntoResponse as _;

    #[test]
    fn cache_key_prefers_affinity_then_session_then_task() {
        assert_eq!(
            cache_key(Some("root-session"), Some("fork-session"), "task-1"),
            "root-session"
        );
        assert_eq!(
            cache_key(Some("   "), Some("session-1"), "task-1"),
            "session-1"
        );
        assert_eq!(cache_key(None, Some("session-1"), "task-1"), "session-1");
        assert_eq!(cache_key(None, None, "task-1"), "task-1");
        assert_eq!(
            cache_key(Some("root-session"), None, "task-1"),
            "root-session"
        );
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
    async fn closed_session_snapshot_is_archived_without_retrying() {
        let (reporter, reports, server) = reporter_fixture().await;
        let mut report = report_fixture("closed-snap");
        report.consumed_by = None;
        report.job.delivery_error = Some(
            "job report refused: 409 Conflict {\"detail\":\"session s1 is closed\"}".to_owned(),
        );
        reporter
            .enqueue("snapshot:closed-snap".to_owned(), report.clone())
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
        assert_eq!(rejected["snapshot:closed-snap"], report);
        reporter.flush().await;
        assert!(reports.lock().await.is_empty());
        server.abort();
        std::fs::remove_dir_all(reporter.spool.parent().unwrap()).unwrap();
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
                reasoning_blocks_json: None,
                tool_calls: Vec::new(),
                tool_call_id: None,
                is_error: false,
            }],
            tools: Vec::new(),
            max_tokens: None,
            tool_choice: molecule_host::hooks::ToolChoice::Auto,
            reasoning_effort: None,
            cache_key: None,
        };
        let mut model = TimedModel {
            role: "primary",
            inner: Arc::new(AdmissionProvider { accept: false }),
            started: Instant::now(),
            first_call: Arc::new(std::sync::OnceLock::new()),
            primary_calls: Arc::new(std::sync::atomic::AtomicU32::new(0)),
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
            engine_task: "engine-t1".to_owned(),
            cut: None,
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
                    msg: None,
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
        let client = crate::model::build_model_client().unwrap();
        let make_req = |effort: Option<&str>| molecule_host::hooks::ChatRequest {
            messages: vec![molecule_host::hooks::Message {
                role: molecule_host::hooks::Role::User,
                content: "review".to_owned(),
                blocks: Vec::new(),
                reasoning: None,
                reasoning_blocks_json: None,
                tool_calls: Vec::new(),
                tool_call_id: None,
                is_error: false,
            }],
            tools: Vec::new(),
            max_tokens: None,
            tool_choice: molecule_host::hooks::ToolChoice::Auto,
            reasoning_effort: effort.map(str::to_owned),
            cache_key: None,
        };

        use molecule_host::hooks::ModelProvider as _;
        // 1) Both temperature = 0.0 and reasoning_effort = "high" arrive directly
        //    on the wire without spawning any loopback TCP proxy.
        let provider = ResilientOpenAiProvider::new(ProviderConfig {
            gateway: false,
            client: client.clone(),
            upstream_base: base_url.clone(),
            primary_model: "foundry/judge".to_owned(),
            api_key: "sk-test-1".to_owned(),
            org: "personal".to_owned(),
            temperature: Some(0.0),
            fallbacks: Default::default(),
            cooldowns: Arc::new(ModelCooldowns::new()),
            model_limits: Arc::new(crate::model_limits::ModelLimitsCache::new()),
            primary_context_window: 131_072,
            default_context_window: 131_072,
            deadline: Instant::now() + Duration::from_secs(30),
            metrics: Arc::new(RunnerMetrics::new()),
            served: ServedModelTracker::new(),
            call_ids: ModelCallIds::new(),
            timing: RetryTiming::default(),
        });
        let mut stream = provider.complete(make_req(Some("high"))).await.unwrap();
        let mut text = String::new();
        while let Some(delta) = stream.next_delta().await.unwrap() {
            text.push_str(&delta.text);
        }
        let completion = stream.finish().await.unwrap();
        assert_eq!(text, "ok");
        assert_eq!(completion.message.content, "ok");

        // 2) temperature = None omits `temperature` on the wire.
        let direct = ResilientOpenAiProvider::new(ProviderConfig {
            gateway: false,
            client,
            upstream_base: base_url,
            primary_model: "foundry/judge".to_owned(),
            api_key: "sk-test-2".to_owned(),
            org: "personal".to_owned(),
            temperature: None,
            fallbacks: Default::default(),
            cooldowns: Arc::new(ModelCooldowns::new()),
            model_limits: Arc::new(crate::model_limits::ModelLimitsCache::new()),
            primary_context_window: 131_072,
            default_context_window: 131_072,
            deadline: Instant::now() + Duration::from_secs(30),
            metrics: Arc::new(RunnerMetrics::new()),
            served: ServedModelTracker::new(),
            call_ids: ModelCallIds::new(),
            timing: RetryTiming::default(),
        });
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

    #[cfg(unix)]
    #[test]
    fn stage_input_json_refuses_symlink_escapes_and_writes_confined_atomically() {
        let base =
            std::env::temp_dir().join(format!("molecule-input-stage-{}", ulid::Ulid::generate()));
        let work = base.join("work");
        let outside = base.join("outside");
        std::fs::create_dir_all(&work).unwrap();
        std::fs::create_dir_all(&outside).unwrap();

        // 1. Symlinked `.daimyo` pointing outside `/work` must fail and write nothing outside.
        std::os::unix::fs::symlink(&outside, work.join(".daimyo")).unwrap();
        let err = stage_input_json(&work, &json!({"secret": 1}))
            .expect_err("symlinked .daimyo must be refused");
        assert!(!err.is_empty());
        assert!(!outside.join("input.json").exists());

        // 2. Real `.daimyo`, but symlinked `input.json` pointing outside must also fail.
        std::fs::remove_file(work.join(".daimyo")).unwrap();
        std::fs::create_dir_all(work.join(".daimyo")).unwrap();
        std::os::unix::fs::symlink(outside.join("victim.json"), work.join(".daimyo/input.json"))
            .unwrap();
        let err2 = stage_input_json(&work, &json!({"secret": 2}))
            .expect_err("symlinked input.json must be refused");
        assert!(!err2.is_empty());
        assert!(!outside.join("victim.json").exists());

        // 3. Normal path succeeds atomically.
        std::fs::remove_file(work.join(".daimyo/input.json")).unwrap();
        stage_input_json(&work, &json!({"ok": true})).unwrap();
        let written: Value =
            serde_json::from_slice(&std::fs::read(work.join(".daimyo/input.json")).unwrap())
                .unwrap();
        assert_eq!(written, json!({"ok": true}));

        let _ = std::fs::remove_dir_all(&base);
    }

    #[cfg(unix)]
    #[tokio::test]
    async fn job_reporter_host_spool_survives_cold_restart_and_ignores_guest_work_tampering() {
        use axum::Router;
        use axum::extract::{Path as AxumPath, State};
        use axum::http::StatusCode;
        use axum::routing::{get, post};

        #[derive(Clone, Default)]
        struct Backend {
            s3: Arc<Mutex<HashMap<String, Vec<u8>>>>,
            events: Arc<Mutex<Vec<daimyo_types::jobs::JobReport>>>,
            fail_events: Arc<std::sync::atomic::AtomicBool>,
        }

        let backend = Backend {
            s3: Arc::new(Mutex::new(HashMap::new())),
            events: Arc::new(Mutex::new(Vec::new())),
            fail_events: Arc::new(std::sync::atomic::AtomicBool::new(true)),
        };
        let app = Router::new()
            .route(
                "/v1/sessions/{session}/job-events",
                post(
                    |State(b): State<Backend>,
                     axum::Json(report): axum::Json<daimyo_types::jobs::JobReport>| async move {
                        if b.fail_events.load(std::sync::atomic::Ordering::SeqCst) {
                            return (StatusCode::SERVICE_UNAVAILABLE, "down").into_response();
                        }
                        b.events.lock().await.push(report.clone());
                        (
                            StatusCode::OK,
                            axum::Json(serde_json::to_value(report.job).unwrap()),
                        )
                            .into_response()
                    },
                ),
            )
            .route(
                "/org-bucket/{*key}",
                get(|State(b): State<Backend>, AxumPath(key): AxumPath<String>| async move {
                    match b.s3.lock().await.get(&key).cloned() {
                        Some(data) => (StatusCode::OK, data).into_response(),
                        None => StatusCode::NOT_FOUND.into_response(),
                    }
                })
                .put(
                    |State(b): State<Backend>,
                     AxumPath(key): AxumPath<String>,
                     body: bytes::Bytes| async move {
                        b.s3.lock().await.insert(key, body.to_vec());
                        StatusCode::OK
                    },
                ),
            )
            .with_state(backend.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let session_id = daimyo_types::ids::SessionId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap();
        let workload = daimyo_types::workload::Workload::Session(session_id.clone());
        let sink = JournalSink {
            endpoint: format!("http://{addr}").parse().unwrap(),
            region: "us-east-1".to_owned(),
            bucket: "org-bucket".to_owned(),
            prefix: format!("sessions/{session_id}/journal/"),
            access_key_id: "ak".to_owned(),
            secret_access_key: daimyo_types::grants::SecretString::new("sk"),
            interval_secs: 5,
            start_sequence: 1,
            resume_guard: Vec::new(),
            event_only: false,
        };
        let mut grants_file = daimyo_types::grants::GrantsFile::new(
            workload.clone(),
            vec![IssuedGrant::DaimyoApi {
                name: "daimyo_api".to_owned(),
                upstream: format!("http://{addr}/").parse().unwrap(),
                token: daimyo_types::grants::SecretString::new("tok"),
            }],
        );
        grants_file.journal = Some(sink.clone());

        let mut env = BTreeMap::new();
        env.insert(
            "DAIMYO_JOB_GENERATION".to_owned(),
            "generation-1".to_owned(),
        );
        let spec = LaunchSpec {
            runtime: daimyo_launcher::Runtime::Molecule,
            target: daimyo_launcher::LaunchTarget {
                org: daimyo_types::ids::OrgName::new("personal").unwrap(),
                project: daimyo_types::ids::ProjectName::new("proj").unwrap(),
                agent: daimyo_types::ids::AgentName::new("orion").unwrap(),
                workload,
            },
            image: "molecule-agent@sha256:0000000000000000000000000000000000000000000000000000000000000000".to_owned(),
            resources: serde_json::from_value(json!({"cpu":"1","memory":"1Gi","workspace":"1Gi"})).unwrap(),
            env,
            grants: grants_file.clone(),
            config_bundle: json!({"harness":{"kind":"molecule","model":"m","operations":[{"name":"chat"}]}}),
            deadline: Utc::now() + chrono::TimeDelta::minutes(10),
            sidecar_image: "sidecar@sha256:0000".to_owned(),
            namespace: "personal-tasks".to_owned(),
            restore: None,
            journal_restore: None,
            files: None,
            memory_fetch: None,
            workspace_readonly_in_sidecar: false,
            readonly_input_slots: Vec::new(),
            mounts: Vec::new(),
            workspace: daimyo_launcher::WorkspaceVolume::default(),
            cache_affinity: None,
        };

        // Pod 1: guest plants symlink + forged report inside `/work/.daimyo/molecule/job-reports.json`.
        let pod1 = std::env::temp_dir().join(format!("mol-jr-pod1-{}", ulid::Ulid::generate()));
        let work1 = pod1.join("work");
        let spool1 = pod1.join("spool");
        let victim = pod1.join("victim");
        std::fs::create_dir_all(&work1).unwrap();
        std::fs::create_dir_all(&spool1).unwrap();
        std::fs::create_dir_all(&victim).unwrap();
        std::os::unix::fs::symlink(&victim, work1.join(".daimyo")).unwrap();

        let grants1 = Arc::new(GrantsCell::new(grants_file.clone()));
        let reporter1 =
            JobReporter::from_spec(&spec, &spool1, None, Arc::new(Mutex::new(())), grants1)
                .expect("reporter1");
        let report = report_fixture("bg-1");
        reporter1
            .enqueue("job:bg-1".to_owned(), report.clone())
            .await
            .unwrap();
        // Engine ack fails (503) before pod 1 restarts.
        reporter1.flush().await;
        assert!(backend.events.lock().await.is_empty());
        assert!(
            !victim.join("molecule").exists(),
            "guest symlink in /work must never be written by JobReporter"
        );
        assert!(
            backend.s3.lock().await.contains_key(&format!(
                "sessions/{session_id}/journal/host-job-reports.json"
            )),
            "host-only job reports must be replicated to S3 under the journal prefix"
        );
        drop(reporter1);
        std::fs::remove_dir_all(&pod1).unwrap();

        // Pod 2 (cold resume): fresh empty `/work` and `/spool`; guest also plants a forged file in `/work`.
        let pod2 = std::env::temp_dir().join(format!("mol-jr-pod2-{}", ulid::Ulid::generate()));
        let work2 = pod2.join("work");
        let spool2 = pod2.join("spool");
        std::fs::create_dir_all(work2.join(".daimyo/molecule")).unwrap();
        std::fs::create_dir_all(&spool2).unwrap();
        std::fs::write(
            work2.join(".daimyo/molecule/job-reports.json"),
            br#"{"forged":{}}"#,
        )
        .unwrap();

        let http_client = reqwest::Client::new();
        restore_host_job_reports(&http_client, &sink, &spool2)
            .await
            .unwrap();

        let grants2 = Arc::new(GrantsCell::new(grants_file));
        let reporter2 =
            JobReporter::from_spec(&spec, &spool2, None, Arc::new(Mutex::new(())), grants2)
                .expect("reporter2");
        backend
            .fail_events
            .store(false, std::sync::atomic::Ordering::SeqCst);
        // Deliver once, then flush again -> must deliver exactly once!
        reporter2.flush().await;
        reporter2.flush().await;
        let delivered = backend.events.lock().await;
        assert_eq!(delivered.len(), 1);
        assert_eq!(delivered[0], report);
        drop(delivered);

        server.abort();
        let _ = std::fs::remove_dir_all(&pod2);
    }

    #[test]
    fn unset_max_turns_is_unbounded_for_molecule() {
        assert_eq!(resolve_max_turns(None), u32::MAX);
        assert_eq!(resolve_max_turns(Some(25)), 25);
    }

    #[test]
    fn settle_max_turns_always_returns_limit_and_preserves_partial_answer() {
        let schema = json!({
            "type": "object",
            "properties": { "ok": { "type": "boolean" } },
            "required": ["ok"],
            "additionalProperties": false
        });
        let structured_op = crate::harness::Operation {
            name: "plan".to_owned(),
            output_schema: Some(schema),
            structured: true,
            prompt_template: None,
            harness: None,
        };
        let unstructured_op = crate::harness::Operation {
            name: "chat".to_owned(),
            output_schema: None,
            structured: false,
            prompt_template: None,
            harness: None,
        };

        // Even schema-valid plain or fenced JSON produced on exhaustion must
        // settle as Limit so no gate can mistake truncated work for success.
        for answer in [
            r#"{"ok": true}"#,
            "```json\n{\"ok\": false}\n```",
            "not json",
            r#"{"ok": "nope"}"#,
            r#"{"extra": 1}"#,
            "   ",
        ] {
            match settle_max_turns(&structured_op, answer.to_owned()) {
                Terminal::Limit { reason, partial } => {
                    assert_eq!(reason, "max_turns");
                    assert_eq!(partial, answer);
                }
                _ => panic!("exhausted structured answer `{answer}` must remain Limit"),
            }
        }

        // Unstructured operations also remain Limit with partial preserved.
        match settle_max_turns(&unstructured_op, "partial draft".to_owned()) {
            Terminal::Limit { reason, partial } => {
                assert_eq!(reason, "max_turns");
                assert_eq!(partial, "partial draft");
            }
            _ => panic!("unstructured MaxTurns must remain Limit"),
        }
    }

    #[cfg(unix)]
    #[test]
    fn cap_forwarded_event_spools_oversized_payload_under_384kib_and_refuses_symlinks() {
        let base = std::env::temp_dir().join(format!("molecule-evcap-{}", ulid::Ulid::generate()));
        let work = base.join("work");
        let outside = base.join("outside");
        std::fs::create_dir_all(&work).unwrap();
        std::fs::create_dir_all(&outside).unwrap();

        let huge_text = "x".repeat(600 * 1024);
        let huge_event = AgentEvent::ToolResult {
            id: "call-big".to_owned(),
            ok: true,
            summary: huge_text.clone(),
            result: Some(json!([{"type": "text", "text": huge_text}])),
            result_truncated: false,
        };
        let capped = cap_forwarded_event(&work, huge_event, MAX_FORWARDED_EVENT_BYTES);
        let wire = serde_json::to_vec(&capped).unwrap();
        assert!(
            wire.len() <= MAX_FORWARDED_EVENT_BYTES && wire.len() < 384 * 1024,
            "capped event {} bytes must stay well below 384 KiB",
            wire.len()
        );
        let AgentEvent::ToolResult {
            summary,
            result_truncated,
            ..
        } = capped
        else {
            panic!("expected ToolResult");
        };
        assert!(result_truncated);
        assert!(summary.contains("/work/.daimyo/outputs/event-"));
        let outputs_dir = work.join(".daimyo/outputs");
        let spooled: Vec<_> = std::fs::read_dir(&outputs_dir).unwrap().collect();
        assert_eq!(spooled.len(), 1);
        assert!(
            std::fs::metadata(spooled[0].as_ref().unwrap().path())
                .unwrap()
                .len()
                > 600 * 1024
        );

        // Symlinked `.daimyo` must not write outside `/work` and must still cap the event.
        let work_sym = base.join("work-sym");
        std::fs::create_dir_all(&work_sym).unwrap();
        std::os::unix::fs::symlink(&outside, work_sym.join(".daimyo")).unwrap();
        let huge_text_ev = AgentEvent::Text {
            text: "y".repeat(600 * 1024),
            msg: None,
            block: None,
        };
        let capped_sym = cap_forwarded_event(&work_sym, huge_text_ev, MAX_FORWARDED_EVENT_BYTES);
        assert!(serde_json::to_vec(&capped_sym).unwrap().len() <= MAX_FORWARDED_EVENT_BYTES);
        assert!(!outside.join("outputs").exists());

        let _ = std::fs::remove_dir_all(&base);
    }

    fn task_run() -> (PathBuf, Arc<Run>, daimyo_types::ids::TaskId) {
        let base = std::env::temp_dir().join(format!("mol-idemp-{}", ulid::Ulid::generate()));
        let dirs = RunDirs::at(base.clone());
        std::fs::create_dir_all(&dirs.work).unwrap();
        std::fs::create_dir_all(&dirs.spool).unwrap();
        std::fs::create_dir_all(&dirs.memory).unwrap();

        let task_id = daimyo_types::ids::TaskId::generate();
        let workload = daimyo_types::workload::Workload::Task(task_id.clone());
        let spec = LaunchSpec {
            runtime: daimyo_launcher::Runtime::Molecule,
            target: daimyo_launcher::LaunchTarget {
                org: daimyo_types::ids::OrgName::new("personal").unwrap(),
                project: daimyo_types::ids::ProjectName::new("proj").unwrap(),
                agent: daimyo_types::ids::AgentName::new("orion").unwrap(),
                workload: workload.clone(),
            },
            image: "molecule-agent@sha256:0000000000000000000000000000000000000000000000000000000000000000".to_owned(),
            resources: serde_json::from_value(json!({"cpu":"1","memory":"1Gi","workspace":"1Gi"})).unwrap(),
            env: BTreeMap::new(),
            grants: daimyo_types::grants::GrantsFile::new(workload, Vec::new()),
            config_bundle: json!({"harness":{"kind":"molecule","model":"m","operations":[{"name":"chat","structured":false}]}}),
            deadline: Utc::now() + chrono::TimeDelta::minutes(10),
            sidecar_image: "sidecar@sha256:0000".to_owned(),
            namespace: "personal-tasks".to_owned(),
            restore: None,
            journal_restore: None,
            files: None,
            memory_fetch: None,
            workspace_readonly_in_sidecar: false,
            readonly_input_slots: Vec::new(),
            mounts: Vec::new(),
            workspace: daimyo_launcher::WorkspaceVolume::default(),
            cache_affinity: None,
        };
        let doc = HarnessDoc::from_bundle(&spec.config_bundle).unwrap();
        let empty_components = base.join("components");
        std::fs::create_dir_all(&empty_components).unwrap();
        let shared = Shared {
            registry: Registry::load(&empty_components).unwrap(),
            context_window: 131_072,
            spawn: SpawnPolicy {
                max_depth: 2,
                max_concurrency: 4,
            },
            model_client: crate::model::build_model_client().unwrap(),
            gateway_model_client: crate::model::build_gateway_model_client().unwrap(),
            git_client: molecule_cli::git::client().unwrap(),
            files_client: daimyo_sidecar::proxy::Clients::new(
                daimyo_sidecar::proxy::tls_config(None).unwrap(),
            )
            .files,
            mcp_tools: Arc::default(),
            model_limits: Arc::default(),
            cooldowns: Default::default(),
            metrics: Arc::default(),
            memory_budget: None,
            draining: Arc::default(),
        };
        let run = Arc::new(
            Run::new(
                spec,
                doc,
                Arc::from([]),
                shared,
                dirs,
                None,
                "sec".to_owned(),
                Vec::new(),
                RunCacheSeed::default(),
            )
            .unwrap(),
        );

        (base, run, task_id)
    }

    #[tokio::test]
    async fn mid_turn_boundary_keeps_prior_receipt_during_workspace_sync_and_on_cancel() {
        let (base, run, _) = task_run();
        let (member, started) = crate::swarm_sandbox::tests::blocked_workspace().await;
        let (tx, cancel) = watch::channel(false);
        write_checkpoint(&run.dirs.work, None, b"prior").unwrap();
        let path = run.dirs.work.join(task_checkpoint_path());
        let persist = persist_boundary(&run, None, b"next".to_vec(), Some(&member), cancel);
        let interrupt = async {
            started.notified().await;
            assert_eq!(std::fs::read(&path).unwrap(), b"prior");
            tx.send(true).unwrap();
        };
        tokio::time::timeout(std::time::Duration::from_secs(5), async {
            let (saved, ()) = tokio::join!(persist, interrupt);
            saved.unwrap();
        })
        .await
        .unwrap();
        assert_eq!(std::fs::read(path).unwrap(), b"prior");
        run.retire().await;
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn mid_turn_boundary_keeps_the_continuation_and_retries_member_sync() {
        let (base, run, _) = task_run();
        let (member, syncs) = crate::swarm_sandbox::tests::flaky_workspace().await;
        let (_tx, cancel) = watch::channel(false);
        for (bytes, calls) in [("", 0), ("intent", 1), ("receipt", 2), ("model", 2)] {
            persist_boundary(
                &run,
                None,
                bytes.as_bytes().to_vec(),
                Some(&member),
                cancel.clone(),
            )
            .await
            .unwrap();
            assert_eq!(syncs(), calls);
            if !bytes.is_empty() {
                assert_eq!(
                    std::fs::read(run.dirs.work.join(task_checkpoint_path())).unwrap(),
                    bytes.as_bytes()
                );
            }
        }
        run.retire().await;
        let _ = std::fs::remove_dir_all(base);
    }

    #[tokio::test]
    async fn start_turn_deduplicates_by_message_id_and_rejects_conflicting_payload() {
        let (base, run, task_id) = task_run();
        let revision = daimyo_types::ids::RevisionId::from_number(1).unwrap();
        let deadline = Utc::now() + chrono::TimeDelta::minutes(5);
        let make_msg = |msg_id: &str, prompt: &str| {
            let tm = TaskMessage {
                operation: daimyo_types::ids::OperationName::new("chat").unwrap(),
                input: json!({"prompt": prompt, "b": 2, "a": 1}),
                task: daimyo_types::contract::TaskContext {
                    id: task_id.clone(),
                    org: daimyo_types::ids::OrgName::new("personal").unwrap(),
                    project: daimyo_types::ids::ProjectName::new("proj").unwrap(),
                    agent: daimyo_types::ids::AgentName::new("orion").unwrap(),
                    revision: revision.clone(),
                    config_version: 1,
                    deadline,
                    trigger: daimyo_types::task::TriggerInfo::new(
                        daimyo_types::task::TriggerKind::Api,
                        "user",
                    ),
                    session: None,
                    resume: None,
                    model: None,
                    reasoning_effort: None,
                    attribution: std::collections::BTreeMap::new(),
                },
            };
            Message::user_data(msg_id, &tm).unwrap()
        };

        let (replay1, _) = run
            .start_turn(make_msg("delivery-1", "hello"))
            .await
            .unwrap();
        let StreamResult::Task(t1) = &replay1[0] else {
            panic!("expected opening Task");
        };

        // Duplicate delivery_id with identical payload must return the exact same task id.
        let (replay2, _) = run
            .start_turn(make_msg("delivery-1", "hello"))
            .await
            .unwrap();
        let StreamResult::Task(t2) = &replay2[0] else {
            panic!("expected opening Task on replay");
        };
        assert_eq!(t1.id, t2.id, "duplicate delivery must reuse existing task");
        assert_eq!(
            run.tasks.read().await.tasks.len(),
            1,
            "duplicate delivery must not spawn a second task"
        );

        // Same delivery_id with a different payload must reject with RunError::Conflict.
        let conflict = run.start_turn(make_msg("delivery-1", "different")).await;
        assert!(
            matches!(conflict, Err(RunError::Conflict(_))),
            "conflicting payload for same message_id must return Conflict, got {conflict:?}"
        );

        run.retire().await;
        let _ = std::fs::remove_dir_all(&base);
    }

    #[tokio::test]
    async fn gateway_sandbox_tools_exclude_token_from_env_files_and_output() {
        use axum::Router;
        use axum::extract::State;
        use axum::routing::{get, post};
        use daimyo_types::grants::{GrantsFile, SecretString};
        use molecule_host::hooks::ToolProvider as _;

        const GATEWAY_TOKEN: &str = "gw-secret-token-tool-check-9911";
        const API_TOKEN: &str = "tok-sandbox-api-only";

        #[derive(Clone)]
        struct FakeApiState {
            work_dir: PathBuf,
            agent_env: Vec<(String, String)>,
            auths: Arc<Mutex<Vec<Option<String>>>>,
        }

        async fn record_auth(state: &FakeApiState, headers: &http::HeaderMap) {
            state.auths.lock().await.push(
                headers
                    .get(http::header::AUTHORIZATION)
                    .and_then(|v| v.to_str().ok())
                    .map(str::to_owned),
            );
        }

        async fn exec_command(
            State(state): State<FakeApiState>,
            headers: http::HeaderMap,
            axum::Json(body): axum::Json<Value>,
        ) -> axum::response::Response {
            record_auth(&state, &headers).await;
            let argv: Vec<String> = body["command"]
                .as_array()
                .unwrap()
                .iter()
                .map(|item| item.as_str().unwrap().to_owned())
                .collect();
            let path =
                std::env::var("PATH").unwrap_or_else(|_| "/usr/local/bin:/usr/bin:/bin".into());
            let output = tokio::process::Command::new(&argv[0])
                .args(&argv[1..])
                .current_dir(&state.work_dir)
                .env_clear()
                .envs(state.agent_env.iter().cloned())
                .env("PATH", path)
                .output()
                .await
                .unwrap();
            let stdout = String::from_utf8_lossy(&output.stdout);
            let stderr = String::from_utf8_lossy(&output.stderr);
            let mut sse = String::new();
            sse.push_str("data: ");
            sse.push_str(&json!({"type": "stdout", "data": stdout}).to_string());
            sse.push_str("\n\n");
            if !stderr.is_empty() {
                sse.push_str("data: ");
                sse.push_str(&json!({"type": "stderr", "data": stderr}).to_string());
                sse.push_str("\n\n");
            }
            sse.push_str("data: ");
            sse.push_str(
                &json!({
                    "type": "exit",
                    "exitCode": output.status.code(),
                    "timedOut": false,
                })
                .to_string(),
            );
            sse.push_str("\n\n");
            axum::response::Response::builder()
                .status(http::StatusCode::OK)
                .header(http::header::CONTENT_TYPE, "text/event-stream")
                .body(axum::body::Body::from(sse))
                .unwrap()
        }

        async fn read_file(
            State(state): State<FakeApiState>,
            headers: http::HeaderMap,
        ) -> axum::response::Response {
            record_auth(&state, &headers).await;
            let bytes = std::fs::read(state.work_dir.join("note.txt")).unwrap();
            axum::response::Response::builder()
                .status(http::StatusCode::OK)
                .body(axum::body::Body::from(bytes))
                .unwrap()
        }

        let assert_no_secret = |label: &str, value: &str| {
            assert!(
                !value.contains(GATEWAY_TOKEN),
                "{label} leaked gateway token: {value}"
            );
            assert!(
                !value.to_ascii_lowercase().contains("bearer "),
                "{label} leaked bearer header: {value}"
            );
        };

        let (base, run, task_id) = task_run();
        std::fs::write(run.dirs.work.join("note.txt"), b"sandbox-file-sentinel\n").unwrap();

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let file = GrantsFile::new(
            daimyo_types::workload::Workload::Task(task_id),
            vec![
                IssuedGrant::Model {
                    name: "gw".to_owned(),
                    upstream: "http://gateway.test/v1".parse().unwrap(),
                    token: SecretString::new(GATEWAY_TOKEN),
                    fallbacks: BTreeMap::new(),
                    gateway: true,
                    models: vec!["tier/strong".to_owned()],
                },
                IssuedGrant::DaimyoApi {
                    name: "daimyo_api".to_owned(),
                    upstream: format!("http://{addr}/").parse().unwrap(),
                    token: SecretString::new(API_TOKEN),
                },
            ],
        )
        .with_sandboxes(vec!["default".to_owned()]);
        run.grants.replace(file);

        let current = run.grants.current();
        let model_grant = current.model_grant_named(Some("gw")).unwrap();
        assert!(model_grant.gateway);
        assert_eq!(model_grant.token.expose(), GATEWAY_TOKEN);

        let agent_env = run.agent_env(&[]);
        assert!(
            agent_env
                .iter()
                .any(|(k, v)| k == "DAIMYO_WORKSPACE" && v == "/workspace"),
            "agent_env must carry DAIMYO_WORKSPACE"
        );
        assert!(
            agent_env.iter().any(|(k, v)| k == "HOME" && v == "/work"),
            "agent_env must carry HOME"
        );
        for (k, v) in &agent_env {
            assert_no_secret("agent_env key", k);
            assert_no_secret("agent_env value", v);
        }

        let auths = Arc::new(Mutex::new(Vec::new()));
        let state = FakeApiState {
            work_dir: run.dirs.work.clone(),
            agent_env,
            auths: auths.clone(),
        };
        let server = tokio::spawn(async move {
            let app = Router::new()
                .route("/v1/sandboxes/sbx-1/exec", post(exec_command))
                .route("/v1/sandboxes/sbx-1/files/note.txt", get(read_file))
                .with_state(state);
            let _ = axum::serve(listener, app).await;
        });

        let tools = SharedMcpTools(run.mcp.clone());
        let listed = tools.list().await.unwrap();
        assert!(
            listed
                .iter()
                .any(|t| t.name == crate::sandbox::MCP_SANDBOX_EXEC)
        );
        assert!(
            listed
                .iter()
                .any(|t| t.name == crate::sandbox::MCP_SANDBOX_READ_FILE)
        );

        let script = concat!(
            "env; echo '---FILES---'; ",
            "walk() { ",
            "for p in \"$1\"/* \"$1\"/.[!.]* \"$1\"/..?*; do ",
            "[ -e \"$p\" ] || continue; ",
            "[ -L \"$p\" ] && continue; ",
            "if [ -d \"$p\" ]; then walk \"$p\"; ",
            "elif [ -f \"$p\" ]; then ",
            "echo \"FILE:$p\"; ",
            "while IFS= read -r l || [ -n \"$l\" ]; do echo \"$l\"; done < \"$p\"; ",
            "fi; ",
            "done; ",
            "}; walk .",
        );
        let exec_out = tools
            .invoke_rich(
                crate::sandbox::MCP_SANDBOX_EXEC.to_owned(),
                json!({
                    "sandboxId": "sbx-1",
                    "command": ["/bin/sh", "-c", script],
                })
                .to_string(),
            )
            .await
            .unwrap();
        assert!(!exec_out.is_error, "{}", exec_out.text);
        assert!(exec_out.blocks.is_empty());
        assert!(
            exec_out.text.contains("\"exitCode\": 0"),
            "{}",
            exec_out.text
        );
        assert!(
            exec_out.text.contains("DAIMYO_WORKSPACE=/workspace"),
            "{}",
            exec_out.text
        );
        assert!(
            exec_out.text.contains("sandbox-file-sentinel"),
            "{}",
            exec_out.text
        );
        assert_no_secret("sandbox_exec text", &exec_out.text);
        if let Some(structured) = &exec_out.structured_json {
            assert_no_secret("sandbox_exec structured_json", structured);
        }
        if let Some(meta) = &exec_out.meta_json {
            assert_no_secret("sandbox_exec meta_json", meta);
        }

        let read_out = tools
            .invoke_rich(
                crate::sandbox::MCP_SANDBOX_READ_FILE.to_owned(),
                json!({
                    "sandboxId": "sbx-1",
                    "path": "note.txt",
                })
                .to_string(),
            )
            .await
            .unwrap();
        assert!(!read_out.is_error, "{}", read_out.text);
        assert!(read_out.blocks.is_empty());
        assert!(
            read_out.text.contains("sandbox-file-sentinel"),
            "{}",
            read_out.text
        );
        assert_no_secret("sandbox_read_file text", &read_out.text);
        if let Some(structured) = &read_out.structured_json {
            assert_no_secret("sandbox_read_file structured_json", structured);
        }
        if let Some(meta) = &read_out.meta_json {
            assert_no_secret("sandbox_read_file meta_json", meta);
        }

        let seen_auths = auths.lock().await;
        assert_eq!(seen_auths.len(), 2);
        for auth in seen_auths.iter() {
            assert_eq!(auth.as_deref(), Some("Bearer tok-sandbox-api-only"));
        }
        drop(seen_auths);

        server.abort();
        run.retire().await;
        let _ = std::fs::remove_dir_all(&base);
    }

    fn test_delivery(
        session: &daimyo_types::ids::SessionId,
        generation: &str,
        native_id: &str,
        kind: daimyo_types::jobs::JobKind,
    ) -> daimyo_types::jobs::JobDelivery {
        let id = daimyo_types::jobs::scoped_job_id(session, generation, native_id);
        let now = Utc::now();
        daimyo_types::jobs::JobDelivery {
            id: format!("del-{id}"),
            job: daimyo_types::jobs::BackgroundJob {
                id,
                session: session.clone(),
                generation: generation.to_owned(),
                native_id: native_id.to_owned(),
                revision: 2,
                kind,
                mode: None,
                origin_task: "remote".to_owned(),
                origin_turn: 1,
                parent_tool_call_id: "tc-1".to_owned(),
                parent_job_id: None,
                label: "cmd".to_owned(),
                state: daimyo_types::jobs::JobState::Succeeded,
                created_at: now,
                started_at: Some(now),
                ended_at: Some(now),
                command: Some("true".to_owned()),
                cwd: Some("/work".to_owned()),
                exit_code: Some(0),
                summary: Some("exit 0".to_owned()),
                result: None,
                output_cursor: Some(0),
                delivery_error: None,
                output_snapshot: None,
                child_task: None,
            },
        }
    }

    async fn insert_test_command(jobs: &molecule_host::jobs::SessionJobs) -> String {
        jobs.insert_command_id(
            jobs.allocate(),
            molecule_host::jobs::CommandJob {
                launch: molecule_host::bindings::molecule::agent::types::JobLaunch {
                    disposition:
                        molecule_host::bindings::molecule::agent::types::JobDisposition::Background,
                    tool_call_id: "tc-live".to_owned(),
                    label: "live".to_owned(),
                    mode: molecule_host::bindings::molecule::agent::types::JobMode::Finite,
                    name: String::new(),
                    ready_log: String::new(),
                },
                label: "live".to_owned(),
                command: "true".to_owned(),
                cwd: "/work".to_owned(),
                parent_native_id: None,
            },
            molecule_host::process::ChildProcess::finished(0),
        )
        .await
        .expect("insert live command")
    }

    #[tokio::test]
    async fn place_native_deliveries_skips_engine_and_stale_generation_jobs_without_aliasing() {
        let session = daimyo_types::ids::SessionId::new("01MAVGZ0AADMCGX3KPPNZ32TVH").unwrap();
        let old_gen = "01MAVHQ575YZT52WFJKDS4Z2AY";
        let live_gen = "01MAVMJ0000000000000000000";
        let task_1 = daimyo_types::ids::TaskId::new("01MAVMJSCQS8H0XW7GPG33FQNK").unwrap();
        let task_2 = daimyo_types::ids::TaskId::new("01MAVMJD9N7NXKB3W53EHGR3V3").unwrap();

        let engine_del = test_delivery(
            &session,
            daimyo_types::jobs::ENGINE_GENERATION,
            "job-1",
            daimyo_types::jobs::JobKind::Command,
        );
        let stale_del = test_delivery(
            &session,
            old_gen,
            "job-1",
            daimyo_types::jobs::JobKind::Command,
        );
        let live_del = test_delivery(
            &session,
            live_gen,
            "job-1",
            daimyo_types::jobs::JobKind::Command,
        );

        // Fresh/restarted pod with empty SessionJobs: reproduces the exact v291
        // rollout error (`delivery del-job-...-engine-job-1 names unknown job job-1`
        // and `delivery del-job-...-01MAVHQ...-job-1 names unknown job job-1`).
        let empty_jobs = molecule_host::jobs::SessionJobs::new();
        let placed = place_native_deliveries(
            Some(&empty_jobs),
            Some(&session),
            Some(live_gen),
            &[engine_del.clone(), stale_del.clone()],
            &task_1,
        )
        .await
        .expect("engine and prior-generation deliveries must not fail on empty SessionJobs");
        assert!(placed.is_empty());

        // Live pod that has its OWN `job-1`: neither `engine/job-1` nor
        // `old_gen/job-1` may alias the live generation's `job-1`.
        let live_jobs = molecule_host::jobs::SessionJobs::new();
        assert_eq!(insert_test_command(&live_jobs).await, "job-1");
        let placed = place_native_deliveries(
            Some(&live_jobs),
            Some(&session),
            Some(live_gen),
            &[engine_del.clone(), stale_del.clone(), live_del.clone()],
            &task_1,
        )
        .await
        .expect("places live delivery and skips non-current deliveries");
        assert_eq!(placed.len(), 1);
        assert_eq!(placed[0].id, live_del.id);
        assert_eq!(
            live_jobs.placed_in(&live_del.id).await.as_deref(),
            Some(task_1.as_str())
        );
        assert_eq!(live_jobs.placed_in(&engine_del.id).await, None);
        assert_eq!(live_jobs.placed_in(&stale_del.id).await, None);

        // A second task may still deliver the non-current items without
        // colliding with `live_del`, while `live_del` remains fenced.
        assert!(
            place_native_deliveries(
                Some(&live_jobs),
                Some(&session),
                Some(live_gen),
                &[engine_del.clone(), stale_del.clone()],
                &task_2,
            )
            .await
            .is_ok()
        );
        let dup = place_native_deliveries(
            Some(&live_jobs),
            Some(&session),
            Some(live_gen),
            &[live_del],
            &task_2,
        )
        .await
        .unwrap_err();
        assert!(dup.contains("already placed in task"), "{dup}");
    }

    #[tokio::test]
    async fn place_native_deliveries_admits_missing_current_gen_job_and_enforces_fences() {
        let session = daimyo_types::ids::SessionId::new("01MAVGZ0AADMCGX3KPPNZ32TVH").unwrap();
        let other_session =
            daimyo_types::ids::SessionId::new("01MAVGZ0AADMCGX3KPPNZ32TVJ").unwrap();
        let live_gen = "01MAVMJ0000000000000000000";
        let task_1 = daimyo_types::ids::TaskId::new("01MAVMJSCQS8H0XW7GPG33FQNK").unwrap();
        let task_2 = daimyo_types::ids::TaskId::new("01MAVMJD9N7NXKB3W53EHGR3V3").unwrap();

        let jobs = molecule_host::jobs::SessionJobs::new();
        assert_eq!(insert_test_command(&jobs).await, "job-1");
        let live_del = test_delivery(
            &session,
            live_gen,
            "job-1",
            daimyo_types::jobs::JobKind::Command,
        );
        let evicted_del = test_delivery(
            &session,
            live_gen,
            "job-99",
            daimyo_types::jobs::JobKind::Command,
        );
        let cross_session_del = test_delivery(
            &other_session,
            live_gen,
            "job-2",
            daimyo_types::jobs::JobKind::Command,
        );

        // Missing/evicted current-generation job is admitted directly rather
        // than crashing the turn as agent_error.
        let placed = place_native_deliveries(
            Some(&jobs),
            Some(&session),
            Some(live_gen),
            std::slice::from_ref(&evicted_del),
            &task_1,
        )
        .await
        .expect("evicted current-generation job must be admitted from durable snapshot");
        assert!(placed.is_empty());

        // Cross-session delivery is refused and rolls back earlier placements.
        let err = place_native_deliveries(
            Some(&jobs),
            Some(&session),
            Some(live_gen),
            &[live_del.clone(), cross_session_del],
            &task_1,
        )
        .await
        .unwrap_err();
        assert!(err.contains("belongs to session"), "{err}");
        assert_eq!(
            jobs.placed_in(&live_del.id).await,
            None,
            "failed batch must unplace earlier placements"
        );

        // Current-generation native delivery without SessionJobs still fails closed.
        let no_jobs_err = place_native_deliveries(
            None,
            Some(&session),
            Some(live_gen),
            std::slice::from_ref(&live_del),
            &task_2,
        )
        .await
        .unwrap_err();
        assert!(
            no_jobs_err.contains("without session jobs"),
            "{no_jobs_err}"
        );

        // Even after a terminal job is evicted past MAX_RETAINED_TERMINAL_JOBS,
        // `placed_in` still refuses placing that delivery in a second task.
        let placed = place_native_deliveries(
            Some(&jobs),
            Some(&session),
            Some(live_gen),
            std::slice::from_ref(&live_del),
            &task_1,
        )
        .await
        .expect("places live_del in task_1");
        assert_eq!(placed.len(), 1);
        for _ in 0..=molecule_host::jobs::MAX_RETAINED_TERMINAL_JOBS {
            let _ = insert_test_command(&jobs).await;
        }
        for _ in 0..50 {
            if jobs.get("job-1").await.is_none() {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
        assert!(
            jobs.get("job-1").await.is_none(),
            "job-1 should be evicted past MAX_RETAINED_TERMINAL_JOBS"
        );
        let evicted_dup = place_native_deliveries(
            Some(&jobs),
            Some(&session),
            Some(live_gen),
            std::slice::from_ref(&live_del),
            &task_2,
        )
        .await
        .unwrap_err();
        assert!(
            evicted_dup.contains("already placed in task"),
            "{evicted_dup}"
        );
    }
}
