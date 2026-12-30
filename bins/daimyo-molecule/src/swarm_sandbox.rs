//! Swarm sandbox (roadmap #17): the stock agent's `bash`, `read_file`,
//! `write_file`, `edit_file`, `glob` and `grep` act on the member's own
//! container of its swarm's swarm pod instead of the local `/work`.
//!
//! Each call is one `POST /v1/swarms/{id}/sandbox/calls` with the run's
//! Daimyo API grant (the member's workload token, renewed with the grants);
//! the server binds the container on first use, starts the pod when the
//! swarm has none, and runs the call confined to the member's work
//! directory. Git inside the container goes through the server's git proxy
//! with a per-command token scoped to the member's own grants.

use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use daimyo_exec::proto::{
    Describe, ExecOutcome, JobRunState, PROTOCOL_HEADER, PROTOCOL_VERSION, Reply, Request,
};
use molecule_host::hooks::{
    RemoteCallContext, RemoteExecOutcome, RemoteExecOutput, RemoteExecRequest, RemoteFsError,
    RemoteGrepMatch, RemoteJobReadReply, RemoteJobStartReply, RemoteJobStartRequest,
    RemoteJobState, RemoteWorkspace, RemoteWorkspaceInfo,
};
use reqwest::StatusCode;
use serde_json::Value;
use url::Url;

use crate::grants::GrantsCell;
use crate::metrics::RunnerMetrics;

/// Default cap while waiting on an unchanged `releasing` / container-reset 409.
const RESET_WAIT_FOR: Duration = Duration::from_secs(2 * 60);
/// Default cap while waiting for pod startup, queue placement, or replacement.
const PLACEMENT_WAIT_FOR: Duration = Duration::from_secs(5 * 60);
/// Default end-to-end foreground `exec` deadline when the caller does not
/// supply an explicit longer timeout.
const DEFAULT_FOREGROUND_DEADLINE: Duration = Duration::from_secs(10 * 60);
/// Added to a command's own timeout for the HTTP round trip.
const ROUND_TRIP: Duration = Duration::from_secs(60);
/// The timeout of a file operation's request.
const OP_TIMEOUT: Duration = Duration::from_secs(180);
/// How long a sync point may take: a large workspace is hashed and its
/// changes uploaded.
const SYNC_TIMEOUT: Duration = Duration::from_secs(900);

/// Why a swarm sandbox call stopped waiting and returned a typed error.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SandboxFailureKind {
    /// The session's slot is durably quarantined until pod retirement.
    Quarantined,
    /// An unchanged `releasing` / reset conflict exceeded its wait budget.
    ResetTimeout,
    /// Placement, pod startup, or slot queueing exceeded its wait budget.
    PlacementTimeout,
    /// A foreground command exceeded its end-to-end deadline.
    DeadlineExceeded,
}

/// Typed, retryable infrastructure error surfaced when a swarm sandbox call
/// hits a quarantine fence or bounded wait/execution deadline.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error("swarm sandbox: {detail}")]
pub struct SandboxCallError {
    /// Failure category for callers and telemetry.
    pub kind: SandboxFailureKind,
    /// Whether retrying the turn on a fresh placement may succeed.
    pub retryable: bool,
    /// HTTP status from the last server response, if any.
    pub status: Option<StatusCode>,
    /// Human-readable server or deadline detail.
    pub detail: String,
}

impl SandboxCallError {
    fn new(
        kind: SandboxFailureKind,
        status: Option<StatusCode>,
        detail: impl Into<String>,
    ) -> Self {
        Self {
            kind,
            retryable: true,
            status,
            detail: detail.into(),
        }
    }
}

#[derive(Clone, Copy, Debug)]
struct WaitPolicy {
    reset_wait: Duration,
    placement_wait: Duration,
    default_exec_deadline: Duration,
    min_retry_delay: Duration,
    max_retry_delay: Duration,
}

impl Default for WaitPolicy {
    fn default() -> Self {
        Self {
            reset_wait: RESET_WAIT_FOR,
            placement_wait: PLACEMENT_WAIT_FOR,
            default_exec_deadline: DEFAULT_FOREGROUND_DEADLINE,
            min_retry_delay: Duration::from_secs(1),
            max_retry_delay: Duration::from_secs(10),
        }
    }
}

fn is_quarantined_problem(status: StatusCode, detail: &str, problem: &Value) -> bool {
    problem["quarantined"] == true
        || (status == StatusCode::CONFLICT && detail.to_ascii_lowercase().contains("quarantined"))
}

fn is_releasing_or_reset_wait(status: StatusCode, detail: &str, problem: &Value) -> bool {
    if problem["state"].as_str() == Some("releasing") {
        return true;
    }
    if status != StatusCode::CONFLICT {
        return false;
    }
    let lower = detail.to_ascii_lowercase();
    lower.contains("workspace releasing")
        || lower.contains("being reset")
        || lower.contains("is releasing")
}

/// Where the calls go and with which token.
pub trait SandboxAuth: Send + Sync {
    /// The API base URL and bearer token to use now.
    fn endpoint(&self) -> anyhow::Result<(Url, String)>;
}

impl SandboxAuth for GrantsCell {
    fn endpoint(&self) -> anyhow::Result<(Url, String)> {
        let current = self.current();
        let (url, token) = current
            .daimyo_api()
            .ok_or_else(|| anyhow::anyhow!("the run holds no Daimyo API grant"))?;
        Ok((url.clone(), token.expose().to_owned()))
    }
}

/// A member's container in its swarm sandbox, as a molecule [`RemoteWorkspace`].
pub struct SwarmSandbox {
    auth: Arc<dyn SandboxAuth>,
    swarm: String,
    job_generation: Option<String>,
    info: RemoteWorkspaceInfo,
    client: reqwest::Client,
    // A fresh runner can inherit edits from a previous turn. A completed
    // scan only covers operations observed before that scan started.
    revision: AtomicU64,
    synced: AtomicU64,
    // Calls under way, those of background jobs included.
    running: AtomicUsize,
    // Set once any sandbox/calls request succeeds, waking the tunnel loop.
    pod_active: AtomicBool,
    pod_notify: tokio::sync::Notify,
    policy: WaitPolicy,
    metrics: Arc<RunnerMetrics>,
}

/// Counts a call for as long as it lives, also when it is dropped midway.
struct Running<'a>(&'a AtomicUsize);

impl<'a> Running<'a> {
    fn start(calls: &'a AtomicUsize) -> Self {
        calls.fetch_add(1, Ordering::AcqRel);
        Self(calls)
    }
}

impl Drop for Running<'_> {
    fn drop(&mut self) {
        self.0.fetch_sub(1, Ordering::AcqRel);
    }
}

/// The run's member container when the run is a swarm member session of a
/// role in the swarm's `sandbox`, else `None` (also when the server cannot say: the run then keeps
/// its local workspace).
pub async fn for_run(
    grants: Arc<GrantsCell>,
    job_generation: Option<String>,
    metrics: Arc<RunnerMetrics>,
) -> Option<Arc<SwarmSandbox>> {
    let swarm = grants.current().file.swarm.as_ref()?.id.to_string();
    match SwarmSandbox::probe(grants, swarm.clone()).await {
        Ok(member) => member.map(|sandbox| {
            Arc::new(
                sandbox
                    .with_job_generation(job_generation)
                    .with_metrics(metrics),
            )
        }),
        Err(error) => {
            tracing::warn!(%swarm, %error, "could not ask for the member's swarm sandbox");
            None
        }
    }
}

impl SwarmSandbox {
    /// Asks the server whether the member has a container in `swarm`.
    pub async fn probe(auth: Arc<dyn SandboxAuth>, swarm: String) -> anyhow::Result<Option<Self>> {
        let client = reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(10))
            .build()?;
        let (base, token) = auth.endpoint()?;
        let url = base.join(&format!("v1/swarms/{swarm}/sandbox/me"))?;
        let response = client
            .get(url)
            .bearer_auth(token)
            .header(PROTOCOL_HEADER, PROTOCOL_VERSION.to_string())
            .timeout(Duration::from_secs(30))
            .send()
            .await?;
        if !response.status().is_success() {
            let status = response.status();
            let body = response.text().await.unwrap_or_default();
            anyhow::bail!("sandbox/me answered {status}: {body}");
        }
        let describe: Describe = response.json().await?;
        if describe.protocol_version != 0 && describe.protocol_version != PROTOCOL_VERSION {
            anyhow::bail!(
                "sandbox protocol version mismatch: server speaks {}, runner speaks {PROTOCOL_VERSION}",
                describe.protocol_version
            );
        }
        if !describe.enabled {
            return Ok(None);
        }
        Ok(Some(Self {
            auth,
            swarm,
            job_generation: None,
            info: RemoteWorkspaceInfo {
                description: describe.description,
                commands: describe.commands,
            },
            client,
            revision: AtomicU64::new(1),
            synced: AtomicU64::new(0),
            running: AtomicUsize::new(0),
            pod_active: AtomicBool::new(false),
            pod_notify: tokio::sync::Notify::new(),
            policy: WaitPolicy::default(),
            metrics: Arc::new(RunnerMetrics::new()),
        }))
    }

    fn with_metrics(mut self, metrics: Arc<RunnerMetrics>) -> Self {
        self.metrics = metrics;
        self
    }

    #[cfg(test)]
    fn with_wait_policy(mut self, policy: WaitPolicy) -> Self {
        self.policy = policy;
        self
    }

    /// Sends one call, retrying while the pod starts, waits in queue, or the
    /// container is being reset. Bumps `self.revision` ONLY on HTTP 2xx so
    /// 503/409 queue refusals never trigger wasted `checkpoint()` syncs.
    ///
    /// A [`Request::ReadJob`] is also repeated when the request itself fails:
    /// it changes nothing, and the same cursor yields the same bytes, while
    /// giving up would stop a healthy job. Other calls are not, since they
    /// may have taken effect. Reads share the placement budget and the
    /// caller's deadline; once either is spent the error ends the command.
    async fn call(&self, req: &Request, timeout: Duration) -> anyhow::Result<Reply> {
        self.call_with_deadline(req, timeout, None).await
    }

    async fn call_with_deadline(
        &self,
        req: &Request,
        timeout: Duration,
        overall_deadline: Option<Instant>,
    ) -> anyhow::Result<Reply> {
        let _running = Running::start(&self.running);
        let started = Instant::now();
        let mut reset_since: Option<(String, Instant)> = None;
        let mut transport_failures = 0u32;
        loop {
            let attempt_timeout = match overall_deadline {
                Some(deadline) => {
                    let remaining = deadline.saturating_duration_since(Instant::now());
                    if remaining.is_zero() {
                        return Err(SandboxCallError::new(
                            SandboxFailureKind::DeadlineExceeded,
                            None,
                            "foreground command exceeded its deadline before dispatch",
                        )
                        .into());
                    }
                    timeout.min(remaining)
                }
                None => timeout,
            };
            let (base, token) = self.auth.endpoint()?;
            let url = base.join(&format!("v1/swarms/{}/sandbox/calls", self.swarm))?;
            let response = match self
                .client
                .post(url)
                .bearer_auth(token)
                .header(PROTOCOL_HEADER, PROTOCOL_VERSION.to_string())
                .timeout(attempt_timeout)
                .json(req)
                .send()
                .await
            {
                Ok(resp) => resp,
                Err(err)
                    if err.is_timeout()
                        && overall_deadline.is_some_and(|deadline| Instant::now() >= deadline) =>
                {
                    return Err(SandboxCallError::new(
                        SandboxFailureKind::DeadlineExceeded,
                        None,
                        format!("foreground command exceeded its deadline: {err}"),
                    )
                    .into());
                }
                Err(err) => {
                    self.wait_to_read_again(
                        req,
                        err,
                        started,
                        overall_deadline,
                        &mut transport_failures,
                    )
                    .await?;
                    continue;
                }
            };
            let status = response.status();
            if status.is_success() {
                if !self.pod_active.swap(true, Ordering::AcqRel) {
                    self.pod_notify.notify_waiters();
                }
                if matches!(
                    req,
                    Request::Write { .. }
                        | Request::Exec {
                            read_only: false,
                            ..
                        }
                        | Request::Start {
                            read_only: false,
                            ..
                        }
                ) {
                    self.revision.fetch_add(1, Ordering::Release);
                }
                match response.bytes().await {
                    Ok(body) => return Ok(serde_json::from_slice(&body)?),
                    Err(err) => {
                        self.wait_to_read_again(
                            req,
                            err,
                            started,
                            overall_deadline,
                            &mut transport_failures,
                        )
                        .await?;
                        continue;
                    }
                }
            }
            let problem: Value = response.json().await.unwrap_or(Value::Null);
            let detail = problem["detail"]
                .as_str()
                .or(problem["title"].as_str())
                .unwrap_or("no detail")
                .to_owned();
            if is_quarantined_problem(status, &detail, &problem) {
                return Err(SandboxCallError::new(
                    SandboxFailureKind::Quarantined,
                    Some(status),
                    format!("{detail} ({status})"),
                )
                .into());
            }
            let retry_after = problem["retry_after"].as_u64();
            let queued = problem["queued"] == true;
            let transient = queued
                || status == StatusCode::SERVICE_UNAVAILABLE
                || (status == StatusCode::CONFLICT && retry_after.is_some_and(|after| after <= 10));
            let Some(after) = retry_after.filter(|_| transient) else {
                anyhow::bail!("swarm sandbox: {detail} ({status})");
            };
            let now = Instant::now();
            let mut wait_kind = SandboxFailureKind::PlacementTimeout;
            let mut remaining = self
                .policy
                .placement_wait
                .saturating_sub(now.saturating_duration_since(started));
            if is_releasing_or_reset_wait(status, &detail, &problem) {
                let reset_started = match &reset_since {
                    Some((prev, since)) if prev == &detail => *since,
                    _ => {
                        reset_since = Some((detail.clone(), now));
                        now
                    }
                };
                let reset_remaining = self
                    .policy
                    .reset_wait
                    .saturating_sub(now.saturating_duration_since(reset_started));
                if reset_remaining <= remaining {
                    wait_kind = SandboxFailureKind::ResetTimeout;
                    remaining = reset_remaining;
                }
            } else {
                reset_since = None;
            }
            if let Some(deadline) = overall_deadline {
                let deadline_remaining = deadline.saturating_duration_since(now);
                if deadline_remaining <= remaining {
                    wait_kind = SandboxFailureKind::DeadlineExceeded;
                    remaining = deadline_remaining;
                }
            }
            if remaining.is_zero() {
                let msg = match wait_kind {
                    SandboxFailureKind::ResetTimeout => format!(
                        "timed out after {:?} waiting on unchanged releasing/reset state: {detail} ({status})",
                        self.policy.reset_wait
                    ),
                    SandboxFailureKind::PlacementTimeout => format!(
                        "timed out after {:?} waiting for sandbox placement: {detail} ({status})",
                        self.policy.placement_wait
                    ),
                    SandboxFailureKind::DeadlineExceeded => format!(
                        "foreground command exceeded its deadline while waiting: {detail} ({status})"
                    ),
                    SandboxFailureKind::Quarantined => format!("{detail} ({status})"),
                };
                return Err(SandboxCallError::new(wait_kind, Some(status), msg).into());
            }
            let delay = Duration::from_secs(after)
                .clamp(self.policy.min_retry_delay, self.policy.max_retry_delay)
                .min(remaining);
            if status == StatusCode::SERVICE_UNAVAILABLE {
                self.note_read_retry(req, "unavailable", &detail);
            }
            tokio::time::sleep(delay).await;
        }
    }

    /// Waits before a job read whose request failed is sent again, or hands
    /// `error` back when `req` is no job read or its time is spent.
    async fn wait_to_read_again(
        &self,
        req: &Request,
        error: reqwest::Error,
        started: Instant,
        overall_deadline: Option<Instant>,
        failures: &mut u32,
    ) -> anyhow::Result<()> {
        let now = Instant::now();
        let mut remaining = self
            .policy
            .placement_wait
            .saturating_sub(now.saturating_duration_since(started));
        if let Some(deadline) = overall_deadline {
            remaining = remaining.min(deadline.saturating_duration_since(now));
        }
        if !matches!(req, Request::ReadJob { .. }) || remaining.is_zero() {
            return Err(error.into());
        }
        let delay = self
            .policy
            .min_retry_delay
            .saturating_mul(1 << (*failures).min(10))
            .min(self.policy.max_retry_delay)
            .min(remaining);
        *failures += 1;
        self.note_read_retry(req, "transport", &error.to_string());
        tokio::time::sleep(delay).await;
        Ok(())
    }

    /// Makes a repeated job read visible: each one is a fault underneath
    /// that the retry would otherwise hide.
    fn note_read_retry(&self, req: &Request, reason: &str, error: &str) {
        let Request::ReadJob { id, cursor, .. } = req else {
            return;
        };
        self.metrics
            .sandbox_read_retries_total
            .with_label_values(&[reason])
            .inc();
        tracing::warn!(
            swarm = %self.swarm,
            job = %id,
            cursor,
            reason,
            error,
            "reading a sandbox job failed; asking again from the same cursor"
        );
    }

    /// A sync point: the server commits what changed in the member's
    /// writable workspace mounts in its container. Returns how many did.
    pub async fn sync(&self) -> anyhow::Result<u64> {
        self.sync_with_timeout(SYNC_TIMEOUT, false).await
    }

    /// The sync point at the end of a turn. Unless a background job still
    /// runs a command, it also lets the server give the container to somebody
    /// who waits; the next call gets it, or a fresh one with the same files.
    pub async fn end_turn(&self) -> anyhow::Result<u64> {
        let idle = self.running.load(Ordering::Acquire) == 0;
        self.sync_with_timeout(SYNC_TIMEOUT, idle).await
    }

    /// Bound the time a guest waits for a checkpoint. A timeout, failure
    /// or cancellation leaves the revision dirty for the next boundary.
    pub async fn checkpoint(&self) -> anyhow::Result<()> {
        let revision = self.revision.load(Ordering::Acquire);
        if revision != self.synced.load(Ordering::Acquire) {
            self.sync_with_timeout(Duration::from_secs(20), false)
                .await?;
            self.synced.store(revision, Ordering::Release);
        }
        Ok(())
    }

    async fn sync_with_timeout(&self, timeout: Duration, park: bool) -> anyhow::Result<u64> {
        let (base, token) = self.auth.endpoint()?;
        let mut url = base.join(&format!("v1/swarms/{}/sandbox/sync", self.swarm))?;
        if park {
            url.set_query(Some("park=true"));
        }
        let mut request = self.client.post(url).bearer_auth(token).timeout(timeout);
        // The server's request span then belongs to the turn that waits for it.
        if let Some(parent) = daimyo_telemetry::traceparent_of(&tracing::Span::current()) {
            request = request.header("traceparent", parent);
        }
        let response = request.send().await?;
        let status = response.status();
        if !status.is_success() {
            let body = response.text().await.unwrap_or_default();
            anyhow::bail!("sandbox/sync answered {status}: {body}");
        }
        let body: Value = response.json().await?;
        body["committed"]
            .as_u64()
            .ok_or_else(|| anyhow::anyhow!("sandbox/sync returned no commit count"))
    }

    /// Runs outbound `daimyo-sidecar tunnel` leases inside the swarm pod for
    /// every `IssuedGrant::Tunnel` held by `grants` once the pod is active.
    /// Reconciles automatically when grants rotate and cancels cleanly on
    /// `cancel`.
    pub fn spawn_tunnel(
        self: &Arc<Self>,
        grants: Arc<GrantsCell>,
        cancel: tokio_util::sync::CancellationToken,
    ) -> tokio::task::JoinHandle<()> {
        let this = Arc::clone(self);
        tokio::spawn(async move {
            #[derive(Clone, Debug, PartialEq, Eq)]
            struct TunnelSpec {
                name: String,
                url: String,
                token: String,
                ports: Option<Vec<u16>>,
            }

            let wait_for_pod = async {
                loop {
                    let notified = this.pod_notify.notified();
                    if this.pod_active.load(Ordering::Acquire) {
                        return;
                    }
                    notified.await;
                }
            };
            tokio::select! {
                () = cancel.cancelled() => return,
                () = wait_for_pod => {}
            }

            let mut active: Vec<TunnelSpec> = Vec::new();
            let mut active_cancel = tokio_util::sync::CancellationToken::new();
            let mut tasks: Vec<tokio::task::JoinHandle<()>> = Vec::new();
            let mut tick = tokio::time::interval(Duration::from_secs(2));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);

            loop {
                let desired: Vec<TunnelSpec> = grants
                    .current()
                    .file
                    .grants
                    .iter()
                    .filter_map(|grant| match grant {
                        daimyo_types::grants::IssuedGrant::Tunnel {
                            name,
                            upstream,
                            token,
                            ports,
                        } => Some(TunnelSpec {
                            name: name.clone(),
                            url: upstream.to_string(),
                            token: token.expose().to_owned(),
                            ports: ports.clone(),
                        }),
                        _ => None,
                    })
                    .collect();
                if desired != active {
                    active_cancel.cancel();
                    for task in tasks.drain(..) {
                        task.abort();
                    }
                    active_cancel = cancel.child_token();
                    for spec in &desired {
                        let auth = Arc::clone(&this.auth);
                        let client = this.client.clone();
                        let swarm = this.swarm.clone();
                        let spec = spec.clone();
                        let child_cancel = active_cancel.clone();
                        tasks.push(tokio::spawn(async move {
                            while !child_cancel.is_cancelled() {
                                let delay = match auth.endpoint() {
                                    Ok((base, api_token)) => match base
                                        .join(&format!("v1/swarms/{swarm}/sandbox/tunnel"))
                                    {
                                        Ok(url) => {
                                            let body = serde_json::json!({
                                                "name": spec.name,
                                                "url": spec.url,
                                                "token": spec.token,
                                                "ports": spec.ports,
                                            });
                                            match client
                                                .post(url)
                                                .bearer_auth(api_token)
                                                .json(&body)
                                                .send()
                                                .await
                                            {
                                                Ok(mut resp) if resp.status().is_success() => {
                                                    loop {
                                                        tokio::select! {
                                                            () = child_cancel.cancelled() => return,
                                                            chunk = resp.chunk() => match chunk {
                                                                Ok(Some(_)) => {}
                                                                Ok(None) | Err(_) => break,
                                                            }
                                                        }
                                                    }
                                                    Duration::from_secs(2)
                                                }
                                                Ok(resp) => {
                                                    let status = resp.status();
                                                    let problem: Value =
                                                        resp.json().await.unwrap_or(Value::Null);
                                                    let retry_after = problem["retry_after"]
                                                        .as_u64()
                                                        .unwrap_or(10)
                                                        .clamp(2, 30);
                                                    tracing::debug!(
                                                        grant = %spec.name,
                                                        %swarm,
                                                        %status,
                                                        retry_after,
                                                        "swarm sandbox tunnel unavailable"
                                                    );
                                                    Duration::from_secs(retry_after)
                                                }
                                                Err(error) => {
                                                    tracing::debug!(
                                                        grant = %spec.name,
                                                        %swarm,
                                                        %error,
                                                        "swarm sandbox tunnel request failed"
                                                    );
                                                    Duration::from_secs(10)
                                                }
                                            }
                                        }
                                        Err(_) => Duration::from_secs(30),
                                    },
                                    Err(_) => Duration::from_secs(10),
                                };
                                tokio::select! {
                                    () = child_cancel.cancelled() => return,
                                    () = tokio::time::sleep(delay) => {}
                                }
                            }
                        }));
                    }
                    active = desired;
                }
                tokio::select! {
                    () = cancel.cancelled() => break,
                    _ = tick.tick() => {}
                }
            }
            active_cancel.cancel();
            for task in tasks {
                task.abort();
            }
        })
    }

    async fn start_job_with_deadline(
        &self,
        _ctx: &RemoteCallContext,
        req: RemoteJobStartRequest,
        overall_deadline: Option<Instant>,
    ) -> anyhow::Result<RemoteJobStartReply> {
        let id = scoped_remote_job_id(self.job_generation.as_deref(), &req.id, req.background);
        let call = Request::Start {
            id,
            command: req.command,
            cwd: req.cwd,
            env: req.env,
            stdin: req.stdin,
            timeout_ms: u64::try_from(req.timeout.as_millis()).unwrap_or(u64::MAX),
            read_only: req.read_only,
            background: req.background,
            tool_call_id: req.tool_call_id,
            label: req.label,
        };
        match self
            .call_with_deadline(&call, req.timeout + ROUND_TRIP, overall_deadline)
            .await?
        {
            Reply::JobStarted {
                id,
                state,
                queue_ms,
                restore_ms,
                timeout_clamped,
                effective_timeout_ms,
            } => Ok(RemoteJobStartReply {
                id,
                state: map_job_state(state),
                queue_ms,
                restore_ms,
                timeout_clamped,
                effective_timeout_ms,
            }),
            Reply::Failed { message } => anyhow::bail!("swarm sandbox: {message}"),
            other => anyhow::bail!(unexpected(&other)),
        }
    }

    async fn read_job_with_deadline(
        &self,
        _ctx: &RemoteCallContext,
        id: &str,
        cursor: u64,
        wait: Duration,
        max_bytes: usize,
        overall_deadline: Option<Instant>,
    ) -> anyhow::Result<RemoteJobReadReply> {
        let wait_ms = u64::try_from(wait.as_millis())
            .unwrap_or(30_000)
            .min(30_000);
        let call = Request::ReadJob {
            id: id.to_owned(),
            cursor,
            wait_ms,
            max_bytes: u64::try_from(max_bytes).unwrap_or(64 * 1024),
        };
        match self
            .call_with_deadline(
                &call,
                Duration::from_millis(wait_ms) + ROUND_TRIP,
                overall_deadline,
            )
            .await?
        {
            Reply::JobChunk {
                id,
                bytes,
                next_cursor,
                state,
                outcome,
                exec_ms,
                dropped_bytes,
            } => Ok(RemoteJobReadReply {
                id,
                bytes,
                next_cursor,
                state: map_job_state(state),
                outcome: outcome.map(map_exec_outcome),
                exec_ms,
                dropped_bytes,
            }),
            Reply::NotFound => anyhow::bail!("remote job {id:?} not found"),
            Reply::Failed { message } => anyhow::bail!("swarm sandbox: {message}"),
            other => anyhow::bail!(unexpected(&other)),
        }
    }

    /// Scopes background job ids by the runner generation so a restarted
    /// generation allocating `job-1` never aliases an earlier generation's
    /// `daimyo-exec` directory or `session_jobs` row (`generation = "engine"`).
    pub fn with_job_generation(mut self, generation: Option<String>) -> Self {
        self.job_generation = generation.filter(|g| !g.is_empty());
        self
    }

    fn foreground_deadline(&self, requested_timeout: Duration) -> Instant {
        let budget = if requested_timeout > self.policy.default_exec_deadline {
            requested_timeout.saturating_add(self.policy.placement_wait)
        } else {
            self.policy.default_exec_deadline
        };
        Instant::now() + budget
    }

    async fn fs_call(&self, req: Request) -> Result<Reply, RemoteFsError> {
        match self.call(&req, OP_TIMEOUT).await {
            Ok(Reply::NotFound) => Err(RemoteFsError::NotFound),
            Ok(Reply::Conflict) => Err(RemoteFsError::Conflict),
            Ok(Reply::TooLarge { size }) => Err(RemoteFsError::TooLarge(size)),
            Ok(Reply::Failed { message }) => Err(RemoteFsError::Failed(message)),
            Ok(reply) => Ok(reply),
            Err(error) => Err(RemoteFsError::Failed(error.to_string())),
        }
    }
}

fn map_exec_outcome(outcome: ExecOutcome) -> RemoteExecOutcome {
    match outcome {
        ExecOutcome::Exited(code) => RemoteExecOutcome::Exited(code),
        ExecOutcome::Signaled(sig) => RemoteExecOutcome::Signaled(sig),
        ExecOutcome::TimedOut => RemoteExecOutcome::TimedOut,
        ExecOutcome::NotStarted(reason) => RemoteExecOutcome::NotStarted(reason),
        ExecOutcome::Lost(reason) => RemoteExecOutcome::Lost(reason),
    }
}

fn map_job_state(state: JobRunState) -> RemoteJobState {
    match state {
        JobRunState::Running => RemoteJobState::Running,
        JobRunState::Stopping => RemoteJobState::Stopping,
        JobRunState::Finished => RemoteJobState::Finished,
    }
}

/// Stops a foreground remote job unless its end was read: when the awaiting
/// future is dropped (also while a failed read waits to be repeated), and when
/// `exec` gives up on it. Nobody learns the job's id then, so a job left
/// running would only compete with the command that replaces it. A read that
/// fails and is repeated never gets here.
struct ForegroundCancelGuard {
    auth: Arc<dyn SandboxAuth>,
    client: reqwest::Client,
    swarm: String,
    job_id: String,
    finished: bool,
}

impl Drop for ForegroundCancelGuard {
    fn drop(&mut self) {
        if self.finished {
            return;
        }
        let auth = Arc::clone(&self.auth);
        let client = self.client.clone();
        let swarm = self.swarm.clone();
        let id = self.job_id.clone();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                if let Ok((base, token)) = auth.endpoint()
                    && let Ok(url) = base.join(&format!("v1/swarms/{swarm}/sandbox/calls"))
                {
                    let _ = client
                        .post(url)
                        .bearer_auth(token)
                        .header(PROTOCOL_HEADER, PROTOCOL_VERSION.to_string())
                        .timeout(Duration::from_secs(15))
                        .json(&Request::StopJob { id })
                        .send()
                        .await;
                }
            });
        }
    }
}

fn unexpected(reply: &Reply) -> String {
    format!("swarm sandbox answered an unexpected {reply:?}")
}

fn scoped_remote_job_id(generation: Option<&str>, req_id: &str, background: bool) -> String {
    if !background {
        return req_id.to_owned();
    }
    if let Some(generation) = generation
        && !generation.is_empty()
        && !req_id.starts_with(&format!("{generation}-"))
    {
        let candidate = format!("{generation}-{req_id}");
        if daimyo_exec::proto::validate_job_id(&candidate).is_ok() {
            return candidate;
        }
    }
    req_id.to_owned()
}

#[async_trait]
impl RemoteWorkspace for SwarmSandbox {
    async fn describe(&self) -> anyhow::Result<RemoteWorkspaceInfo> {
        Ok(self.info.clone())
    }

    async fn exec(
        &self,
        ctx: &RemoteCallContext,
        req: RemoteExecRequest,
    ) -> anyhow::Result<RemoteExecOutput> {
        // Foreground `bash` = `start` + `readJob` until done, with cancel-on-drop `stopJob`.
        // One end-to-end deadline bounds placement, start, and polling combined.
        let deadline = self.foreground_deadline(req.timeout);
        let job_id = format!("fg-{}", ulid::Ulid::generate());
        let started = self
            .start_job_with_deadline(
                ctx,
                RemoteJobStartRequest {
                    id: job_id.clone(),
                    command: req.command,
                    cwd: req.cwd,
                    env: req.env,
                    stdin: req.stdin,
                    timeout: req.timeout,
                    read_only: req.read_only,
                    background: false,
                    tool_call_id: ctx.tool_call_id.clone(),
                    label: String::new(),
                },
                Some(deadline),
            )
            .await?;
        let mut guard = ForegroundCancelGuard {
            auth: Arc::clone(&self.auth),
            client: self.client.clone(),
            swarm: self.swarm.clone(),
            job_id: started.id.clone(),
            finished: false,
        };
        let mut cursor = 0u64;
        let mut output = Vec::new();
        let mut dropped = 0u64;
        let (outcome, exec_ms) = loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(SandboxCallError::new(
                    SandboxFailureKind::DeadlineExceeded,
                    None,
                    format!(
                        "foreground command {} exceeded its end-to-end deadline while polling",
                        started.id
                    ),
                )
                .into());
            }
            let chunk = self
                .read_job_with_deadline(
                    ctx,
                    &started.id,
                    cursor,
                    Duration::from_secs(15).min(remaining),
                    req.max_output_bytes.min(1024 * 1024),
                    Some(deadline),
                )
                .await?;
            cursor = chunk.next_cursor;
            dropped = dropped.max(chunk.dropped_bytes);
            daimyo_exec::proto::push_tail_capped(
                &mut output,
                &chunk.bytes,
                req.max_output_bytes,
                &mut dropped,
            );
            if chunk.state == RemoteJobState::Finished {
                break (
                    chunk.outcome.unwrap_or_else(|| {
                        RemoteExecOutcome::Lost("remote job finished without an outcome".to_owned())
                    }),
                    chunk.exec_ms,
                );
            }
        };
        guard.finished = true;
        Ok(RemoteExecOutput {
            outcome,
            stdout: output,
            stderr: Vec::new(),
            stdout_dropped_bytes: dropped,
            stderr_dropped_bytes: 0,
            queue_ms: started.queue_ms,
            restore_ms: started.restore_ms,
            exec_ms,
            timeout_clamped: started.timeout_clamped,
            effective_timeout_ms: started.effective_timeout_ms,
        })
    }

    async fn start_job(
        &self,
        ctx: &RemoteCallContext,
        req: RemoteJobStartRequest,
    ) -> anyhow::Result<RemoteJobStartReply> {
        self.start_job_with_deadline(ctx, req, None).await
    }

    async fn read_job(
        &self,
        ctx: &RemoteCallContext,
        id: &str,
        cursor: u64,
        wait: Duration,
        max_bytes: usize,
    ) -> anyhow::Result<RemoteJobReadReply> {
        self.read_job_with_deadline(ctx, id, cursor, wait, max_bytes, None)
            .await
    }

    async fn stop_job(
        &self,
        _ctx: &RemoteCallContext,
        id: &str,
    ) -> anyhow::Result<RemoteJobReadReply> {
        let call = Request::StopJob { id: id.to_owned() };
        match self.call(&call, OP_TIMEOUT).await? {
            Reply::JobStopped { id, state, outcome } => Ok(RemoteJobReadReply {
                id,
                bytes: Vec::new(),
                next_cursor: 0,
                state: map_job_state(state),
                outcome: outcome.map(map_exec_outcome),
                exec_ms: 0,
                dropped_bytes: 0,
            }),
            Reply::NotFound => anyhow::bail!("remote job {id:?} not found"),
            Reply::Failed { message } => anyhow::bail!("swarm sandbox: {message}"),
            other => anyhow::bail!(unexpected(&other)),
        }
    }

    async fn read_file(
        &self,
        _ctx: &RemoteCallContext,
        path: &str,
        max_bytes: u64,
    ) -> Result<Vec<u8>, RemoteFsError> {
        match self
            .fs_call(Request::Read {
                path: path.to_owned(),
                max_bytes,
            })
            .await?
        {
            Reply::Content { content } => Ok(content),
            other => Err(RemoteFsError::Failed(unexpected(&other))),
        }
    }

    async fn write_file(
        &self,
        _ctx: &RemoteCallContext,
        path: &str,
        content: Vec<u8>,
        expect: Option<Vec<u8>>,
    ) -> Result<(), RemoteFsError> {
        match self
            .fs_call(Request::Write {
                path: path.to_owned(),
                content,
                expect,
            })
            .await?
        {
            Reply::Written => Ok(()),
            other => Err(RemoteFsError::Failed(unexpected(&other))),
        }
    }

    async fn glob(&self, _ctx: &RemoteCallContext, pattern: &str) -> anyhow::Result<Vec<String>> {
        match self
            .fs_call(Request::Glob {
                pattern: pattern.to_owned(),
            })
            .await?
        {
            Reply::Paths { paths, .. } => Ok(paths),
            other => anyhow::bail!(unexpected(&other)),
        }
    }

    async fn grep(
        &self,
        _ctx: &RemoteCallContext,
        pattern: &str,
        path: &str,
        max_matches: usize,
    ) -> anyhow::Result<Vec<RemoteGrepMatch>> {
        match self
            .fs_call(Request::Grep {
                pattern: pattern.to_owned(),
                path: path.to_owned(),
                max_matches: u64::try_from(max_matches).unwrap_or(u64::MAX),
            })
            .await
        {
            Ok(Reply::Matches { matches }) => Ok(matches
                .into_iter()
                .map(|m| RemoteGrepMatch {
                    path: m.path,
                    line: m.line,
                    text: m.text,
                })
                .collect()),
            Ok(other) => anyhow::bail!(unexpected(&other)),
            Err(RemoteFsError::NotFound) => anyhow::bail!("{path:?} does not exist"),
            Err(error) => Err(error.into()),
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use std::collections::BTreeMap;
    use std::sync::Mutex;
    use std::sync::atomic::{AtomicUsize, Ordering};

    use axum::extract::{Path, State};
    use axum::http::HeaderMap;
    use axum::response::{IntoResponse, Response};
    use axum::routing::{get, post};
    use axum::{Json, Router};
    use daimyo_exec::proto::GrepMatch;
    use serde_json::json;

    use super::*;

    const SWARM: &str = "01JA0EXK2CHVARG90P8QW3S7D5";

    type FakeJob = (Vec<u8>, JobRunState, Option<ExecOutcome>);

    /// A fake swarm sandbox server: files in memory, `exec` echoes its request,
    /// the first call answers 503 (the pod is starting).
    #[derive(Default)]
    struct Fake {
        files: Mutex<BTreeMap<String, Vec<u8>>>,
        jobs: Mutex<BTreeMap<String, FakeJob>>,
        calls: AtomicUsize,
        seen: Mutex<Vec<Value>>,
        enabled: bool,
        protocol_version: Option<u32>,
        syncs: AtomicUsize,
        parks: AtomicUsize,
        queued_calls: usize,
        fail_sync_once: bool,
        block_sync: Option<Arc<tokio::sync::Notify>>,
        sync_traceparents: Mutex<Vec<Option<String>>>,
    }

    struct Auth(Url);

    impl SandboxAuth for Auth {
        fn endpoint(&self) -> anyhow::Result<(Url, String)> {
            Ok((self.0.clone(), "member-token".to_owned()))
        }
    }

    fn authorized(headers: &HeaderMap) -> bool {
        headers
            .get("authorization")
            .is_some_and(|v| v == "Bearer member-token")
    }

    async fn me(
        State(fake): State<Arc<Fake>>,
        Path(swarm): Path<String>,
        headers: HeaderMap,
    ) -> Response {
        assert!(authorized(&headers));
        assert_eq!(swarm, SWARM);
        assert_eq!(
            headers.get(PROTOCOL_HEADER).and_then(|v| v.to_str().ok()),
            Some(PROTOCOL_VERSION.to_string().as_str())
        );
        Json(Describe {
            enabled: fake.enabled,
            protocol_version: fake.protocol_version.unwrap_or(PROTOCOL_VERSION),
            description: "a container".into(),
            commands: vec!["cargo".into()],
        })
        .into_response()
    }

    async fn calls(
        State(fake): State<Arc<Fake>>,
        headers: HeaderMap,
        Json(body): Json<Value>,
    ) -> Response {
        assert!(authorized(&headers));
        let call = fake.calls.fetch_add(1, Ordering::SeqCst);
        if call > 0 && call <= fake.queued_calls {
            return (
                StatusCode::CONFLICT,
                Json(json!({"detail": "you are in line", "retry_after": 1, "queued": true})),
            )
                .into_response();
        }
        if call == 0 {
            return (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(json!({"title": "Unavailable", "detail": "the pod is starting", "retry_after": 1})),
            )
                .into_response();
        }
        fake.seen.lock().unwrap().push(body.clone());
        let req: Request = serde_json::from_value(body).unwrap();
        let mut files = fake.files.lock().unwrap();
        let reply = match req {
            Request::Exec {
                command,
                timeout_ms,
                ..
            } if command == "full" => {
                let _ = timeout_ms;
                return (
                    StatusCode::CONFLICT,
                    Json(json!({"detail": "all 2 member containers are held", "retry_after": 30})),
                )
                    .into_response();
            }
            Request::Exec {
                command,
                stdin,
                timeout_ms,
                ..
            } => Reply::Exec {
                outcome: if timeout_ms == 1 {
                    ExecOutcome::TimedOut
                } else {
                    ExecOutcome::Exited(3)
                },
                exit_code: if timeout_ms == 1 { None } else { Some(3) },
                stdout: [command.as_bytes(), &stdin].concat(),
                stderr: b"warn".to_vec(),
                truncated: false,
                stdout_dropped_bytes: 0,
                stderr_dropped_bytes: 0,
                timed_out: timeout_ms == 1,
                queue_ms: 0,
                restore_ms: 0,
                exec_ms: 1,
                timeout_clamped: false,
                effective_timeout_ms: Some(timeout_ms),
            },
            Request::Start {
                id,
                command,
                stdin,
                timeout_ms,
                ..
            } if command == "full" => {
                let _ = (id, stdin, timeout_ms);
                return (
                    StatusCode::CONFLICT,
                    Json(json!({"detail": "all 2 member containers are held", "retry_after": 30})),
                )
                    .into_response();
            }
            Request::Start {
                id,
                command,
                stdin,
                timeout_ms,
                ..
            } => {
                let mut jobs = fake.jobs.lock().unwrap();
                jobs.entry(id.clone()).or_insert_with(|| {
                    let (state, outcome) = if timeout_ms == 1 {
                        (JobRunState::Finished, Some(ExecOutcome::TimedOut))
                    } else if command == "oom" {
                        (JobRunState::Finished, Some(ExecOutcome::Signaled(9)))
                    } else {
                        (JobRunState::Finished, Some(ExecOutcome::Exited(3)))
                    };
                    ([command.as_bytes(), &stdin].concat(), state, outcome)
                });
                Reply::JobStarted {
                    id,
                    state: JobRunState::Running,
                    queue_ms: 7,
                    restore_ms: 3,
                    timeout_clamped: false,
                    effective_timeout_ms: Some(timeout_ms),
                }
            }
            Request::ReadJob {
                id,
                cursor,
                max_bytes,
                ..
            } => {
                let jobs = fake.jobs.lock().unwrap();
                match jobs.get(&id) {
                    None => Reply::NotFound,
                    Some((log, state, outcome)) => {
                        let start = (cursor as usize).min(log.len());
                        let end = start.saturating_add(max_bytes as usize).min(log.len());
                        Reply::JobChunk {
                            id,
                            bytes: log[start..end].to_vec(),
                            next_cursor: end as u64,
                            state: *state,
                            outcome: outcome.clone(),
                            exec_ms: 11,
                            dropped_bytes: 0,
                        }
                    }
                }
            }
            Request::StopJob { id } => {
                let mut jobs = fake.jobs.lock().unwrap();
                match jobs.get_mut(&id) {
                    None => Reply::NotFound,
                    Some((_, state, outcome)) => {
                        *state = JobRunState::Finished;
                        *outcome = Some(ExecOutcome::Signaled(9));
                        Reply::JobStopped {
                            id,
                            state: *state,
                            outcome: outcome.clone(),
                        }
                    }
                }
            }
            Request::Read { path, max_bytes } => match files.get(&path) {
                None => Reply::NotFound,
                Some(c) if c.len() as u64 > max_bytes => Reply::TooLarge {
                    size: c.len() as u64,
                },
                Some(c) => Reply::Content { content: c.clone() },
            },
            Request::Write {
                path,
                content,
                expect,
            } => match (expect, files.get(&path)) {
                (Some(expect), Some(current)) if &expect != current => Reply::Conflict,
                (Some(_), None) => Reply::Conflict,
                _ => {
                    files.insert(path, content);
                    Reply::Written
                }
            },
            Request::Glob { .. } => Reply::Paths {
                paths: files.keys().cloned().collect(),
                truncated: false,
            },
            Request::Grep { pattern, path, .. } => {
                if path == "missing" {
                    Reply::NotFound
                } else {
                    Reply::Matches {
                        matches: files
                            .iter()
                            .filter(|(_, c)| String::from_utf8_lossy(c).contains(&pattern))
                            .map(|(p, c)| GrepMatch {
                                path: p.clone(),
                                line: 1,
                                text: String::from_utf8_lossy(c).into_owned(),
                            })
                            .collect(),
                    }
                }
            }
        };
        Json(reply).into_response()
    }

    async fn sync(
        State(fake): State<Arc<Fake>>,
        uri: axum::http::Uri,
        headers: HeaderMap,
    ) -> Response {
        assert!(authorized(&headers));
        if uri.query() == Some("park=true") {
            fake.parks.fetch_add(1, Ordering::SeqCst);
        }
        fake.sync_traceparents.lock().unwrap().push(
            headers
                .get("traceparent")
                .map(|v| v.to_str().unwrap().to_owned()),
        );
        let n = fake.syncs.fetch_add(1, Ordering::SeqCst);
        if let Some(started) = &fake.block_sync {
            started.notify_one();
            return std::future::pending().await;
        }
        if n == 0 && fake.fail_sync_once {
            return axum::http::StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
        Json(json!({"committed": n + 1})).into_response()
    }

    async fn serve(fake: Arc<Fake>) -> Url {
        let app = Router::new()
            .route("/v1/swarms/{id}/sandbox/me", get(me))
            .route("/v1/swarms/{id}/sandbox/calls", post(calls))
            .route("/v1/swarms/{id}/sandbox/sync", post(sync))
            .with_state(fake);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.ok() });
        url
    }

    fn ctx() -> RemoteCallContext {
        RemoteCallContext {
            tool_call_id: "call-1".into(),
            agent_path: "root".into(),
            job: None,
        }
    }

    #[tokio::test]
    async fn a_member_without_a_container_keeps_its_local_workspace() {
        let url = serve(Arc::new(Fake::default())).await;
        let member = SwarmSandbox::probe(Arc::new(Auth(url)), SWARM.into())
            .await
            .unwrap();
        assert!(member.is_none());
    }

    pub(crate) async fn blocked_workspace() -> (SwarmSandbox, Arc<tokio::sync::Notify>) {
        let started = Arc::new(tokio::sync::Notify::new());
        let fake = Arc::new(Fake {
            enabled: true,
            block_sync: Some(started.clone()),
            ..Fake::default()
        });
        let member = SwarmSandbox::probe(Arc::new(Auth(serve(fake).await)), SWARM.into())
            .await
            .unwrap()
            .unwrap();
        (member, started)
    }

    pub(crate) async fn flaky_workspace() -> (SwarmSandbox, impl Fn() -> usize) {
        let fake = Arc::new(Fake {
            enabled: true,
            fail_sync_once: true,
            ..Fake::default()
        });
        let member = SwarmSandbox::probe(Arc::new(Auth(serve(fake.clone()).await)), SWARM.into())
            .await
            .unwrap()
            .unwrap();
        (member, move || fake.syncs.load(Ordering::SeqCst))
    }

    /// Every kind of sync names the span that waits for it as the parent of
    /// the server's span; without an exporter there is none to name.
    #[tokio::test]
    async fn a_sync_carries_the_trace_of_the_turn_waiting_for_it() {
        use tracing::Instrument as _;
        use tracing::instrument::WithSubscriber as _;

        let fake = Arc::new(Fake {
            enabled: true,
            ..Fake::default()
        });
        let member = SwarmSandbox::probe(Arc::new(Auth(serve(fake.clone()).await)), SWARM.into())
            .await
            .unwrap()
            .unwrap();
        member.sync().await.unwrap();

        let exporter = opentelemetry_sdk::trace::InMemorySpanExporter::default();
        let provider = daimyo_telemetry::tracer_provider("daimyo-molecule", exporter);
        let subscriber =
            daimyo_telemetry::subscriber("daimyo-molecule", std::io::sink, Some(&provider));
        let turn = async {
            let span = tracing::info_span!("molecule_turn");
            let parent = daimyo_telemetry::traceparent_of(&span);
            async {
                member.checkpoint().await.unwrap();
                member.end_turn().await.unwrap();
            }
            .instrument(span)
            .await;
            parent.expect("the turn's span is exported")
        }
        .with_subscriber(subscriber)
        .await;

        assert_eq!(
            *fake.sync_traceparents.lock().unwrap(),
            [None, Some(turn.clone()), Some(turn)]
        );
    }

    #[tokio::test]
    async fn checkpoint_retries_a_failed_sync_and_skips_clean_boundaries() {
        let (member, syncs) = flaky_workspace().await;
        assert!(member.checkpoint().await.is_err());
        member.checkpoint().await.unwrap();
        member.checkpoint().await.unwrap();
        assert_eq!(syncs(), 2);
        member
            .call(
                &Request::Write {
                    path: "dirty".into(),
                    content: b"edit".to_vec(),
                    expect: None,
                },
                OP_TIMEOUT,
            )
            .await
            .unwrap();
        member.checkpoint().await.unwrap();
        assert_eq!(syncs(), 3);
        // Turn end still scans unconditionally, including background edits.
        assert_eq!(member.sync().await.unwrap(), 4);
    }

    #[tokio::test]
    async fn a_queued_call_keeps_asking_and_a_running_one_keeps_the_container() {
        let fake = Arc::new(Fake {
            enabled: true,
            queued_calls: 2,
            ..Fake::default()
        });
        let member = SwarmSandbox::probe(Arc::new(Auth(serve(fake.clone()).await)), SWARM.into())
            .await
            .unwrap()
            .unwrap();
        member
            .write_file(&ctx(), "a", b"a".to_vec(), None)
            .await
            .unwrap();
        assert_eq!(fake.calls.load(Ordering::SeqCst), 4);

        let job = Running::start(&member.running);
        member.end_turn().await.unwrap();
        assert_eq!(fake.parks.load(Ordering::SeqCst), 0);
        drop(job);
        member.end_turn().await.unwrap();
        assert_eq!(fake.parks.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn the_tools_map_onto_member_calls_and_back() {
        let fake = Arc::new(Fake {
            enabled: true,
            ..Fake::default()
        });
        let url = serve(fake.clone()).await;
        let member = SwarmSandbox::probe(Arc::new(Auth(url)), SWARM.into())
            .await
            .unwrap()
            .expect("the member has a container");
        let info = member.describe().await.unwrap();
        assert_eq!(info.description, "a container");
        assert_eq!(info.commands, ["cargo"]);
        // A sync point reports how many mounts the server committed.
        assert_eq!(member.sync().await.unwrap(), 1);
        assert_eq!(fake.syncs.load(Ordering::SeqCst), 1);

        // Protocol version mismatch must be refused cleanly.
        let skew_url = serve(Arc::new(Fake {
            enabled: true,
            protocol_version: Some(99),
            ..Fake::default()
        }))
        .await;
        let err = SwarmSandbox::probe(Arc::new(Auth(skew_url)), SWARM.into())
            .await
            .err()
            .expect("protocol mismatch must fail");
        assert!(
            err.to_string().contains("protocol version mismatch"),
            "{err}"
        );

        // The first call meets a starting pod (503) and must NOT bump revision before 2xx.
        let rev_before = member.revision.load(Ordering::Acquire);
        let out = member
            .exec(
                &ctx(),
                RemoteExecRequest {
                    command: "echo hi".into(),
                    cwd: "crates".into(),
                    env: vec![("A".into(), "1".into())],
                    stdin: b"<in>".to_vec(),
                    timeout: Duration::from_secs(5),
                    max_output_bytes: 1024,
                    read_only: true,
                },
            )
            .await
            .unwrap();
        // read_only=true start must leave revision unchanged even after retry + 2xx.
        assert_eq!(member.revision.load(Ordering::Acquire), rev_before);
        assert_eq!(out.outcome, RemoteExecOutcome::Exited(3));
        assert_eq!(out.stdout, b"echo hi<in>");
        assert_eq!(out.queue_ms, 7);
        assert_eq!(out.restore_ms, 3);
        let sent = fake.seen.lock().unwrap()[0].clone();
        assert_eq!(sent["op"], "start");
        assert_eq!(sent["command"], "echo hi");
        assert_eq!(sent["cwd"], "crates");
        assert_eq!(sent["readOnly"], true);
        assert_eq!(sent["background"], false);

        // Signal 9 preserved end-to-end.
        let oom = member
            .exec(
                &ctx(),
                RemoteExecRequest {
                    command: "oom".into(),
                    cwd: String::new(),
                    env: Vec::new(),
                    stdin: Vec::new(),
                    timeout: Duration::from_secs(5),
                    max_output_bytes: 1024,
                    read_only: false,
                },
            )
            .await
            .unwrap();
        assert_eq!(oom.outcome, RemoteExecOutcome::Signaled(9));
        // read_only=false 2xx bumps revision.
        assert_eq!(member.revision.load(Ordering::Acquire), rev_before + 1);

        // 503-only call must NOT bump revision.
        let only_503 = Arc::new(Fake {
            enabled: true,
            queued_calls: 0,
            ..Fake::default()
        });
        let m503 = SwarmSandbox::probe(Arc::new(Auth(serve(only_503).await)), SWARM.into())
            .await
            .unwrap()
            .unwrap();
        let rev0 = m503.revision.load(Ordering::Acquire);
        let err = m503
            .call(
                &Request::Write {
                    path: "x".into(),
                    content: b"y".to_vec(),
                    expect: None,
                },
                Duration::from_secs(1),
            )
            .await;
        // First request was 503, retry succeeded (2xx), so revision bumped once —
        // let's assert via a server that returns 409 non-retryable on write.
        assert!(err.is_ok());
        assert_eq!(m503.revision.load(Ordering::Acquire), rev0 + 1);
        let _ = m503
            .exec(
                &ctx(),
                RemoteExecRequest {
                    command: "full".into(),
                    cwd: String::new(),
                    env: Vec::new(),
                    stdin: Vec::new(),
                    timeout: Duration::from_secs(1),
                    max_output_bytes: 1024,
                    read_only: false,
                },
            )
            .await;
        assert_eq!(
            m503.revision.load(Ordering::Acquire),
            rev0 + 1,
            "failed non-2xx exec must not bump revision"
        );

        let timed_out = member
            .exec(
                &ctx(),
                RemoteExecRequest {
                    command: "sleep 9".into(),
                    cwd: String::new(),
                    env: Vec::new(),
                    stdin: Vec::new(),
                    timeout: Duration::from_millis(1),
                    max_output_bytes: 1024,
                    read_only: false,
                },
            )
            .await
            .unwrap();
        assert_eq!(timed_out.outcome, RemoteExecOutcome::TimedOut);

        // Idempotent start + cursor resume + stop preserves signal 9.
        let started = member
            .start_job(
                &ctx(),
                RemoteJobStartRequest {
                    id: "idem-1".into(),
                    command: "echo abcdef".into(),
                    cwd: String::new(),
                    env: Vec::new(),
                    stdin: Vec::new(),
                    timeout: Duration::from_secs(30),
                    read_only: true,
                    background: true,
                    tool_call_id: "tc-1".into(),
                    label: "test".into(),
                },
            )
            .await
            .unwrap();
        assert_eq!(started.id, "idem-1");
        let c1 = member
            .read_job(&ctx(), "idem-1", 0, Duration::ZERO, 5)
            .await
            .unwrap();
        let c2 = member
            .read_job(&ctx(), "idem-1", c1.next_cursor, Duration::ZERO, 32)
            .await
            .unwrap();
        assert_eq!([c1.bytes, c2.bytes].concat(), b"echo abcdef");
        let stopped = member.stop_job(&ctx(), "idem-1").await.unwrap();
        assert_eq!(stopped.outcome, Some(RemoteExecOutcome::Signaled(9)));

        // Every slot held: a clear error, not an endless retry.
        let full = member
            .exec(
                &ctx(),
                RemoteExecRequest {
                    command: "full".into(),
                    cwd: String::new(),
                    env: Vec::new(),
                    stdin: Vec::new(),
                    timeout: Duration::from_secs(1),
                    max_output_bytes: 1024,
                    read_only: false,
                },
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(full.contains("all 2 member containers are held"), "{full}");

        assert_eq!(
            member.read_file(&ctx(), "a.txt", 10).await,
            Err(RemoteFsError::NotFound)
        );
        member
            .write_file(&ctx(), "a.txt", b"hello world".to_vec(), None)
            .await
            .unwrap();
        assert_eq!(
            member.read_file(&ctx(), "a.txt", 5).await,
            Err(RemoteFsError::TooLarge(11))
        );
        assert_eq!(
            member.read_file(&ctx(), "a.txt", 64).await.unwrap(),
            b"hello world"
        );
        assert_eq!(
            member
                .write_file(&ctx(), "a.txt", b"x".to_vec(), Some(b"stale".to_vec()))
                .await,
            Err(RemoteFsError::Conflict)
        );
        member
            .write_file(
                &ctx(),
                "a.txt",
                b"bye".to_vec(),
                Some(b"hello world".to_vec()),
            )
            .await
            .unwrap();
        assert_eq!(member.glob(&ctx(), "**").await.unwrap(), ["a.txt"]);
        let matches = member.grep(&ctx(), "bye", "", 10).await.unwrap();
        assert_eq!(
            matches,
            [RemoteGrepMatch {
                path: "a.txt".into(),
                line: 1,
                text: "bye".into()
            }]
        );
        assert!(member.grep(&ctx(), "bye", "missing", 10).await.is_err());
    }

    #[test]
    fn scoped_remote_job_id_prevents_cross_generation_collisions_while_keeping_retries_idempotent()
    {
        let g1 = "01MAVHQ575YZT52WFJKDS4Z2AY";
        let g2 = "01MAVMJ0000000000000000000";
        let id1 = scoped_remote_job_id(Some(g1), "job-1", true);
        let id2 = scoped_remote_job_id(Some(g2), "job-1", true);
        assert_eq!(id1, format!("{g1}-job-1"));
        assert_eq!(id2, format!("{g2}-job-1"));
        assert_ne!(id1, id2);
        // Retrying or passing an already-scoped id is idempotent.
        assert_eq!(scoped_remote_job_id(Some(g1), &id1, true), id1);
        // Foreground ids and generation-less callers stay untouched.
        assert_eq!(scoped_remote_job_id(Some(g1), "fg-123", false), "fg-123");
        assert_eq!(scoped_remote_job_id(None, "idem-1", true), "idem-1");
        // Invalid generation chars fall back instead of breaking validate_job_id.
        assert_eq!(
            scoped_remote_job_id(Some("bad/gen"), "job-1", true),
            "job-1"
        );
    }

    type RawHandler = Arc<dyn Fn(usize, Value) -> Response + Send + Sync>;

    async fn serve_raw(
        handler: impl Fn(usize, Value) -> (StatusCode, Value) + Send + Sync + 'static,
    ) -> (Url, Arc<AtomicUsize>) {
        serve_responses(move |n, body| {
            let (status, payload) = handler(n, body);
            (status, Json(payload)).into_response()
        })
        .await
    }

    async fn serve_responses(
        handler: impl Fn(usize, Value) -> Response + Send + Sync + 'static,
    ) -> (Url, Arc<AtomicUsize>) {
        let count = Arc::new(AtomicUsize::new(0));
        let handler: RawHandler = Arc::new(handler);
        let state = (handler, count.clone());
        let app = Router::new()
            .route(
                "/v1/swarms/{id}/sandbox/me",
                get(|| async {
                    Json(Describe {
                        enabled: true,
                        protocol_version: PROTOCOL_VERSION,
                        description: "a container".into(),
                        commands: Vec::new(),
                    })
                }),
            )
            .route(
                "/v1/swarms/{id}/sandbox/calls",
                post(
                    move |State((handler, count)): State<(RawHandler, Arc<AtomicUsize>)>,
                          Json(body): Json<Value>| async move {
                        let n = count.fetch_add(1, Ordering::SeqCst);
                        handler(n, body)
                    },
                ),
            )
            .with_state(state);
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!("http://{}/", listener.local_addr().unwrap())).unwrap();
        tokio::spawn(async move { axum::serve(listener, app).await.ok() });
        (url, count)
    }

    fn fast_policy() -> WaitPolicy {
        WaitPolicy {
            reset_wait: Duration::from_millis(60),
            placement_wait: Duration::from_millis(120),
            default_exec_deadline: Duration::from_millis(100),
            min_retry_delay: Duration::from_millis(10),
            max_retry_delay: Duration::from_millis(15),
        }
    }

    // The server asks for a minute. Only a retry clamped to the appropriate
    // budget can make a second request before the foreground deadline. A third
    // request means the budget restarted or the retry woke too early.
    fn queue_policy() -> WaitPolicy {
        WaitPolicy {
            reset_wait: Duration::from_secs(1),
            placement_wait: Duration::from_secs(3),
            max_retry_delay: Duration::from_secs(60),
            ..fast_policy()
        }
    }

    #[tokio::test]
    async fn quarantined_slot_fails_immediately_without_waiting() {
        let (url, calls) = serve_raw(|_, _| {
            (
                StatusCode::CONFLICT,
                json!({
                    "detail": "this session's member container slot 0 is quarantined: emfile: Error 24",
                    "quarantined": true,
                    "queued": true,
                    "retry_after": 60,
                }),
            )
        })
        .await;
        let member = SwarmSandbox::probe(Arc::new(Auth(url)), SWARM.into())
            .await
            .unwrap()
            .unwrap()
            .with_wait_policy(queue_policy());
        let err = member
            .write_file(&ctx(), "a.txt", b"x".to_vec(), None)
            .await
            .unwrap_err();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
        assert!(err.to_string().contains("quarantined"), "{err}");

        // Direct call exposes typed retryable SandboxCallError.
        let typed = member
            .call(
                &Request::Read {
                    path: "a.txt".into(),
                    max_bytes: 16,
                },
                OP_TIMEOUT,
            )
            .await
            .unwrap_err()
            .downcast::<SandboxCallError>()
            .expect("typed error");
        assert_eq!(calls.load(Ordering::SeqCst), 2, "neither call retries");
        assert_eq!(typed.kind, SandboxFailureKind::Quarantined);
        assert!(typed.retryable);
        assert_eq!(typed.status, Some(StatusCode::CONFLICT));
    }

    #[tokio::test]
    async fn releasing_conflict_stops_at_bounded_reset_wait() {
        let (url, calls) = serve_raw(|_, _| {
            (
                StatusCode::CONFLICT,
                json!({
                    "detail": "workspace releasing",
                    "retry_after": 60,
                    "queued": true,
                }),
            )
        })
        .await;
        let member = SwarmSandbox::probe(Arc::new(Auth(url)), SWARM.into())
            .await
            .unwrap()
            .unwrap()
            .with_wait_policy(queue_policy());
        let started = Instant::now();
        let err = member
            .call_with_deadline(
                &Request::Read {
                    path: "a.txt".into(),
                    max_bytes: 16,
                },
                OP_TIMEOUT,
                Some(started + Duration::from_secs(15)),
            )
            .await
            .unwrap_err()
            .downcast::<SandboxCallError>()
            .expect("typed error");
        let elapsed = started.elapsed();
        assert_eq!(err.kind, SandboxFailureKind::ResetTimeout);
        assert!(err.retryable);
        assert_eq!(err.status, Some(StatusCode::CONFLICT));
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert!(elapsed >= member.policy.reset_wait, "{elapsed:?}");
    }

    #[tokio::test]
    async fn queued_placement_stops_at_bounded_placement_wait() {
        let (url, calls) = serve_raw(|_, _| {
            (
                StatusCode::CONFLICT,
                json!({
                    "detail": "all 4 member containers of the swarm are in use; you are in line",
                    "retry_after": 60,
                    "queued": true,
                }),
            )
        })
        .await;
        let member = SwarmSandbox::probe(Arc::new(Auth(url)), SWARM.into())
            .await
            .unwrap()
            .unwrap()
            .with_wait_policy(queue_policy());
        let started = Instant::now();
        let err = member
            .call_with_deadline(
                &Request::Read {
                    path: "a.txt".into(),
                    max_bytes: 16,
                },
                OP_TIMEOUT,
                Some(started + Duration::from_secs(15)),
            )
            .await
            .unwrap_err()
            .downcast::<SandboxCallError>()
            .expect("typed error");
        let elapsed = started.elapsed();
        assert_eq!(err.kind, SandboxFailureKind::PlacementTimeout);
        assert!(err.retryable);
        assert_eq!(calls.load(Ordering::SeqCst), 2);
        assert!(elapsed >= member.policy.placement_wait, "{elapsed:?}");
    }

    fn started(id: &str) -> Response {
        Json(Reply::JobStarted {
            id: id.to_owned(),
            state: JobRunState::Running,
            queue_ms: 0,
            restore_ms: 0,
            timeout_clamped: false,
            effective_timeout_ms: None,
        })
        .into_response()
    }

    /// What the server answers when the exec stream of a `read-job` broke.
    fn exec_cut(retry_after: u64) -> Response {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "title": "Unavailable",
                "detail": "the exec stream of read-job ended before its reply",
                "retry_after": retry_after,
            })),
        )
            .into_response()
    }

    /// A 200 whose connection breaks in the middle of the body.
    fn broken_body() -> Response {
        axum::body::Body::from_stream(futures::stream::iter([
            Ok(axum::body::Bytes::from_static(b"{\"result\":")),
            Err(std::io::Error::other("connection cut")),
        ]))
        .into_response()
    }

    /// A member of a server that starts any job and answers its n-th read
    /// with `read(n, cursor)`, and every call it saw.
    async fn job_member(
        policy: WaitPolicy,
        read: impl Fn(usize, u64) -> Response + Send + Sync + 'static,
    ) -> (SwarmSandbox, Arc<Mutex<Vec<Value>>>) {
        let seen = Arc::new(Mutex::new(Vec::<Value>::new()));
        let calls = seen.clone();
        let (url, _) = serve_responses(move |_, body| {
            let id = body["id"].as_str().unwrap().to_owned();
            let mut calls = calls.lock().unwrap();
            let reads = calls.iter().filter(|c| c["op"] == "readJob").count();
            calls.push(body.clone());
            match body["op"].as_str() {
                Some("start") => started(&id),
                Some("readJob") => read(reads, body["cursor"].as_u64().unwrap()),
                Some("stopJob") => Json(Reply::JobStopped {
                    id,
                    state: JobRunState::Finished,
                    outcome: Some(ExecOutcome::Signaled(15)),
                })
                .into_response(),
                op => panic!("unexpected {op:?}"),
            }
        })
        .await;
        let member = SwarmSandbox::probe(Arc::new(Auth(url)), SWARM.into())
            .await
            .unwrap()
            .unwrap()
            .with_wait_policy(policy);
        (member, seen)
    }

    fn ops(seen: &Mutex<Vec<Value>>, op: &str) -> Vec<Value> {
        let seen = seen.lock().unwrap();
        seen.iter().filter(|c| c["op"] == op).cloned().collect()
    }

    /// The job a `stopJob` names, once one arrives.
    async fn stopped(seen: &Mutex<Vec<Value>>) -> Value {
        tokio::time::timeout(Duration::from_secs(10), async {
            loop {
                if let Some(stop) = ops(seen, "stopJob").first() {
                    return stop["id"].clone();
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the job was never stopped")
    }

    fn build() -> RemoteExecRequest {
        RemoteExecRequest {
            command: "cargo check".into(),
            cwd: String::new(),
            env: Vec::new(),
            stdin: Vec::new(),
            timeout: Duration::from_secs(60),
            max_output_bytes: 1024,
            read_only: false,
        }
    }

    fn patient_policy() -> WaitPolicy {
        WaitPolicy {
            placement_wait: Duration::from_secs(60),
            default_exec_deadline: Duration::from_secs(60),
            ..fast_policy()
        }
    }

    #[tokio::test]
    async fn a_cut_read_resumes_from_its_cursor_and_the_job_completes() {
        let (member, seen) = job_member(patient_policy(), |n, cursor| {
            let log = b"compiling... done";
            let (end, state, outcome) = match n {
                0 => (9, JobRunState::Running, None),
                1 => return exec_cut(1),
                2 => return broken_body(),
                _ => (
                    log.len(),
                    JobRunState::Finished,
                    Some(ExecOutcome::Exited(0)),
                ),
            };
            Json(Reply::JobChunk {
                id: "fg".into(),
                bytes: log[usize::try_from(cursor).unwrap()..end].to_vec(),
                next_cursor: end as u64,
                state,
                outcome,
                exec_ms: 5,
                dropped_bytes: 0,
            })
            .into_response()
        })
        .await;
        let out = member.exec(&ctx(), build()).await.unwrap();
        assert_eq!(out.outcome, RemoteExecOutcome::Exited(0));
        assert_eq!(out.stdout, b"compiling... done");
        assert_eq!(out.stdout_dropped_bytes, 0);

        let reads = ops(&seen, "readJob");
        let cursors: Vec<_> = reads
            .iter()
            .map(|r| r["cursor"].as_u64().unwrap())
            .collect();
        assert_eq!(cursors, [0, 9, 9, 9]);
        assert_eq!(ops(&seen, "start").len(), 1);
        let retries = &member.metrics.sandbox_read_retries_total;
        assert_eq!(retries.with_label_values(&["unavailable"]).get(), 1);
        assert_eq!(retries.with_label_values(&["transport"]).get(), 1);
        // A stop is sent from a detached task; give a wrong one time to land.
        tokio::time::sleep(Duration::from_millis(200)).await;
        assert!(ops(&seen, "stopJob").is_empty());
    }

    #[tokio::test]
    async fn cancelling_a_command_stops_its_job_even_while_a_read_is_retried() {
        let policy = WaitPolicy {
            min_retry_delay: Duration::from_secs(60),
            max_retry_delay: Duration::from_secs(60),
            ..patient_policy()
        };
        for cut in [|| exec_cut(60), broken_body] {
            let (member, seen) = job_member(policy, move |_, _| cut()).await;
            let member = Arc::new(member);
            let running = Arc::clone(&member);
            let exec = tokio::spawn(async move { running.exec(&ctx(), build()).await });
            let retries = &member.metrics.sandbox_read_retries_total;
            tokio::time::timeout(Duration::from_secs(10), async {
                while retries.with_label_values(&["unavailable"]).get()
                    + retries.with_label_values(&["transport"]).get()
                    == 0
                {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await
            .expect("the read was not retried");
            assert!(ops(&seen, "stopJob").is_empty());
            exec.abort();
            assert_eq!(stopped(&seen).await, ops(&seen, "start")[0]["id"]);
            assert_eq!(ops(&seen, "readJob").len(), 1);
        }
    }

    #[tokio::test]
    async fn a_job_whose_reads_keep_failing_is_given_up_and_stopped() {
        for cut in [|| exec_cut(1), broken_body] {
            let (member, seen) = job_member(fast_policy(), move |_, _| cut()).await;
            member.exec(&ctx(), build()).await.unwrap_err();
            assert!(ops(&seen, "readJob").len() > 1);
            assert_eq!(stopped(&seen).await, ops(&seen, "start")[0]["id"]);
        }
    }

    #[tokio::test]
    async fn a_helper_failure_is_an_answer_and_is_not_retried() {
        let (member, seen) = job_member(patient_policy(), |_, _| {
            Json(Reply::failed("read status fg: denied")).into_response()
        })
        .await;
        let err = member.exec(&ctx(), build()).await.unwrap_err().to_string();
        assert!(err.contains("read status fg: denied"), "{err}");
        assert_eq!(ops(&seen, "readJob").len(), 1);
        stopped(&seen).await;
    }

    #[tokio::test]
    async fn a_cut_call_that_may_have_taken_effect_is_not_repeated() {
        let (url, calls) = serve_responses(|_, _| broken_body()).await;
        let member = SwarmSandbox::probe(Arc::new(Auth(url)), SWARM.into())
            .await
            .unwrap()
            .unwrap()
            .with_wait_policy(patient_policy());
        member.exec(&ctx(), build()).await.unwrap_err();
        assert_eq!(calls.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn foreground_exec_enforces_deadline_and_preserves_explicit_longer_timeouts() {
        let (url, _calls) = serve_raw(|_, body| match body["op"].as_str() {
            Some("start") => (
                StatusCode::OK,
                json!(Reply::JobStarted {
                    id: body["id"].as_str().unwrap().to_owned(),
                    state: JobRunState::Running,
                    queue_ms: 0,
                    restore_ms: 0,
                    timeout_clamped: false,
                    effective_timeout_ms: Some(100),
                }),
            ),
            Some("readJob") => (
                StatusCode::OK,
                json!(Reply::JobChunk {
                    id: body["id"].as_str().unwrap().to_owned(),
                    bytes: Vec::new(),
                    next_cursor: 0,
                    state: JobRunState::Running,
                    outcome: None,
                    exec_ms: 5,
                    dropped_bytes: 0,
                }),
            ),
            _ => (
                StatusCode::OK,
                json!(Reply::JobStopped {
                    id: "stopped".into(),
                    state: JobRunState::Finished,
                    outcome: Some(ExecOutcome::Signaled(9)),
                }),
            ),
        })
        .await;
        let member = SwarmSandbox::probe(Arc::new(Auth(url)), SWARM.into())
            .await
            .unwrap()
            .unwrap()
            .with_wait_policy(fast_policy());
        let err = member
            .exec(
                &ctx(),
                RemoteExecRequest {
                    command: "sleep 60".into(),
                    cwd: String::new(),
                    env: Vec::new(),
                    stdin: Vec::new(),
                    timeout: Duration::from_millis(50),
                    max_output_bytes: 1024,
                    read_only: true,
                },
            )
            .await
            .unwrap_err()
            .downcast::<SandboxCallError>()
            .expect("typed error");
        assert_eq!(err.kind, SandboxFailureKind::DeadlineExceeded);
        assert!(err.retryable);

        // Production defaults: 2m reset, 5m placement, 10m default deadline,
        // and explicit longer build timeouts are preserved (+ placement wait).
        let prod = WaitPolicy::default();
        assert_eq!(prod.reset_wait, Duration::from_secs(120));
        assert_eq!(prod.placement_wait, Duration::from_secs(300));
        assert_eq!(prod.default_exec_deadline, Duration::from_secs(600));
        let prod_member = SwarmSandbox {
            policy: prod,
            ..member
        };
        let short_rem = prod_member
            .foreground_deadline(Duration::from_secs(30))
            .saturating_duration_since(Instant::now());
        assert!(short_rem > Duration::from_secs(595) && short_rem <= Duration::from_secs(600));
        let long_rem = prod_member
            .foreground_deadline(Duration::from_secs(1200))
            .saturating_duration_since(Instant::now());
        assert!(long_rem > Duration::from_secs(1495) && long_rem <= Duration::from_secs(1500));
    }
}
