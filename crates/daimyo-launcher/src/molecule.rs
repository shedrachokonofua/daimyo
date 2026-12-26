//! The molecule runner-pool client and backend (SPEC-0003 §4).
//!
//! [`MoleculeRunners`] is the shared HTTP client: it discovers the live
//! runners by resolving the configured host name on every call (a headless
//! Service answers one address per ready runner pod, so the DNS answer *is*
//! the live pod set) and speaks the runner's authenticated JSON API. The
//! same client serves the engine's [`MoleculeBackend`] and the API's live
//! session workspace routes.
//!
//! [`MoleculeBackend`] makes a molecule run look to the engine like a pod:
//! `start` returns a handle and an A2A capability URL, `locate` answers
//! liveness, `finish` tears down. Liveness is pinned to one runner instance
//! by the handle's runner address and boot id (D-M10).

use std::collections::BTreeSet;
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::{Duration, Instant};

use async_trait::async_trait;
use daimyo_types::git_route::{GitRestriction, RunnerGitSupport, restriction_names};
use daimyo_types::grants::GrantsFile;
use daimyo_types::workload::Workload;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::Digest;
use url::Url;

use crate::backend::{Backend, Handle};
use crate::error::LaunchError;
use crate::spec::LaunchSpec;

/// The `runtime` handle value [`crate::RoutedBackend`] and the API's
/// session file routes dispatch on (contract "Handle").
pub const MOLECULE_RUNTIME: &str = "molecule";

/// Capability token advertised by runners that enforce scoped Git write
/// grants (`refs`, `expectedOldSha`, `fastForwardOnly`, `allowPushOptions`).
pub const SCOPED_GIT_WRITES_CAPABILITY: &str = "scoped-git-writes";

/// Connecting to a runner is cluster-local; longer means the pod is gone.
const CONNECT_TIMEOUT: Duration = Duration::from_secs(2);
/// `POST /v1/runs` may restore a workspace or a journal chain (download
/// included) before it answers (§7), so it gets the longest bound.
const START_TIMEOUT: Duration = Duration::from_secs(120);
/// Liveness, teardown and grants calls answer from the runner's memory.
const STATUS_TIMEOUT: Duration = Duration::from_secs(10);
/// How long one read of the pool's support reports serves admission.
const SUPPORT_TTL: Duration = Duration::from_secs(5);
/// The runner fetches the presigned inputs into the workspace before a
/// turn; the kata backend's live-input exec gets the same bound.
const INPUTS_TIMEOUT: Duration = Duration::from_secs(315);
/// Workspace file payloads can be large (a whole directory tar).
const FILE_TIMEOUT: Duration = Duration::from_secs(120);
/// Longest runner error body quoted in an error detail.
const DETAIL_MAX: usize = 512;

/// The runner-pool client: DNS discovery, the shared bearer token, and one
/// typed call per runner route (contract "Runner HTTP API").
///
/// Cheap to clone; the HTTP client is shared.
#[derive(Clone)]
pub struct MoleculeRunners {
    /// The host name resolving to every runner pod (a headless Service);
    /// `127.0.0.1` in dev.
    runners: String,
    /// The runner API port.
    port: u16,
    /// The bearer token every `/v1/*` call carries.
    token: String,
    /// The shared client. Only the connect timeout lives here; every call
    /// sets its own timeout.
    http: reqwest::Client,
    /// The last [`Self::git_support`] read, shared by every clone.
    support: Arc<tokio::sync::Mutex<Option<(Instant, RunnerGitSupport)>>>,
}

impl std::fmt::Debug for MoleculeRunners {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("MoleculeRunners")
            .field("runners", &self.runners)
            .field("port", &self.port)
            .field("token", &"***")
            .finish()
    }
}

impl MoleculeRunners {
    /// A pool client for the runners `runners` resolves to, calling with
    /// the bearer `token`.
    pub fn new(runners: String, port: u16, token: String) -> Self {
        Self {
            runners,
            port,
            token,
            http: reqwest::Client::builder()
                .connect_timeout(CONNECT_TIMEOUT)
                .build()
                .expect("reqwest client builds"),
            support: Arc::default(),
        }
    }

    /// The live runner addresses. Resolved on every call — never cached —
    /// so a runner joining or leaving the ready Service updates placement.
    pub async fn resolve(&self) -> std::io::Result<Vec<SocketAddr>> {
        let runners = self.resolve_runners().await?;
        let mut addrs: Vec<SocketAddr> = runners.into_iter().map(|runner| runner.addr).collect();
        addrs.sort();
        addrs.dedup();
        Ok(addrs)
    }

    /// Resolves configured runner hostnames into dialable endpoints with stable
    /// rendezvous identities.
    ///
    /// Supports either a single headless Service DNS name (resolving to one
    /// address per ready pod) or a comma-separated list of explicit stable
    /// StatefulSet pod hostnames (e.g. `pod-0.svc,pod-1.svc`).
    pub(crate) async fn resolve_runners(&self) -> std::io::Result<Vec<ResolvedRunner>> {
        let hosts: Vec<&str> = self
            .runners
            .split(',')
            .map(str::trim)
            .filter(|host| !host.is_empty())
            .collect();
        if hosts.is_empty() {
            return Ok(Vec::new());
        }
        let multi_host = hosts.len() > 1;
        let port = self.port;
        let lookups = futures_util::future::join_all(hosts.iter().map(|&host| async move {
            let res = tokio::net::lookup_host((host, port)).await;
            (host, res)
        }))
        .await;
        let mut runners = Vec::new();
        let mut first_err = None;
        for (host, res) in lookups {
            match res {
                Ok(iter) => {
                    let mut addrs: Vec<SocketAddr> = iter.collect();
                    addrs.sort();
                    addrs.dedup();
                    let is_named_host =
                        host.parse::<std::net::IpAddr>().is_err() && host != "localhost";
                    if addrs.len() == 1 && is_named_host {
                        let addr = addrs[0];
                        let identity = format!("{host}:{port}");
                        let (runner_str, base) = if multi_host {
                            let url_str = format!("http://{host}:{port}");
                            let base =
                                Url::parse(&url_str).unwrap_or_else(|_| Self::base_url(&addr));
                            (url_str, base)
                        } else {
                            (format!("http://{addr}"), Self::base_url(&addr))
                        };
                        runners.push(ResolvedRunner {
                            identity,
                            addr,
                            runner_str,
                            base,
                        });
                    } else {
                        for addr in addrs {
                            runners.push(ResolvedRunner {
                                identity: addr.to_string(),
                                addr,
                                runner_str: format!("http://{addr}"),
                                base: Self::base_url(&addr),
                            });
                        }
                    }
                }
                Err(error) => {
                    if first_err.is_none() {
                        first_err = Some(error);
                    }
                }
            }
        }
        if runners.is_empty()
            && let Some(err) = first_err
        {
            return Err(err);
        }
        runners.sort_by(|a, b| {
            a.identity
                .cmp(&b.identity)
                .then_with(|| a.runner_str.cmp(&b.runner_str))
        });
        runners.dedup_by(|a, b| a.identity == b.identity && a.runner_str == b.runner_str);
        Ok(runners)
    }

    /// `GET /healthz`: the runner process's boot id, without bearer auth.
    pub async fn health(&self, base: &Url) -> Result<RunnerHealth, RunnerError> {
        let response = self
            .http
            .get(run_url(base, &["healthz"])?)
            .timeout(STATUS_TIMEOUT)
            .send()
            .await
            .map_err(RunnerError::Transport)?;
        if response.status() == http::StatusCode::OK {
            parse_json(response).await
        } else {
            Err(status_error(response).await)
        }
    }

    /// What each live runner reports it enforces, at most
    /// [`SUPPORT_TTL`] old: admission and agent readiness ask on every call.
    /// A launch never reads this; it asks the runner it is about to use.
    pub async fn git_support(&self) -> RunnerGitSupport {
        let mut cached = self.support.lock().await;
        if let Some((read, support)) = cached.as_ref()
            && read.elapsed() < SUPPORT_TTL
        {
            return support.clone();
        }
        let runners = self.resolve_runners().await.unwrap_or_default();
        let support = RunnerGitSupport(
            futures_util::future::join_all(runners.iter().map(|runner| self.health(&runner.base)))
                .await
                .into_iter()
                .filter_map(Result::ok)
                .map(|health| health.reported())
                .collect(),
        );
        *cached = Some((Instant::now(), support.clone()));
        support
    }

    /// The base URL a resolved runner address serves.
    pub fn base_url(addr: &SocketAddr) -> Url {
        // A SocketAddr displays as `<ip>:<port>` (`[v6]:<port>`), always a
        // valid URL host:port.
        Url::parse(&format!("http://{addr}")).expect("a socket address formats as a URL host")
    }

    /// `POST /v1/runs`: create the run (and restore its workspace first).
    ///
    /// 503 maps to [`RunnerError::Full`], 409 (the runner does not hold
    /// the agent component) to [`RunnerError::MissingComponent`], a 422
    /// restore failure to [`RunnerError::Restore`]; all three let the
    /// caller place the run elsewhere or fail it as a restore failure.
    pub async fn start_run(&self, base: &Url, spec: &LaunchSpec) -> Result<RunInfo, RunnerError> {
        let response = self
            .http
            .post(run_url(base, &["v1", "runs"])?)
            .bearer_auth(&self.token)
            .json(spec)
            .timeout(START_TIMEOUT)
            .send()
            .await
            .map_err(RunnerError::Transport)?;
        match response.status() {
            http::StatusCode::CREATED => Ok(parse_json(response).await?),
            http::StatusCode::CONFLICT => {
                Err(RunnerError::MissingComponent(error_detail(response).await))
            }
            http::StatusCode::UNAUTHORIZED => Err(RunnerError::Unauthorized),
            http::StatusCode::SERVICE_UNAVAILABLE => {
                Err(RunnerError::Full(error_detail(response).await))
            }
            http::StatusCode::UNPROCESSABLE_ENTITY => Err(restore_error(response).await),
            _ => Err(status_error(response).await),
        }
    }

    /// `GET /v1/runs/{workload}`: the run's boot id and A2A path.
    pub async fn get_run(&self, base: &Url, workload: &str) -> Result<RunInfo, RunnerError> {
        let response = self
            .http
            .get(run_url(base, &["v1", "runs", workload])?)
            .bearer_auth(&self.token)
            .timeout(STATUS_TIMEOUT)
            .send()
            .await
            .map_err(RunnerError::Transport)?;
        match response.status() {
            http::StatusCode::OK => Ok(parse_json(response).await?),
            http::StatusCode::UNAUTHORIZED => Err(RunnerError::Unauthorized),
            http::StatusCode::NOT_FOUND => Err(RunnerError::NotFound(format!("run {workload}"))),
            _ => Err(status_error(response).await),
        }
    }

    /// `DELETE /v1/runs/{workload}`: idempotent teardown.
    pub async fn delete_run(&self, base: &Url, workload: &str) -> Result<(), RunnerError> {
        let response = self
            .http
            .delete(run_url(base, &["v1", "runs", workload])?)
            .bearer_auth(&self.token)
            .timeout(STATUS_TIMEOUT)
            .send()
            .await
            .map_err(RunnerError::Transport)?;
        match response.status() {
            http::StatusCode::NO_CONTENT => Ok(()),
            http::StatusCode::UNAUTHORIZED => Err(RunnerError::Unauthorized),
            // The contract answers 204 even when absent; tolerate a 404.
            http::StatusCode::NOT_FOUND => Err(RunnerError::NotFound(format!("run {workload}"))),
            _ => Err(status_error(response).await),
        }
    }

    /// `GET /v1/runs/{workload}/grants`: the grants file the run holds.
    pub async fn read_grants(&self, base: &Url, workload: &str) -> Result<GrantsFile, RunnerError> {
        let response = self
            .http
            .get(run_url(base, &["v1", "runs", workload, "grants"])?)
            .bearer_auth(&self.token)
            .timeout(STATUS_TIMEOUT)
            .send()
            .await
            .map_err(RunnerError::Transport)?;
        match response.status() {
            http::StatusCode::OK => Ok(parse_json(response).await?),
            http::StatusCode::UNAUTHORIZED => Err(RunnerError::Unauthorized),
            http::StatusCode::NOT_FOUND => Err(RunnerError::NotFound(format!("run {workload}"))),
            http::StatusCode::GONE => Err(RunnerError::RunGone(format!("run {workload}"))),
            _ => Err(status_error(response).await),
        }
    }

    /// `PUT /v1/runs/{workload}/grants`: replace the grants the run holds
    /// (session renewal, policy refresh).
    pub async fn replace_grants(
        &self,
        base: &Url,
        workload: &str,
        grants: &GrantsFile,
    ) -> Result<(), RunnerError> {
        let response = self
            .http
            .put(run_url(base, &["v1", "runs", workload, "grants"])?)
            .bearer_auth(&self.token)
            .json(grants)
            .timeout(STATUS_TIMEOUT)
            .send()
            .await
            .map_err(RunnerError::Transport)?;
        match response.status() {
            http::StatusCode::NO_CONTENT => Ok(()),
            http::StatusCode::UNAUTHORIZED => Err(RunnerError::Unauthorized),
            http::StatusCode::NOT_FOUND => Err(RunnerError::NotFound(format!("run {workload}"))),
            http::StatusCode::GONE => Err(RunnerError::RunGone(format!("run {workload}"))),
            _ => Err(status_error(response).await),
        }
    }

    /// `POST /v1/runs/{workload}/exec`: run a sidecar subcommand in the run
    /// (contract: `{"args": [...]}` → `{code, stdout, stderr}`).
    ///
    /// No timeout is set here: the caller bounds the call so its
    /// cancellation can abandon the request, as dropping a kata exec does.
    pub async fn exec(
        &self,
        base: &Url,
        workload: &str,
        args: &[String],
    ) -> Result<ExecOutput, RunnerError> {
        #[derive(Serialize)]
        struct ExecRequest<'a> {
            args: &'a [String],
        }
        let response = self
            .http
            .post(run_url(base, &["v1", "runs", workload, "exec"])?)
            .bearer_auth(&self.token)
            .json(&ExecRequest { args })
            .send()
            .await
            .map_err(RunnerError::Transport)?;
        match response.status() {
            http::StatusCode::OK => Ok(parse_json(response).await?),
            http::StatusCode::UNAUTHORIZED => Err(RunnerError::Unauthorized),
            http::StatusCode::NOT_FOUND => Err(RunnerError::NotFound(format!("run {workload}"))),
            http::StatusCode::GONE => Err(RunnerError::RunGone(format!("run {workload}"))),
            _ => Err(status_error(response).await),
        }
    }

    /// `POST /v1/runs/{workload}/inputs`: fetch the presigned `{url, path}`
    /// files into the run's workspace before a later turn.
    pub async fn fetch_inputs(
        &self,
        base: &Url,
        workload: &str,
        files: &Value,
    ) -> Result<(), RunnerError> {
        let response = self
            .http
            .post(run_url(base, &["v1", "runs", workload, "inputs"])?)
            .bearer_auth(&self.token)
            .json(files)
            .timeout(INPUTS_TIMEOUT)
            .send()
            .await
            .map_err(RunnerError::Transport)?;
        match response.status() {
            http::StatusCode::NO_CONTENT => Ok(()),
            http::StatusCode::UNAUTHORIZED => Err(RunnerError::Unauthorized),
            http::StatusCode::NOT_FOUND => Err(RunnerError::NotFound(format!("run {workload}"))),
            http::StatusCode::GONE => Err(RunnerError::RunGone(format!("run {workload}"))),
            http::StatusCode::BAD_GATEWAY => Err(RunnerError::Fetch(error_detail(response).await)),
            _ => Err(status_error(response).await),
        }
    }

    /// `GET /v1/runs/{workload}/files/{path}`: one file's bytes.
    pub async fn read_file(
        &self,
        base: &Url,
        workload: &str,
        path: &str,
    ) -> Result<Vec<u8>, RunnerError> {
        let response = self
            .http
            .get(file_url(base, workload, path)?)
            .bearer_auth(&self.token)
            .timeout(FILE_TIMEOUT)
            .send()
            .await
            .map_err(RunnerError::Transport)?;
        match response.status() {
            http::StatusCode::OK => Ok(response
                .bytes()
                .await
                .map_err(|error| RunnerError::BadBody(error.to_string()))?
                .to_vec()),
            http::StatusCode::UNAUTHORIZED => Err(RunnerError::Unauthorized),
            http::StatusCode::NOT_FOUND => Err(RunnerError::NotFound(format!("path {path}"))),
            http::StatusCode::GONE => Err(RunnerError::RunGone(format!("run {workload}"))),
            http::StatusCode::UNPROCESSABLE_ENTITY => {
                Err(RunnerError::WrongKind(error_detail(response).await))
            }
            _ => Err(status_error(response).await),
        }
    }

    /// `PUT /v1/runs/{workload}/files/{path}`: stream one file in; the
    /// runner creates missing parent directories.
    pub async fn write_file(
        &self,
        base: &Url,
        workload: &str,
        path: &str,
        contents: reqwest::Body,
    ) -> Result<(), RunnerError> {
        let response = self
            .http
            .put(file_url(base, workload, path)?)
            .bearer_auth(&self.token)
            .timeout(FILE_TIMEOUT)
            .body(contents)
            .send()
            .await
            .map_err(RunnerError::Transport)?;
        match response.status() {
            http::StatusCode::NO_CONTENT => Ok(()),
            http::StatusCode::UNAUTHORIZED => Err(RunnerError::Unauthorized),
            http::StatusCode::NOT_FOUND => Err(RunnerError::NotFound(format!("path {path}"))),
            http::StatusCode::GONE => Err(RunnerError::RunGone(format!("run {workload}"))),
            http::StatusCode::UNPROCESSABLE_ENTITY => {
                Err(RunnerError::WrongKind(error_detail(response).await))
            }
            _ => Err(status_error(response).await),
        }
    }

    /// `GET /v1/runs/{workload}/list?path=&recursive=`: a directory listing.
    pub async fn list(
        &self,
        base: &Url,
        workload: &str,
        path: Option<&str>,
        recursive: bool,
    ) -> Result<Vec<RunnerEntry>, RunnerError> {
        let mut url = run_url(base, &["v1", "runs", workload, "list"])?;
        url.query_pairs_mut()
            .append_pair("path", path.unwrap_or(""))
            .append_pair("recursive", if recursive { "true" } else { "false" });
        let response = self
            .http
            .get(url)
            .bearer_auth(&self.token)
            .timeout(FILE_TIMEOUT)
            .send()
            .await
            .map_err(RunnerError::Transport)?;
        match response.status() {
            http::StatusCode::OK => Ok(parse_json(response).await?),
            http::StatusCode::UNAUTHORIZED => Err(RunnerError::Unauthorized),
            http::StatusCode::NOT_FOUND => Err(RunnerError::NotFound(format!(
                "path {}",
                path.unwrap_or("")
            ))),
            http::StatusCode::GONE => Err(RunnerError::RunGone(format!("run {workload}"))),
            http::StatusCode::UNPROCESSABLE_ENTITY => {
                Err(RunnerError::WrongKind(error_detail(response).await))
            }
            _ => Err(status_error(response).await),
        }
    }

    /// `GET /v1/runs/{workload}/archive?path=`: a plain tar of the
    /// directory's contents (`tar -c -C <dir> .` shape).
    pub async fn archive(
        &self,
        base: &Url,
        workload: &str,
        path: Option<&str>,
    ) -> Result<Vec<u8>, RunnerError> {
        let mut url = run_url(base, &["v1", "runs", workload, "archive"])?;
        url.query_pairs_mut()
            .append_pair("path", path.unwrap_or(""));
        let response = self
            .http
            .get(url)
            .bearer_auth(&self.token)
            .timeout(FILE_TIMEOUT)
            .send()
            .await
            .map_err(RunnerError::Transport)?;
        match response.status() {
            http::StatusCode::OK => Ok(response
                .bytes()
                .await
                .map_err(|error| RunnerError::BadBody(error.to_string()))?
                .to_vec()),
            http::StatusCode::UNAUTHORIZED => Err(RunnerError::Unauthorized),
            http::StatusCode::NOT_FOUND => Err(RunnerError::NotFound(format!(
                "path {}",
                path.unwrap_or("")
            ))),
            http::StatusCode::GONE => Err(RunnerError::RunGone(format!("run {workload}"))),
            http::StatusCode::UNPROCESSABLE_ENTITY => {
                Err(RunnerError::WrongKind(error_detail(response).await))
            }
            _ => Err(status_error(response).await),
        }
    }
}

/// Why a typed call to a molecule runner failed.
#[derive(Debug, thiserror::Error)]
pub enum RunnerError {
    /// The runner could not be reached (connect, TLS, or send itself).
    #[error("runner unreachable: {0}")]
    Transport(#[source] reqwest::Error),
    /// The runner rejected the bearer token (401).
    #[error("the runner rejected the bearer token")]
    Unauthorized,
    /// What the call names is not on the runner (404).
    #[error("{0} not found on the runner")]
    NotFound(String),
    /// The path is the wrong kind for the call (422 on a file route).
    #[error("{0}")]
    WrongKind(String),
    /// The runner holds no run for the workload (410 on a per-run route).
    ///
    /// Distinct from a missing file path: a 404 on a file route names the
    /// path; a 410 says the run itself is gone from this runner.
    #[error("the run is gone from its runner: {0}")]
    RunGone(String),
    /// The run's workspace or journal restore failed (422 on start).
    #[error("{container} failed: {detail}")]
    Restore {
        /// Which restore failed: `restore` or `restore-journal`, the kata
        /// init-container names the engine matches on.
        container: String,
        /// The runner's error.
        detail: String,
    },
    /// The runner holds its maximum runs already (503 on start).
    #[error("the runner is full: {0}")]
    Full(String),
    /// The runner does not hold the agent component the spec pins (409 on
    /// start).
    #[error("the runner does not hold the agent component: {0}")]
    MissingComponent(String),
    /// An input's presigned fetch failed on the runner (502 on inputs).
    #[error("an input fetch failed on the runner: {0}")]
    Fetch(String),
    /// The runner answered another status the route does not define.
    #[error("the runner answered {status}: {detail}")]
    Status {
        /// The HTTP status code.
        status: u16,
        /// The runner's `error` body, or the raw answer when it is not JSON.
        detail: String,
    },
    /// The runner's answer did not match the contract's shape.
    #[error("the runner's answer did not parse: {0}")]
    BadBody(String),
}

/// What a runner answers for a created or found run
/// (`{"bootId","path","capabilities":[...]}`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunInfo {
    /// The runner's boot id: a fresh ULID per runner process, so a
    /// restarted runner never matches a live run's handle (D-M10).
    pub boot_id: String,
    /// The run's A2A capability path, `/a2a/<workload>/<secret>`.
    pub path: String,
    /// Capabilities advertised by this runner process (empty on legacy
    /// runners that predate capability advertisement).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub capabilities: Vec<String>,
    /// The runner's pod name. Absent from older runners.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runner_name: Option<String>,
}

impl RunInfo {
    /// Whether this runner advertises `scoped-git-writes` enforcement.
    pub fn supports_scoped_git(&self) -> bool {
        self.capabilities
            .iter()
            .any(|cap| cap == SCOPED_GIT_WRITES_CAPABILITY)
    }
}

/// The runner process's unauthenticated health response.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunnerHealth {
    /// A new id for each runner process.
    pub boot_id: String,
    /// The Git write restrictions this runner enforces, as grant field
    /// names. A runner that does not report enforces none.
    #[serde(default)]
    pub git_restrictions: Vec<String>,
}

impl RunnerHealth {
    /// The restrictions this runner reports, those this release knows.
    pub fn reported(&self) -> BTreeSet<GitRestriction> {
        self.git_restrictions
            .iter()
            .filter_map(|name| GitRestriction::parse(name))
            .collect()
    }

    /// The restrictions in `required` this runner does not report.
    pub fn missing(&self, required: &BTreeSet<GitRestriction>) -> BTreeSet<GitRestriction> {
        required.difference(&self.reported()).copied().collect()
    }
}

/// What a runner's exec answers: the sidecar command's exit and output.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ExecOutput {
    /// The process exit code; non-zero means failure (sidecar semantics).
    pub code: i32,
    /// Standard output.
    pub stdout: String,
    /// Standard error.
    pub stderr: String,
}

/// One entry of a runner's workspace listing: the serde shape of the
/// engine's `WorkspaceEntry` (contract "list").
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RunnerEntry {
    /// Workspace-relative path.
    pub path: String,
    /// `file`, `dir` or `symlink`.
    #[serde(rename = "type")]
    pub kind: RunnerEntryKind,
    /// Size in bytes; 0 for a directory.
    pub size: u64,
    /// Last modification time, when the runner records one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub modified: Option<chrono::DateTime<chrono::Utc>>,
    /// The link target, for a `symlink` entry that carries one.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
}

/// Whether a listing entry is a file, a directory or a link.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum RunnerEntryKind {
    /// A regular file.
    File,
    /// A directory.
    Dir,
    /// A symbolic or hard link.
    Symlink,
}

/// The handle a molecule run persists as (contract "Handle"): the runner's
/// base URL and boot id pin the run to one runner instance (D-M10).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct MoleculeHandle {
    /// `molecule`; [`crate::RoutedBackend`] routes on it.
    pub runtime: String,
    /// The workload id on the runner.
    pub task: String,
    /// The runner's base URL, `http://<ip>:<port>`.
    pub runner: String,
    /// The runner's boot id when the run was created.
    pub boot_id: String,
    /// The run's A2A capability URL.
    pub url: String,
    /// The runner's pod name. Absent from older handles and runners.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runner_name: Option<String>,
}

impl MoleculeHandle {
    /// Parses a persisted handle, refusing a non-molecule or malformed one.
    pub fn from_json(value: &Value) -> Result<Self, LaunchError> {
        let handle: Self = serde_json::from_value(value.clone())
            .map_err(|error| LaunchError::Handle(error.to_string()))?;
        if handle.runtime != MOLECULE_RUNTIME {
            return Err(LaunchError::Handle(format!(
                "handle runtime {:?} is not {MOLECULE_RUNTIME:?}",
                handle.runtime
            )));
        }
        // Both URLs are dialed later; catch a malformed one here so every
        // caller sees a broken handle, not a request failure.
        handle.runner_url()?;
        handle.a2a_url()?;
        Ok(handle)
    }

    /// What names the runner to a reader: its pod name, or else the host of
    /// its URL.
    pub fn runner_label(&self) -> String {
        self.runner_name.clone().unwrap_or_else(|| {
            self.runner_url()
                .ok()
                .and_then(|url| url.host_str().map(str::to_owned))
                .unwrap_or_else(|| self.runner.clone())
        })
    }

    /// The runner's base URL.
    pub fn runner_url(&self) -> Result<Url, LaunchError> {
        Url::parse(&self.runner).map_err(|error| {
            LaunchError::Handle(format!("molecule handle runner {:?}: {error}", self.runner))
        })
    }

    /// The run's A2A capability URL.
    pub fn a2a_url(&self) -> Result<Url, LaunchError> {
        Url::parse(&self.url).map_err(|error| {
            LaunchError::Handle(format!("molecule handle url {:?}: {error}", self.url))
        })
    }

    /// The socket address the runner URL names, when the runner is a raw IP.
    fn socket_addr(&self) -> Result<SocketAddr, LaunchError> {
        let url = self.runner_url()?;
        let host = url.host_str().ok_or_else(|| {
            LaunchError::Handle(format!(
                "molecule handle runner {:?} has no host",
                self.runner
            ))
        })?;
        let ip: std::net::IpAddr = host.trim_matches(['[', ']']).parse().map_err(|_| {
            LaunchError::Handle(format!(
                "molecule handle runner {:?} is not an ip:port",
                self.runner
            ))
        })?;
        let port = url.port_or_known_default().ok_or_else(|| {
            LaunchError::Handle(format!(
                "molecule handle runner {:?} has no port",
                self.runner
            ))
        })?;
        Ok(SocketAddr::new(ip, port))
    }

    /// The handle as the engine persists it.
    fn to_handle(&self) -> Handle {
        Handle(serde_json::to_value(self).expect("a molecule handle serializes"))
    }
}

/// `{base}/v1/runs/...` with each segment pushed so nothing is escaped by
/// string interpolation.
fn run_url(base: &Url, segments: &[&str]) -> Result<Url, RunnerError> {
    let mut url = base.clone();
    {
        let mut path = url
            .path_segments_mut()
            .map_err(|_| RunnerError::BadBody(format!("{base} is not a base URL")))?;
        for segment in segments {
            path.push(segment);
        }
    }
    Ok(url)
}

/// `{base}/v1/runs/{workload}/files/{path}`; the path's segments are pushed
/// one by one so names with spaces or `#` survive.
fn file_url(base: &Url, workload: &str, path: &str) -> Result<Url, RunnerError> {
    let mut url = base.clone();
    {
        let mut segments = url
            .path_segments_mut()
            .map_err(|_| RunnerError::BadBody(format!("{base} is not a base URL")))?;
        segments
            .push("v1")
            .push("runs")
            .push(workload)
            .push("files");
        for segment in path.split('/').filter(|segment| !segment.is_empty()) {
            segments.push(segment);
        }
    }
    Ok(url)
}

/// Reads a JSON body that a 2xx answer must carry.
async fn parse_json<T: serde::de::DeserializeOwned>(
    response: reqwest::Response,
) -> Result<T, RunnerError> {
    response
        .json()
        .await
        .map_err(|error| RunnerError::BadBody(error.to_string()))
}

/// Reads a runner's `{"error": ...}` body, or the raw answer when it is not
/// that JSON; bounded so a runner cannot fill a log line.
async fn error_detail(response: reqwest::Response) -> String {
    #[derive(Deserialize)]
    struct ErrorBody {
        error: String,
    }
    let text = response
        .text()
        .await
        .unwrap_or_else(|_| "<unreadable body>".to_owned());
    let detail = serde_json::from_str::<ErrorBody>(&text)
        .map(|body| body.error)
        .unwrap_or(text);
    truncate(&detail)
}

/// The failure for a status the route does not define.
async fn status_error(response: reqwest::Response) -> RunnerError {
    let status = response.status().as_u16();
    RunnerError::Status {
        status,
        detail: error_detail(response).await,
    }
}

/// A 422 start answer: `{"error", "restore": "restore"|"restore-journal"}`.
async fn restore_error(response: reqwest::Response) -> RunnerError {
    #[derive(Deserialize)]
    struct RestoreBody {
        error: String,
        restore: String,
    }
    match response.json::<RestoreBody>().await {
        Ok(body) => RunnerError::Restore {
            container: body.restore,
            detail: truncate(&body.error),
        },
        Err(error) => RunnerError::BadBody(error.to_string()),
    }
}

fn truncate(text: &str) -> String {
    match text.char_indices().nth(DETAIL_MAX) {
        Some((end, _)) => format!("{}…", &text[..end]),
        None => text.to_owned(),
    }
}

/// One resolved runner endpoint with its stable rendezvous identity.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(crate) struct ResolvedRunner {
    /// Stable identity hashed for rendezvous routing (pod hostname when known,
    /// else `<ip>:<port>`).
    pub(crate) identity: String,
    /// Resolved socket address.
    pub(crate) addr: SocketAddr,
    /// Persisted handle `runner` string (no trailing slash).
    pub(crate) runner_str: String,
    /// Dialable base URL.
    pub(crate) base: Url,
}

fn rendezvous_hash(workload: &str, identity: &str) -> [u8; 32] {
    let mut hasher = sha2::Sha256::new();
    hasher.update(workload.as_bytes());
    hasher.update(identity.as_bytes());
    hasher.finalize().into()
}

/// Orders `addrs` for a launch of `workload` by rendezvous hash: sha256 of
/// `workload || addr`, highest first (SPEC-0003 §4.2). Every engine replica
/// lands on the same runner for the same workload while the set is stable.
#[cfg(test)]
fn rendezvous_order(workload: &str, addrs: &mut [SocketAddr]) {
    addrs
        .sort_by_cached_key(|addr| std::cmp::Reverse(rendezvous_hash(workload, &addr.to_string())));
}

/// Orders `runners` for a launch of `workload` by rendezvous hash over each
/// runner's stable identity (`workload || identity`), highest first.
fn rendezvous_order_runners(workload: &str, runners: &mut [ResolvedRunner]) {
    runners.sort_by_cached_key(|runner| {
        std::cmp::Reverse(rendezvous_hash(workload, &runner.identity))
    });
}

/// Returns true only when `error` wraps an OS `ConnectionRefused` (TCP RST on
/// a dead runner port), never for DNS lookup failures or read timeouts.
fn is_connection_refused(error: &reqwest::Error) -> bool {
    let mut current: Option<&(dyn std::error::Error + 'static)> = Some(error);
    while let Some(source) = current {
        if let Some(io_err) = source.downcast_ref::<std::io::Error>()
            && io_err.kind() == std::io::ErrorKind::ConnectionRefused
        {
            return true;
        }
        current = source.source();
    }
    false
}

/// The runner-pool backend (SPEC-0003 §4, D-M5): molecule runs look to the
/// engine like pods.
pub struct MoleculeBackend {
    runners: MoleculeRunners,
}

impl MoleculeBackend {
    /// A backend over the pool client `runners`.
    pub fn new(runners: MoleculeRunners) -> Self {
        Self { runners }
    }

    /// The restrictions in `required` the run's own runner does not report.
    async fn unsupported_restrictions(
        &self,
        handle: &MoleculeHandle,
        required: &BTreeSet<GitRestriction>,
    ) -> Result<BTreeSet<GitRestriction>, LaunchError> {
        let health = self
            .runners
            .health(&handle.runner_url()?)
            .await
            .map_err(|error| LaunchError::Molecule(error.to_string()))?;
        if health.boot_id != handle.boot_id {
            return Err(gone(&handle.task));
        }
        Ok(health.missing(required))
    }

    /// True when `handle` points to a raw ephemeral Pod IP that failed to
    /// connect or timed out AND the configured runner pool currently resolves
    /// to a non-empty set of live runners that no longer contains that IP.
    ///
    /// - A draining/unready pod drops out of ready headless-Service DNS yet
    ///   keeps serving `:8090`, so direct `get_run`/`delete_run` succeeds and
    ///   never reaches this check.
    /// - A total DNS or pool outage leaves `resolve_runners()` failing or
    ///   empty, so this returns `false` and the caller keeps retrying.
    /// - A hostname-based handle (`socket_addr().is_err()`) returns `false`
    ///   because the recreated StatefulSet pod will reuse that DNS name and
    ///   answer with a new `boot_id` or `404`.
    async fn raw_ip_is_gone(&self, handle: &MoleculeHandle, error: &reqwest::Error) -> bool {
        if !(error.is_connect() || error.is_timeout()) {
            return false;
        }
        let Ok(addr) = handle.socket_addr() else {
            return false;
        };
        match self.runners.resolve_runners().await {
            Ok(runners) if !runners.is_empty() => !runners.iter().any(|r| r.addr == addr),
            _ => false,
        }
    }
}

#[async_trait]
impl Backend for MoleculeBackend {
    async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
        let workload = spec.target.workload.as_str();
        let mut runners = self.runners.resolve_runners().await.map_err(|error| {
            LaunchError::Capacity(format!("the molecule runner pool did not resolve: {error}"))
        })?;
        if runners.is_empty() {
            return Err(LaunchError::Capacity(
                "the molecule runner pool resolved to no runners".to_owned(),
            ));
        }
        rendezvous_order_runners(workload, &mut runners);
        let mut refusals = Vec::new();
        let mut missing = Vec::new();
        // Restricted grants go only to a runner that reports every
        // restriction they set: an older runner would ignore the fields it
        // does not know and push unrestricted.
        let required = spec.grants.git_restrictions();
        let mut unsupported = BTreeSet::new();
        for runner in runners {
            let mut checked_boot = None;
            if !required.is_empty() {
                match self.runners.health(&runner.base).await {
                    Ok(health) => {
                        let lacking = health.missing(&required);
                        if !lacking.is_empty() {
                            unsupported.extend(lacking);
                            continue;
                        }
                        checked_boot = Some(health.boot_id);
                    }
                    Err(error) => {
                        refusals.push(format!("{}: {error}", runner.identity));
                        continue;
                    }
                }
            }
            match self.runners.start_run(&runner.base, spec).await {
                Ok(info) => {
                    // The runner process was replaced between its report and
                    // the launch: nothing vouches for the one that answered.
                    if checked_boot.is_some_and(|boot| boot != info.boot_id) {
                        if let Err(error) = self.runners.delete_run(&runner.base, workload).await {
                            tracing::warn!(workload_id = workload, runner = %runner.identity, %error,
                                "could not delete a restricted run after a runner restart");
                        }
                        return Err(LaunchError::Capacity(format!(
                            "{}: the runner restarted during a restricted launch",
                            runner.identity
                        )));
                    }
                    let url = format!("{}{}", runner.runner_str, info.path);
                    if !info.path.starts_with('/') {
                        return Err(LaunchError::Start {
                            task: workload.to_owned(),
                            timeout: Duration::ZERO,
                            detail: format!(
                                "the runner answered a relative A2A path {:?}",
                                info.path
                            ),
                        });
                    }
                    let handle = MoleculeHandle {
                        runtime: MOLECULE_RUNTIME.to_owned(),
                        task: workload.to_owned(),
                        runner: runner.runner_str,
                        boot_id: info.boot_id,
                        url,
                        runner_name: info.runner_name,
                    };
                    let url = handle.a2a_url()?;
                    if !required.is_empty() {
                        tracing::info!(
                            agent = %spec.target.agent,
                            workload_kind = spec.target.workload.kind().as_str(),
                            workload_id = workload,
                            runner = %runner.identity,
                            restrictions = %restriction_names(&required),
                            "restricted git grant admitted"
                        );
                    }
                    return Ok((handle.to_handle(), url));
                }
                Err(RunnerError::Full(detail)) => {
                    refusals.push(format!("{}: full: {detail}", runner.identity));
                }
                // This runner does not hold the agent component; the next
                // may.
                Err(RunnerError::MissingComponent(detail)) => {
                    missing.push(format!("{}: {detail}", runner.identity));
                }
                Err(RunnerError::Transport(error)) if error.is_connect() => {
                    refusals.push(format!("{}: {error}", runner.identity));
                }
                Err(RunnerError::Restore { container, detail }) => {
                    return Err(LaunchError::Restore {
                        container,
                        exit_code: 1,
                        detail,
                    });
                }
                Err(error) => {
                    return Err(LaunchError::Start {
                        task: workload.to_owned(),
                        timeout: Duration::ZERO,
                        detail: error.to_string(),
                    });
                }
            }
        }
        // Capacity wins over a missing component when any runner was full
        // or unreachable: a place may exist once it drains (§4.2).
        if missing.is_empty() && refusals.is_empty() && !unsupported.is_empty() {
            Err(LaunchError::GitRestrictionsUnsupported(format!(
                "no molecule runner enforces the git write restriction(s): {}",
                restriction_names(&unsupported)
            )))
        } else if missing.is_empty() || !refusals.is_empty() {
            let refused: Vec<String> = refusals.into_iter().chain(missing).collect();
            Err(LaunchError::Capacity(format!(
                "every molecule runner refused the launch or was unreachable: {}",
                refused.join("; ")
            )))
        } else {
            Err(LaunchError::MissingComponent {
                task: workload.to_owned(),
                component: spec.image.clone(),
                timeout: Duration::ZERO,
                detail: format!(
                    "no molecule runner holds the agent component {}: {}",
                    spec.image,
                    missing.join("; ")
                ),
            })
        }
    }

    async fn locate(&self, handle: &Handle) -> Result<Option<Url>, LaunchError> {
        let handle = MoleculeHandle::from_json(&handle.0)?;
        let base = handle.runner_url()?;
        // Contact the handle's persisted runner directly first rather than
        // gating on ready headless-Service DNS: a draining or temporarily
        // unready runner drops out of ready DNS while still serving live turns.
        // If a raw ephemeral Pod IP fails to connect or times out AND the live
        // runner pool resolves non-empty without that IP, the old pod is gone.
        match self.runners.get_run(&base, &handle.task).await {
            Ok(info) if info.boot_id == handle.boot_id => Ok(Some(handle.a2a_url()?)),
            // A restarted runner has a new boot id: its runs are gone.
            Ok(_) => Ok(None),
            Err(RunnerError::NotFound(_)) => Ok(None),
            Err(RunnerError::Transport(error)) if self.raw_ip_is_gone(&handle, &error).await => {
                Ok(None)
            }
            // Listed runner unreachable, hostname DNS error, or empty/failed
            // pool discovery: unknown, keep retrying.
            Err(error) => Err(LaunchError::Molecule(error.to_string())),
        }
    }

    async fn finish(&self, handle: &Handle) -> Result<(), LaunchError> {
        let handle = MoleculeHandle::from_json(&handle.0)?;
        let base = handle.runner_url()?;
        // Contact the persisted runner directly so draining/unready runners
        // still receive teardown. Live 204/404, TCP ConnectionRefused, or an
        // unreachable raw Pod IP absent from a healthy resolved pool proves
        // teardown is complete; DNS errors on hostnames or total pool outages
        // stay retryable.
        match self.runners.delete_run(&base, &handle.task).await {
            Ok(()) => Ok(()),
            Err(RunnerError::NotFound(_)) => Ok(()),
            Err(RunnerError::Transport(error))
                if is_connection_refused(&error) || self.raw_ip_is_gone(&handle, &error).await =>
            {
                Ok(())
            }
            Err(error) => Err(LaunchError::Molecule(error.to_string())),
        }
    }

    async fn discard_unrecorded(
        &self,
        _namespace: &str,
        workload: &Workload,
    ) -> Result<(), LaunchError> {
        // Best effort on every runner in parallel: unreachable runners are
        // skipped — a relaunch replaces a same-workload run, and the runner
        // reaps runs past their deadline (§11).
        let runners = self
            .runners
            .resolve_runners()
            .await
            .map_err(|error| LaunchError::Molecule(error.to_string()))?;
        let task = workload.as_str();
        let results = futures_util::future::join_all(
            runners
                .iter()
                .map(|runner| self.runners.delete_run(&runner.base, task)),
        )
        .await;
        for result in results {
            match result {
                Ok(()) | Err(RunnerError::NotFound(_)) | Err(RunnerError::Transport(_)) => {}
                Err(error) => return Err(LaunchError::Molecule(error.to_string())),
            }
        }
        Ok(())
    }

    async fn read_grants(&self, handle: &Handle) -> Result<GrantsFile, LaunchError> {
        let handle = MoleculeHandle::from_json(&handle.0)?;
        let base = handle.runner_url()?;
        self.runners
            .read_grants(&base, &handle.task)
            .await
            .map_err(|error| match error {
                // 410: the run is gone from its runner.
                RunnerError::RunGone(_) => gone(&handle.task),
                RunnerError::BadBody(detail) => {
                    LaunchError::Handle(format!("the stored grants file does not parse: {detail}"))
                }
                error => LaunchError::Molecule(error.to_string()),
            })
    }

    async fn replace_grants(
        &self,
        handle: &Handle,
        grants: &GrantsFile,
    ) -> Result<(), LaunchError> {
        if grants.has_scoped_git_write() && !self.sidecar_supports_scoped_git(handle).await? {
            return Err(LaunchError::Handle(
                "molecule runner does not advertise scoped-git-writes".to_owned(),
            ));
        }
        let handle = MoleculeHandle::from_json(&handle.0)?;
        let base = handle.runner_url()?;
        let required = grants.git_restrictions();
        if !required.is_empty() {
            let lacking = self.unsupported_restrictions(&handle, &required).await?;
            if !lacking.is_empty() {
                return Err(LaunchError::GitRestrictionsUnsupported(format!(
                    "the molecule runner of this run does not enforce the git write \
                     restriction(s): {}",
                    restriction_names(&lacking)
                )));
            }
        }
        self.runners
            .replace_grants(&base, &handle.task, grants)
            .await
            .map_err(|error| match error {
                // 410: the run is gone from its runner.
                RunnerError::RunGone(_) => gone(&handle.task),
                error => LaunchError::Molecule(error.to_string()),
            })
    }

    async fn sidecar_supports_scoped_git(&self, handle: &Handle) -> Result<bool, LaunchError> {
        let handle = MoleculeHandle::from_json(&handle.0)?;
        let base = handle.runner_url()?;
        match self.runners.get_run(&base, &handle.task).await {
            Ok(info) if info.boot_id == handle.boot_id => Ok(info.supports_scoped_git()),
            Ok(_) | Err(RunnerError::NotFound(_)) => Err(gone(&handle.task)),
            Err(error) => Err(LaunchError::Molecule(error.to_string())),
        }
    }

    async fn molecule_git_support(&self) -> RunnerGitSupport {
        self.runners.git_support().await
    }

    async fn fetch_inputs(&self, handle: &Handle, files: &Value) -> Result<(), LaunchError> {
        let handle = MoleculeHandle::from_json(&handle.0)?;
        let base = handle.runner_url()?;
        self.runners
            .fetch_inputs(&base, &handle.task, files)
            .await
            .map_err(|error| match error {
                // 410: the run is gone from its runner.
                RunnerError::RunGone(_) => gone(&handle.task),
                RunnerError::Fetch(detail) => LaunchError::Inputs(detail),
                error => LaunchError::Inputs(error.to_string()),
            })
    }

    async fn exec_in_sidecar(
        &self,
        handle: &Handle,
        args: &[String],
        timeout: Duration,
    ) -> Result<std::process::Output, LaunchError> {
        let handle = MoleculeHandle::from_json(&handle.0)?;
        let base = handle.runner_url()?;
        // Dropping the request abandons it; the runner's own deadlines bound
        // a command that keeps running, as a pod's teardown bounds a kata
        // exec.
        let output = tokio::time::timeout(timeout, self.runners.exec(&base, &handle.task, args))
            .await
            .map_err(|_| LaunchError::ExecTimeout(timeout))?
            .map_err(|error| match error {
                // 410: the run is gone from its runner.
                RunnerError::RunGone(_) => gone(&handle.task),
                error => LaunchError::Molecule(error.to_string()),
            })?;
        // The same non-zero exit the kata backend fails with.
        if output.code != 0 {
            return Err(LaunchError::Handle(format!(
                "sidecar exited {}: {}",
                output.code, output.stderr
            )));
        }
        Ok(std::process::Output {
            status: std::process::ExitStatus::default(),
            stdout: output.stdout.into_bytes(),
            stderr: output.stderr.into_bytes(),
        })
    }
}

/// The error every per-run backend method reports for a 410: the run is
/// gone from the runner its handle names.
fn gone(workload: &str) -> LaunchError {
    LaunchError::Molecule(format!("run {workload} is gone from its runner"))
}

#[cfg(test)]
pub(crate) mod tests;
