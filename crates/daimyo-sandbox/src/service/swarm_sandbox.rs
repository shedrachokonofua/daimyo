//! Swarm sandbox (roadmap #17): one pod of a swarm-shared SandboxClass per
//! swarm, one container per member that may hold one at once.
//!
//! A member session of a role the swarm's `sandbox` names binds a free
//! container on its first call. Between its turns the container is parked and
//! may be taken for somebody who waits, and it goes when the session closes;
//! the sweeper then saves the work, kills everything in the container, wipes
//! its work volume and frees the slot. A member that finds no room waits
//! ([`super::swarm_launch`] starts the pod). Every call runs through `daimyo-exec` in the container, which
//! confines the command to the member's work directory (Landlock) before it
//! runs. The pod comes up on the first bind and goes when the swarm closes
//! or no slot has been held for the class's idle TTL.

use std::sync::{Arc, PoisonError, Weak};
use std::time::Duration;

use chrono::{TimeDelta, Utc};
use futures::StreamExt;
use serde_json::{Value, json};

use daimyo_authz::{Action, Resource};
use daimyo_exec::proto::{Describe, ExecOutcome, JobRunState, PROTOCOL_VERSION, Reply, Request};
use daimyo_exec::{HOME_DIR, JOBS_DIR, WORK_DIR};
use daimyo_store::log_wake::{LogWake, notify_work};
use daimyo_store::sandboxes::{self, OwnerKind, SandboxRow, SandboxState};
use daimyo_store::swarm_sandbox_slots::{self, Bind, SandboxHead, Slot, SlotState};
use daimyo_store::workspace_queue::{self as queue, WAKE_TOPIC};
use daimyo_types::crd::SandboxClassSpec;
use daimyo_types::ids::OrgName;
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::session::SessionState;
use daimyo_types::swarm::{PushFence, SwarmSandboxSpec};
use daimyo_types::workload::Workload;

use super::swarm_sandbox_vfs::{checked, identity, log_loss};
use super::{ExecEnvContext, ExecEvent, ExecRequest, SandboxService, resolve_image};
use crate::error::{Result, SandboxError};
use crate::exec::Target;
use crate::manifest::{self, EXEC_BIN};

/// The most containers one swarm pod holds.
pub const MAX_MEMBER_CONTAINERS: u32 = 32;
/// How long a slot may sit `releasing` before the sweeper resets it again.
const RELEASE_STUCK: TimeDelta = TimeDelta::minutes(2);
/// Bound the whole reset, including attaching to Kubernetes, inside the
/// renewed release fence so a stalled exec can be counted before a retry.
const RESET_TIMEOUT: Duration = Duration::from_secs(90);
/// How long the whole final save of a release may take. A longer one fails
/// and is tried again; what it already stored is not sent twice.
const SAVE_TIMEOUT: Duration = Duration::from_secs(900);
/// The shortest life worth starting a pod for.
const SHORTEST_POD: TimeDelta = TimeDelta::minutes(1);
/// How long after a swarm pod failed the next call may start another.
const RELAUNCH_AFTER: TimeDelta = TimeDelta::seconds(30);
/// How long one request waits for a container before it is told to ask again.
const HOLD: Duration = Duration::from_secs(20);
/// How long a waiting request goes without a look when no wake comes.
pub(super) const WAIT_BACKSTOP: Duration = Duration::from_secs(3);
/// How long a file operation may run.
pub(super) const OP_TIMEOUT: Duration = Duration::from_secs(120);
/// The most bytes a file operation's reply may hold.
pub(super) const OP_REPLY_CAP: usize = 192 * 1024 * 1024;
/// How much longer than its own timeout a shell command is given before the
/// exec is cut from outside: `daimyo-exec` reports its own timeout first.
const SHELL_GRACE: Duration = Duration::from_secs(15);
/// The longest a shell command may run.
const SHELL_MAX: Duration = Duration::from_secs(4 * 3600);
/// Default upper bound advertised for remote shell jobs when caller omits or exceeds it.
const SHELL_DEFAULT_MAX: Duration = Duration::from_secs(600);
/// Slots and pods the sweeper handles per pass.
const SWEEP_BATCH: i64 = 64;
/// Slots released at once, so one slow save does not hold up the others.
const RELEASE_CONCURRENCY: usize = 8;

/// A member session entitled to a member container, as [`SandboxService::member`] found it.
pub(super) struct Member {
    pub(super) org: OrgName,
    pub(super) swarm: String,
    pub(super) session: String,
    pub(super) alias: String,
    pub(super) spec: SwarmSandboxSpec,
    pub(super) class: SandboxClassSpec,
}

fn refused(kind: ProblemKind, detail: impl Into<String>) -> SandboxError {
    SandboxError::Refused(Box::new(Problem::new(kind).with_detail(detail.into())))
}

fn contains_token_number(haystack: &str, needle: &str) -> bool {
    let mut start = 0;
    while let Some(offset) = haystack[start..].find(needle) {
        let idx = start + offset;
        let end = idx + needle.len();
        let before_ok = haystack[..idx]
            .chars()
            .next_back()
            .is_none_or(|c| !c.is_ascii_alphanumeric());
        let after_ok = haystack[end..]
            .chars()
            .next()
            .is_none_or(|c| !c.is_ascii_alphanumeric());
        if before_ok && after_ok {
            return true;
        }
        start = end;
    }
    false
}

/// Returns true when `message` indicates file-descriptor exhaustion (`EMFILE` /
/// `Error 24`, including dynamic-loader FD close failures) rather than an
/// arbitrary command exit 127 or missing binary.
pub(super) fn is_fd_exhaustion_error(message: &str) -> bool {
    let lower = message.to_ascii_lowercase();
    lower.contains("too many open files")
        || contains_token_number(&lower, "emfile")
        || contains_token_number(&lower, "os error 24")
        || contains_token_number(&lower, "errno 24")
        || (lower.contains("cannot close file descriptor")
            && contains_token_number(&lower, "error 24"))
        || (lower.contains("error while loading shared libraries")
            && contains_token_number(&lower, "error 24"))
}

/// Labels FD-exhaustion (`EMFILE`) failures distinctly in persisted `save_error`
/// and rescue logs without misclassifying unrelated exit 127 failures.
pub(super) fn classify_save_error(message: &str) -> String {
    if is_fd_exhaustion_error(message)
        && !message
            .trim_start()
            .to_ascii_lowercase()
            .starts_with("emfile:")
    {
        format!("emfile: {message}")
    } else {
        message.to_owned()
    }
}

fn quarantined_refusal(slot: &Slot) -> SandboxError {
    let reason = slot
        .save_error
        .as_deref()
        .map(|err| format!(": {err}"))
        .unwrap_or_default();
    SandboxError::Refused(Box::new(
        Problem::new(ProblemKind::Conflict)
            .with_detail(format!(
                "this session's member container slot {} is quarantined{reason}",
                slot.slot
            ))
            .with_extra("quarantined", json!(true)),
    ))
}

pub(super) fn retry(kind: ProblemKind, detail: impl Into<String>, after: u64) -> SandboxError {
    SandboxError::Refused(Box::new(
        Problem::new(kind)
            .with_detail(detail.into())
            .with_extra("retry_after", json!(after)),
    ))
}

/// What stands between a member and its container.
pub(super) enum Waiting {
    /// The pod is starting, or waits for room for `reason` (node, quota, org, api).
    Pod { id: String, reason: Option<String> },
    /// The pod gives its containers back and a new one follows.
    Replacement,
    /// All `slots` containers are held.
    Slot { slots: i64 },
    /// The member's own earlier container is being reset.
    Reset,
}

impl Waiting {
    /// The answer to a request that waited long enough. `queued` tells the
    /// caller that asking again gets it there, however long that takes.
    pub(super) fn refusal(self) -> SandboxError {
        let (kind, detail, after) = match self {
            Self::Pod { id, reason } => (
                ProblemKind::Unavailable,
                match reason {
                    Some(reason) => {
                        format!(
                            "the swarm's pod {id} waits for room, and keeps its place: {reason}"
                        )
                    }
                    None => format!("the swarm's pod {id} is starting"),
                },
                2,
            ),
            Self::Replacement => (
                ProblemKind::Unavailable,
                "the swarm's pod is being replaced".to_owned(),
                5,
            ),
            Self::Slot { slots } => (
                ProblemKind::Conflict,
                format!("all {slots} member containers of the swarm are in use; you are in line"),
                2,
            ),
            Self::Reset => (
                ProblemKind::Conflict,
                "this session's member container is being reset".to_owned(),
                2,
            ),
        };
        SandboxError::Refused(Box::new(
            Problem::new(kind)
                .with_detail(detail)
                .with_extra("retry_after", json!(after))
                .with_extra("queued", json!(true)),
        ))
    }
}

/// How many containers the pod gets: the sum, over the sandbox roles, of each
/// role pool's `max` (its `min` when unbounded, at least 1); a role with no
/// pool is one standalone member.
pub fn container_count(spec: &SwarmSandboxSpec, pools: &[&Value]) -> u32 {
    spec.roles
        .iter()
        .map(|role| {
            pools
                .iter()
                .find_map(|pool| pool.get(role))
                .map_or(1, |spec| {
                    let max = spec.get("max").and_then(Value::as_u64);
                    let min = spec.get("min").and_then(Value::as_u64).unwrap_or(0);
                    u32::try_from(max.unwrap_or(min).max(1)).unwrap_or(u32::MAX)
                })
        })
        .fold(0u32, u32::saturating_add)
}

/// The directories a member's commands may write besides its work
/// directory: its home, the temporary directories, `/dev` (for
/// `/dev/null` and terminals), the shared caches and the Nix store.
fn writable(class: &SandboxClassSpec, nix: bool) -> Vec<String> {
    let mut out = vec![
        HOME_DIR.to_owned(),
        "/tmp".to_owned(),
        "/var/tmp".to_owned(),
        "/dev".to_owned(),
    ];
    if let Some(shared) = &class.swarm {
        out.extend(shared.caches.iter().map(|cache| cache.path.clone()));
    }
    if nix {
        out.push(daimyo_types::nix::NIX_STORE_MOUNT.to_owned());
    }
    out
}

fn policy_args(class: &SandboxClassSpec, nix: bool, read_only: bool) -> Vec<String> {
    let mut args = vec!["--work".to_owned(), WORK_DIR.to_owned()];
    for dir in writable(class, nix) {
        args.push("--rw".to_owned());
        args.push(dir);
    }
    if read_only {
        args.push("--read-only".to_owned());
    }
    args
}

/// The `daimyo-exec shell` argv of one command (kept for direct `shell` tests).
#[cfg(test)]
pub fn shell_argv(
    class: &SandboxClassSpec,
    nix: bool,
    cwd: &str,
    read_only: bool,
    timeout: Duration,
    script: &str,
) -> Vec<String> {
    let mut argv = vec![EXEC_BIN.to_owned(), "shell".to_owned()];
    argv.extend(policy_args(class, nix, read_only));
    argv.extend(["--home".to_owned(), HOME_DIR.to_owned()]);
    if !cwd.is_empty() {
        argv.extend(["--cwd".to_owned(), cwd.to_owned()]);
    }
    if nix {
        argv.push("--nix-develop".to_owned());
    }
    argv.extend([
        "--timeout-ms".to_owned(),
        timeout.as_millis().to_string(),
        "--".to_owned(),
        script.to_owned(),
    ]);
    argv
}

/// Returns whether a file operation must run under Landlock `--read-only`.
pub fn op_read_only(op: &Request) -> bool {
    !matches!(op, Request::Write { .. })
}

/// The `daimyo-exec op` argv of one file operation.
pub fn op_argv(class: &SandboxClassSpec, nix: bool, read_only: bool) -> Vec<String> {
    let mut argv = vec![EXEC_BIN.to_owned(), "op".to_owned()];
    argv.extend(policy_args(class, nix, read_only));
    argv
}

/// The `daimyo-exec start-job` argv for a supervised job under [`JOBS_DIR`].
pub fn start_job_argv(class: &SandboxClassSpec, nix: bool, read_only: bool) -> Vec<String> {
    let mut argv = vec![
        EXEC_BIN.to_owned(),
        "start-job".to_owned(),
        "--jobs-dir".to_owned(),
        JOBS_DIR.to_owned(),
    ];
    argv.extend(policy_args(class, nix, read_only));
    argv.extend(["--home".to_owned(), HOME_DIR.to_owned()]);
    if nix {
        argv.push("--nix-develop".to_owned());
    }
    argv
}

/// The `daimyo-exec read-job` argv for reading a supervised job's ordered log.
pub fn read_job_argv(id: &str, cursor: u64, wait_ms: u64, max_bytes: u64) -> Vec<String> {
    vec![
        EXEC_BIN.to_owned(),
        "read-job".to_owned(),
        "--jobs-dir".to_owned(),
        JOBS_DIR.to_owned(),
        "--id".to_owned(),
        id.to_owned(),
        "--cursor".to_owned(),
        cursor.to_string(),
        "--wait-ms".to_owned(),
        wait_ms.to_string(),
        "--max-bytes".to_owned(),
        max_bytes.to_string(),
    ]
}

/// The `daimyo-exec stop-job` argv for stopping a supervised job.
pub fn stop_job_argv(id: &str) -> Vec<String> {
    vec![
        EXEC_BIN.to_owned(),
        "stop-job".to_owned(),
        "--jobs-dir".to_owned(),
        JOBS_DIR.to_owned(),
        "--id".to_owned(),
        id.to_owned(),
    ]
}

/// The largest JSON request passed in argv instead of on the exec's stdin.
pub(super) const INLINE_STDIN_MAX: usize = 32 * 1024;

/// Passes a small UTF-8 `input` (no NUL bytes, no secrets) to `argv` through
/// a pipe in the container, so the exec needs no stdin at all. A larger one is
/// returned for [`crate::exec::exec_framed`].
pub(super) fn inline_stdin_argv(argv: Vec<String>, input: Vec<u8>) -> (Vec<String>, Vec<u8>) {
    if input.is_empty() || input.len() > INLINE_STDIN_MAX || input.contains(&0) {
        return (argv, input);
    }
    match String::from_utf8(input) {
        Ok(text) => (
            crate::exec::wrap_argv("req=$1; shift; printf %s \"$req\" | \"$@\"", text, argv),
            Vec::new(),
        ),
        Err(err) => (argv, err.into_bytes()),
    }
}

/// The argv that ends a member's tenancy of a container: kill every
/// process but init, then empty its volume and temporary directories.
pub fn reset_argv() -> Vec<String> {
    let mut argv = vec![EXEC_BIN.to_owned(), "reset".to_owned()];
    for (_, dir) in manifest::SLOT_VOLUMES {
        argv.extend(["--clean".to_owned(), dir.to_owned()]);
    }
    argv
}

/// What the shell tool says about the environment: declared by the class,
/// never inferred from the image.
pub fn describe(spec: &SwarmSandboxSpec, class: &SandboxClassSpec, nix: bool) -> Describe {
    let shared = class.swarm.clone().unwrap_or_default();
    let mut text = format!(
        "A Linux container of this swarm's shared pod (sandbox class {}), yours alone during \
         your turn. The working directory is {WORK_DIR} and HOME is {HOME_DIR}. Sibling slots \
         share the pod's loopback network namespace; derive bound local ports from \
         ${} (base ${}, stride {}, slot index ${}) to avoid collisions. The working \
         directory is saved, except build output such as target/ and node_modules/. Between \
         turns you may get a fresh container: everything else, HOME and running processes \
         included, is then gone.",
        spec.class,
        manifest::PORT_OFFSET_ENV,
        manifest::SLOT_PORT_BASE_ENV,
        manifest::SLOT_PORT_STRIDE,
        manifest::SLOT_INDEX_ENV,
    );
    if let Some(description) = shared.description.as_deref().filter(|d| !d.is_empty()) {
        text.push_str(" Image: ");
        text.push_str(description.trim_end_matches('.'));
        text.push('.');
    }
    if !shared.caches.is_empty() {
        let paths: Vec<&str> = shared.caches.iter().map(|c| c.path.as_str()).collect();
        text.push_str(&format!(
            " Shared caches other members also use: {}.",
            paths.join(", ")
        ));
    }
    if nix {
        text.push_str(
            " Nix is available; a command whose working directory (or a parent within the \
             workspace) has a flake.nix runs inside `nix develop`.",
        );
    }
    Describe {
        enabled: true,
        protocol_version: PROTOCOL_VERSION,
        description: text,
        commands: shared.commands,
    }
}

/// What came out of one exec (tail kept, exact dropped byte counts).
#[derive(Debug, Default)]
pub(super) struct Collected {
    pub(super) stdout: Vec<u8>,
    pub(super) stderr: Vec<u8>,
    stdout_dropped: u64,
    stderr_dropped: u64,
    exit_code: Option<i32>,
    timed_out: bool,
}

/// The reply of one `read-job` exec.
///
/// An exec stream that breaks (an API server or kubelet connection going
/// away) looks like the end of stdout with no exit status. That says nothing
/// about the job, whose supervisor does not depend on the exec, so it is an
/// unavailable error the caller may retry from the same cursor, never a
/// [`Reply::Failed`]. A helper that did exit with a failure is an answer.
fn read_job_reply(out: &Collected) -> Result<Reply> {
    let err = match serde_json::from_slice(&out.stdout) {
        Ok(reply) => return Ok(reply),
        Err(err) => err,
    };
    let stderr = String::from_utf8_lossy(&out.stderr);
    let cut = match out.exit_code {
        None => true,
        Some(0) => err.is_eof(),
        Some(_) => false,
    };
    if cut {
        return Err(SandboxError::Exec(format!(
            "the exec stream of read-job ended before its reply ({err}): {}",
            stderr.trim()
        )));
    }
    Ok(Reply::Failed {
        message: format!("daimyo-exec read-job answered {err}: {}", stderr.trim()),
    })
}

pub(super) fn push_tail_capped(buf: &mut Vec<u8>, chunk: &[u8], cap: usize, dropped: &mut u64) {
    daimyo_exec::proto::push_tail_capped(buf, chunk, cap, dropped);
}

pub(super) fn chunk(data: String, encoding: Option<String>) -> Vec<u8> {
    use base64::Engine;
    match encoding.as_deref() {
        Some("base64") => base64::engine::general_purpose::STANDARD
            .decode(data.as_bytes())
            .unwrap_or_default(),
        _ => data.into_bytes(),
    }
}

fn outcome_to_session_job(
    outcome: &ExecOutcome,
) -> (daimyo_types::jobs::JobState, Option<i32>, String) {
    use daimyo_types::jobs::JobState;
    match outcome {
        ExecOutcome::Exited(0) => (JobState::Succeeded, Some(0), "exit 0".to_owned()),
        ExecOutcome::Exited(code) => (JobState::Failed, Some(*code), format!("exit {code}")),
        ExecOutcome::Signaled(sig) => (JobState::Failed, None, format!("killed by signal {sig}")),
        ExecOutcome::TimedOut => (JobState::Failed, None, "timed out".to_owned()),
        ExecOutcome::NotStarted(reason) => {
            (JobState::Failed, None, format!("not started: {reason}"))
        }
        ExecOutcome::Lost(reason) => (JobState::Lost, None, format!("lost: {reason}")),
    }
}

/// Runs `work` in a task of its own, so that a caller that goes away (a
/// checkpoint's short timeout) does not throw away a half-done transfer.
async fn detached<T: Send + 'static>(
    work: impl Future<Output = Result<T>> + Send + 'static,
) -> Result<T> {
    tokio::spawn(work)
        .await
        .map_err(|err| SandboxError::Exec(format!("workspace task ended: {err}")))?
}

/// Request body for `POST /v1/swarms/{id}/sandbox/tunnel`.
#[derive(Clone, Debug, serde::Serialize, serde::Deserialize)]
pub struct SwarmTunnelRequest {
    /// Grant name, for logs.
    pub name: String,
    /// Control WebSocket URL (`wss://` or `ws://`).
    pub url: String,
    /// Workload task token sent to the tunnel server on stdin (never argv/env/logs).
    pub token: String,
    /// Optional loopback port allowlist.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ports: Option<Vec<u16>>,
}

/// Drops the tunnel exec cleanly when the streaming HTTP response ends.
struct TunnelStream {
    rx: tokio::sync::mpsc::Receiver<bytes::Bytes>,
    stop: tokio_util::sync::CancellationToken,
}

impl futures::Stream for TunnelStream {
    type Item = std::result::Result<bytes::Bytes, std::convert::Infallible>;

    fn poll_next(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Self::Item>> {
        self.rx.poll_recv(cx).map(|opt| opt.map(Ok))
    }
}

impl Drop for TunnelStream {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

// Molecule 522158567a98 automatically reads parent AGENTS.md files and
// read_agents_md turns every error into absence. Direct reads look identical.
fn visible(req: &Request) -> bool {
    match req {
        Request::ReadJob { .. } | Request::StopJob { .. } => false,
        Request::Read { path, .. } => {
            std::path::Path::new(path).file_name() != Some(std::ffi::OsStr::new("AGENTS.md"))
        }
        Request::Exec { .. }
        | Request::Start { .. }
        | Request::Write { .. }
        | Request::Glob { .. }
        | Request::Grep { .. } => true,
    }
}

fn loss_reply(outcome: &str) -> Reply {
    Reply::failed(format!(
        "The sandbox restarted and this workspace was emptied. {outcome} Changes since that save, the home folder, /tmp and running processes are lost."
    ))
}

impl SandboxService {
    /// Opens a streaming `daimyo-sidecar tunnel` exec inside the calling
    /// member's swarm pod (`tunnel` container) so Deskplane can reach loopback
    /// ports served by any member container in the pod.
    ///
    /// Never launches a pod on its own: callers open the tunnel once a pod is
    /// already `Ready`. Closing the returned stream signals `close` on stdin
    /// and aborts the exec; if stdin stalls, the sidecar self-terminates after
    /// its heartbeat timeout.
    pub async fn swarm_sandbox_tunnel(
        &self,
        principal: &Principal,
        req: SwarmTunnelRequest,
    ) -> std::result::Result<
        crate::exec::BoxStream<std::result::Result<bytes::Bytes, std::convert::Infallible>>,
        Problem,
    > {
        self.swarm_sandbox_tunnel_inner(principal, req)
            .await
            .map_err(Into::into)
    }

    async fn swarm_sandbox_tunnel_inner(
        &self,
        principal: &Principal,
        req: SwarmTunnelRequest,
    ) -> Result<crate::exec::BoxStream<std::result::Result<bytes::Bytes, std::convert::Infallible>>>
    {
        if req.name.trim().is_empty() || req.name.len() > 128 {
            return Err(SandboxError::Invalid {
                detail: "tunnel grant name must be 1..=128 characters".to_owned(),
            });
        }
        if req.token.trim().is_empty() || req.token.len() > 32 * 1024 {
            return Err(SandboxError::Invalid {
                detail: "tunnel token must be 1..=32768 characters".to_owned(),
            });
        }
        if req.url.len() > 2048 || !(req.url.starts_with("wss://") || req.url.starts_with("ws://"))
        {
            return Err(SandboxError::Invalid {
                detail: "tunnel url must be an absolute ws:// or wss:// URL".to_owned(),
            });
        }
        let member = self.member(principal).await?.ok_or_else(|| {
            refused(
                ProblemKind::PolicyDenied,
                "swarm sandbox tunnels are for member sessions of a role its `sandbox` names",
            )
        })?;
        let mut tx = self.store.org_tx(&member.org).await?;
        let head = swarm_sandbox_slots::get(&mut tx, &member.swarm).await?;
        let pod = match head.and_then(|h| h.sandbox_id) {
            Some(sandbox_id) => sandboxes::get(&mut tx, &sandbox_id).await?,
            None => None,
        };
        drop(tx);
        let Some(pod) = pod.filter(|p| p.state == SandboxState::Ready) else {
            return Err(retry(
                ProblemKind::Conflict,
                "the swarm's pod is not ready yet",
                2,
            ));
        };
        let Some(pod_name) = pod.pod.clone() else {
            return Err(retry(
                ProblemKind::Conflict,
                "the swarm's pod has no pod name yet",
                2,
            ));
        };
        let pods = self.pods(&member.org);
        let params = kube::api::AttachParams {
            container: Some(manifest::TUNNEL_CONTAINER.to_owned()),
            stdin: true,
            stdout: true,
            stderr: true,
            tty: false,
            ..kube::api::AttachParams::default()
        };
        let mut attached = pods
            .exec(&pod_name, [manifest::SIDECAR_IMAGE_BIN, "tunnel"], &params)
            .await
            .map_err(|err| {
                let text = err.to_string();
                if text.contains("container not found") || text.contains("is not valid for pod") {
                    retry(
                        ProblemKind::Unavailable,
                        "the swarm's pod predates the tunnel container; it will gain localhost tunneling on next launch",
                        30,
                    )
                } else {
                    SandboxError::from(err)
                }
            })?;
        let Some(mut stdin) = attached.stdin() else {
            attached.abort();
            return Err(SandboxError::Exec(
                "tunnel exec did not expose stdin".to_owned(),
            ));
        };
        let mut start = serde_json::to_vec(&req).map_err(|err| SandboxError::Invalid {
            detail: format!("serializing tunnel start: {err}"),
        })?;
        start.push(b'\n');
        let mut stdout = attached.stdout();
        let mut stderr = attached.stderr();
        let status = attached.take_status();
        let grant_name = req.name;
        let stop = tokio_util::sync::CancellationToken::new();
        let task_stop = stop.clone();
        let (tx_out, rx_out) = tokio::sync::mpsc::channel(4);
        let _ = tx_out.try_send(bytes::Bytes::from_static(b"ok\n"));

        tokio::spawn(async move {
            use tokio::io::{AsyncReadExt, AsyncWriteExt};
            if stdin.write_all(&start).await.is_err() || stdin.flush().await.is_err() {
                attached.abort();
                return;
            }
            drop(start);
            let out_task = tokio::spawn(async move {
                if let Some(mut r) = stdout.take() {
                    let mut buf = [0u8; 4096];
                    while let Ok(n) = r.read(&mut buf).await {
                        if n == 0 {
                            break;
                        }
                    }
                }
            });
            let err_name = grant_name.clone();
            let err_task = tokio::spawn(async move {
                if let Some(mut r) = stderr.take() {
                    let mut buf = [0u8; 4096];
                    while let Ok(n) = r.read(&mut buf).await {
                        if n == 0 {
                            break;
                        }
                        tracing::debug!(
                            grant = %err_name,
                            stderr = %String::from_utf8_lossy(&buf[..n]).trim(),
                            "swarm tunnel sidecar"
                        );
                    }
                }
            });
            let mut status_fut = Box::pin(async move {
                match status {
                    Some(fut) => {
                        let _ = fut.await;
                    }
                    None => std::future::pending::<()>().await,
                }
            });
            let mut tick = tokio::time::interval(Duration::from_secs(15));
            tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            tick.tick().await;
            loop {
                tokio::select! {
                    () = task_stop.cancelled() => {
                        let _ = tokio::time::timeout(
                            Duration::from_secs(2),
                            async {
                                let _ = stdin.write_all(b"close\n").await;
                                let _ = stdin.flush().await;
                            },
                        ).await;
                        attached.abort();
                        break;
                    }
                    () = &mut status_fut => {
                        break;
                    }
                    _ = tick.tick() => {
                        if stdin.write_all(b"\n").await.is_err() || stdin.flush().await.is_err() {
                            break;
                        }
                        if tx_out.send(bytes::Bytes::from_static(b"ok\n")).await.is_err() {
                            let _ = tokio::time::timeout(
                                Duration::from_secs(2),
                                async {
                                    let _ = stdin.write_all(b"close\n").await;
                                    let _ = stdin.flush().await;
                                },
                            ).await;
                            attached.abort();
                            break;
                        }
                    }
                }
            }
            out_task.abort();
            err_task.abort();
        });

        Ok(Box::pin(TunnelStream { rx: rx_out, stop }))
    }

    /// What the shell and file tools of `principal` run against, or
    /// `enabled: false` when it gets no member container (not a swarm member session,
    /// or its role has none).
    pub async fn swarm_sandbox_describe(
        &self,
        principal: &Principal,
    ) -> std::result::Result<Describe, Problem> {
        match self.member(principal).await {
            Ok(Some(member)) => Ok(describe(
                &member.spec,
                &member.class,
                self.member_nix(&member.class),
            )),
            Ok(None) => Ok(Describe {
                enabled: false,
                protocol_version: PROTOCOL_VERSION,
                description: String::new(),
                commands: Vec::new(),
            }),
            Err(err) => Err(err.into()),
        }
    }

    /// Runs one call of `principal`'s shell or file tools in its container,
    /// binding one (and starting the pod) on first use.
    pub async fn swarm_sandbox_call(
        &self,
        principal: &Principal,
        req: Request,
    ) -> std::result::Result<Reply, Problem> {
        self.swarm_sandbox_call_inner(principal, req)
            .await
            .map_err(Into::into)
    }

    pub(super) fn member_nix(&self, class: &SandboxClassSpec) -> bool {
        class.nix && self.nix
    }

    /// The member `principal` is, when it gets a member container.
    pub(super) async fn member(&self, principal: &Principal) -> Result<Option<Member>> {
        let Principal::Workload {
            workload: Workload::Session(session),
            swarm: Some(identity),
            ..
        } = principal
        else {
            return Ok(None);
        };
        let org = principal.org().clone();
        let mut tx = self.store.org_tx(&org).await?;
        let Some(row) = daimyo_store::sessions::get(&mut tx, session).await? else {
            return Ok(None);
        };
        let swarm = identity.id.to_string();
        if row.state == SessionState::Closed
            || row.swarm_id.as_deref() != Some(swarm.as_str())
            || row.swarm_alias.as_deref() != Some(identity.alias.as_str())
        {
            return Ok(None);
        }
        let Some(head) = swarm_sandbox_slots::get(&mut tx, &swarm).await? else {
            return Ok(None);
        };
        let Some(spec) = head
            .sandbox
            .as_ref()
            .and_then(|v| serde_json::from_value::<SwarmSandboxSpec>(v.clone()).ok())
        else {
            return Ok(None);
        };
        if head.swarm_state != "open" || !spec.covers(&identity.alias) {
            return Ok(None);
        }
        let class = self.class_of(&mut tx, &org, &spec.class).await?;
        if class.swarm.is_none() {
            return Err(SandboxError::Invalid {
                detail: format!("sandbox class {} is not swarm-shared", spec.class),
            });
        }
        Ok(Some(Member {
            org,
            swarm,
            session: session.to_string(),
            alias: identity.alias.clone(),
            spec,
            class,
        }))
    }

    async fn swarm_sandbox_call_inner(&self, principal: &Principal, req: Request) -> Result<Reply> {
        use tracing::Instrument as _;
        let op_name = match &req {
            Request::Exec { .. } => "exec",
            Request::Read { .. } => "read",
            Request::Write { .. } => "write",
            Request::Glob { .. } => "glob",
            Request::Grep { .. } => "grep",
            Request::Start { .. } => "start",
            Request::ReadJob { .. } => "readJob",
            Request::StopJob { .. } => "stopJob",
        };
        let span = tracing::info_span!(
            "daimyo.sandbox.call",
            op = op_name,
            sandbox_id = tracing::field::Empty,
            slot = tracing::field::Empty,
            queue_ms = tracing::field::Empty,
            restore_ms = tracing::field::Empty,
            exec_ms = tracing::field::Empty,
            outcome = tracing::field::Empty,
            exit_code = tracing::field::Empty,
            signal = tracing::field::Empty,
            dropped_bytes = tracing::field::Empty,
            timeout_clamped = tracing::field::Empty,
        );
        self.swarm_sandbox_call_with_span(principal, req, span.clone())
            .instrument(span)
            .await
    }

    async fn swarm_sandbox_call_with_span(
        &self,
        principal: &Principal,
        req: Request,
        span: tracing::Span,
    ) -> Result<Reply> {
        let member = self.member(principal).await?.ok_or_else(|| {
            refused(
                ProblemKind::PolicyDenied,
                "swarm sandbox calls are for member sessions of a role its `sandbox` names",
            )
        })?;
        let required_pod_uid = {
            let mut tx = self.store.org_tx(&member.org).await?;
            let uid =
                daimyo_store::tasks::active_required_sandbox_pod_uid(&mut tx, &member.session)
                    .await?;
            tx.commit().await.map_err(daimyo_store::StoreError::from)?;
            uid
        };
        if let Some(expected_uid) = required_pod_uid.as_deref()
            && let Err(message) = self
                .verify_required_sandbox(&member.org, &member.swarm, &member.session, expected_uid)
                .await
        {
            return Err(SandboxError::Refused(Box::new(
                Problem::new(ProblemKind::Conflict)
                    .with_detail(message)
                    .with_extra("code", json!("sandbox_replaced")),
            )));
        }
        let queue_started = std::time::Instant::now();
        let (pod, slot) = if let Some(expected_uid) = required_pod_uid.as_deref() {
            // Never allocate a replacement pod for a guarded turn.
            let mut tx = self.store.org_tx(&member.org).await?;
            let slot = swarm_sandbox_slots::held_by(&mut tx, &member.swarm, &member.session)
                .await?
                .ok_or_else(|| {
                    SandboxError::Refused(Box::new(
                        Problem::new(ProblemKind::Conflict)
                            .with_detail(format!(
                                "sandbox_replaced: expected pod {expected_uid}, observed none"
                            ))
                            .with_extra("code", json!("sandbox_replaced")),
                    ))
                })?;
            let pod = sandboxes::get(&mut tx, &slot.sandbox_id)
                .await?
                .ok_or_else(|| {
                    SandboxError::Refused(Box::new(
                        Problem::new(ProblemKind::Conflict)
                            .with_detail(format!(
                                "sandbox_replaced: expected pod {expected_uid}, \
                                 observed pod missing"
                            ))
                            .with_extra("code", json!("sandbox_replaced")),
                    ))
                })?;
            tx.commit().await.map_err(daimyo_store::StoreError::from)?;
            (pod, slot)
        } else {
            self.place(&member).await?
        };
        let queue_ms = u64::try_from(queue_started.elapsed().as_millis()).unwrap_or(u64::MAX);
        span.record("sandbox_id", pod.id.as_str());
        span.record("slot", slot.slot);
        span.record("queue_ms", queue_ms);

        self.call_in_slot(principal, member, pod, slot, req, span, queue_ms)
            .await
    }

    #[allow(clippy::too_many_arguments)]
    async fn call_in_slot(
        &self,
        principal: &Principal,
        member: Member,
        pod: SandboxRow,
        mut slot: Slot,
        req: Request,
        span: tracing::Span,
        queue_ms: u64,
    ) -> Result<Reply> {
        let restore_started = std::time::Instant::now();
        // Only a checked helper that refused dispatch can repeat a request.
        // A second interruption is surfaced rather than replayed indefinitely.
        let mut repeat = false;
        loop {
            // A prepared slot is checked by the operation itself, so probe only
            // after it refused, or when an open report may be delivered.
            let mut tx = self.store.org_tx(&member.org).await?;
            let open = swarm_sandbox_slots::workspace_loss(&mut tx, &member.swarm, &member.session)
                .await?
                .is_some();
            drop(tx);
            let prepared = self.prepare(&member, &pod, &slot, repeat || open).await;
            let mut tx = self.store.org_tx(&member.org).await?;
            let report =
                swarm_sandbox_slots::workspace_loss(&mut tx, &member.swarm, &member.session)
                    .await?;
            slot = match prepared {
                Ok(s) => s,
                Err(e) if report.is_some() && !matches!(e, SandboxError::Refused(_)) => {
                    return Ok(loss_reply(&format!("The restore failed: {e}.")));
                }
                Err(e) => return Err(e),
            };
            if visible(&req)
                && let Some((version, restored)) = report
            {
                let message = match restored {
                    Some(true) => "Daimyo restored the last saved files.",
                    Some(false) => "No saved version exists.",
                    // Only a release leaves this open, and it prepares nothing.
                    None => "The restore failed: no preparation recorded a result.",
                };
                let reply = loss_reply(message);
                // Acknowledge last, never detached from the caller. A newer
                // report keeps its row and reaches the next visible call.
                swarm_sandbox_slots::deliver_loss(&mut tx, &slot, &version).await?;
                tx.commit().await.map_err(daimyo_store::StoreError::from)?;
                return Ok(reply);
            }
            drop(tx);
            let restore_ms =
                u64::try_from(restore_started.elapsed().as_millis()).unwrap_or(u64::MAX);
            span.record("restore_ms", restore_ms);
            let result = self
                .dispatch(
                    principal, &member, &pod, &slot, &req, &span, queue_ms, restore_ms,
                )
                .await;
            if !matches!(result, Err(SandboxError::SlotMissing)) || repeat {
                return result;
            }
            repeat = true;
        }
    }

    #[allow(clippy::too_many_arguments)]
    async fn dispatch(
        &self,
        principal: &Principal,
        member: &Member,
        pod: &SandboxRow,
        slot: &Slot,
        req: &Request,
        span: &tracing::Span,
        queue_ms: u64,
        restore_ms: u64,
    ) -> Result<Reply> {
        let nix = self.member_nix(&member.class);
        let check = |argv| checked(argv, identity(slot).as_ref());
        let reply = match req.clone() {
            Request::Start {
                id,
                command,
                cwd,
                env,
                stdin,
                timeout_ms,
                read_only,
                background,
                tool_call_id,
                label,
            } => {
                if let Err(msg) = daimyo_exec::proto::validate_job_id(&id) {
                    return Ok(Reply::failed(msg));
                }
                let requested = Duration::from_millis(timeout_ms);
                let remaining = (pod.expires_at - Utc::now()).to_std().unwrap_or_default();
                if remaining.is_zero() {
                    return Err(retry(
                        ProblemKind::Conflict,
                        "the swarm's swarm pod is expiring; retry",
                        5,
                    ));
                }
                let max_allowed = SHELL_MAX.min(remaining);
                let timeout = requested.min(max_allowed);
                let timeout_clamped = requested > timeout;
                let effective_timeout_ms = u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX);
                span.record("timeout_clamped", timeout_clamped);
                if background
                    && let Ok(session_id) = daimyo_types::ids::SessionId::new(&member.session)
                {
                    let mut tx = self.store.org_tx(&member.org).await?;
                    daimyo_store::session_jobs::register_remote_command(
                        &mut tx,
                        &session_id,
                        member.org.as_str(),
                        &id,
                        &command,
                        &cwd,
                        &tool_call_id,
                        &label,
                    )
                    .await?;
                    tx.commit().await.map_err(daimyo_store::StoreError::from)?;
                }
                let start_req = Request::Start {
                    id: id.clone(),
                    command,
                    cwd,
                    env,
                    stdin,
                    timeout_ms: effective_timeout_ms,
                    read_only,
                    background,
                    tool_call_id,
                    label,
                };
                let input =
                    serde_json::to_vec(&start_req).map_err(|err| SandboxError::Invalid {
                        detail: err.to_string(),
                    })?;
                let argv = crate::exec::bounded_argv(
                    check(start_job_argv(&member.class, nix, read_only)),
                    OP_TIMEOUT,
                );
                let (argv, framed_stdin) = inline_stdin_argv(argv, input);
                let out = self
                    .run_in(
                        principal,
                        pod,
                        slot,
                        argv,
                        Vec::new(),
                        framed_stdin,
                        OP_TIMEOUT,
                        OP_REPLY_CAP,
                        Some(member.spec.push_fence),
                    )
                    .await?;
                match serde_json::from_slice::<Reply>(&out.stdout) {
                    Ok(Reply::JobStarted { id, state, .. }) => Reply::JobStarted {
                        id,
                        state,
                        queue_ms,
                        restore_ms,
                        timeout_clamped,
                        effective_timeout_ms: Some(effective_timeout_ms),
                    },
                    Ok(other) => other,
                    Err(err) => {
                        let stderr = String::from_utf8_lossy(&out.stderr);
                        if background
                            && let Ok(session_id) =
                                daimyo_types::ids::SessionId::new(&member.session)
                        {
                            let mut tx = self.store.org_tx(&member.org).await?;
                            let _ = daimyo_store::session_jobs::settle_remote_command(
                                &mut tx,
                                &session_id,
                                &id,
                                daimyo_types::jobs::JobState::Failed,
                                None,
                                &format!("not started: {err}"),
                                Some(0),
                            )
                            .await?;
                            tx.commit().await.map_err(daimyo_store::StoreError::from)?;
                        }
                        Reply::Failed {
                            message: format!(
                                "daimyo-exec start-job answered {err}: {}",
                                stderr.trim()
                            ),
                        }
                    }
                }
            }
            Request::ReadJob {
                id,
                cursor,
                wait_ms,
                max_bytes,
            } => {
                let capped_wait = wait_ms.min(30_000);
                let capped_bytes = max_bytes.clamp(1, 4 * 1024 * 1024);
                let argv = crate::exec::bounded_argv(
                    check(read_job_argv(&id, cursor, capped_wait, capped_bytes)),
                    Duration::from_millis(capped_wait) + SHELL_GRACE,
                );
                let out = self
                    .run_in(
                        principal,
                        pod,
                        slot,
                        argv,
                        Vec::new(),
                        Vec::new(),
                        Duration::from_millis(capped_wait) + SHELL_GRACE,
                        OP_REPLY_CAP,
                        None,
                    )
                    .await?;
                let reply = read_job_reply(&out).inspect_err(|err| {
                    tracing::warn!(
                        sandbox = %pod.id,
                        slot = slot.slot,
                        job = %id,
                        cursor,
                        stdout_len = out.stdout.len(),
                        error = %err,
                        "read-job reply was cut off; the caller may ask again from this cursor"
                    );
                })?;
                if let Reply::JobChunk {
                    ref id,
                    next_cursor,
                    state: JobRunState::Finished,
                    outcome: Some(ref outcome),
                    exec_ms,
                    dropped_bytes,
                    ..
                } = reply
                {
                    span.record("exec_ms", exec_ms);
                    span.record("outcome", outcome.as_str());
                    span.record("dropped_bytes", dropped_bytes);
                    if let Some(code) = outcome.exit_code() {
                        span.record("exit_code", code);
                    }
                    if let Some(sig) = outcome.signal() {
                        span.record("signal", sig);
                    }
                    self.settle_if_registered(member, id, outcome, next_cursor)
                        .await?;
                }
                reply
            }
            Request::StopJob { id } => {
                let argv = crate::exec::bounded_argv(check(stop_job_argv(&id)), OP_TIMEOUT);
                let out = self
                    .run_in(
                        principal,
                        pod,
                        slot,
                        argv,
                        Vec::new(),
                        Vec::new(),
                        OP_TIMEOUT,
                        OP_REPLY_CAP,
                        None,
                    )
                    .await?;
                let reply: Reply = match serde_json::from_slice(&out.stdout) {
                    Ok(r) => r,
                    Err(err) => Reply::Failed {
                        message: format!(
                            "daimyo-exec stop-job answered {err}: {}",
                            String::from_utf8_lossy(&out.stderr).trim()
                        ),
                    },
                };
                if let Reply::JobStopped {
                    ref id,
                    state: JobRunState::Finished,
                    outcome: Some(ref outcome),
                } = reply
                {
                    span.record("outcome", outcome.as_str());
                    if let Some(sig) = outcome.signal() {
                        span.record("signal", sig);
                    }
                    self.settle_if_registered(member, id, outcome, 0).await?;
                }
                reply
            }
            Request::Exec {
                command,
                cwd,
                env,
                stdin,
                timeout_ms,
                max_output_bytes,
                read_only,
            } => {
                // Route foreground exec through durable start + read_job so
                // outcomes, signals, tail output, and timeouts share one path.
                let requested = Duration::from_millis(timeout_ms);
                let remaining = (pod.expires_at - Utc::now()).to_std().unwrap_or_default();
                if remaining.is_zero() {
                    return Err(retry(
                        ProblemKind::Conflict,
                        "the swarm's swarm pod is expiring; retry",
                        5,
                    ));
                }
                let max_allowed = SHELL_DEFAULT_MAX.min(SHELL_MAX).min(remaining);
                let timeout = requested.min(max_allowed);
                let timeout_clamped = requested > timeout;
                let effective_timeout_ms = u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX);
                let job_id = format!("fg-{}", ulid::Ulid::generate());
                let start_req = Request::Start {
                    id: job_id.clone(),
                    command,
                    cwd,
                    env,
                    stdin,
                    timeout_ms: effective_timeout_ms,
                    read_only,
                    background: false,
                    tool_call_id: String::new(),
                    label: String::new(),
                };
                let input =
                    serde_json::to_vec(&start_req).map_err(|err| SandboxError::Invalid {
                        detail: err.to_string(),
                    })?;
                let argv = crate::exec::bounded_argv(
                    check(start_job_argv(&member.class, nix, read_only)),
                    OP_TIMEOUT,
                );
                let (argv, framed_stdin) = inline_stdin_argv(argv, input);
                let start_out = self
                    .run_in(
                        principal,
                        pod,
                        slot,
                        argv,
                        Vec::new(),
                        framed_stdin,
                        OP_TIMEOUT,
                        OP_REPLY_CAP,
                        Some(member.spec.push_fence),
                    )
                    .await?;
                match serde_json::from_slice::<Reply>(&start_out.stdout) {
                    Ok(Reply::JobStarted { .. }) => {}
                    Ok(Reply::Failed { message }) => {
                        return Ok(Reply::Exec {
                            outcome: ExecOutcome::NotStarted(message),
                            exit_code: None,
                            stdout: Vec::new(),
                            stderr: Vec::new(),
                            truncated: false,
                            stdout_dropped_bytes: 0,
                            stderr_dropped_bytes: 0,
                            timed_out: false,
                            queue_ms,
                            restore_ms,
                            exec_ms: 0,
                            timeout_clamped,
                            effective_timeout_ms: Some(effective_timeout_ms),
                        });
                    }
                    other => {
                        let msg = match other {
                            Err(e) => format!(
                                "start-job parse error {e}: {}",
                                String::from_utf8_lossy(&start_out.stderr).trim()
                            ),
                            Ok(r) => format!("unexpected start-job reply: {r:?}"),
                        };
                        return Ok(Reply::Exec {
                            outcome: ExecOutcome::NotStarted(msg),
                            exit_code: None,
                            stdout: Vec::new(),
                            stderr: Vec::new(),
                            truncated: false,
                            stdout_dropped_bytes: 0,
                            stderr_dropped_bytes: 0,
                            timed_out: false,
                            queue_ms,
                            restore_ms,
                            exec_ms: 0,
                            timeout_clamped,
                            effective_timeout_ms: Some(effective_timeout_ms),
                        });
                    }
                }
                let cap = usize::try_from(max_output_bytes).unwrap_or(usize::MAX);
                let mut cursor = 0u64;
                let mut combined = Vec::new();
                let mut dropped_bytes = 0u64;
                let mut exec_ms = 0u64;
                let outcome = loop {
                    let read_argv = crate::exec::bounded_argv(
                        check(read_job_argv(&job_id, cursor, 15_000, 1024 * 1024)),
                        Duration::from_secs(30),
                    );
                    let chunk_out = self
                        .run_in(
                            principal,
                            pod,
                            slot,
                            read_argv,
                            Vec::new(),
                            Vec::new(),
                            Duration::from_secs(30),
                            OP_REPLY_CAP,
                            None,
                        )
                        .await?;
                    match serde_json::from_slice::<Reply>(&chunk_out.stdout) {
                        Ok(Reply::JobChunk {
                            bytes,
                            next_cursor,
                            state,
                            outcome,
                            exec_ms: ems,
                            dropped_bytes: db,
                            ..
                        }) => {
                            cursor = next_cursor;
                            exec_ms = ems;
                            dropped_bytes = dropped_bytes.max(db);
                            push_tail_capped(&mut combined, &bytes, cap, &mut dropped_bytes);
                            if state == JobRunState::Finished {
                                break outcome.unwrap_or_else(|| {
                                    ExecOutcome::Lost("job finished without outcome".to_owned())
                                });
                            }
                        }
                        Ok(Reply::Failed { message }) => break ExecOutcome::Lost(message),
                        Ok(other) => {
                            break ExecOutcome::Lost(format!(
                                "unexpected read-job reply: {other:?}"
                            ));
                        }
                        Err(err) => {
                            break ExecOutcome::Lost(format!(
                                "read-job parse error {err}: {}",
                                String::from_utf8_lossy(&chunk_out.stderr).trim()
                            ));
                        }
                    }
                };
                span.record("exec_ms", exec_ms);
                span.record("outcome", outcome.as_str());
                span.record("dropped_bytes", dropped_bytes);
                span.record("timeout_clamped", timeout_clamped);
                if let Some(code) = outcome.exit_code() {
                    span.record("exit_code", code);
                }
                if let Some(sig) = outcome.signal() {
                    span.record("signal", sig);
                }
                Reply::Exec {
                    exit_code: outcome.exit_code(),
                    timed_out: outcome.is_timed_out(),
                    outcome,
                    stdout: combined,
                    stderr: Vec::new(),
                    truncated: dropped_bytes > 0,
                    stdout_dropped_bytes: dropped_bytes,
                    stderr_dropped_bytes: 0,
                    queue_ms,
                    restore_ms,
                    exec_ms,
                    timeout_clamped,
                    effective_timeout_ms: Some(effective_timeout_ms),
                }
            }
            op => {
                // Enforce Landlock read-only confinement on non-Write file ops.
                let read_only = op_read_only(&op);
                let input = serde_json::to_vec(&op).map_err(|err| SandboxError::Invalid {
                    detail: err.to_string(),
                })?;
                let argv = crate::exec::bounded_argv(
                    check(op_argv(&member.class, nix, read_only)),
                    OP_TIMEOUT,
                );
                let (argv, stdin) = inline_stdin_argv(argv, input);
                let out = self
                    .run_in(
                        principal,
                        pod,
                        slot,
                        argv,
                        Vec::new(),
                        stdin,
                        OP_TIMEOUT,
                        OP_REPLY_CAP,
                        None,
                    )
                    .await?;
                if out.stdout_dropped > 0 || out.stderr_dropped > 0 {
                    tracing::warn!(
                        sandbox = %pod.id,
                        slot = slot.slot,
                        cap = OP_REPLY_CAP,
                        "daimyo-exec op reply exceeded cap"
                    );
                    return Ok(Reply::TooLarge {
                        size: OP_REPLY_CAP as u64,
                    });
                }
                match serde_json::from_slice(&out.stdout) {
                    Ok(reply) => reply,
                    Err(err) => {
                        let stderr = String::from_utf8_lossy(&out.stderr);
                        tracing::warn!(
                            sandbox = %pod.id,
                            slot = slot.slot,
                            exit_code = ?out.exit_code,
                            stdout_len = out.stdout.len(),
                            stderr = stderr.trim(),
                            error = %err,
                            "daimyo-exec op returned unparseable JSON"
                        );
                        Reply::Failed {
                            message: format!("daimyo-exec op answered {err}: {}", stderr.trim()),
                        }
                    }
                }
            }
        };
        Ok(reply)
    }

    async fn settle_if_registered(
        &self,
        member: &Member,
        job_id: &str,
        outcome: &ExecOutcome,
        cursor: u64,
    ) -> Result<()> {
        let Ok(session_id) = daimyo_types::ids::SessionId::new(&member.session) else {
            return Ok(());
        };
        let (state, exit_code, summary) = outcome_to_session_job(outcome);
        let mut tx = self.store.org_tx(&member.org).await?;
        let _ = daimyo_store::session_jobs::settle_remote_command(
            &mut tx,
            &session_id,
            job_id,
            state,
            exit_code,
            &summary,
            Some(cursor),
        )
        .await?;
        tx.commit().await.map_err(daimyo_store::StoreError::from)?;
        Ok(())
    }

    /// Materializes the member's mounts in its container once per bind.
    pub(super) async fn prepare(
        &self,
        member: &Member,
        pod: &SandboxRow,
        slot: &Slot,
        probe: bool,
    ) -> Result<Slot> {
        if slot.sandbox_id != pod.id {
            return Err(retry(ProblemKind::Conflict, "the swarm pod changed", 1));
        }
        let (service, org, session) = (self.clone(), member.org.clone(), member.session.clone());
        let (pod, slot) = (pod.clone(), slot.clone());
        detached(async move {
            service
                .prepare_mounts(&org, &session, &pod, &slot, probe)
                .await
        })
        .await
    }

    /// A sync point of `principal`'s member container: commits what changed in its
    /// writable mounts as new versions. Returns how many changed; zero
    /// without a bound container.
    ///
    /// With `park` the member ended its turn: once everything is saved, its
    /// container may be taken for somebody who waits.
    pub async fn swarm_sandbox_sync(
        &self,
        principal: &Principal,
        park: bool,
    ) -> std::result::Result<usize, Problem> {
        self.swarm_sandbox_sync_inner(principal, park)
            .await
            .map_err(Into::into)
    }

    async fn swarm_sandbox_sync_inner(&self, principal: &Principal, park: bool) -> Result<usize> {
        let Some(member) = self.member(principal).await? else {
            return Ok(0);
        };
        let mut tx = self.store.org_tx(&member.org).await?;
        let held = swarm_sandbox_slots::held_by(&mut tx, &member.swarm, &member.session).await?;
        let pod = match &held {
            Some(slot) => sandboxes::get(&mut tx, &slot.sandbox_id).await?,
            None => None,
        };
        drop(tx);
        let Some(slot) = held else {
            return Ok(0);
        };
        let Some(pod) = pod.filter(|p| p.state == SandboxState::Ready) else {
            return Err(retry(
                ProblemKind::Unavailable,
                "workspace pod unavailable",
                1,
            ));
        };
        if slot.is_quarantined() {
            return Err(quarantined_refusal(&slot));
        }
        if slot.state != SlotState::Bound {
            return Err(retry(ProblemKind::Conflict, "workspace releasing", 1));
        }
        if !slot.prepared {
            return Err(retry(ProblemKind::Conflict, "workspace not prepared", 1));
        }
        // The save itself refuses a slot whose files are gone, and that is
        // then handled below. Only parking, which may save nothing, asks first.
        let slot = self.prepare(&member, &pod, &slot, park).await?;
        if park {
            let mut tx = self.store.org_tx(&member.org).await?;
            let busy =
                daimyo_store::session_jobs::has_live_remote_commands(&mut tx, &member.session)
                    .await?;
            drop(tx);
            if busy {
                return Err(retry(
                    ProblemKind::Conflict,
                    "cannot park or save slot as final while a remote job is live",
                    2,
                ));
            }
        }
        // One save of a session at a time here: a caller that gave up waiting
        // leaves its save running, and the next one starts from its result.
        let turn = self.sync_turn(&member.session).lock_owned().await;
        let service = self.clone();
        detached(async move {
            let _turn = turn;
            let changed = match service
                .sync_mounts(&member.org, &member.session, &pod, &slot, false)
                .await
            {
                Ok(n) => n,
                Err(_) if matches!(service.intact(&pod, &slot).await, Ok(false)) => {
                    service.prepare(&member, &pod, &slot, true).await?;
                    return Ok(0);
                }
                Err(e) => return Err(e),
            };
            if park {
                let mut tx = service.store.org_tx(&member.org).await?;
                swarm_sandbox_slots::park(&mut tx, &slot).await?;
                tx.commit().await.map_err(daimyo_store::StoreError::from)?;
            }
            Ok(changed)
        })
        .await
    }

    /// The lock ordering this process's saves of `session`.
    fn sync_turn(&self, session: &str) -> Arc<tokio::sync::Mutex<()>> {
        let mut turns = self.syncs.lock().unwrap_or_else(PoisonError::into_inner);
        turns.retain(|_, turn| turn.strong_count() > 0);
        if let Some(turn) = turns.get(session).and_then(Weak::upgrade) {
            return turn;
        }
        let turn = Arc::default();
        turns.insert(session.to_owned(), Arc::downgrade(&turn));
        turn
    }

    /// The member's container and the pod it is in, starting the pod and
    /// waiting for either as long as a request may wait ([`HOLD`]). The
    /// member's place is kept in between its requests.
    async fn place(&self, member: &Member) -> Result<(SandboxRow, Slot)> {
        let mut wake = LogWake::work(&self.store, WAKE_TOPIC);
        let deadline = tokio::time::Instant::now() + HOLD;
        loop {
            let waiting = match self.swarm_pod(member).await? {
                Ok(pod) => match self.bind(member, &pod).await? {
                    Ok(slot) => return Ok((pod, slot)),
                    Err(waiting) => waiting,
                },
                Err(waiting) => waiting,
            };
            let left = deadline.saturating_duration_since(tokio::time::Instant::now());
            if left.is_zero() {
                return Err(waiting.refusal());
            }
            let _ = tokio::time::timeout(left.min(WAIT_BACKSTOP), wake.changed()).await;
        }
    }

    /// The swarm's ready swarm pod, or what to wait for: starts one when it
    /// has none, or only a failed or deleted one.
    pub(super) async fn swarm_pod(
        &self,
        member: &Member,
    ) -> Result<std::result::Result<SandboxRow, Waiting>> {
        loop {
            let mut tx = self.store.org_tx(&member.org).await?;
            let head = swarm_sandbox_slots::lock(&mut tx, &member.swarm)
                .await?
                .ok_or_else(|| SandboxError::NotFound {
                    id: member.swarm.clone(),
                })?;
            if head.swarm_state != "open" {
                return Err(refused(
                    ProblemKind::Conflict,
                    format!("swarm {} is {}", member.swarm, head.swarm_state),
                ));
            }
            let current = match &head.sandbox_id {
                Some(id) => sandboxes::get(&mut tx, id).await?,
                None => None,
            };
            match current {
                Some(row) if row.state == SandboxState::Ready => return Ok(Ok(row)),
                Some(row) if row.state == SandboxState::Creating => {
                    queue::want(&mut tx, &member.swarm, &member.session).await?;
                    let reason = queue::waiting_reason(&mut tx, &row.id).await?;
                    tx.commit().await.map_err(daimyo_store::StoreError::from)?;
                    return Ok(Err(Waiting::Pod { id: row.id, reason }));
                }
                // A pod that failed lately is not relaunched on every call:
                // a bad image or an unschedulable pod would otherwise start
                // one pod per call.
                Some(row)
                    if row.state == SandboxState::Failed
                        && Utc::now() - row.updated_at < RELAUNCH_AFTER =>
                {
                    return Err(retry(
                        ProblemKind::Unavailable,
                        format!(
                            "the swarm's swarm pod {} failed to start{}",
                            row.id,
                            row.failure_message
                                .as_deref()
                                .map(|m| format!(": {m}"))
                                .unwrap_or_default()
                        ),
                        30,
                    ));
                }
                Some(row) => {
                    swarm_sandbox_slots::clear_pod(&mut tx, &member.swarm, &row.id).await?;
                }
                None => {}
            }
            self.start_swarm_pod(tx, member, &head).await?;
        }
    }

    /// Inserts the pod's sandbox row and slots, commits, and launches it in
    /// a task of its own (a caller going away must not strand it).
    async fn start_swarm_pod(
        &self,
        mut tx: sqlx::Transaction<'_, sqlx::Postgres>,
        member: &Member,
        head: &SandboxHead,
    ) -> Result<()> {
        let owner: Principal = head
            .principal
            .clone()
            .and_then(|p| serde_json::from_value(p).ok())
            .ok_or_else(|| SandboxError::Invalid {
                detail: format!("swarm {} has no sandbox principal", member.swarm),
            })?;
        // The declarer must still be allowed to create the class's sandboxes.
        self.authorize(
            &owner,
            Action::SandboxCreate,
            Resource::SandboxClass {
                org: member.org.clone(),
                class: member.spec.class.clone(),
            },
        )
        .await?;
        let class = &member.class;
        let shared = class.swarm.clone().unwrap_or_default();
        let image = resolve_image(class, None)?;
        let machine_roles = swarm_sandbox_slots::machine_roles(&mut tx, &member.swarm).await?;
        let mut pools: Vec<&Value> = vec![&head.roles];
        pools.extend(machine_roles.iter());
        let containers = container_count(&member.spec, &pools);
        if containers > MAX_MEMBER_CONTAINERS {
            return Err(SandboxError::Invalid {
                detail: format!(
                    "the sandbox roles of swarm {} add up to {containers} containers; at most \
                     {MAX_MEMBER_CONTAINERS} fit one pod",
                    member.swarm
                ),
            });
        }
        let max_ttl = TimeDelta::from_std(class.max_ttl.to_std()).unwrap_or(TimeDelta::MAX);
        let expires_at = head.expires_at.min(Utc::now() + max_ttl);
        let ttl = expires_at - Utc::now();
        if ttl < SHORTEST_POD.min(max_ttl) {
            return Err(refused(
                ProblemKind::Conflict,
                format!("swarm {} has no time left", member.swarm),
            ));
        }
        let over_quota = matches!(
            self.enforce_quota(&mut tx, &member.org).await,
            Err(SandboxError::Quota { .. })
        );
        let id = ulid::Ulid::generate().to_string();
        sandboxes::insert(
            &mut tx,
            &sandboxes::NewSandbox {
                id: id.clone(),
                org: member.org.clone(),
                class: member.spec.class.clone(),
                owner_kind: OwnerKind::Principal,
                owner: owner.sub(),
                image: image.clone(),
                expires_at,
                labels: json!({"swarm": member.swarm, "swarmSandbox": true}),
                pod: manifest::pod_name(&id),
            },
        )
        .await?;
        self.emit(&mut tx, &member.org, &id, SandboxState::Creating, None)
            .await?;
        let idle_s = i32::try_from(shared.idle_ttl().as_secs()).unwrap_or(i32::MAX);
        swarm_sandbox_slots::set_pod(
            &mut tx,
            &member.swarm,
            member.org.as_str(),
            &id,
            i32::try_from(containers).unwrap_or(i32::MAX),
            idle_s,
        )
        .await?;
        queue::begin_launch(&mut tx, member.org.as_str(), &member.swarm, &id).await?;
        if over_quota {
            // Mark waiting_for = 'org' inside the same transaction so
            // count_active_by_org never counts this queued launch against itself.
            queue::set_waiting(
                &mut tx,
                &id,
                Some((
                    queue::WaitFor::Org,
                    "the org runs as many sandboxes as its quota allows",
                )),
            )
            .await?;
        }
        queue::want(&mut tx, &member.swarm, &member.session).await?;
        tx.commit().await.map_err(daimyo_store::StoreError::from)?;
        tracing::info!(
            org = %member.org, swarm = %member.swarm, sandbox = %id, containers,
            "starting a swarm pod"
        );

        self.spawn_launch(member.org.clone(), id);
        Ok(())
    }

    /// The slot the member holds, binding a free one on first use.
    pub(super) async fn bind(
        &self,
        member: &Member,
        pod: &SandboxRow,
    ) -> Result<std::result::Result<Slot, Waiting>> {
        let mut tx = self.store.org_tx(&member.org).await?;
        let bind = swarm_sandbox_slots::bind(
            &mut tx,
            &member.swarm,
            &pod.id,
            &member.session,
            &member.alias,
        )
        .await?;
        tx.commit().await.map_err(daimyo_store::StoreError::from)?;
        Ok(match bind {
            Bind::Bound(slot) => Ok(slot),
            Bind::Releasing(_) => Err(Waiting::Reset),
            Bind::Quarantined(slot) => return Err(quarantined_refusal(&slot)),
            Bind::Draining => Err(Waiting::Replacement),
            Bind::Full { slots } => Err(Waiting::Slot { slots }),
        })
    }

    /// Runs `argv` in the slot's container and collects its output, each
    /// stream capped at `cap` bytes.
    #[allow(clippy::too_many_arguments)]
    pub(super) async fn run_in(
        &self,
        principal: &Principal,
        pod: &SandboxRow,
        slot: &Slot,
        argv: Vec<String>,
        env: Vec<(String, String)>,
        stdin: Vec<u8>,
        timeout: Duration,
        cap: usize,
        git: Option<PushFence>,
    ) -> Result<Collected> {
        let req = ExecRequest {
            command: argv,
            cwd: None,
            env,
            timeout_seconds: Some(timeout.as_secs()),
            git_fence: None,
        };
        let mut hidden_env = Vec::new();
        // A shell command gets the git proxy token (an exec of its own);
        // file operations get nothing.
        if let Some(push_fence) = git
            && let Some(hook) = &self.member_exec_env
        {
            let exec_id = ulid::Ulid::generate().to_string();
            hidden_env = hook
                .env(ExecEnvContext {
                    principal,
                    sandbox: &pod.id,
                    exec: &exec_id,
                    timeout,
                    git_fence: None,
                    held_leases: push_fence == PushFence::Lease,
                    env: &req.env,
                })
                .await?;
        }
        let pods = self.pods(&member_org(pod)?);
        let container = manifest::slot_container(u32::try_from(slot.slot).unwrap_or(0));
        let target = Target {
            pods: &pods,
            sandbox: &pod.id,
            pod: pod.pod.as_deref().unwrap_or(""),
            container: &container,
        };
        let result = if stdin.is_empty() {
            crate::exec::exec(target, &req, &hidden_env, None, timeout).await
        } else {
            crate::exec::exec_framed(target, &req, &hidden_env, stdin.into(), timeout).await
        };
        let mut events = self.on_pod(pod, result).await?;
        let mut out = Collected::default();
        while let Some(event) = events.next().await {
            match event? {
                ExecEvent::Stdout { data, encoding } => {
                    push_tail_capped(
                        &mut out.stdout,
                        &chunk(data, encoding),
                        cap,
                        &mut out.stdout_dropped,
                    );
                }
                ExecEvent::Stderr { data, encoding } => {
                    push_tail_capped(
                        &mut out.stderr,
                        &chunk(data, encoding),
                        cap,
                        &mut out.stderr_dropped,
                    );
                }
                ExecEvent::Exit {
                    exit_code,
                    timed_out,
                } => {
                    out.exit_code = exit_code;
                    out.timed_out = timed_out;
                }
            }
        }
        if out.exit_code == Some(daimyo_exec::marker::LOST) && !self.intact(pod, slot).await? {
            return Err(SandboxError::SlotMissing);
        }
        Ok(out)
    }

    /// One sweep: poll live durable remote jobs (so cold sessions wake and
    /// lost pods settle cleanly), reset and free slots of members that are
    /// gone, and retire closed, idle or fully drained pods.
    pub async fn sweep_swarm_pods(&self) -> Result<()> {
        self.adopt_launches().await?;
        self.poll_live_remote_jobs().await?;
        let mut conn = self.store.engine_conn().await?;
        let now = Utc::now();
        swarm_sandbox_slots::park_cold(&mut conn).await?;
        let slots =
            swarm_sandbox_slots::to_release(&mut conn, now - RELEASE_STUCK, SWEEP_BATCH).await?;
        drop(conn);
        futures::stream::iter(slots)
            .for_each_concurrent(RELEASE_CONCURRENCY, |slot| async move {
                if let Err(err) = self.release(&slot).await {
                    tracing::warn!(
                        sandbox = %slot.sandbox_id, slot = slot.slot, error = %err,
                        "releasing a member container failed"
                    );
                }
            })
            .await;
        let mut conn = self.store.engine_conn().await?;
        let retire = swarm_sandbox_slots::to_retire(&mut conn, now, SWEEP_BATCH).await?;
        drop(conn);
        for (swarm, org, sandbox) in retire {
            if let Err(err) = self.retire_swarm_pod(&swarm, &org, &sandbox).await {
                tracing::warn!(%swarm, %sandbox, error = %err, "retiring a swarm pod failed");
            }
        }
        Ok(())
    }

    /// Fences the slot `releasing`, resets its container, then frees it.
    async fn release(&self, slot: &Slot) -> Result<()> {
        let Some(session) = slot.session_id.as_deref() else {
            return Ok(());
        };
        let guard = super::swarm_sandbox_vfs::workspace_guard(&self.store, session).await?;
        let result = tokio::select! {
            biased;
            () = guard.lost() => Err(SandboxError::Exec("workspace release lock lost".into())),
            result = self.release_locked(slot) => result,
        };
        guard.release().await?;
        result
    }

    async fn release_locked(&self, slot: &Slot) -> Result<()> {
        let org = OrgName::new(&slot.org_id).map_err(|source| {
            daimyo_store::StoreError::invalid_id("org", slot.org_id.clone(), source)
        })?;
        let mut tx = self.store.org_tx(&org).await?;
        let fenced = match slot.state {
            SlotState::Bound => swarm_sandbox_slots::begin_release(&mut tx, slot).await?,
            SlotState::Releasing => {
                swarm_sandbox_slots::retry_release(
                    &mut tx,
                    &slot.sandbox_id,
                    slot.slot,
                    slot.generation,
                )
                .await?
            }
            SlotState::Free => None,
        };
        let pod = sandboxes::get(&mut tx, &slot.sandbox_id).await?;
        tx.commit().await.map_err(daimyo_store::StoreError::from)?;
        let Some(mut fenced) = fenced else {
            tracing::debug!(
                %org,
                swarm = %slot.swarm_id,
                sandbox = %slot.sandbox_id,
                slot = slot.slot,
                session = ?slot.session_id,
                state = ?slot.state,
                generation = slot.generation,
                "skipping member container release; slot changed or has a live remote job"
            );
            return Ok(());
        };
        // A pod that is not serving holds nothing to reset: it is replaced
        // whole before anyone binds again.
        if let Some(pod) = pod.filter(|pod| pod.state == SandboxState::Ready) {
            // Never reset (or consume the reset budget) while the last
            // writable copy might still be in this container.
            // An interrupted restore is never a valid snapshot.
            let saved = match fenced.prepared {
                true => match self.intact(&pod, &fenced).await {
                    Ok(true) => self.save(&org, &pod, &fenced).await,
                    Ok(false) => Ok(()),
                    Err(err) => Err(err),
                },
                false => Ok(()),
            };
            if fenced.prepared
                && matches!(self.intact(&pod, &fenced).await, Ok(false))
                && let Some(lost) = self.invalidate(&org, &fenced).await?
            {
                fenced = lost;
                log_loss(&fenced, "released");
            } else if let Err(err) = saved {
                let save_err = classify_save_error(&err.to_string());
                let mut tx = self.store.org_tx(&org).await?;
                let failed = swarm_sandbox_slots::fail_save(&mut tx, &fenced, &save_err).await?;
                tx.commit().await.map_err(daimyo_store::StoreError::from)?;
                let Some(failed) = failed else {
                    return Err(err);
                };
                tracing::warn!(%org, swarm = %slot.swarm_id, sandbox = %slot.sandbox_id,
                    slot = slot.slot, session = ?slot.session_id, failures = failed.save_failures,
                    error = %save_err, "a member workspace could not be saved");
                fenced = failed;
                if fenced.save_failures < swarm_sandbox_slots::SAVE_FAILURE_LIMIT {
                    return Err(err);
                }
                if let Err(rescue_err) = self.rescue(&org, &pod, &fenced, &save_err).await {
                    let rescue_msg = rescue_err.to_string();
                    let combined_err =
                        classify_save_error(&format!("{save_err}; rescue failed: {rescue_msg}"));
                    if is_fd_exhaustion_error(&save_err) || is_fd_exhaustion_error(&rescue_msg) {
                        let mut tx = self.store.org_tx(&org).await?;
                        let quarantined =
                            swarm_sandbox_slots::quarantine_slot(&mut tx, &fenced, &combined_err)
                                .await?;
                        tx.commit().await.map_err(daimyo_store::StoreError::from)?;
                        if quarantined.is_some() {
                            tracing::error!(
                                %org, swarm = %slot.swarm_id, sandbox = %slot.sandbox_id,
                                slot = slot.slot, session = ?slot.session_id,
                                failures = fenced.save_failures,
                                error = %combined_err,
                                "quarantined member container slot after save and tar rescue failed with FD exhaustion (EMFILE)"
                            );
                        }
                    } else {
                        tracing::warn!(
                            %org, swarm = %slot.swarm_id, sandbox = %slot.sandbox_id,
                            slot = slot.slot, session = ?slot.session_id,
                            failures = fenced.save_failures,
                            save_error = %save_err,
                            rescue_error = %rescue_msg,
                            "tar rescue failed after save-failure threshold; keeping slot for retry"
                        );
                    }
                    return Err(rescue_err);
                }
            }
            // A slow sync may outlive the original fence. Take a fresh
            // generation before touching the container, even on success.
            let mut tx = self.store.org_tx(&org).await?;
            let discarded = swarm_sandbox_slots::discard_workspace(&mut tx, &fenced).await?;
            tx.commit().await.map_err(daimyo_store::StoreError::from)?;
            let Some(current) = discarded else {
                return Ok(());
            };
            fenced = current;
            let reset =
                tokio::time::timeout(RESET_TIMEOUT, self.reset_container(&org, &pod, &fenced))
                    .await
                    .unwrap_or_else(|_| {
                        Err(SandboxError::Exec(
                            "member container reset timed out".into(),
                        ))
                    });
            if let Err(err) = reset {
                let mut tx = self.store.org_tx(&org).await?;
                let failures = swarm_sandbox_slots::fail_reset(&mut tx, &fenced).await?;
                tx.commit().await.map_err(daimyo_store::StoreError::from)?;
                if failures == Some(swarm_sandbox_slots::RESET_FAILURE_LIMIT) {
                    tracing::warn!(%org, swarm = %slot.swarm_id, sandbox = %slot.sandbox_id,
                        slot = slot.slot, error = %err, "draining swarm pod after repeated reset failures");
                }
                return Err(err);
            }
        }
        let mut tx = self.store.org_tx(&org).await?;
        let released = swarm_sandbox_slots::finish_release(
            &mut tx,
            &slot.sandbox_id,
            slot.slot,
            fenced.generation,
        )
        .await?;
        tx.commit().await.map_err(daimyo_store::StoreError::from)?;
        if !released {
            return Ok(());
        }
        tracing::info!(
            %org, swarm = %slot.swarm_id, sandbox = %slot.sandbox_id, slot = slot.slot,
            "released a member container"
        );
        Ok(())
    }

    /// The last save of a slot that is being given back.
    async fn save(&self, org: &OrgName, pod: &SandboxRow, slot: &Slot) -> Result<()> {
        let session = slot.session_id.as_deref().unwrap_or("");
        tokio::time::timeout(
            SAVE_TIMEOUT,
            self.sync_mounts(org, session, pod, slot, true),
        )
        .await
        .unwrap_or_else(|_| {
            Err(SandboxError::Exec(format!(
                "the save took over {}s",
                SAVE_TIMEOUT.as_secs()
            )))
        })
        .map(|_| ())
    }

    async fn reset_container(&self, org: &OrgName, pod: &SandboxRow, slot: &Slot) -> Result<()> {
        let pods = self.pods(org);
        let container = manifest::slot_container(u32::try_from(slot.slot).unwrap_or(0));
        let req = ExecRequest {
            command: reset_argv(),
            cwd: None,
            env: Vec::new(),
            timeout_seconds: Some(RESET_TIMEOUT.as_secs()),
            git_fence: None,
        };
        let target = Target {
            pods: &pods,
            sandbox: &pod.id,
            pod: pod.pod.as_deref().unwrap_or(""),
            container: &container,
        };
        let mut events = crate::exec::exec(target, &req, &[], None, RESET_TIMEOUT).await?;
        let mut exit = None;
        let mut stderr = Vec::new();
        while let Some(event) = events.next().await {
            match event? {
                ExecEvent::Exit { exit_code, .. } => exit = exit_code,
                ExecEvent::Stderr { data, encoding } => {
                    let mut dropped = 0u64;
                    push_tail_capped(&mut stderr, &chunk(data, encoding), 4096, &mut dropped);
                }
                ExecEvent::Stdout { .. } => {}
            }
        }
        if exit != Some(0) {
            return Err(SandboxError::Exec(format!(
                "daimyo-exec reset exited {exit:?}: {}",
                String::from_utf8_lossy(&stderr).trim()
            )));
        }
        Ok(())
    }

    /// Deletes a retired pod and forgets only its own slots.
    async fn retire_swarm_pod(&self, swarm: &str, org: &str, sandbox: &str) -> Result<()> {
        let org = OrgName::new(org).map_err(|source| {
            daimyo_store::StoreError::invalid_id("org", org.to_owned(), source)
        })?;
        let mut tx = self.store.org_tx(&org).await?;
        let row = sandboxes::get(&mut tx, sandbox).await?;
        drop(tx);
        if let Some(row) = &row
            && row.state != SandboxState::Deleted
        {
            self.destroy(row).await?;
        }
        let mut tx = self.store.org_tx(&org).await?;
        swarm_sandbox_slots::clear_pod(&mut tx, swarm, sandbox).await?;
        notify_work(&mut tx, WAKE_TOPIC).await?;
        tx.commit().await.map_err(daimyo_store::StoreError::from)?;
        tracing::info!(%org, %swarm, %sandbox, "retired a swarm pod");
        Ok(())
    }

    async fn poll_live_remote_jobs(&self) -> Result<()> {
        let mut conn = self.store.engine_conn().await?;
        let jobs = daimyo_store::session_jobs::live_remote_commands(&mut conn, SWEEP_BATCH).await?;
        drop(conn);
        let not_found_grace = TimeDelta::from_std(OP_TIMEOUT).unwrap_or(TimeDelta::minutes(2));
        for (org_str, session_str, job_id, created_at) in jobs {
            let (Ok(org), Ok(session_id)) = (
                OrgName::new(&org_str),
                daimyo_types::ids::SessionId::new(&session_str),
            ) else {
                continue;
            };
            let mut tx = self.store.org_tx(&org).await?;
            let session_row = daimyo_store::sessions::get(&mut tx, &session_id).await?;
            let Some(swarm_id) = session_row.and_then(|r| r.swarm_id) else {
                continue;
            };
            let slot = swarm_sandbox_slots::held_by(&mut tx, &swarm_id, &session_str).await?;
            let pod = match &slot {
                Some(s) => sandboxes::get(&mut tx, &s.sandbox_id).await?,
                None => None,
            };
            drop(tx);
            let (Some(slot), Some(pod)) = (slot, pod) else {
                // Slot or pod is gone: settle as lost (never rerun automatically).
                let mut tx = self.store.org_tx(&org).await?;
                let _ = daimyo_store::session_jobs::settle_remote_command(
                    &mut tx,
                    &session_id,
                    &job_id,
                    daimyo_types::jobs::JobState::Lost,
                    None,
                    "lost: sandbox pod or slot terminated",
                    None,
                )
                .await?;
                tx.commit().await.map_err(daimyo_store::StoreError::from)?;
                continue;
            };
            if pod.state != SandboxState::Ready {
                if matches!(pod.state, SandboxState::Failed | SandboxState::Deleted) {
                    let mut tx = self.store.org_tx(&org).await?;
                    let _ = daimyo_store::session_jobs::settle_remote_command(
                        &mut tx,
                        &session_id,
                        &job_id,
                        daimyo_types::jobs::JobState::Lost,
                        None,
                        "lost: sandbox pod terminated",
                        None,
                    )
                    .await?;
                    tx.commit().await.map_err(daimyo_store::StoreError::from)?;
                }
                continue;
            }
            let pods = self.pods(&org);
            let container = manifest::slot_container(u32::try_from(slot.slot).unwrap_or(0));
            let target = Target {
                pods: &pods,
                sandbox: &pod.id,
                pod: pod.pod.as_deref().unwrap_or(""),
                container: &container,
            };
            let req = ExecRequest {
                command: crate::exec::bounded_argv(
                    checked(read_job_argv(&job_id, 0, 0, 1), identity(&slot).as_ref()),
                    Duration::from_secs(15),
                ),
                cwd: None,
                env: Vec::new(),
                timeout_seconds: Some(15),
                git_fence: None,
            };
            let Ok(mut events) =
                crate::exec::exec(target, &req, &[], None, Duration::from_secs(15)).await
            else {
                continue;
            };
            let mut stdout = Vec::new();
            let mut dropped = 0u64;
            while let Some(Ok(event)) = events.next().await {
                if let ExecEvent::Stdout { data, encoding } = event {
                    push_tail_capped(&mut stdout, &chunk(data, encoding), 64 * 1024, &mut dropped);
                }
            }
            if stdout.is_empty()
                && slot.prepared
                && matches!(self.intact(&pod, &slot).await, Ok(false))
            {
                // One member's failed restore must not stop the other polls.
                if let Err(err) = self
                    .prepare_mounts(&org, &session_str, &pod, &slot, true)
                    .await
                {
                    tracing::warn!(%org, session = %session_str, error = %err,
                        "could not restore a lost slot found by a job poll");
                }
                continue;
            }
            match serde_json::from_slice::<Reply>(&stdout) {
                Ok(Reply::JobChunk {
                    state: JobRunState::Finished,
                    outcome: Some(outcome),
                    next_cursor,
                    ..
                }) => {
                    let (state, exit_code, summary) = outcome_to_session_job(&outcome);
                    let mut tx = self.store.org_tx(&org).await?;
                    let _ = daimyo_store::session_jobs::settle_remote_command(
                        &mut tx,
                        &session_id,
                        &job_id,
                        state,
                        exit_code,
                        &summary,
                        Some(next_cursor),
                    )
                    .await?;
                    tx.commit().await.map_err(daimyo_store::StoreError::from)?;
                }
                Ok(Reply::NotFound) if Utc::now() - created_at > not_found_grace => {
                    let mut tx = self.store.org_tx(&org).await?;
                    let settled = daimyo_store::session_jobs::settle_remote_command(
                        &mut tx,
                        &session_id,
                        &job_id,
                        daimyo_types::jobs::JobState::Lost,
                        None,
                        "lost: remote job not found in container",
                        None,
                    )
                    .await?;
                    tx.commit().await.map_err(daimyo_store::StoreError::from)?;
                    if settled.is_some() {
                        tracing::warn!(
                            %org,
                            session = %session_str,
                            job = %job_id,
                            sandbox = %pod.id,
                            slot = slot.slot,
                            "settled missing remote command job as lost"
                        );
                    }
                }
                _ => {}
            }
        }
        Ok(())
    }
}

fn member_org(pod: &SandboxRow) -> Result<OrgName> {
    OrgName::new(&pod.org_id).map_err(|source| {
        daimyo_store::StoreError::invalid_id("org", pod.org_id.clone(), source).into()
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    fn spec(roles: &[&str]) -> SwarmSandboxSpec {
        SwarmSandboxSpec {
            class: "swarm-vm".to_owned(),
            roles: roles.iter().map(|r| (*r).to_owned()).collect(),
            push_fence: Default::default(),
        }
    }

    #[test]
    fn a_read_job_cut_off_is_retryable_and_a_helper_failure_is_an_answer() {
        let collected = |stdout: &[u8], exit_code| Collected {
            stdout: stdout.to_vec(),
            stderr: b"why".to_vec(),
            exit_code,
            ..Collected::default()
        };
        let whole = serde_json::to_vec(&Reply::NotFound).unwrap();
        // No status: the stream broke, whatever part of the reply arrived.
        // Success with half a reply: the rest of stdout was lost.
        for (stdout, code) in [
            (&b""[..], None),
            (&whole[..5], None),
            (&b""[..], Some(0)),
            (&whole[..5], Some(0)),
        ] {
            let problem = read_job_reply(&collected(stdout, code))
                .unwrap_err()
                .problem();
            assert_eq!(problem.status(), 503, "{problem:?}");
            assert!(problem.extra.contains_key("retry_after"), "{problem:?}");
        }
        // The helper said it failed, or answered something else entirely.
        for (stdout, code) in [(&b""[..], Some(199)), (&b"usage"[..], Some(0))] {
            assert!(matches!(
                read_job_reply(&collected(stdout, code)).unwrap(),
                Reply::Failed { message } if message.contains("why")
            ));
        }
        for code in [None, Some(0)] {
            assert_eq!(
                read_job_reply(&collected(&whole, code)).unwrap(),
                Reply::NotFound
            );
        }
    }

    #[test]
    fn containers_add_up_the_sandbox_roles_pools() {
        let swarm = json!({"builder": {"agent": "a", "operation": "o", "max": 3}, "scout": {"agent": "a", "operation": "o", "min": 2}});
        let machine = json!({"reviewer": {"agent": "a", "operation": "o", "min": 1, "max": 2}});
        assert_eq!(
            container_count(&spec(&["builder", "reviewer"]), &[&swarm, &machine]),
            5
        );
        // An unbounded pool counts its min; a role with no pool is one member.
        assert_eq!(
            container_count(&spec(&["scout", "lead"]), &[&swarm, &machine]),
            3
        );
    }

    #[test]
    fn a_shell_command_is_confined_to_the_work_directory_and_its_writable_dirs() {
        let mut class: SandboxClassSpec = serde_json::from_value(json!({
            "image": "registry.example/vm@sha256:0000000000000000000000000000000000000000000000000000000000000000",
            "resources": {"cpu": "4", "memory": "8Gi", "workspace": "20Gi"},
            "defaultTtl": "1h", "maxTtl": "24h",
            "swarm": {"caches": [{"name": "build", "path": "/cache", "size": "20Gi"}]}
        }))
        .unwrap();
        let argv = shell_argv(
            &class,
            true,
            "crates/x",
            false,
            Duration::from_secs(90),
            "cargo test",
        );
        assert_eq!(
            argv,
            [
                EXEC_BIN,
                "shell",
                "--work",
                "/workspace/work",
                "--rw",
                "/workspace/home",
                "--rw",
                "/tmp",
                "--rw",
                "/var/tmp",
                "--rw",
                "/dev",
                "--rw",
                "/cache",
                "--rw",
                "/nix",
                "--home",
                "/workspace/home",
                "--cwd",
                "crates/x",
                "--nix-develop",
                "--timeout-ms",
                "90000",
                "--",
                "cargo test"
            ]
        );
        class.swarm = None;
        let argv = op_argv(&class, false, true);
        assert_eq!(
            argv,
            [
                EXEC_BIN,
                "op",
                "--work",
                "/workspace/work",
                "--rw",
                "/workspace/home",
                "--rw",
                "/tmp",
                "--rw",
                "/var/tmp",
                "--rw",
                "/dev",
                "--read-only"
            ]
        );
        assert_eq!(
            reset_argv(),
            [
                EXEC_BIN,
                "reset",
                "--clean",
                "/workspace",
                "--clean",
                "/tmp",
                "--clean",
                "/var/tmp"
            ]
        );
    }

    #[test]
    fn outcome_maps_signal_timeout_not_started_and_lost_truthfully() {
        use daimyo_types::jobs::JobState;
        assert_eq!(
            outcome_to_session_job(&ExecOutcome::Exited(0)),
            (JobState::Succeeded, Some(0), "exit 0".to_owned())
        );
        assert_eq!(
            outcome_to_session_job(&ExecOutcome::Signaled(9)),
            (JobState::Failed, None, "killed by signal 9".to_owned())
        );
        assert_eq!(
            outcome_to_session_job(&ExecOutcome::TimedOut),
            (JobState::Failed, None, "timed out".to_owned())
        );
        assert_eq!(
            outcome_to_session_job(&ExecOutcome::NotStarted("queue canceled".to_owned())),
            (
                JobState::Failed,
                None,
                "not started: queue canceled".to_owned()
            )
        );
        assert_eq!(
            outcome_to_session_job(&ExecOutcome::Lost("pod died".to_owned())),
            (JobState::Lost, None, "lost: pod died".to_owned())
        );
    }

    #[test]
    fn op_enforces_read_only_for_non_write_operations() {
        assert!(op_read_only(&Request::Read {
            path: "a.txt".into(),
            max_bytes: 10,
        }));
        assert!(op_read_only(&Request::Glob {
            pattern: "**".into(),
        }));
        assert!(op_read_only(&Request::Grep {
            pattern: "foo".into(),
            path: String::new(),
            max_matches: 10,
        }));
        assert!(!op_read_only(&Request::Write {
            path: "a.txt".into(),
            content: b"x".to_vec(),
            expect: None,
        }));
    }

    #[test]
    fn describe_reports_the_declared_environment_only() {
        let class: SandboxClassSpec = serde_json::from_value(json!({
            "image": "registry.example/vm@sha256:0000000000000000000000000000000000000000000000000000000000000000",
            "resources": {"cpu": "4", "memory": "8Gi", "workspace": "20Gi"},
            "defaultTtl": "1h", "maxTtl": "24h", "nix": true,
            "swarm": {"description": "Debian trixie, rust 1.99", "commands": ["cargo", "rg"],
                      "caches": [{"name": "build", "path": "/cache", "size": "20Gi"}]}
        }))
        .unwrap();
        let info = describe(&spec(&["builder"]), &class, true);
        assert!(info.enabled);
        assert_eq!(info.commands, ["cargo", "rg"]);
        for part in [
            "/workspace/work",
            "DAIMYO_PORT_OFFSET",
            "DAIMYO_SLOT_PORT_BASE",
            "DAIMYO_SLOT_INDEX",
            "Debian trixie, rust 1.99.",
            "/cache",
            "nix develop",
        ] {
            assert!(
                info.description.contains(part),
                "{part}: {}",
                info.description
            );
        }
        let info = describe(&spec(&["builder"]), &class, false);
        assert!(!info.description.contains("nix"), "{}", info.description);
    }

    #[test]
    fn inline_stdin_argv_pipes_small_json_without_exec_stdin_and_preserves_bytes() {
        let payload = br#"{"op":"read","path":"a'b \"%s\" \\n $HOME","maxBytes":100000}"#.to_vec();
        let (argv, stdin) = inline_stdin_argv(vec!["cat".to_owned()], payload.clone());
        assert!(stdin.is_empty(), "small JSON must not attach exec stdin");
        let out = std::process::Command::new(&argv[0])
            .args(&argv[1..])
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .output()
            .expect("sh runs");
        assert!(out.status.success());
        assert_eq!(out.stdout, payload);

        let large = vec![b'a'; INLINE_STDIN_MAX + 1];
        let (argv_large, stdin_large) = inline_stdin_argv(vec!["cat".to_owned()], large.clone());
        assert_eq!(argv_large, vec!["cat".to_owned()]);
        assert_eq!(stdin_large, large);
    }

    #[test]
    fn fd_exhaustion_classification_matches_emfile_and_ignores_unrelated_exit_127() {
        let exec_err = "daimyo-exec exited Some(127): sh: error while loading shared libraries: libc.so.6: cannot close file descriptor: Error 24";
        let tar_err = "keeping an unsaved workspace: tar exited Some(127): tar: error while loading shared libraries: libacl.so.1: cannot close file descriptor: Error 24";
        assert!(is_fd_exhaustion_error(exec_err));
        assert!(is_fd_exhaustion_error(tar_err));
        assert!(is_fd_exhaustion_error("Too many open files (os error 24)"));
        assert!(is_fd_exhaustion_error("spawn failed: EMFILE"));
        assert!(classify_save_error(exec_err).starts_with("emfile: "));
        assert_eq!(
            classify_save_error("emfile: already labelled"),
            "emfile: already labelled"
        );

        let generic_127 = "daimyo-exec exited Some(127): sh: foo: command not found";
        let missing_lib = "tar exited Some(127): error while loading shared libraries: libmissing.so: cannot open shared object file: No such file or directory";
        let unrelated_code = "request failed with error 240";
        assert!(!is_fd_exhaustion_error(generic_127));
        assert!(!is_fd_exhaustion_error(missing_lib));
        assert!(!is_fd_exhaustion_error(unrelated_code));
        assert_eq!(classify_save_error(generic_127), generic_127);
    }
}
