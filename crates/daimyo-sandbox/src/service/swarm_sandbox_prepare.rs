//! Generic sandbox preparation before a member's turn (contract `sandbox-prepare-v1`).
//!
//! Runs as the member session itself, reusing its sandbox class, workspace
//! mounts, git proxy grants and lease push fences. Never allocates a shared
//! sandbox and never discards uncommitted files or unpushed commits.

use std::time::Duration;

use serde::{Deserialize, Serialize};
use tokio::time::Instant;

use daimyo_exec::WORK_DIR;
use daimyo_exec::proto::{ExecOutcome, JobRunState, Reply, Request};
use daimyo_store::Store;
use daimyo_store::log_wake::LogWake;
use daimyo_store::sandboxes::{self, SandboxRow, SandboxState};
use daimyo_store::swarm_sandbox_slots::{self, Slot, SlotState};
use daimyo_store::workspace_queue::WAKE_TOPIC;
use daimyo_types::ids::OrgName;
use daimyo_types::principal::Principal;

use super::SandboxService;
use super::swarm_sandbox::{
    Member, OP_REPLY_CAP, OP_TIMEOUT, WAIT_BACKSTOP, inline_stdin_argv, push_tail_capped,
    read_job_argv, start_job_argv,
};
use crate::error::{Result, SandboxError};

/// Maximum tail bytes retained from checkout or command output.
pub const PREPARE_OUTPUT_TAIL_BYTES: usize = 8 * 1024;

const CHECKOUT_PATH_SENTINEL: &str = "DAIMYO_PREPARE_CHECKOUT_PATH=";
const HEAD_SENTINEL: &str = "DAIMYO_PREPARE_HEAD=";
const READ_JOB_WAIT_CAP_MS: u64 = 15_000;

/// Request for [`SandboxService::swarm_sandbox_prepare`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PrepareRequest {
    /// Total budget covering allocation, checkout and commands.
    pub timeout: Duration,
    /// Checkout directory relative to the sandbox working directory.
    pub path: String,
    /// Git repository path (for example `org/app`).
    pub repo: String,
    /// Exact 40-character lowercase hex commit SHA.
    pub commit: String,
    /// Shell commands run in order inside the checkout (may be empty).
    pub commands: Vec<String>,
}

/// Failure category defined by contract `sandbox-prepare-v1`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum PrepareFailureKind {
    /// The member session has no swarm sandbox.
    Unsupported,
    /// The member did not receive a running sandbox (including timeout during wait).
    Allocation,
    /// Repository checkout or commit verification failed.
    Checkout,
    /// A preparation command exited non-zero or failed to start.
    Command,
    /// The budget elapsed after the member had a running sandbox.
    Timeout,
    /// The pod UID changed during preparation.
    Replaced,
}

/// Structured failure detail in `sandboxPrepared`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PrepareFailure {
    /// Failure category.
    pub kind: PrepareFailureKind,
    /// Human-readable message.
    pub message: String,
    /// Bounded (and caller-redacted) output tail.
    pub output_tail: String,
}

/// Running sandbox identity recorded in `sandboxPrepared`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PrepareSandboxInfo {
    /// Sandbox row id.
    pub id: String,
    /// Slot number within the swarm pod.
    pub slot: i32,
    /// Image reference with digest.
    pub image: String,
    /// Kubernetes pod `metadata.uid`.
    pub pod_uid: String,
}

/// Result of one preparation command.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PrepareCommandResult {
    /// Observed checkout `HEAD` when the command ran.
    pub head: String,
    /// Pod UID in which the command ran.
    pub pod_uid: String,
    /// Command text.
    pub command: String,
    /// Exit code, or `None` when timed out, signaled or lost.
    pub exit_code: Option<i32>,
}

/// Event payload matching contract `sandbox-prepare-v1`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PrepareResult {
    /// True only when allocation, checkout, HEAD verification and all commands succeeded.
    pub ok: bool,
    /// Observed checkout `HEAD`, when reached.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub head: Option<String>,
    /// Requested commit SHA.
    pub commit: String,
    /// Failure detail; always absent when `ok` is true.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<PrepareFailure>,
    /// Running sandbox metadata; absent when allocation was not reached.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox: Option<PrepareSandboxInfo>,
    /// Recorded command executions, in order.
    #[serde(default)]
    pub commands: Vec<PrepareCommandResult>,
    /// Elapsed monotonic time in milliseconds.
    pub elapsed_ms: u64,
    /// Absolute checkout directory; absent when checkout was not reached.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub checkout_path: Option<String>,
    /// Absolute sandbox working directory; absent when sandbox was not reached.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub working_directory: Option<String>,
}

impl PrepareResult {
    fn fail(
        &mut self,
        started: Instant,
        kind: PrepareFailureKind,
        message: impl Into<String>,
        output_tail: impl Into<String>,
    ) {
        self.ok = false;
        self.elapsed_ms = elapsed_ms(started);
        self.failure = Some(PrepareFailure {
            kind,
            message: message.into(),
            output_tail: trim_tail_utf8(&output_tail.into(), PREPARE_OUTPUT_TAIL_BYTES),
        });
    }
}

fn elapsed_ms(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_millis()).unwrap_or(u64::MAX)
}

/// Keeps the last `max_bytes` of `text` on a valid UTF-8 boundary.
pub fn trim_tail_utf8(text: &str, max_bytes: usize) -> String {
    if text.len() <= max_bytes {
        return text.to_owned();
    }
    let mut start = text.len() - max_bytes;
    while start < text.len() && !text.is_char_boundary(start) {
        start += 1;
    }
    text[start..].to_owned()
}

fn shell_quote(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('\'');
    for ch in s.chars() {
        if ch == '\'' {
            out.push_str("'\\''");
        } else {
            out.push(ch);
        }
    }
    out.push('\'');
    out
}

/// Builds the POSIX script that checks out `commit` of `repo` into `path`
/// inside `WORK_DIR`, never discarding uncommitted files or unpushed commits.
fn checkout_script(path: &str, repo: &str, commit: &str) -> String {
    let rel = path.trim_start_matches("./").trim_end_matches('/');
    let q_work = shell_quote(WORK_DIR);
    let q_rel = shell_quote(rel);
    let q_repo = shell_quote(repo);
    let q_commit = shell_quote(commit);
    let q_short = shell_quote(&commit[..12.min(commit.len())]);
    format!(
        r#"set -eu
work={q_work}
rel={q_rel}
repo={q_repo}
commit={q_commit}
short={q_short}
target="$work/$rel"
git_base="${{DAIMYO_GIT_URL:-${{DAIMYO_GIT_BASE_URL:-}}}}"
if [ -n "$git_base" ]; then
  url="${{git_base%/}}/$repo.git"
else
  echo "missing DAIMYO_GIT_URL for repository $repo" >&2
  exit 1
fi
checkout="$target"
fetch_commit() {{
  dir="$1"
  if ! git -C "$dir" cat-file -e "$commit^{{commit}}" 2>/dev/null; then
    git -C "$dir" fetch --no-tags origin "$commit" >/dev/null 2>&1 || git -C "$dir" fetch --no-tags origin >/dev/null
  fi
  git -C "$dir" update-ref "refs/remotes/origin/daimyo-prepare/$commit" "$commit" 2>/dev/null || true
}}
if [ ! -e "$target" ]; then
  mkdir -p "$(dirname "$target")"
  git init "$target" >/dev/null
  git -C "$target" remote add origin "$url"
  fetch_commit "$target"
  git -C "$target" checkout --detach "$commit" >/dev/null
elif [ -e "$target/.git" ]; then
  if git -C "$target" remote get-url origin >/dev/null 2>&1; then
    git -C "$target" remote set-url origin "$url"
  else
    git -C "$target" remote add origin "$url"
  fi
  dirty="$(git -C "$target" status --porcelain)"
  unpushed="$(git -C "$target" rev-list HEAD --not --remotes 2>/dev/null | head -n 1 || true)"
  if [ -n "$dirty" ] || [ -n "$unpushed" ]; then
    fetch_commit "$target"
    wt="${{target%/}}.wt-$short"
    if [ -e "$wt/.git" ]; then
      wt_dirty="$(git -C "$wt" status --porcelain)"
      wt_head="$(git -C "$wt" rev-parse HEAD 2>/dev/null || true)"
      if [ -n "$wt_dirty" ] || [ "$wt_head" != "$commit" ]; then
        idx=1
        while [ -e "${{target%/}}.wt-$short-$idx" ]; do
          idx=$((idx + 1))
        done
        wt="${{target%/}}.wt-$short-$idx"
        git -C "$target" worktree add --detach "$wt" "$commit" >/dev/null
      fi
    else
      git -C "$target" worktree add --detach "$wt" "$commit" >/dev/null
    fi
    checkout="$wt"
  else
    fetch_commit "$target"
    git -C "$target" checkout --detach "$commit" >/dev/null
  fi
else
  echo "checkout path $target exists and is not a git repository" >&2
  exit 1
fi
head="$(git -C "$checkout" rev-parse HEAD)"
if [ "$head" != "$commit" ]; then
  echo "expected HEAD $commit, observed $head" >&2
  exit 1
fi
printf '\n{CHECKOUT_PATH_SENTINEL}%s\n{HEAD_SENTINEL}%s\n' "$checkout" "$head"
"#
    )
}

fn parse_checkout_output(stdout: &str) -> (Option<String>, Option<String>) {
    let mut checkout_path = None;
    let mut head = None;
    for line in stdout.lines() {
        if let Some(value) = line.strip_prefix(CHECKOUT_PATH_SENTINEL) {
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                checkout_path = Some(trimmed.to_owned());
            }
        } else if let Some(value) = line.strip_prefix(HEAD_SENTINEL) {
            let trimmed = value.trim();
            if !trimmed.is_empty() {
                head = Some(trimmed.to_ascii_lowercase());
            }
        }
    }
    (checkout_path, head)
}

enum ShellRun {
    Finished {
        outcome: ExecOutcome,
        output: Vec<u8>,
    },
    Timeout {
        output: Vec<u8>,
    },
}

struct BusySlot {
    pod: SandboxRow,
    slot: Slot,
    message: String,
}

enum PlaceFailure {
    Allocation(String),
    Busy(Box<BusySlot>),
}

/// Duration of the durable slot hold lease renewed during `prepareSandbox`.
const PREPARE_HOLD_LEASE: Duration = Duration::from_secs(120);
/// Interval between renewals of the durable slot hold lease.
const PREPARE_HOLD_RENEW: Duration = Duration::from_secs(30);

/// Renews a bound slot's `preparing_until` lease until stopped or dropped so
/// the sweeper cannot park or reset the container mid-preparation, while a
/// crashed server releases the hold automatically when the lease lapses.
struct PrepareHoldGuard {
    cancel: tokio_util::sync::CancellationToken,
    task: Option<tokio::task::JoinHandle<()>>,
}

impl PrepareHoldGuard {
    fn start(store: Store, org: OrgName, slot: Slot, token: String) -> Self {
        let cancel = tokio_util::sync::CancellationToken::new();
        let stop = cancel.clone();
        let task = tokio::spawn(async move {
            let mut interval = tokio::time::interval(PREPARE_HOLD_RENEW);
            interval.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
            // First tick fires immediately; hold_preparing just ran.
            interval.tick().await;
            loop {
                tokio::select! {
                    () = stop.cancelled() => return,
                    _ = interval.tick() => {
                        let Ok(mut tx) = store.org_tx(&org).await else {
                            continue;
                        };
                        match swarm_sandbox_slots::renew_preparing(
                            &mut tx,
                            &slot,
                            &token,
                            PREPARE_HOLD_LEASE,
                        )
                        .await
                        {
                            Ok(true) => {
                                let _ = tx.commit().await;
                            }
                            Ok(false) => return,
                            Err(_) => {}
                        }
                    }
                }
            }
        });
        Self {
            cancel,
            task: Some(task),
        }
    }

    async fn stop(mut self) {
        self.cancel.cancel();
        if let Some(task) = self.task.take() {
            let _ = task.await;
        }
    }
}

impl Drop for PrepareHoldGuard {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

impl SandboxService {
    /// Returns the recorded Kubernetes pod UID for `pod`, consulting the API
    /// server once when absent and persisting it back to `sandboxes.pod_uid`.
    pub(super) async fn current_pod_uid(
        &self,
        org: &OrgName,
        pod: &SandboxRow,
    ) -> Result<Option<String>> {
        let mut conn = self.store.org_tx(org).await?;
        let recorded = sandboxes::pod_uid(&mut conn, &pod.id).await?;
        conn.commit()
            .await
            .map_err(daimyo_store::StoreError::from)?;
        let live = if let Some(pod_name) = pod.pod.as_deref() {
            self.pods(org)
                .get_opt(pod_name)
                .await
                .ok()
                .flatten()
                .and_then(|p| p.metadata.uid)
        } else {
            None
        };
        if let Some(ref uid) = live
            && recorded.as_deref() != Some(uid.as_str())
            && let Ok(mut tx) = self.store.org_tx(org).await
        {
            let _ = sandboxes::set_pod_uid(&mut tx, &pod.id, uid).await;
            let _ = tx.commit().await;
        }
        Ok(live.or(recorded))
    }

    /// Checks whether the live Kubernetes pod UID (or recorded UID when no pod
    /// lookup returns one) still matches `expected_uid`.
    pub(super) async fn live_pod_uid(&self, org: &OrgName, pod: &SandboxRow) -> Option<String> {
        if let Some(pod_name) = pod.pod.as_deref() {
            match self.pods(org).get_opt(pod_name).await {
                Ok(Some(live)) => return live.metadata.uid,
                Ok(None) => return None,
                Err(_) => {}
            }
        }
        let mut tx = self.store.org_tx(org).await.ok()?;
        let uid = sandboxes::pod_uid(&mut tx, &pod.id).await.ok().flatten();
        let _ = tx.commit().await;
        uid
    }

    /// Verifies that `session` currently holds a bound slot in a ready pod
    /// whose recorded and live pod UID equal `expected_uid`.
    /// Never starts or allocates a replacement pod.
    pub async fn verify_required_sandbox(
        &self,
        org: &OrgName,
        swarm: &str,
        session: &str,
        expected_uid: &str,
    ) -> std::result::Result<(), String> {
        let mut tx = self
            .store
            .org_tx(org)
            .await
            .map_err(|err| format!("store unavailable: {err}"))?;
        let held = swarm_sandbox_slots::held_by(&mut tx, swarm, session)
            .await
            .map_err(|err| format!("slot lookup failed: {err}"))?;
        let pod = match &held {
            Some(slot) => sandboxes::get(&mut tx, &slot.sandbox_id)
                .await
                .map_err(|err| format!("sandbox lookup failed: {err}"))?,
            None => None,
        };
        let recorded_uid = match &pod {
            Some(p) => sandboxes::pod_uid(&mut tx, &p.id)
                .await
                .map_err(|err| format!("pod uid lookup failed: {err}"))?,
            None => None,
        };
        tx.commit()
            .await
            .map_err(|err| format!("store commit failed: {err}"))?;
        let Some(slot) = held else {
            return Err(format!(
                "sandbox_replaced: expected pod {expected_uid}, observed none"
            ));
        };
        if slot.state != SlotState::Bound {
            return Err(format!(
                "sandbox_replaced: expected pod {expected_uid}, observed slot {:?}",
                slot.state
            ));
        }
        let Some(pod) = pod.filter(|p| p.state == SandboxState::Ready) else {
            return Err(format!(
                "sandbox_replaced: expected pod {expected_uid}, observed pod not ready"
            ));
        };
        let live_uid = if let Some(pod_name) = pod.pod.as_deref() {
            match self.pods(org).get_opt(pod_name).await {
                Ok(Some(p)) => p.metadata.uid,
                Ok(None) => {
                    return Err(format!(
                        "sandbox_replaced: expected pod {expected_uid}, observed pod missing"
                    ));
                }
                Err(_) => recorded_uid.clone(),
            }
        } else {
            recorded_uid.clone()
        };
        let observed = live_uid.or(recorded_uid);
        if observed.as_deref() != Some(expected_uid) {
            return Err(format!(
                "sandbox_replaced: expected pod {expected_uid}, observed {}",
                observed.as_deref().unwrap_or("none")
            ));
        }
        Ok(())
    }

    /// Prepares the calling member session's sandbox checkout and runs `req.commands`
    /// in order. Runs under the member's own class, git proxy grants and push fences.
    pub async fn swarm_sandbox_prepare(
        &self,
        principal: &Principal,
        req: PrepareRequest,
    ) -> PrepareResult {
        let started = Instant::now();
        let deadline = started + req.timeout;
        let mut result = PrepareResult {
            ok: false,
            head: None,
            commit: req.commit.clone(),
            failure: None,
            sandbox: None,
            commands: Vec::new(),
            elapsed_ms: 0,
            checkout_path: None,
            working_directory: None,
        };

        let member = match self.member(principal).await {
            Ok(Some(member)) => member,
            Ok(None) => {
                result.fail(
                    started,
                    PrepareFailureKind::Unsupported,
                    "member session has no swarm sandbox",
                    "",
                );
                return result;
            }
            Err(err) => {
                result.fail(started, PrepareFailureKind::Allocation, err.to_string(), "");
                return result;
            }
        };

        // Stage 1: Allocation (timeout before running sandbox => allocation;
        // timeout after binding a running sandbox while waiting on an earlier
        // preparation for the same member => timeout).
        let token = ulid::Ulid::generate().to_string();
        let (pod, slot) = match self.place_until(&member, &token, deadline).await {
            Ok(pair) => pair,
            Err(PlaceFailure::Allocation(message)) => {
                result.fail(started, PrepareFailureKind::Allocation, message, "");
                return result;
            }
            Err(PlaceFailure::Busy(busy)) => {
                let BusySlot { pod, slot, message } = *busy;
                let pod_uid = self
                    .current_pod_uid(&member.org, &pod)
                    .await
                    .ok()
                    .flatten()
                    .unwrap_or_default();
                result.sandbox = Some(PrepareSandboxInfo {
                    id: pod.id,
                    slot: slot.slot,
                    image: pod.image.unwrap_or_default(),
                    pod_uid,
                });
                result.working_directory = Some(WORK_DIR.to_owned());
                result.fail(started, PrepareFailureKind::Timeout, message, "");
                return result;
            }
        };

        let hold = PrepareHoldGuard::start(
            self.store.share(),
            member.org.clone(),
            slot.clone(),
            token.clone(),
        );
        let result = self
            .prepare_with_held_slot(
                principal, &member, &pod, &slot, &req, started, deadline, result,
            )
            .await;
        hold.stop().await;

        // Release only our own preparation hold on every exit path, then park
        // on success only if we still owned it (so an expired worker can never
        // clear or park over a successor preparation for the same member).
        if let Ok(mut tx) = self.store.org_tx(&member.org).await {
            let cleared = swarm_sandbox_slots::clear_preparing(&mut tx, &slot, &token)
                .await
                .unwrap_or(false);
            if cleared
                && result.ok
                && let Ok(Some(current)) =
                    swarm_sandbox_slots::held_by(&mut tx, &member.swarm, &member.session).await
            {
                let _ = swarm_sandbox_slots::park(&mut tx, &current).await;
            }
            let _ = tx.commit().await;
        }

        result
    }

    #[allow(clippy::too_many_arguments)]
    async fn prepare_with_held_slot(
        &self,
        principal: &Principal,
        member: &Member,
        pod: &SandboxRow,
        slot: &Slot,
        req: &PrepareRequest,
        started: Instant,
        deadline: Instant,
        mut result: PrepareResult,
    ) -> PrepareResult {
        let pod_uid = match self.current_pod_uid(&member.org, pod).await {
            Ok(Some(uid)) if !uid.is_empty() => uid,
            Ok(_) => {
                result.fail(
                    started,
                    PrepareFailureKind::Allocation,
                    "running sandbox pod reported no pod UID",
                    "",
                );
                return result;
            }
            Err(err) => {
                result.fail(
                    started,
                    PrepareFailureKind::Allocation,
                    format!("failed to read sandbox pod UID: {err}"),
                    "",
                );
                return result;
            }
        };

        result.sandbox = Some(PrepareSandboxInfo {
            id: pod.id.clone(),
            slot: slot.slot,
            image: pod.image.clone().unwrap_or_default(),
            pod_uid: pod_uid.clone(),
        });
        result.working_directory = Some(WORK_DIR.to_owned());

        // Restore workspace mounts within the remaining deadline.
        let restore_left = deadline.saturating_duration_since(Instant::now());
        if restore_left.is_zero() {
            result.fail(
                started,
                PrepareFailureKind::Timeout,
                "prepare timeout elapsed before workspace restore",
                "",
            );
            return result;
        }
        match tokio::time::timeout(restore_left, self.prepare(member, pod, slot, false)).await {
            Ok(Ok(_)) => {}
            Ok(Err(err)) => {
                result.fail(
                    started,
                    PrepareFailureKind::Checkout,
                    format!("workspace restore failed: {err}"),
                    "",
                );
                return result;
            }
            Err(_) => {
                result.fail(
                    started,
                    PrepareFailureKind::Timeout,
                    "prepare timeout elapsed during workspace restore",
                    "",
                );
                return result;
            }
        }

        // Check pod UID before checkout.
        if self.live_pod_uid(&member.org, pod).await.as_deref() != Some(pod_uid.as_str()) {
            result.fail(
                started,
                PrepareFailureKind::Replaced,
                format!("sandbox pod {pod_uid} was replaced before checkout"),
                "",
            );
            return result;
        }

        // Stage 2: Checkout exact requested commit without discarding dirty/unpushed work.
        let checkout_left = deadline.saturating_duration_since(Instant::now());
        if checkout_left.is_zero() {
            result.fail(
                started,
                PrepareFailureKind::Timeout,
                "prepare timeout elapsed before checkout",
                "",
            );
            return result;
        }
        let script = checkout_script(&req.path, &req.repo, &req.commit);
        let checkout_run = match self
            .run_prepare_shell(
                principal,
                member,
                pod,
                slot,
                script,
                WORK_DIR,
                checkout_left,
            )
            .await
        {
            Ok(run) => run,
            Err(err) => {
                result.fail(
                    started,
                    PrepareFailureKind::Checkout,
                    format!("checkout failed to run: {err}"),
                    "",
                );
                return result;
            }
        };
        if self.live_pod_uid(&member.org, pod).await.as_deref() != Some(pod_uid.as_str()) {
            let tail = match checkout_run {
                ShellRun::Finished { output, .. } | ShellRun::Timeout { output } => {
                    String::from_utf8_lossy(&output).into_owned()
                }
            };
            result.fail(
                started,
                PrepareFailureKind::Replaced,
                format!("sandbox pod {pod_uid} was replaced during checkout"),
                tail,
            );
            return result;
        }
        let (checkout_path, observed_head) = match checkout_run {
            ShellRun::Timeout { output } => {
                let tail = String::from_utf8_lossy(&output).into_owned();
                result.fail(
                    started,
                    PrepareFailureKind::Timeout,
                    "checkout timed out",
                    tail,
                );
                return result;
            }
            ShellRun::Finished { outcome, output } => {
                let text = String::from_utf8_lossy(&output).into_owned();
                let (cp, hd) = parse_checkout_output(&text);
                if outcome.is_timed_out() {
                    result.checkout_path = cp;
                    result.head = hd;
                    result.fail(
                        started,
                        PrepareFailureKind::Timeout,
                        "checkout timed out",
                        text,
                    );
                    return result;
                }
                if outcome.exit_code() != Some(0) {
                    let msg = match outcome.exit_code() {
                        Some(code) => format!("checkout exited {code}"),
                        None => format!("checkout failed: {}", outcome.as_str()),
                    };
                    result.fail(started, PrepareFailureKind::Checkout, msg, text);
                    return result;
                }
                let Some(cp) = cp else {
                    result.fail(
                        started,
                        PrepareFailureKind::Checkout,
                        "checkout script did not report checkout path",
                        text,
                    );
                    return result;
                };
                let Some(hd) = hd else {
                    result.fail(
                        started,
                        PrepareFailureKind::Checkout,
                        "checkout script did not report HEAD",
                        text,
                    );
                    return result;
                };
                if hd != req.commit {
                    result.checkout_path = Some(cp);
                    result.head = Some(hd.clone());
                    result.fail(
                        started,
                        PrepareFailureKind::Checkout,
                        format!("expected HEAD {}, observed {hd}", req.commit),
                        text,
                    );
                    return result;
                }
                (cp, hd)
            }
        };
        result.checkout_path = Some(checkout_path.clone());
        result.head = Some(observed_head.clone());

        // Stage 3: Ordered commands inside checkoutPath.
        for (idx, cmd) in req.commands.iter().enumerate() {
            let num = idx + 1;
            if self.live_pod_uid(&member.org, pod).await.as_deref() != Some(pod_uid.as_str()) {
                result.fail(
                    started,
                    PrepareFailureKind::Replaced,
                    format!("sandbox pod {pod_uid} was replaced before command {num}"),
                    "",
                );
                return result;
            }
            let cmd_left = deadline.saturating_duration_since(Instant::now());
            if cmd_left.is_zero() {
                result.fail(
                    started,
                    PrepareFailureKind::Timeout,
                    format!("prepare timeout elapsed before command {num}"),
                    "",
                );
                return result;
            }
            let run = match self
                .run_prepare_shell(
                    principal,
                    member,
                    pod,
                    slot,
                    cmd.clone(),
                    &checkout_path,
                    cmd_left,
                )
                .await
            {
                Ok(run) => run,
                Err(err) => {
                    result.commands.push(PrepareCommandResult {
                        head: observed_head.clone(),
                        pod_uid: pod_uid.clone(),
                        command: cmd.clone(),
                        exit_code: None,
                    });
                    result.fail(
                        started,
                        PrepareFailureKind::Command,
                        format!("command {num} failed to run: {err}"),
                        "",
                    );
                    return result;
                }
            };
            let (outcome, output) = match run {
                ShellRun::Timeout { output } => {
                    result.commands.push(PrepareCommandResult {
                        head: observed_head.clone(),
                        pod_uid: pod_uid.clone(),
                        command: cmd.clone(),
                        exit_code: None,
                    });
                    result.fail(
                        started,
                        PrepareFailureKind::Timeout,
                        format!("command {num} timed out"),
                        String::from_utf8_lossy(&output).into_owned(),
                    );
                    return result;
                }
                ShellRun::Finished { outcome, output } => (outcome, output),
            };
            let text = String::from_utf8_lossy(&output).into_owned();
            if self.live_pod_uid(&member.org, pod).await.as_deref() != Some(pod_uid.as_str()) {
                result.commands.push(PrepareCommandResult {
                    head: observed_head.clone(),
                    pod_uid: pod_uid.clone(),
                    command: cmd.clone(),
                    exit_code: outcome.exit_code(),
                });
                result.fail(
                    started,
                    PrepareFailureKind::Replaced,
                    format!("sandbox pod {pod_uid} was replaced during command {num}"),
                    text,
                );
                return result;
            }
            let exit_code = outcome.exit_code();
            result.commands.push(PrepareCommandResult {
                head: observed_head.clone(),
                pod_uid: pod_uid.clone(),
                command: cmd.clone(),
                exit_code,
            });
            if outcome.is_timed_out() {
                result.fail(
                    started,
                    PrepareFailureKind::Timeout,
                    format!("command {num} timed out"),
                    text,
                );
                return result;
            }
            if exit_code != Some(0) {
                let message = match exit_code {
                    Some(code) => format!("command {num} exited {code}"),
                    None => format!("command {num} failed: {}", outcome.as_str()),
                };
                result.fail(started, PrepareFailureKind::Command, message, text);
                return result;
            }
        }

        result.ok = true;
        result.elapsed_ms = elapsed_ms(started);
        result
    }

    /// Starts/waits for a ready pod and exclusively held bound slot until `deadline`.
    async fn place_until(
        &self,
        member: &Member,
        token: &str,
        deadline: Instant,
    ) -> std::result::Result<(SandboxRow, Slot), PlaceFailure> {
        let mut wake = LogWake::work(&self.store, WAKE_TOPIC);
        let mut last_busy: Option<(SandboxRow, Slot, String)> = None;
        loop {
            if Instant::now() >= deadline {
                return Err(match last_busy {
                    Some((pod, slot, message)) => {
                        PlaceFailure::Busy(Box::new(BusySlot { pod, slot, message }))
                    }
                    None => PlaceFailure::Allocation(
                        "timed out waiting for a running sandbox".to_owned(),
                    ),
                });
            }
            let (wait_msg, busy_pod) = match self.swarm_pod(member).await {
                Ok(Ok(pod)) => match self.bind(member, &pod).await {
                    Ok(Ok(slot)) => {
                        let held = match self.store.org_tx(&member.org).await {
                            Ok(mut tx) => {
                                match swarm_sandbox_slots::hold_preparing(
                                    &mut tx,
                                    &slot,
                                    token,
                                    PREPARE_HOLD_LEASE,
                                )
                                .await
                                {
                                    Ok(true) => tx.commit().await.is_ok(),
                                    Ok(false) => false,
                                    Err(err) => {
                                        return Err(PlaceFailure::Allocation(err.to_string()));
                                    }
                                }
                            }
                            Err(err) => return Err(PlaceFailure::Allocation(err.to_string())),
                        };
                        if held {
                            return Ok((pod, slot));
                        }
                        (
                            "timed out waiting for another preparation on this member's slot"
                                .to_owned(),
                            Some((pod, slot)),
                        )
                    }
                    Ok(Err(waiting)) => (waiting.refusal().to_string(), None),
                    Err(err) => return Err(PlaceFailure::Allocation(err.to_string())),
                },
                Ok(Err(waiting)) => (waiting.refusal().to_string(), None),
                Err(err) => return Err(PlaceFailure::Allocation(err.to_string())),
            };
            last_busy = busy_pod.map(|(pod, slot)| (pod, slot, wait_msg.clone()));
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(match last_busy {
                    Some((pod, slot, message)) => {
                        PlaceFailure::Busy(Box::new(BusySlot { pod, slot, message }))
                    }
                    None => PlaceFailure::Allocation(wait_msg),
                });
            }
            let _ = tokio::time::timeout(left.min(WAIT_BACKSTOP), wake.changed()).await;
        }
    }

    /// Runs one shell script via `daimyo-exec` `start-job` + `read-job`, using
    /// the member's git proxy grants, Nix policy and Landlock confinement.
    #[allow(clippy::too_many_arguments)]
    async fn run_prepare_shell(
        &self,
        principal: &Principal,
        member: &Member,
        pod: &SandboxRow,
        slot: &Slot,
        command: String,
        cwd: &str,
        timeout: Duration,
    ) -> Result<ShellRun> {
        let deadline = Instant::now() + timeout;
        let timeout_ms = u64::try_from(timeout.as_millis())
            .unwrap_or(u64::MAX)
            .max(1);
        let nix = self.member_nix(&member.class);
        let job_id = format!("prep-{}", ulid::Ulid::generate());
        let start_req = Request::Start {
            id: job_id.clone(),
            command,
            cwd: cwd.to_owned(),
            env: Vec::new(),
            stdin: Vec::new(),
            timeout_ms,
            read_only: false,
            background: false,
            tool_call_id: String::new(),
            label: String::new(),
        };
        let input = serde_json::to_vec(&start_req).map_err(|err| SandboxError::Invalid {
            detail: err.to_string(),
        })?;
        let argv = crate::exec::bounded_argv(
            start_job_argv(&member.class, nix, false),
            OP_TIMEOUT.min(timeout.max(Duration::from_secs(5))),
        );
        let (argv, framed_stdin) = inline_stdin_argv(argv, input);
        let start_fut = self.run_in(
            principal,
            pod,
            slot,
            argv,
            Vec::new(),
            framed_stdin,
            OP_TIMEOUT.min(timeout.max(Duration::from_secs(5))),
            OP_REPLY_CAP,
            Some(member.spec.push_fence),
        );
        let start_out = match tokio::time::timeout(timeout, start_fut).await {
            Ok(Ok(out)) => out,
            Ok(Err(err)) => return Err(err),
            Err(_) => {
                return Ok(ShellRun::Timeout { output: Vec::new() });
            }
        };
        match serde_json::from_slice::<Reply>(&start_out.stdout) {
            Ok(Reply::JobStarted { .. }) => {}
            Ok(Reply::Failed { message }) => {
                return Ok(ShellRun::Finished {
                    outcome: ExecOutcome::NotStarted(message),
                    output: start_out.stderr,
                });
            }
            Ok(other) => {
                return Ok(ShellRun::Finished {
                    outcome: ExecOutcome::NotStarted(format!(
                        "unexpected start-job reply: {other:?}"
                    )),
                    output: start_out.stderr,
                });
            }
            Err(err) => {
                return Ok(ShellRun::Finished {
                    outcome: ExecOutcome::NotStarted(format!(
                        "start-job parse error {err}: {}",
                        String::from_utf8_lossy(&start_out.stderr).trim()
                    )),
                    output: start_out.stderr,
                });
            }
        }
        let mut cursor = 0u64;
        let mut combined = Vec::new();
        let mut dropped = 0u64;
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Ok(ShellRun::Timeout { output: combined });
            }
            let wait_ms = u64::try_from(left.as_millis())
                .unwrap_or(READ_JOB_WAIT_CAP_MS)
                .min(READ_JOB_WAIT_CAP_MS);
            let read_timeout =
                Duration::from_millis(wait_ms).saturating_add(Duration::from_secs(10));
            let read_argv = crate::exec::bounded_argv(
                read_job_argv(&job_id, cursor, wait_ms, 1024 * 1024),
                read_timeout,
            );
            let read_fut = self.run_in(
                principal,
                pod,
                slot,
                read_argv,
                Vec::new(),
                Vec::new(),
                read_timeout,
                OP_REPLY_CAP,
                None,
            );
            let chunk_out =
                match tokio::time::timeout(left.saturating_add(Duration::from_secs(2)), read_fut)
                    .await
                {
                    Ok(Ok(out)) => out,
                    Ok(Err(err)) => return Err(err),
                    Err(_) => return Ok(ShellRun::Timeout { output: combined }),
                };
            match serde_json::from_slice::<Reply>(&chunk_out.stdout) {
                Ok(Reply::JobChunk {
                    bytes,
                    next_cursor,
                    state,
                    outcome,
                    ..
                }) => {
                    cursor = next_cursor;
                    push_tail_capped(
                        &mut combined,
                        &bytes,
                        PREPARE_OUTPUT_TAIL_BYTES,
                        &mut dropped,
                    );
                    if state == JobRunState::Finished {
                        return Ok(ShellRun::Finished {
                            outcome: outcome.unwrap_or_else(|| {
                                ExecOutcome::Lost("job finished without outcome".to_owned())
                            }),
                            output: combined,
                        });
                    }
                }
                Ok(Reply::Failed { message }) => {
                    return Ok(ShellRun::Finished {
                        outcome: ExecOutcome::Lost(message),
                        output: combined,
                    });
                }
                Ok(other) => {
                    return Ok(ShellRun::Finished {
                        outcome: ExecOutcome::Lost(format!("unexpected read-job reply: {other:?}")),
                        output: combined,
                    });
                }
                Err(err) => {
                    return Ok(ShellRun::Finished {
                        outcome: ExecOutcome::Lost(format!(
                            "read-job parse error {err}: {}",
                            String::from_utf8_lossy(&chunk_out.stderr).trim()
                        )),
                        output: combined,
                    });
                }
            }
        }
    }
}
