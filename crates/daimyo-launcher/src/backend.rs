//! The launch backend trait every runtime implements.

use std::time::Duration;

use async_trait::async_trait;
use daimyo_types::grants::GrantsFile;
use serde::{Deserialize, Serialize};
use serde_json::Value;
use url::Url;

use crate::error::LaunchError;
use crate::spec::LaunchSpec;

/// Opaque handle a backend returns from [`Backend::start`].
///
/// Persisted verbatim in `tasks.backend_handle`; a backend must be able to
/// [`Backend::locate`] and [`Backend::finish`] a task from it alone.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Handle(pub Value);

/// One way to run an agent container.
///
/// `start` includes the readiness wait; `locate` answers adoption ("is the
/// agent still there?"); `finish` tears the task down idempotently.
#[async_trait]
pub trait Backend: Send + Sync {
    /// Creates the task and waits until the agent answers `/readyz` (120 s).
    ///
    /// Returns the handle to persist and the base URL the engine opens the A2A
    /// stream against.
    async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError>;

    /// The agent's base URL, or `None` when the task is gone (adoption → `lost`).
    async fn locate(&self, handle: &Handle) -> Result<Option<Url>, LaunchError>;

    /// Deletes everything `start` created. A second call is a no-op.
    async fn finish(&self, handle: &Handle) -> Result<(), LaunchError>;

    /// Runs the sidecar binary ([`crate::SIDECAR_BIN`]) with `args` inside
    /// the sidecar container and returns its output.
    ///
    /// The backend names the binary, so no caller can exec a bare command
    /// the distroless image cannot resolve. Session snapshots pass
    /// `snapshot --url <presigned PUT> --dir /workspace` (§11a.2). The
    /// command's stdout is the result; a non-zero exit is [`LaunchError`].
    /// A command still running after `timeout` is abandoned with
    /// [`LaunchError::ExecTimeout`]: an upload stuck on dropped packets
    /// must not hold its caller forever.
    async fn exec_in_sidecar(
        &self,
        handle: &Handle,
        args: &[String],
        timeout: Duration,
    ) -> Result<std::process::Output, LaunchError>;

    /// Rewrites the grants file the running task's sidecar reads (X5).
    ///
    /// The sidecar re-reads `/grants/grants.json` when its mtime changes, so
    /// a renewed set reaches the running pod without a restart. A successful
    /// return means the backend stored the new file; the pod sees it once
    /// the runtime propagates it (the kubelet's Secret sync).
    async fn replace_grants(&self, handle: &Handle, grants: &GrantsFile)
    -> Result<(), LaunchError>;
}
