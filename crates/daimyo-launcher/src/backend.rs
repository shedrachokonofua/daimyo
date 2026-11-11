//! The launch backend trait every runtime implements.

use std::time::Duration;

use async_trait::async_trait;
use daimyo_types::grants::{GrantsFile, SecretBinding};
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
    /// Reserves an empty per-task Secret before bound credentials are minted.
    /// No workload may be scheduled by this operation.
    async fn prepare_grants(
        &self,
        _target: &crate::LaunchTarget,
    ) -> Result<SecretBinding, LaunchError> {
        Err(LaunchError::Handle(
            "this backend cannot reserve grants".to_owned(),
        ))
    }

    /// Reads the existing grants Secret's identity without modifying its data.
    async fn grant_binding(&self, _handle: &Handle) -> Result<SecretBinding, LaunchError> {
        Err(LaunchError::Handle(
            "this backend cannot bind grants".to_owned(),
        ))
    }

    /// Creates the task and waits until the agent answers `/readyz` (300 s).
    ///
    /// Returns the handle to persist and the base URL the engine opens the A2A
    /// stream against.
    async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError>;

    /// Removes an unrecorded launch before minting replacement credentials.
    /// Deterministic-name backends must remove all task objects, including
    /// those created before a crash could persist a handle.
    async fn discard_unrecorded(
        &self,
        namespace: &str,
        workload: &daimyo_types::workload::Workload,
    ) -> Result<(), LaunchError> {
        let mut objects = self.task_objects(namespace).await?;
        objects.sort_by_key(|object| object.kind);
        for object in objects
            .iter()
            .filter(|object| object.task == workload.as_str())
        {
            self.delete_task_object(namespace, object).await?;
        }
        Ok(())
    }
    /// The grants file the task's sidecar holds, read back from the cluster.
    ///
    /// A durable task's resume relaunches with the same task id, token
    /// lineage and grants (§8.7): the engine reads the minted file back
    /// instead of minting a second set, so the model key's budget and the
    /// task token's identity span every attempt. Backends that cannot read
    /// it back answer an error, and the caller falls back to a fresh mint.
    async fn read_grants(&self, _handle: &Handle) -> Result<GrantsFile, LaunchError> {
        Err(LaunchError::Handle(
            "this backend cannot read the grants back".to_owned(),
        ))
    }

    /// The agent's base URL, or `None` when the task is gone (adoption → `lost`).
    async fn locate(&self, handle: &Handle) -> Result<Option<Url>, LaunchError>;

    /// Deletes everything `start` created. A second call is a no-op.
    ///
    /// Returns once the workload has stopped, so nothing of it still writes
    /// the journal a relaunch reads (§8.7).
    async fn finish(&self, handle: &Handle) -> Result<(), LaunchError>;

    /// Fetches presigned `{url,path}` inputs into the live pod before a turn.
    /// Success means every file was committed; older images/backends explicitly
    /// answer unsupported so the engine can use the init-container fallback.
    async fn fetch_inputs(&self, _handle: &Handle, _files: &Value) -> Result<(), LaunchError> {
        Err(LaunchError::InputsUnsupported)
    }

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

    /// Delivers a renewed grants file to the running task's sidecar (X5).
    ///
    /// The sidecar re-reads its grants file on every proxied request, so a
    /// renewed set reaches the running pod without a restart. A successful
    /// return means the running sidecar holds the new file: the Kata backend
    /// patches the grants Secret (so a relaunch sees it) and installs the file
    /// through `daimyo-sidecar install-grants` over `pods/exec`, with the
    /// credentials on stdin; it does not wait on the kubelet's Secret sync,
    /// which a Kata guest does not reliably apply. Any failure is an error and
    /// the caller keeps the set it replaces.
    async fn replace_grants(&self, handle: &Handle, grants: &GrantsFile)
    -> Result<(), LaunchError>;

    /// Every pod, grants Secret and config ConfigMap in `namespace` carrying
    /// the task label ([`crate::manifest::LABEL_TASK`]), whatever created it.
    ///
    /// The sweep reaps from this list the objects of terminal tasks and
    /// closed sessions, including those no handle was ever recorded for (a
    /// start that failed, or a server that crashed, after the objects were
    /// created). Backends without such objects answer an empty list.
    async fn task_objects(&self, _namespace: &str) -> Result<Vec<TaskObject>, LaunchError> {
        Ok(Vec::new())
    }

    /// Deletes `object` from `namespace`; a missing object is success.
    async fn delete_task_object(
        &self,
        _namespace: &str,
        _object: &TaskObject,
    ) -> Result<(), LaunchError> {
        Ok(())
    }
}

/// What kind of object a [`TaskObject`] is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum TaskObjectKind {
    /// The task pod.
    Pod,
    /// The grants Secret.
    Secret,
    /// The config ConfigMap.
    ConfigMap,
}

/// One labelled object [`Backend::task_objects`] found.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskObject {
    /// The object's kind.
    pub kind: TaskObjectKind,
    /// The object's name.
    pub name: String,
    /// The task (or session) id its task label carries.
    pub task: String,
}
