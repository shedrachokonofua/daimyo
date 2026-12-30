//! The launch backend trait every runtime implements.

use std::time::Duration;

use async_trait::async_trait;
use daimyo_types::git_route::RunnerGitSupport;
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

    /// Launches a model-free batch command task without an A2A server (§8.6).
    ///
    /// Returns a durable [`Handle`] that [`Self::wait_command`] and [`Self::finish`]
    /// can reattach to after a controller restart.
    async fn start_command(
        &self,
        _spec: &LaunchSpec,
        _cmd: &daimyo_types::command_task::CommandTaskSpec,
    ) -> Result<Handle, LaunchError> {
        Err(LaunchError::Handle(
            "this backend does not support command tasks".to_owned(),
        ))
    }

    /// Waits for a running command task to exit and captures its bounded
    /// `resultPath` output (<= 64 KiB) with SHA-256 digest (§8.6).
    async fn wait_command(
        &self,
        _handle: &Handle,
        _cmd: &daimyo_types::command_task::CommandTaskSpec,
    ) -> Result<daimyo_types::command_task::CommandTaskOutcome, LaunchError> {
        Err(LaunchError::Handle(
            "this backend does not support command tasks".to_owned(),
        ))
    }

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
        // Never remove persistent workspace PVCs or VolumeSnapshots during an
        // unrecorded pod retry; those live across cold/hot cycles until close.
        for object in objects.iter().filter(|object| {
            object.task == workload.as_str()
                && matches!(
                    object.kind,
                    TaskObjectKind::Pod | TaskObjectKind::Secret | TaskObjectKind::ConfigMap
                )
        }) {
            self.delete_task_object(namespace, object).await?;
        }
        Ok(())
    }

    /// Removes an unrecorded launch for `runtime` before minting replacement
    /// credentials. Single-runtime backends delegate to
    /// [`Self::discard_unrecorded`]; routed backends target only the backend
    /// owning `runtime`.
    async fn discard_unrecorded_for(
        &self,
        _runtime: crate::spec::Runtime,
        namespace: &str,
        workload: &daimyo_types::workload::Workload,
    ) -> Result<(), LaunchError> {
        self.discard_unrecorded(namespace, workload).await
    }

    /// What an unrecorded launch left under the workload's names, so that
    /// [`Self::discard_found`] removes exactly that. A backend whose instances
    /// carry no identity of their own finds nothing.
    async fn find_unrecorded(
        &self,
        _runtime: crate::spec::Runtime,
        _namespace: &str,
        _workload: &daimyo_types::workload::Workload,
    ) -> Result<Vec<FoundObject>, LaunchError> {
        Ok(Vec::new())
    }

    /// Removes what [`Self::find_unrecorded`] found, and nothing that took
    /// its name since: a caller that checks its claim to the workload between
    /// the two cannot remove a newer claim's instance, however long it is held
    /// up afterwards. A backend that finds nothing removes by name.
    async fn discard_found(
        &self,
        runtime: crate::spec::Runtime,
        namespace: &str,
        workload: &daimyo_types::workload::Workload,
        _found: &[FoundObject],
    ) -> Result<(), LaunchError> {
        self.discard_unrecorded_for(runtime, namespace, workload)
            .await
    }

    /// The grants file the task's sidecar enforces, read back from the cluster.
    ///
    /// The Kata backend execs `daimyo-sidecar read-grants`, which prints the
    /// live copy a renewal installed or else the Secret mount, so the answer
    /// is never staler than the running proxy. A durable task's resume
    /// relaunches with the same task id, token
    /// lineage and grants (§8.7): the engine reads the minted file back
    /// instead of minting a second set, so the model key's budget and the
    /// task token's identity span every attempt. Backends that cannot read
    /// it back, or whose pod is gone, answer an error, and the caller falls
    /// back to a fresh mint.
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
    /// renewed set reaches the running pod without a restart. The Kata backend
    /// does not rely on the kubelet's Secret sync, which a Kata guest does not
    /// reliably apply, and works as a compare-and-swap on the file the
    /// sidecar enforces: it execs `daimyo-sidecar read-grants` for the exact
    /// bytes in force, then `install-grants --expected-sha256 <hash of
    /// those>` with the new file on stdin (credentials never in argv), and
    /// patches the grants Secret (so a relaunch sees the file) only after the
    /// install is confirmed. An install delayed behind a newer one finds a
    /// different file in force and is refused, so it never overwrites it.
    ///
    /// Ok means the running sidecar holds the new file. Err means one of two
    /// things the caller must tell apart: [`LaunchError::GrantsDeliveryUncertain`]
    /// says the install may have taken effect (it failed or timed out after
    /// the sidecar could have acted, or the Secret patch failed after it did),
    /// so the file's credentials MUST stay valid; any other error says nothing
    /// was installed and the caller keeps the set it replaces.
    /// Replaces the workload's live grants file without restarting it (§8.4).
    async fn replace_grants(&self, handle: &Handle, grants: &GrantsFile)
    -> Result<(), LaunchError>;

    /// Probes whether the running pod's sidecar advertises `scoped-git-writes`
    /// enforcement before installing a ref-scoped Git write grant (§8.6, 1.5).
    async fn sidecar_supports_scoped_git(&self, _handle: &Handle) -> Result<bool, LaunchError> {
        Ok(true)
    }

    /// What the molecule runner pool reports it enforces on Git writes.
    /// Nothing for a backend without a pool.
    async fn molecule_git_support(&self) -> RunnerGitSupport {
        RunnerGitSupport::default()
    }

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

    /// Whether this backend supports persistent block workspace PVCs and CSI
    /// `VolumeSnapshot` thin clones for Pod sessions.
    fn supports_workspace_pvc(&self) -> bool {
        false
    }

    /// Creates `pvc` in `namespace` if it does not already exist, optionally
    /// thin-cloning from `from_snapshot`.
    async fn ensure_workspace_pvc(
        &self,
        _namespace: &str,
        _target: &crate::LaunchTarget,
        _pvc: &str,
        _storage_class: &str,
        _size: &str,
        _from_snapshot: Option<&str>,
    ) -> Result<(), LaunchError> {
        Err(LaunchError::Handle(
            "this backend does not support workspace PVCs".to_owned(),
        ))
    }

    /// Creates a CSI `VolumeSnapshot` of `pvc` named `snapshot_name`,
    /// optionally waiting until `status.readyToUse == true`.
    async fn snapshot_workspace_pvc(
        &self,
        _namespace: &str,
        _target: &crate::LaunchTarget,
        _pvc: &str,
        _snapshot_name: &str,
        _snapshot_class: &str,
        _wait_ready: bool,
    ) -> Result<(), LaunchError> {
        Err(LaunchError::Handle(
            "this backend does not support workspace VolumeSnapshots".to_owned(),
        ))
    }

    /// Deletes a persistent workspace PVC in `namespace`; missing is success.
    async fn delete_workspace_pvc(&self, _namespace: &str, _pvc: &str) -> Result<(), LaunchError> {
        Ok(())
    }

    /// Deletes a workspace `VolumeSnapshot` in `namespace`; missing is success.
    async fn delete_workspace_snapshot(
        &self,
        _namespace: &str,
        _snapshot_name: &str,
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
    /// A session's persistent workspace PVC.
    PersistentVolumeClaim,
    /// A session's CSI workspace `VolumeSnapshot`.
    VolumeSnapshot,
}

/// One object [`Backend::find_unrecorded`] found: the name can pass to a newer
/// object, the uid cannot.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FoundObject {
    /// The object's kind.
    pub kind: TaskObjectKind,
    /// The object's name.
    pub name: String,
    /// The object's uid.
    pub uid: String,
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
