//! An in-process backend for tests: one echo agent per task, no cluster.

use std::collections::{BTreeMap, HashMap};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use daimyo_a2a::testing::EchoAgent;
use daimyo_types::command_task::{COMMAND_RESULT_MAX_BYTES, CommandTaskOutcome, CommandTaskSpec};
use daimyo_types::git_route::RunnerGitSupport;
use daimyo_types::grants::{GrantsFile, SecretBinding};
use sha2::{Digest, Sha256};
use url::Url;

use crate::backend::{Backend, Handle};
use crate::error::LaunchError;
use crate::spec::LaunchSpec;

/// Custom command-task execution callback for [`FakeBackend`] tests.
pub type CommandRunnerFn =
    Arc<dyn Fn(&str, &CommandTaskSpec) -> Result<CommandTaskOutcome, LaunchError> + Send + Sync>;

/// Tasks [`EchoAgent`] on `127.0.0.1:0` for each task.
///
/// `locate` returns the agent's URL until [`Backend::finish`]; nothing is
/// shared with other processes, so it stands in for the pod in engine tests.
pub struct FakeBackend {
    /// Whether spawned echo agents answer the `daimyo/jobs` handshake.
    jobs: bool,
    agents: Mutex<HashMap<String, Url>>,
    /// Live command-task handles (`task_id -> spec`).
    commands: Mutex<HashMap<String, CommandTaskSpec>>,
    /// Number of times [`Backend::start_command`] has been invoked.
    command_starts: std::sync::atomic::AtomicUsize,
    /// Optional watch gate that [`Backend::wait_command`] awaits until `true`.
    command_gate: Option<tokio::sync::watch::Receiver<bool>>,
    /// Optional custom runner invoked by [`Backend::wait_command`].
    command_runner: Option<CommandRunnerFn>,
    /// Full argvs [`Backend::exec_in_sidecar`] would have run, newest last.
    execs: Mutex<Vec<(String, Vec<String>)>>,
    /// The grants file each live task's sidecar would read now.
    grants: Mutex<HashMap<String, GrantsFile>>,
    bindings: Mutex<HashMap<String, SecretBinding>>,
    next_binding: std::sync::atomic::AtomicU64,
    /// Whether this fake backend advertises persistent block PVC support.
    workspace_pvc_enabled: bool,
    /// `(namespace, pvc_name) -> optional source VolumeSnapshot` created by tests.
    pvcs: Mutex<BTreeMap<(String, String), Option<String>>>,
    /// `(namespace, pvc_name) -> workload id` for orphan-reaping tests.
    pvc_owners: Mutex<BTreeMap<(String, String), String>>,
    /// `(namespace, snapshot_name) -> source pvc_name` created by tests.
    snapshots: Mutex<BTreeMap<(String, String), String>>,
    /// `(namespace, snapshot_name) -> workload id` for orphan-reaping tests.
    snapshot_owners: Mutex<BTreeMap<(String, String), String>>,
    /// When `true`, simulates a legacy sidecar that does NOT advertise
    /// `scoped-git-writes` enforcement (§8.6, 1.5).
    legacy_sidecar: bool,
    /// What the simulated molecule runners report they enforce.
    molecule_git: RunnerGitSupport,
}

impl FakeBackend {
    /// An empty backend.
    pub fn new() -> Self {
        Self {
            jobs: false,
            agents: Mutex::new(HashMap::new()),
            commands: Mutex::new(HashMap::new()),
            command_starts: std::sync::atomic::AtomicUsize::new(0),
            command_gate: None,
            command_runner: None,
            execs: Mutex::new(Vec::new()),
            grants: Mutex::new(HashMap::new()),
            bindings: Mutex::new(HashMap::new()),
            next_binding: std::sync::atomic::AtomicU64::new(1),
            workspace_pvc_enabled: false,
            pvcs: Mutex::new(BTreeMap::new()),
            pvc_owners: Mutex::new(BTreeMap::new()),
            snapshots: Mutex::new(BTreeMap::new()),
            snapshot_owners: Mutex::new(BTreeMap::new()),
            legacy_sidecar: false,
            molecule_git: RunnerGitSupport::default(),
        }
    }

    /// Simulates an older sidecar image that does NOT advertise
    /// `scoped-git-writes` enforcement (§8.6, 1.5).
    pub fn with_legacy_sidecar(mut self) -> Self {
        self.legacy_sidecar = true;
        self
    }

    /// Simulates molecule runners that report `support`.
    pub fn with_molecule_git_support(mut self, support: RunnerGitSupport) -> Self {
        self.molecule_git = support;
        self
    }

    /// Enables simulated PVC / `VolumeSnapshot` workspace storage for tests.
    pub fn with_workspace_pvcs(mut self) -> Self {
        self.workspace_pvc_enabled = true;
        self
    }

    /// Live workspace PVCs currently tracked by this fake backend.
    pub fn workspace_pvcs(&self) -> BTreeMap<(String, String), Option<String>> {
        self.pvcs.lock().expect("fake backend lock").clone()
    }

    /// Live workspace `VolumeSnapshot`s currently tracked by this fake backend.
    pub fn workspace_snapshots(&self) -> BTreeMap<(String, String), String> {
        self.snapshots.lock().expect("fake backend lock").clone()
    }

    /// Configures a custom callback for [`Backend::wait_command`] in tests.
    pub fn with_command_runner(mut self, runner: CommandRunnerFn) -> Self {
        self.command_runner = Some(runner);
        self
    }

    /// Configures a watch gate that [`Backend::wait_command`] awaits until `true`.
    pub fn with_command_gate(mut self, gate: tokio::sync::watch::Receiver<bool>) -> Self {
        self.command_gate = Some(gate);
        self
    }

    /// Number of times [`Backend::start_command`] has been called on this backend.
    pub fn command_start_count(&self) -> usize {
        self.command_starts
            .load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Spawns agents that prove the background-job contract on `daimyo/jobs`.
    pub fn with_jobs(mut self) -> Self {
        self.jobs = true;
        self
    }

    /// The `(task, argv)` pairs [`Backend::exec_in_sidecar`] ran, oldest
    /// first; each argv starts with the binary, as a pod would see it.
    pub fn execs(&self) -> Vec<(String, Vec<String>)> {
        self.execs.lock().expect("fake backend lock").clone()
    }

    /// The grants file `task`'s sidecar holds: the one it started with, or
    /// the last [`Backend::replace_grants`] wrote. `None` once finished.
    pub fn grants(&self, task: &str) -> Option<GrantsFile> {
        self.grants
            .lock()
            .expect("fake backend lock")
            .get(task)
            .cloned()
    }

    fn live(&self, task: &str) -> Result<(), LaunchError> {
        if self
            .agents
            .lock()
            .expect("fake backend lock")
            .contains_key(task)
        {
            Ok(())
        } else {
            Err(LaunchError::Handle(format!("task {task} has no pod")))
        }
    }
}

impl Default for FakeBackend {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Backend for FakeBackend {
    async fn prepare_grants(
        &self,
        target: &crate::LaunchTarget,
    ) -> Result<SecretBinding, LaunchError> {
        let mut bindings = self.bindings.lock().expect("fake backend lock");
        Ok(bindings
            .entry(target.workload.to_string())
            .or_insert_with(|| SecretBinding {
                name: crate::manifest::object_name(&target.workload, "-grants"),
                uid: format!(
                    "fake-secret-{}",
                    self.next_binding
                        .fetch_add(1, std::sync::atomic::Ordering::Relaxed)
                ),
            })
            .clone())
    }

    async fn grant_binding(&self, handle: &Handle) -> Result<SecretBinding, LaunchError> {
        self.bindings
            .lock()
            .expect("fake backend lock")
            .get(&task_of(handle)?)
            .cloned()
            .ok_or_else(|| LaunchError::Handle("task has no reserved grants Secret".to_owned()))
    }

    async fn discard_unrecorded(
        &self,
        _namespace: &str,
        workload: &daimyo_types::workload::Workload,
    ) -> Result<(), LaunchError> {
        self.bindings
            .lock()
            .expect("fake backend lock")
            .remove(&workload.to_string());
        Ok(())
    }

    async fn molecule_git_support(&self) -> RunnerGitSupport {
        self.molecule_git.clone()
    }

    async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
        if let crate::WorkspaceVolume::Pvc {
            claim_name,
            from_snapshot,
            storage_class,
            size,
        } = &spec.workspace
        {
            self.ensure_workspace_pvc(
                &spec.namespace,
                &spec.target,
                claim_name,
                storage_class,
                size,
                from_snapshot.as_deref(),
            )
            .await?;
        }
        let url = if self.jobs {
            EchoAgent::spawn_with_jobs().await
        } else {
            EchoAgent::spawn().await
        }
        .map_err(LaunchError::Fake)?;
        let task = spec.target.workload.to_string();
        self.agents
            .lock()
            .expect("fake backend lock")
            .insert(task.clone(), url.clone());
        self.grants
            .lock()
            .expect("fake backend lock")
            .insert(task.clone(), spec.grants.clone());
        Ok((Handle(serde_json::json!({ "task": task, "url": url })), url))
    }

    async fn start_command(
        &self,
        spec: &LaunchSpec,
        cmd: &CommandTaskSpec,
    ) -> Result<Handle, LaunchError> {
        let task = spec.target.workload.to_string();
        self.command_starts
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        self.commands
            .lock()
            .expect("fake backend lock")
            .insert(task.clone(), cmd.clone());
        self.grants
            .lock()
            .expect("fake backend lock")
            .insert(task.clone(), spec.grants.clone());
        Ok(Handle(serde_json::json!({
            "task": task,
            "mode": "command",
        })))
    }

    async fn wait_command(
        &self,
        handle: &Handle,
        cmd: &CommandTaskSpec,
    ) -> Result<CommandTaskOutcome, LaunchError> {
        let task = task_of(handle)?;
        let active = self
            .commands
            .lock()
            .expect("fake backend lock")
            .contains_key(&task);
        if !active {
            return Err(LaunchError::PodVanished(format!(
                "command task {task} is no longer running"
            )));
        }
        if let Some(gate) = &self.command_gate {
            let mut rx = gate.clone();
            let _ = rx.wait_for(|open| *open).await;
        }
        if let Some(runner) = &self.command_runner {
            let outcome = runner(&task, cmd)?;
            if outcome
                .result_bytes
                .is_some_and(|n| n as usize > COMMAND_RESULT_MAX_BYTES)
            {
                return Err(LaunchError::Handle(format!(
                    "command result exceeded {COMMAND_RESULT_MAX_BYTES} byte limit"
                )));
            }
            return Ok(outcome);
        }
        let result_val = serde_json::json!({
            "command": cmd.command,
            "input": cmd.input,
            "resultPath": cmd.result_path,
        });
        let bytes = serde_json::to_vec(&result_val).expect("result serializes");
        if bytes.len() > COMMAND_RESULT_MAX_BYTES {
            return Err(LaunchError::Handle(format!(
                "command result exceeded {COMMAND_RESULT_MAX_BYTES} byte limit"
            )));
        }
        let digest = hex::encode(Sha256::digest(&bytes));
        Ok(CommandTaskOutcome {
            exit_code: 0,
            class: cmd.class.clone(),
            image: cmd.image.clone(),
            result_path: cmd.result_path.clone(),
            result_digest: Some(digest),
            result_bytes: Some(bytes.len() as u64),
            result: Some(result_val),
            stderr: None,
        })
    }

    async fn read_grants(&self, handle: &Handle) -> Result<GrantsFile, LaunchError> {
        let task = task_of(handle)?;
        self.grants
            .lock()
            .expect("fake backend lock")
            .get(&task)
            .cloned()
            .ok_or_else(|| LaunchError::Handle(format!("task {task} has no grants")))
    }

    async fn locate(&self, handle: &Handle) -> Result<Option<Url>, LaunchError> {
        let task = task_of(handle)?;
        Ok(self
            .agents
            .lock()
            .expect("fake backend lock")
            .get(&task)
            .cloned())
    }

    async fn finish(&self, handle: &Handle) -> Result<(), LaunchError> {
        let task = task_of(handle)?;
        self.agents.lock().expect("fake backend lock").remove(&task);
        self.commands
            .lock()
            .expect("fake backend lock")
            .remove(&task);
        self.grants.lock().expect("fake backend lock").remove(&task);
        self.bindings
            .lock()
            .expect("fake backend lock")
            .remove(&task);
        Ok(())
    }

    async fn exec_in_sidecar(
        &self,
        handle: &Handle,
        args: &[String],
        _timeout: Duration,
    ) -> Result<std::process::Output, LaunchError> {
        let task = task_of(handle)?;
        self.live(&task)?;
        self.execs
            .lock()
            .expect("fake backend lock")
            .push((task, crate::manifest::sidecar_argv(args)));
        // A snapshot prints `{bytes, sha256}` (§11a.2). Tests assert the
        // recorded argv; the body only has to parse.
        let stdout = br#"{"bytes":0,"sha256":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"}"#
            .to_vec();
        Ok(std::process::Output {
            status: std::process::ExitStatus::default(),
            stdout,
            stderr: Vec::new(),
        })
    }

    async fn replace_grants(
        &self,
        handle: &Handle,
        grants: &GrantsFile,
    ) -> Result<(), LaunchError> {
        let task = task_of(handle)?;
        self.live(&task)?;
        if grants.has_scoped_git_write() && self.legacy_sidecar {
            return Err(LaunchError::Handle(
                "sidecar does not advertise scoped-git-writes".to_owned(),
            ));
        }
        {
            let mut guard = self.grants.lock().expect("fake backend lock");
            if guard.get(&task).is_some_and(|existing| existing.revoked) && !grants.revoked {
                return Err(LaunchError::Handle(
                    "refusing to overwrite revoked grants with non-revoked grants".to_owned(),
                ));
            }
            guard.insert(task, grants.clone());
        }
        if self.legacy_sidecar && (grants.revoked || grants.grants.is_empty()) {
            return Err(LaunchError::LegacyRevocationNotDrained);
        }
        Ok(())
    }

    async fn sidecar_supports_scoped_git(&self, handle: &Handle) -> Result<bool, LaunchError> {
        let task = task_of(handle)?;
        self.live(&task)?;
        Ok(!self.legacy_sidecar)
    }

    async fn task_objects(&self, namespace: &str) -> Result<Vec<crate::TaskObject>, LaunchError> {
        let mut out = Vec::new();
        for ((ns, name), task) in self.pvc_owners.lock().expect("fake backend lock").iter() {
            if ns == namespace {
                out.push(crate::TaskObject {
                    kind: crate::TaskObjectKind::PersistentVolumeClaim,
                    name: name.clone(),
                    task: task.clone(),
                });
            }
        }
        for ((ns, name), task) in self
            .snapshot_owners
            .lock()
            .expect("fake backend lock")
            .iter()
        {
            if ns == namespace {
                out.push(crate::TaskObject {
                    kind: crate::TaskObjectKind::VolumeSnapshot,
                    name: name.clone(),
                    task: task.clone(),
                });
            }
        }
        Ok(out)
    }

    async fn delete_task_object(
        &self,
        namespace: &str,
        object: &crate::TaskObject,
    ) -> Result<(), LaunchError> {
        match object.kind {
            crate::TaskObjectKind::PersistentVolumeClaim => {
                self.delete_workspace_pvc(namespace, &object.name).await
            }
            crate::TaskObjectKind::VolumeSnapshot => {
                self.delete_workspace_snapshot(namespace, &object.name)
                    .await
            }
            _ => Ok(()),
        }
    }

    fn supports_workspace_pvc(&self) -> bool {
        self.workspace_pvc_enabled
    }

    async fn ensure_workspace_pvc(
        &self,
        namespace: &str,
        target: &crate::LaunchTarget,
        pvc: &str,
        _storage_class: &str,
        _size: &str,
        from_snapshot: Option<&str>,
    ) -> Result<(), LaunchError> {
        let key = (namespace.to_owned(), pvc.to_owned());
        let mut pvcs = self.pvcs.lock().expect("fake backend lock");
        pvcs.entry(key.clone())
            .or_insert_with(|| from_snapshot.map(str::to_owned));
        self.pvc_owners
            .lock()
            .expect("fake backend lock")
            .entry(key)
            .or_insert_with(|| target.workload.to_string());
        Ok(())
    }

    async fn snapshot_workspace_pvc(
        &self,
        namespace: &str,
        target: &crate::LaunchTarget,
        pvc: &str,
        snapshot_name: &str,
        _snapshot_class: &str,
        _wait_ready: bool,
    ) -> Result<(), LaunchError> {
        let key = (namespace.to_owned(), snapshot_name.to_owned());
        let mut snapshots = self.snapshots.lock().expect("fake backend lock");
        snapshots.insert(key.clone(), pvc.to_owned());
        self.snapshot_owners
            .lock()
            .expect("fake backend lock")
            .insert(key, target.workload.to_string());
        Ok(())
    }

    async fn delete_workspace_pvc(&self, namespace: &str, pvc: &str) -> Result<(), LaunchError> {
        let key = (namespace.to_owned(), pvc.to_owned());
        self.pvcs.lock().expect("fake backend lock").remove(&key);
        self.pvc_owners
            .lock()
            .expect("fake backend lock")
            .remove(&key);
        Ok(())
    }

    async fn delete_workspace_snapshot(
        &self,
        namespace: &str,
        snapshot_name: &str,
    ) -> Result<(), LaunchError> {
        let key = (namespace.to_owned(), snapshot_name.to_owned());
        self.snapshots
            .lock()
            .expect("fake backend lock")
            .remove(&key);
        self.snapshot_owners
            .lock()
            .expect("fake backend lock")
            .remove(&key);
        Ok(())
    }
}

fn task_of(handle: &Handle) -> Result<String, LaunchError> {
    handle
        .0
        .get("task")
        .and_then(|value| value.as_str())
        .map(str::to_owned)
        .ok_or_else(|| LaunchError::Handle("fake handle has no task".to_owned()))
}
