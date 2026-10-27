//! An in-process backend for tests: one echo agent per task, no cluster.

use std::collections::HashMap;
use std::sync::Mutex;
use std::time::Duration;

use async_trait::async_trait;
use daimyo_a2a::testing::EchoAgent;
use daimyo_types::grants::{GrantsFile, SecretBinding};
use url::Url;

use crate::backend::{Backend, Handle};
use crate::error::LaunchError;
use crate::spec::LaunchSpec;

/// Tasks [`EchoAgent`] on `127.0.0.1:0` for each task.
///
/// `locate` returns the agent's URL until [`Backend::finish`]; nothing is
/// shared with other processes, so it stands in for the pod in engine tests.
pub struct FakeBackend {
    /// Whether spawned echo agents answer the `daimyo/jobs` handshake.
    jobs: bool,
    agents: Mutex<HashMap<String, Url>>,
    /// Full argvs [`Backend::exec_in_sidecar`] would have run, newest last.
    execs: Mutex<Vec<(String, Vec<String>)>>,
    /// The grants file each live task's sidecar would read now.
    grants: Mutex<HashMap<String, GrantsFile>>,
    bindings: Mutex<HashMap<String, SecretBinding>>,
    next_binding: std::sync::atomic::AtomicU64,
}

impl FakeBackend {
    /// An empty backend.
    pub fn new() -> Self {
        Self {
            jobs: false,
            agents: Mutex::new(HashMap::new()),
            execs: Mutex::new(Vec::new()),
            grants: Mutex::new(HashMap::new()),
            bindings: Mutex::new(HashMap::new()),
            next_binding: std::sync::atomic::AtomicU64::new(1),
        }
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

    async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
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
        self.grants
            .lock()
            .expect("fake backend lock")
            .insert(task, grants.clone());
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
