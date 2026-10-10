//! An in-process backend for tests: one echo agent per task, no cluster.

use std::collections::HashMap;
use std::sync::Mutex;

use async_trait::async_trait;
use daimyo_a2a::testing::EchoAgent;
use url::Url;

use crate::backend::{Backend, Handle};
use crate::error::LaunchError;
use crate::spec::LaunchSpec;

/// Tasks [`EchoAgent`] on `127.0.0.1:0` for each task.
///
/// `locate` returns the agent's URL until [`Backend::finish`]; nothing is
/// shared with other processes, so it stands in for the pod in engine tests.
pub struct FakeBackend {
    agents: Mutex<HashMap<String, Url>>,
    /// Commands [`Backend::exec_in_sidecar`] recorded, newest last.
    execs: Mutex<Vec<(String, Vec<String>)>>,
}

impl FakeBackend {
    /// An empty backend.
    pub fn new() -> Self {
        Self {
            agents: Mutex::new(HashMap::new()),
            execs: Mutex::new(Vec::new()),
        }
    }

    /// The `(task, argv)` pairs [`Backend::exec_in_sidecar`] ran, oldest first.
    pub fn execs(&self) -> Vec<(String, Vec<String>)> {
        self.execs.lock().expect("fake backend lock").clone()
    }
}

impl Default for FakeBackend {
    fn default() -> Self {
        Self::new()
    }
}

#[async_trait]
impl Backend for FakeBackend {
    async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
        let url = EchoAgent::spawn().await.map_err(LaunchError::Fake)?;
        let task = spec.task.id.to_string();
        self.agents
            .lock()
            .expect("fake backend lock")
            .insert(task.clone(), url.clone());
        Ok((Handle(serde_json::json!({ "task": task, "url": url })), url))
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
        Ok(())
    }

    async fn exec_in_sidecar(
        &self,
        handle: &Handle,
        argv: &[String],
    ) -> Result<std::process::Output, LaunchError> {
        let task = task_of(handle)?;
        if !self
            .agents
            .lock()
            .expect("fake backend lock")
            .contains_key(&task)
        {
            return Err(LaunchError::Handle(format!("task {task} has no pod")));
        }
        self.execs
            .lock()
            .expect("fake backend lock")
            .push((task, argv.to_vec()));
        // The sidecar image is distroless: an exec resolves no `PATH`, so
        // only the binary's absolute path runs, as on a real pod.
        if argv.first().map(String::as_str) != Some(crate::manifest::SIDECAR_BIN) {
            return Err(LaunchError::Handle(format!(
                "sidecar exited 1: exec {:?}: file not found",
                argv.first().map(String::as_str).unwrap_or_default()
            )));
        }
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
}

fn task_of(handle: &Handle) -> Result<String, LaunchError> {
    handle
        .0
        .get("task")
        .and_then(|value| value.as_str())
        .map(str::to_owned)
        .ok_or_else(|| LaunchError::Handle("fake handle has no task".to_owned()))
}
