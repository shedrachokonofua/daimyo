//! An in-process backend for tests: one echo agent per run, no cluster.

use std::collections::HashMap;
use std::sync::Mutex;

use async_trait::async_trait;
use daimyo_a2a::testing::EchoAgent;
use url::Url;

use crate::backend::{Backend, Handle};
use crate::error::LaunchError;
use crate::spec::LaunchSpec;

/// Runs [`EchoAgent`] on `127.0.0.1:0` for each run.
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
        let run = spec.run.id.to_string();
        self.agents
            .lock()
            .expect("fake backend lock")
            .insert(run.clone(), url.clone());
        Ok((Handle(serde_json::json!({ "run": run, "url": url })), url))
    }

    async fn locate(&self, handle: &Handle) -> Result<Option<Url>, LaunchError> {
        let run = run_of(handle)?;
        Ok(self
            .agents
            .lock()
            .expect("fake backend lock")
            .get(&run)
            .cloned())
    }

    async fn finish(&self, handle: &Handle) -> Result<(), LaunchError> {
        let run = run_of(handle)?;
        self.agents.lock().expect("fake backend lock").remove(&run);
        Ok(())
    }

    async fn exec_in_sidecar(
        &self,
        handle: &Handle,
        argv: &[String],
    ) -> Result<std::process::Output, LaunchError> {
        let run = run_of(handle)?;
        if !self
            .agents
            .lock()
            .expect("fake backend lock")
            .contains_key(&run)
        {
            return Err(LaunchError::Handle(format!("run {run} has no pod")));
        }
        self.execs
            .lock()
            .expect("fake backend lock")
            .push((run, argv.to_vec()));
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

fn run_of(handle: &Handle) -> Result<String, LaunchError> {
    handle
        .0
        .get("run")
        .and_then(|value| value.as_str())
        .map(str::to_owned)
        .ok_or_else(|| LaunchError::Handle("fake handle has no run".to_owned()))
}
