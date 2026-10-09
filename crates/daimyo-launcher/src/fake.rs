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
}

impl FakeBackend {
    /// An empty backend.
    pub fn new() -> Self {
        Self {
            agents: Mutex::new(HashMap::new()),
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
}

fn run_of(handle: &Handle) -> Result<String, LaunchError> {
    handle
        .0
        .get("run")
        .and_then(|value| value.as_str())
        .map(str::to_owned)
        .ok_or_else(|| LaunchError::Handle("fake handle has no run".to_owned()))
}
