//! Agent contract conformance kit (§13.7).
//!
//! The kit plants [`Canary`] secrets in its own [`FakeServices`], starts the
//! agent image through an [`AgentRuntime`], and runs every §13.7 check,
//! producing a [`Report`].
#![warn(missing_docs)]

pub mod canary;
pub mod error;
pub mod fake;
pub mod kube;
pub mod report;
pub mod run;
pub mod runtime;
pub mod spec;
pub mod testing;

#[cfg(test)]
mod tests;

pub use canary::Canary;
pub use error::{Error, Result};
pub use fake::FakeServices;
pub use kube::{
    KubeConformanceConfig, KubeMount, KubernetesRuntime, Transport, default_sidecar_image,
    pod_manifest,
};
pub use report::{CheckResult, CheckStatus, Report};
pub use run::{CONTRACT_VERSION, Conformance, KIT_VERSION, Timeouts};
pub use runtime::{
    AgentInstance, AgentRuntime, DockerRuntime, ExecOutput, Mount, RunningAgent, SidecarEndpoints,
    UrlRuntime,
};
pub use spec::{ConformanceSpec, ExpectedOperation, spec_from_agent_yaml, spec_from_yaml};
pub use testing::BrokenAgent;
