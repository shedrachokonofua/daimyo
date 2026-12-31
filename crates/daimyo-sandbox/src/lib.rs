//! The sandbox service: create, execute in, transfer files to and delete
//! sandbox pods (§10).
//!
//! [`SandboxService`] owns the whole lifecycle. Creation is idempotent on an
//! `Idempotency-Key` and enforces the org's concurrent-sandbox quota (S6);
//! every other operation authorizes through Cedar (`daimyo-authz`), which is
//! what keeps a task inside its own sandboxes (§7.4 rule 2). The task TTL is
//! clamped to the owning task's deadline (S2) and the reaper deletes expired
//! sandboxes under `LockKey::SandboxReaper`.
#![warn(missing_docs)]

mod backend;
mod error;
mod exec;
mod manifest;
mod path;
mod readiness;
mod service;
mod session_pod;
#[cfg(test)]
mod tests;
mod ttl;

pub use backend::{
    AgentSandboxBackend, KataPodSandboxBackend, SandboxBackend, SandboxLaunchRequest, WarmPoolSpec,
    resolve_warm_pool, sandbox_claim_manifest,
};
/// The wire types of a swarm member's member calls (`daimyo-exec`'s own).
pub use daimyo_exec::proto::{
    Describe as SwarmSandboxDescribe, GrepMatch as SwarmSandboxGrepMatch,
    PROTOCOL_HEADER as SWARM_SANDBOX_PROTOCOL_HEADER,
    PROTOCOL_VERSION as SWARM_SANDBOX_PROTOCOL_VERSION, Reply as SwarmSandboxReply,
    Request as SwarmSandboxRequest,
};
pub use error::{Result, SandboxError};
pub use exec::{BoxStream, EntryKind as PodEntryKind, ExecCommand, ListingEntry, exec_command};
pub use manifest::{
    LABEL_SANDBOX_CLASS, PodRequest, WARMPOOL_SENTINEL, pod_name, sandbox_labels, sandbox_pod,
};
pub use path::{WORKSPACE, guest_path, normalize as normalize_path};
pub use readiness::{DEFAULT_IMAGE_PULL_TIMEOUT, DEFAULT_READY_TIMEOUT};
pub use service::{
    CreateSandbox, DEFAULT_EXEC_TIMEOUT, ExecEnv, ExecEnvContext, ExecEvent, ExecFence,
    ExecRequest, MAX_MEMBER_CONTAINERS, PREPARE_OUTPUT_TAIL_BYTES, PolicySource,
    PrepareCommandResult, PrepareFailure, PrepareFailureKind, PrepareRequest, PrepareResult,
    PrepareSandboxInfo, SandboxConfig, SandboxService, SandboxView, StaticPolicies,
    SwarmTunnelRequest, container_count, trim_tail_utf8,
};
pub use ttl::clamp_ttl;
