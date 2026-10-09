//! The actions a principal can attempt (spec §7.4).

use std::fmt;

/// One authorization action.
///
/// Each variant maps to a Cedar action `Action::"<group>::<verb>"`, using the
/// action names from §7.4 verbatim.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Action {
    /// `agent::invoke` — start a run of an operation.
    AgentInvoke,
    /// `agent::read` — read an agent's configuration.
    AgentRead,
    /// `run::read` — read a run and its events.
    RunRead,
    /// `run::cancel` — cancel a running run.
    RunCancel,
    /// `workflow::start` — start a workflow run.
    WorkflowStart,
    /// `workflow::read` — read a workflow or workflow run.
    WorkflowRead,
    /// `workflow::cancel` — cancel a workflow run.
    WorkflowCancel,
    /// `humantask::read` — read a human task.
    HumanTaskRead,
    /// `humantask::resolve` — resolve a human task.
    HumanTaskResolve,
    /// `sandbox::create` — create a sandbox of a class.
    SandboxCreate,
    /// `sandbox::use` — execute in or transfer files to a sandbox.
    SandboxUse,
    /// `sandbox::delete` — delete a sandbox.
    SandboxDelete,
    /// `artifact::read` — read an archived artifact.
    ArtifactRead,
    /// `attestation::write` — post a conformance attestation for the org.
    AttestationWrite,
    /// `artifact::write` — write an artifact for a run.
    ArtifactWrite,
    /// `dataset::read` — read an org dataset.
    DatasetRead,
    /// `dataset::write` — upload an org dataset.
    DatasetWrite,
    /// `session::create` — create a session against a turn operation.
    SessionCreate,
    /// `session::use` — send messages to a session.
    SessionUse,
    /// `session::read` — read a session and its turns.
    SessionRead,
    /// `session::close` — close a session.
    SessionClose,
}

impl Action {
    /// The Cedar action id, e.g. `agent::invoke`.
    pub fn cedar_id(self) -> &'static str {
        match self {
            Self::AgentInvoke => "agent::invoke",
            Self::AgentRead => "agent::read",
            Self::RunRead => "run::read",
            Self::RunCancel => "run::cancel",
            Self::WorkflowStart => "workflow::start",
            Self::WorkflowRead => "workflow::read",
            Self::WorkflowCancel => "workflow::cancel",
            Self::HumanTaskRead => "humantask::read",
            Self::HumanTaskResolve => "humantask::resolve",
            Self::SandboxCreate => "sandbox::create",
            Self::SandboxUse => "sandbox::use",
            Self::SandboxDelete => "sandbox::delete",
            Self::ArtifactRead => "artifact::read",
            Self::AttestationWrite => "attestation::write",
            Self::ArtifactWrite => "artifact::write",
            Self::DatasetRead => "dataset::read",
            Self::DatasetWrite => "dataset::write",
            Self::SessionCreate => "session::create",
            Self::SessionUse => "session::use",
            Self::SessionRead => "session::read",
            Self::SessionClose => "session::close",
        }
    }
}

impl fmt::Display for Action {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.cedar_id())
    }
}
