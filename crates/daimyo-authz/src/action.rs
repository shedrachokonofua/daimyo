//! The actions a principal can attempt (spec §7.4).

use std::fmt;

/// One authorization action.
///
/// Each variant maps to a Cedar action `Action::"<group>::<verb>"`, using the
/// action names from §7.4 verbatim.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum Action {
    /// `project::create` - create a project inside an organization.
    ProjectCreate,
    /// `project::delete` - delete a project inside an organization.
    ProjectDelete,
    /// `agent::invoke` — start a task of an operation.
    AgentInvoke,
    /// `agent::read` — read an agent's configuration.
    AgentRead,
    /// `agent::use_grants` — borrow an agent's credentials for unattended
    /// observation subscriptions (`grantsFrom`). No baseline policy permits it
    /// for users or services; org Policy must grant it explicitly.
    AgentUseGrants,
    /// `agent::create` - create an agent inside a project.
    AgentCreate,
    /// `agent::update` - update an agent's configuration.
    AgentUpdate,
    /// `agent::delete` - delete an agent inside a project.
    AgentDelete,
    /// `task::read` — read a task and its events.
    TaskRead,
    /// `task::cancel` — cancel a running task.
    TaskCancel,
    /// `workflow::start` — start a workflow run.
    WorkflowStart,
    /// `workflow::read` — read a workflow or workflow run.
    WorkflowRead,
    /// `workflow::cancel` — cancel a workflow run.
    WorkflowCancel,
    /// `workflow::signal` — send a signal to a workflow run.
    WorkflowSignal,
    /// `workflow::create` — create a workflow definition inside a project.
    WorkflowCreate,
    /// `workflow::update` — update a workflow definition inside a project.
    WorkflowUpdate,
    /// `workflow::delete` — delete a workflow definition inside a project.
    WorkflowDelete,
    /// `bundle::read` — read a config bundle inside an organization.
    BundleRead,
    /// `bundle::create` — create a config bundle inside an organization.
    BundleCreate,
    /// `bundle::update` — update a config bundle inside an organization.
    BundleUpdate,
    /// `bundle::delete` — delete a config bundle inside an organization.
    BundleDelete,
    /// `approval::read` — read an approval.
    ApprovalRead,
    /// `approval::resolve` — resolve an approval.
    ApprovalResolve,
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
    /// `artifact::write` — write an artifact for a task.
    ArtifactWrite,
    /// `dataset::read` — read an org dataset.
    DatasetRead,
    /// `dataset::write` — upload an org dataset.
    DatasetWrite,
    /// `file::read` — read an org file (section 11c.2).
    FileRead,
    /// `file::write` — upload an org file (section 11c.2).
    FileWrite,
    /// `file::delete` — delete an org file (section 11c.2).
    FileDelete,
    /// `memory::read` — list and read a store's memories, versions and
    /// search results (section 11c.3).
    MemoryRead,
    /// `memory::write` — write, edit or restore a memory, and sync a mount
    /// back (section 11c.3).
    MemoryWrite,
    /// `memory::delete` — delete a memory (section 11c.3).
    MemoryDelete,
    /// `memory::dream` — consolidate a store with the dreamer agent
    /// (section 11c.3).
    MemoryDream,
    /// `memory::attach` — give a store to a task or session being created
    /// (SPEC-0004). The engine also asks `memory::read` or `memory::write`
    /// for the access attached.
    MemoryAttach,
    /// `session::create` — create a session against a turn operation.
    SessionCreate,
    /// `session::use` — send messages to a session.
    SessionUse,
    /// `session::read` — read a session and its turns.
    SessionRead,
    /// `session::close` — close a session.
    SessionClose,
    /// `session::rewind` — drop a session's turns after a point and
    /// restart it there (§11a.7).
    SessionRewind,
    /// `audit::verify` — verify the org audit hash chain. No baseline
    /// policy permits it: org admins get it from an org Policy.
    AuditVerify,
    /// `schedule::create` - create a schedule definition.
    ScheduleCreate,
    /// `schedule::update` - update a schedule definition.
    ScheduleUpdate,
    /// `schedule::delete` - delete a schedule definition.
    ScheduleDelete,
    /// `schedule::read` — list and read schedules (section 12.6).
    ScheduleRead,
    /// `schedule::pause` — stop a schedule firing.
    SchedulePause,
    /// `schedule::resume` — let a paused schedule fire again.
    ScheduleResume,
    /// `schedule::run` — start one run of a schedule now.
    ScheduleRun,
    /// `swarm::create` — create a runtime swarm in a project (SPEC-0005).
    SwarmCreate,
    /// `swarm::read` — read a runtime swarm, its messages, items, members, and events.
    SwarmRead,
    /// `swarm::post` — post messages or update work items in a runtime swarm.
    SwarmPost,
    /// `swarm::manage` — add or remove members in a runtime swarm.
    SwarmManage,
    /// `swarm::close` — close a runtime swarm and its member sessions.
    SwarmClose,
    /// `store::create` — create a StateStore or DocStore in a project (P1b).
    StoreCreate,
    /// `store::delete` — close a data store.
    StoreDelete,
    /// `store::attach` — give a data store to a task or session being created (#24).
    StoreAttach,
    /// `state::read` — read one record of a StateStore (#22).
    StateRead,
    /// `state::list` — query a StateStore projection.
    StateList,
    /// `state::create` — create a record.
    StateCreate,
    /// `state::update` — replace or patch a record.
    StateUpdate,
    /// `state::delete` — tombstone a record.
    StateDelete,
    /// `state::history` — read a record's versions.
    StateHistory,
    /// `state::restore` — restore a record version as a new version.
    StateRestore,
    /// `state::delegate` — pass a store grant on to a delegated workload.
    StateDelegate,
    /// `doc::read` — read a DocStore document (#23).
    DocRead,
    /// `doc::write` — change a document under stale-read protection.
    DocWrite,
    /// `doc::fork` — fork a document.
    DocFork,
    /// `doc::merge` — propose or accept a merge between documents.
    DocMerge,
}

impl Action {
    /// The Cedar action id, e.g. `agent::invoke`.
    pub fn cedar_id(self) -> &'static str {
        match self {
            Self::ProjectCreate => "project::create",
            Self::ProjectDelete => "project::delete",
            Self::AgentInvoke => "agent::invoke",
            Self::AgentRead => "agent::read",
            Self::AgentUseGrants => "agent::use_grants",
            Self::AgentCreate => "agent::create",
            Self::AgentUpdate => "agent::update",
            Self::AgentDelete => "agent::delete",
            Self::TaskRead => "task::read",
            Self::TaskCancel => "task::cancel",
            Self::WorkflowStart => "workflow::start",
            Self::WorkflowRead => "workflow::read",
            Self::WorkflowCancel => "workflow::cancel",
            Self::WorkflowSignal => "workflow::signal",
            Self::WorkflowCreate => "workflow::create",
            Self::WorkflowUpdate => "workflow::update",
            Self::WorkflowDelete => "workflow::delete",
            Self::BundleRead => "bundle::read",
            Self::BundleCreate => "bundle::create",
            Self::BundleUpdate => "bundle::update",
            Self::BundleDelete => "bundle::delete",
            Self::ApprovalRead => "approval::read",
            Self::ApprovalResolve => "approval::resolve",
            Self::SandboxCreate => "sandbox::create",
            Self::SandboxUse => "sandbox::use",
            Self::SandboxDelete => "sandbox::delete",
            Self::ArtifactRead => "artifact::read",
            Self::AttestationWrite => "attestation::write",
            Self::ArtifactWrite => "artifact::write",
            Self::DatasetRead => "dataset::read",
            Self::DatasetWrite => "dataset::write",
            Self::FileRead => "file::read",
            Self::FileWrite => "file::write",
            Self::FileDelete => "file::delete",
            Self::MemoryRead => "memory::read",
            Self::MemoryWrite => "memory::write",
            Self::MemoryDelete => "memory::delete",
            Self::MemoryDream => "memory::dream",
            Self::MemoryAttach => "memory::attach",
            Self::SessionCreate => "session::create",
            Self::SessionUse => "session::use",
            Self::SessionRead => "session::read",
            Self::SessionClose => "session::close",
            Self::SessionRewind => "session::rewind",
            Self::AuditVerify => "audit::verify",
            Self::ScheduleCreate => "schedule::create",
            Self::ScheduleUpdate => "schedule::update",
            Self::ScheduleDelete => "schedule::delete",
            Self::ScheduleRead => "schedule::read",
            Self::SchedulePause => "schedule::pause",
            Self::ScheduleResume => "schedule::resume",
            Self::ScheduleRun => "schedule::run",
            Self::SwarmCreate => "swarm::create",
            Self::SwarmRead => "swarm::read",
            Self::SwarmPost => "swarm::post",
            Self::SwarmManage => "swarm::manage",
            Self::SwarmClose => "swarm::close",
            Self::StoreCreate => "store::create",
            Self::StoreDelete => "store::delete",
            Self::StoreAttach => "store::attach",
            Self::StateRead => "state::read",
            Self::StateList => "state::list",
            Self::StateCreate => "state::create",
            Self::StateUpdate => "state::update",
            Self::StateDelete => "state::delete",
            Self::StateHistory => "state::history",
            Self::StateRestore => "state::restore",
            Self::StateDelegate => "state::delegate",
            Self::DocRead => "doc::read",
            Self::DocWrite => "doc::write",
            Self::DocFork => "doc::fork",
            Self::DocMerge => "doc::merge",
        }
    }
}

impl fmt::Display for Action {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.cedar_id())
    }
}
