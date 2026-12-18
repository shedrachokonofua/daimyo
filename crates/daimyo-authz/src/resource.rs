//! The resources an authorization request can name (spec §7.4).

use std::fmt;

use daimyo_types::ids::{
    AgentName, OperationName, OrgName, ProjectName, SessionId, SwarmId, TaskId,
};

/// The resource an [`crate::Action`] is attempted against.
///
/// Every §7.4 resource kind has a variant, so later milestones authorize
/// against this enum without extending it. Names and ids are the entity ids
/// Cedar sees; `owner`, `assignees`, `class` and `task` are the attributes the
/// baseline policies read.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Resource {
    /// An organization.
    Org {
        /// The organization.
        org: OrgName,
    },
    /// A project inside an organization.
    Project {
        /// The owning organization.
        org: OrgName,
        /// The project.
        project: ProjectName,
    },
    /// An agent inside a project.
    Agent {
        /// The owning organization.
        org: OrgName,
        /// The owning project.
        project: ProjectName,
        /// The agent.
        agent: AgentName,
    },
    /// One operation of an agent.
    Operation {
        /// The owning organization.
        org: OrgName,
        /// The owning project.
        project: ProjectName,
        /// The owning agent.
        agent: AgentName,
        /// The operation.
        operation: OperationName,
    },
    /// A task, as a resource rather than a principal.
    Task {
        /// The owning organization.
        org: OrgName,
        /// The owning project.
        project: ProjectName,
        /// The agent the task executes.
        agent: AgentName,
        /// The task.
        task: TaskId,
        /// The principal `sub` that owns the task.
        owner: String,
    },
    /// A workflow definition inside a project.
    Workflow {
        /// The owning organization.
        org: OrgName,
        /// The owning project.
        project: ProjectName,
        /// The workflow name.
        workflow: String,
    },
    /// One execution of a workflow.
    WorkflowRun {
        /// The owning organization.
        org: OrgName,
        /// The owning project.
        project: ProjectName,
        /// The workflow this task executes.
        workflow: String,
        /// The workflow run id.
        id: String,
        /// The principal `sub` that owns the workflow run.
        owner: String,
    },
    /// An approval waiting on an assignee.
    Approval {
        /// The owning organization.
        org: OrgName,
        /// The workflow run the task belongs to, when it has one.
        workflow_run: Option<String>,
        /// The task id.
        id: String,
        /// Assignee ids: user ids (`user:<id>`) or group names.
        assignees: Vec<String>,
    },
    /// A sandbox pod owned by a principal.
    Sandbox {
        /// The owning organization.
        org: OrgName,
        /// The sandbox id.
        id: String,
        /// The principal `sub` that owns the sandbox.
        owner: String,
        /// The sandbox class the sandbox was created from.
        class: String,
        /// The swarm the sandbox is attached to, if any (roadmap #17).
        swarm: Option<String>,
        /// The member aliases of `swarm` that may use it (`*` for all).
        swarm_members: Vec<String>,
    },
    /// A sandbox class an org offers.
    SandboxClass {
        /// The owning organization.
        org: OrgName,
        /// The class name.
        class: String,
    },
    /// An artifact archived for a task.
    Artifact {
        /// The owning organization.
        org: OrgName,
        /// The artifact id.
        id: String,
        /// The task id the artifact belongs to.
        task: TaskId,
    },
    /// A dataset stored in the org bucket.
    Dataset {
        /// The owning organization.
        org: OrgName,
        /// The dataset name.
        name: String,
    },
    /// An org file (§11c.2).
    File {
        /// The owning organization.
        org: OrgName,
        /// The object key.
        key: String,
        /// The principal `sub` that owns the file.
        owner: String,
        /// The project the file belongs to, when it has one.
        project: String,
        /// The §11c.1 prefix the key lives under.
        prefix: String,
    },
    /// A StateStore or DocStore (P1b, #22/#23).
    DataStore {
        /// The owning organization.
        org: OrgName,
        /// The project the store belongs to.
        project: ProjectName,
        /// The store's name.
        name: String,
        /// `state` or `doc`.
        kind: String,
        /// The principal `sub` that created it.
        owner: String,
        /// `org`, `project`, `swarm` or `session`.
        scope_kind: String,
        /// The scope's id.
        scope_id: String,
    },
    /// A memory store (§11c.3).
    MemoryStore {
        /// The owning organization.
        org: OrgName,
        /// The project the store belongs to.
        project: ProjectName,
        /// The store's name.
        name: String,
        /// The person the store belongs to, as `users/<person>/` files
        /// spell it; empty for a shared store (SPEC-0004).
        owner: String,
    },
    /// A conversation session owned by a principal (§11a.5).
    Session {
        /// The owning organization.
        org: OrgName,
        /// The owning project.
        project: ProjectName,
        /// The agent the session converses with.
        agent: AgentName,
        /// The session.
        session: SessionId,
        /// The principal `sub` that owns the session.
        owner: String,
        /// The turn operation as `<agent>.<operation>`, matching the
        /// revision-scoped `calls` of a creating `Task` principal.
        call: String,
    },
    /// A named agent or workflow schedule inside a project.
    Schedule {
        /// The owning organization.
        org: OrgName,
        /// The project containing the target agent.
        project: ProjectName,
        /// The schedule kind (`agent` or `workflow`).
        kind: String,
        /// The target agent or workflow name.
        owner: String,
        /// The schedule's name.
        name: String,
    },
    /// A config bundle inside an organization.
    Bundle {
        /// The owning organization.
        org: OrgName,
        /// The bundle name.
        bundle: String,
    },
    /// A runtime swarm inside a project (SPEC-0005).
    Swarm {
        /// The owning organization.
        org: OrgName,
        /// The owning project.
        project: ProjectName,
        /// The swarm identifier.
        swarm: SwarmId,
        /// The principal `sub` that owns the swarm.
        owner: String,
        /// Current lifecycle state (`open`, `closing`, `closed`).
        state: String,
    },
}

/// The resource's path, as audit records name it: `orgs/<org>/…`, with the
/// org always first so a cross-org request shows which org it reached for.
impl fmt::Display for Resource {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::Org { org } => write!(f, "orgs/{org}"),
            Self::Project { org, project } => write!(f, "orgs/{org}/projects/{project}"),
            Self::Agent {
                org,
                project,
                agent,
            } => write!(f, "orgs/{org}/projects/{project}/agents/{agent}"),
            Self::Operation {
                org,
                project,
                agent,
                operation,
            } => write!(
                f,
                "orgs/{org}/projects/{project}/agents/{agent}/operations/{operation}"
            ),
            Self::Task {
                org,
                project,
                agent,
                task,
                ..
            } => write!(
                f,
                "orgs/{org}/projects/{project}/agents/{agent}/tasks/{task}"
            ),
            Self::Workflow {
                org,
                project,
                workflow,
            } => write!(f, "orgs/{org}/projects/{project}/workflows/{workflow}"),
            Self::WorkflowRun {
                org, workflow, id, ..
            } => write!(f, "orgs/{org}/workflows/{workflow}/runs/{id}"),
            Self::Approval { org, id, .. } => write!(f, "orgs/{org}/approvals/{id}"),
            Self::Sandbox { org, id, .. } => write!(f, "orgs/{org}/sandboxes/{id}"),
            Self::SandboxClass { org, class } => write!(f, "orgs/{org}/sandbox-classes/{class}"),
            Self::Artifact { org, id, task } => write!(f, "orgs/{org}/tasks/{task}/artifacts/{id}"),
            Self::Dataset { org, name } => write!(f, "orgs/{org}/datasets/{name}"),
            Self::File { org, key, .. } => write!(f, "orgs/{org}/files/{key}"),
            Self::MemoryStore { org, name, .. } => write!(f, "orgs/{org}/memory-stores/{name}"),
            Self::DataStore { org, name, .. } => write!(f, "orgs/{org}/data-stores/{name}"),
            Self::Session {
                org,
                project,
                agent,
                session,
                ..
            } => write!(
                f,
                "orgs/{org}/projects/{project}/agents/{agent}/sessions/{session}"
            ),
            Self::Schedule {
                org,
                project,
                kind,
                owner,
                name,
            } => write!(
                f,
                "orgs/{org}/projects/{project}/schedules/{kind}/{owner}/{name}"
            ),
            Self::Bundle { org, bundle } => write!(f, "orgs/{org}/bundles/{bundle}"),
            Self::Swarm {
                org,
                project,
                swarm,
                ..
            } => write!(f, "orgs/{org}/projects/{project}/swarms/{swarm}"),
        }
    }
}
