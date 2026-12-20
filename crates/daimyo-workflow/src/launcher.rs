//! How a workflow step starts an agent task (W4).
//!
//! The server implements [`TaskLauncher`] over `daimyo_engine::Admission`.
//! Tests use an in-memory fake that completes tasks with scripted outputs.
//! Agent steps are at-most-once: the idempotency key is
//! `workflow_run_id/step_path/attempt`, so a crash between start and commit
//! resumes onto the same task.

use async_trait::async_trait;
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, SwarmId, TaskId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::session::{SessionClosedPolicy, SessionMissingPolicy, SwarmBusyPolicy};
use daimyo_types::swarm::SwarmState;
use daimyo_types::task::{TaskState, TriggerInfo};
use serde_json::Value;

/// A request to create the task an `agent` step waits on.
#[derive(Clone, Debug, PartialEq)]
pub struct CreateTaskRequest {
    /// Organization the task belongs to.
    pub org: OrgName,
    /// Project the agent belongs to.
    pub project: ProjectName,
    /// Agent to run.
    pub agent: AgentName,
    /// Operation to execute.
    pub operation: OperationName,
    /// The task input, already evaluated from the step's CEL expression.
    pub input: Value,
    /// Endpoint to resolve the revision from; `None` means `stable`.
    pub endpoint: Option<String>,
    /// `workflow_run_id/step_path/attempt` (§8.2, W4).
    pub idempotency_key: String,
    /// `{kind: workflow, by: <workflow run principal>}`.
    pub trigger: TriggerInfo,
    /// The memory stores the spec that starts the task names for it
    /// (SPEC-0004); empty when it names none.
    pub memory: Vec<daimyo_types::memory::MemoryMount>,
    /// Optional bounded per-task model override.
    pub model: Option<String>,
    /// Optional bounded per-task reasoning effort override.
    pub reasoning_effort: Option<String>,
    /// Optional task deadline (e.g. a script workflow's `spec.timeout`, clamped
    /// by the server's configured `deadlines.max`).
    pub deadline: Option<std::time::Duration>,
}

/// A request to send a turn to a keyed session from a workflow `agent` step or
/// an `Agent.spec.triggers[]` entry (SPEC-0005 Stage 2).
#[derive(Clone, Debug, PartialEq)]
pub struct SessionTurnRequest {
    /// Organization the session belongs to.
    pub org: OrgName,
    /// Project the agent belongs to.
    pub project: ProjectName,
    /// Agent to converse with.
    pub agent: AgentName,
    /// Operation to execute.
    pub operation: OperationName,
    /// Endpoint to resolve the revision from when creating; `None` means `stable`.
    pub endpoint: Option<String>,
    /// Evaluated stable session lookup key.
    pub key: String,
    /// Behavior when no session exists for `key`.
    pub on_missing: SessionMissingPolicy,
    /// Behavior when the latest session for `key` is closed.
    pub on_closed: SessionClosedPolicy,
    /// Optional idle TTL override when creating a fresh session.
    pub idle_ttl: Option<std::time::Duration>,
    /// Optional max lifetime override when creating a fresh session.
    pub max_lifetime: Option<std::time::Duration>,
    /// Turn input payload.
    pub input: Value,
    /// Idempotency key for the turn.
    pub idempotency_key: String,
    /// How the turn arrived.
    pub trigger: TriggerInfo,
    /// Spec-declared memory mounts applied when creating a fresh session.
    pub memory: Vec<daimyo_types::memory::MemoryMount>,
}

/// Outcome of [`TaskLauncher::start_session_turn`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SessionTurnOutcome {
    /// A turn task started (or replayed via idempotency) on the keyed session.
    Started(TaskRef),
    /// No turn was started because policy (`onMissing: drop` or `onClosed: drop`) dropped it.
    Dropped {
        /// Machine-readable drop reason (`"missing"` or `"closed"`).
        reason: String,
    },
}

/// A request to post a trigger event into a runtime swarm (SPEC-0005 Stage 2).
#[derive(Clone, Debug, PartialEq)]
pub struct SwarmTriggerRequest {
    /// Organization the swarm belongs to.
    pub org: OrgName,
    /// Project the swarm belongs to.
    pub project: ProjectName,
    /// Static or CEL-evaluated swarm id (mutually exclusive with `swarm_key`).
    pub swarm_id: Option<SwarmId>,
    /// Active swarm key (mutually exclusive with `swarm_id`).
    pub swarm_key: Option<String>,
    /// Target recipient aliases inside the swarm.
    pub to: Vec<String>,
    /// Message text body.
    pub body: String,
    /// Optional opaque JSON metadata.
    pub metadata: Option<Value>,
    /// Idempotency key for the swarm message.
    pub idempotency_key: String,
}

/// One evaluated member specification for a workflow `swarm` step
/// (SPEC-0005 Stage 3).
#[derive(Clone, Debug, PartialEq)]
pub struct SwarmStepMemberSpec {
    /// Agent in the workflow's project.
    pub agent: AgentName,
    /// Turn operation on `agent`.
    pub operation: OperationName,
    /// Optional member alias; defaults to `agent` name.
    pub alias: Option<String>,
    /// Optional evaluated endpoint name; `None` means `stable`.
    pub endpoint: Option<String>,
    /// Optional member session idle TTL.
    pub idle_ttl: Option<std::time::Duration>,
    /// Optional per-turn spend cap override in USD.
    pub turn_budget_usd: Option<f64>,
    /// Whether to start hot immediately.
    pub warm: bool,
    /// Optional auto-post target alias for external members.
    pub reply_to: Option<String>,
    /// Spec-declared memory mounts applied to this member session.
    pub memory: Vec<daimyo_types::memory::MemoryMount>,
}

/// Request to start a workflow `swarm` step (create/reuse swarm + post kickoff
/// message) (SPEC-0005 Stage 3).
#[derive(Clone, Debug, PartialEq)]
pub struct StartSwarmStepRequest {
    /// Owning organization.
    pub org: OrgName,
    /// Owning project.
    pub project: ProjectName,
    /// Optional evaluated stable swarm key.
    pub key: Option<String>,
    /// Policy when `key` has no active or historical swarm.
    pub on_missing: SessionMissingPolicy,
    /// Policy when `key` matches a previously closed swarm.
    pub on_closed: SessionClosedPolicy,
    /// Policy when `key` matches a currently busy active swarm.
    pub on_busy: SwarmBusyPolicy,
    /// Optional swarm TTL.
    pub ttl: Option<std::time::Duration>,
    /// Optional hard total spend cap in USD.
    pub budget_usd: Option<f64>,
    /// Optional default per-turn spend cap in USD.
    pub member_turn_budget_usd: Option<f64>,
    /// Optional causal hop limit.
    pub max_hops: Option<u32>,
    /// Optional member limit.
    pub max_members: Option<u32>,
    /// Optional concurrent hot session limit.
    pub max_concurrent_sessions: Option<u32>,
    /// Optional human/group approvers for rolled-up member tool approvals.
    pub approvers: Vec<String>,
    /// Initial member roster.
    pub members: Vec<SwarmStepMemberSpec>,
    /// Kickoff message target aliases.
    pub to: Vec<String>,
    /// Evaluated kickoff message body.
    pub prompt: String,
    /// Workflow step idempotency key (`workflow_run_id/step_path/attempt`).
    pub idempotency_key: String,
    /// Workflow metadata stamped on the swarm when newly created.
    pub metadata: Option<Value>,
}

/// Reference to the runtime swarm and kickoff event seq created by a `swarm` step.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SwarmStepRef {
    /// Swarm id created or reused.
    pub swarm_id: SwarmId,
    /// Sequence number of the kickoff `swarm.message` event.
    pub kickoff_seq: i64,
}

/// Outcome of [`TaskLauncher::start_swarm_step`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SwarmStepStartOutcome {
    /// Swarm created/reused and kickoff message posted.
    Started(SwarmStepRef),
    /// Keyed swarm is currently busy and `onBusy: queue` deferred this step.
    Busy {
        /// Active swarm id this step is waiting on.
        swarm_id: SwarmId,
    },
    /// Keyed swarm was missing, closed, or busy and its policy dropped this step.
    Dropped {
        /// Machine-readable drop reason (`"missing"`, `"closed"`, or `"busy"`).
        reason: String,
    },
}

/// Point-in-time snapshot of a swarm as a workflow `swarm` step reads it.
#[derive(Clone, Debug, PartialEq)]
pub struct SwarmStepSnapshot {
    /// Current lifecycle state (`open`, `closing`, `closed`).
    pub state: SwarmState,
    /// Whether the swarm is currently quiescent.
    pub quiescent: bool,
    /// Messages addressed to `"owner"` strictly after `kickoff_seq`.
    pub owner_messages: Vec<Value>,
    /// Current work items in the swarm.
    pub items: Vec<Value>,
    /// Settled spend accumulated by the swarm in USD.
    pub settled_spend_usd: f64,
}

/// The task an agent step created, or the one its idempotency key already had.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct TaskRef {
    /// The agent task id.
    pub id: TaskId,
}

/// A task as a workflow step reads it.
#[derive(Clone, Debug, PartialEq)]
pub struct TaskSnapshot {
    /// The task's state.
    pub state: TaskState,
    /// `Succeeded` carries the result and `NeedsReview` the blocked payload.
    /// Other states carry no value.
    pub value: Option<Value>,
    /// The failure message the task recorded (§14.1 `failureMessage`).
    pub failure_message: Option<String>,
}

/// Creates agent tasks for workflow steps and reports their state.
///
/// `start_task` is idempotent on `idempotency_key`: a repeated key returns the
/// existing task instead of starting another (D14, §11.3).
#[async_trait]
pub trait TaskLauncher: Send + Sync {
    /// Authorize a signal to the resolved run. Test launchers default to owner-only access.
    async fn authorize_workflow_signal(
        &self,
        principal: &Principal,
        org: &OrgName,
        _project: &ProjectName,
        _workflow: &str,
        _run_id: &str,
        owner: &str,
    ) -> Result<(), Problem> {
        if principal.org() == org && principal.sub() == owner {
            Ok(())
        } else {
            Err(crate::error::denied(&[]))
        }
    }

    /// Reauthorize the pinned workflow before taking a project lease.
    async fn authorize_workflow_lease(
        &self,
        _principal: &Principal,
        _project: &ProjectName,
        _workflow: &str,
    ) -> Result<(), Problem> {
        Err(Problem::new(ProblemKind::PolicyDenied).with_detail("workflow leases unavailable"))
    }

    /// Check board access through the swarm service before persisting any handle.
    async fn authorize_board(
        &self,
        _principal: &Principal,
        _swarm: &SwarmId,
        _write: bool,
    ) -> Result<(), Problem> {
        Err(Problem::new(ProblemKind::PolicyDenied).with_detail("board access unavailable"))
    }
    /// Starts a task, or returns the task `idempotency_key` already created.
    async fn start_task(
        &self,
        principal: &Principal,
        req: CreateTaskRequest,
    ) -> Result<TaskRef, Problem>;

    /// Delivers a turn to a keyed session (SPEC-0005 Stage 2), creating/reusing/dropping
    /// according to `req.on_missing` and `req.on_closed`.
    async fn start_session_turn(
        &self,
        _principal: &Principal,
        _req: SessionTurnRequest,
    ) -> Result<SessionTurnOutcome, Problem> {
        Err(Problem::new(ProblemKind::Unavailable)
            .with_detail("keyed session turns are not configured on this launcher"))
    }

    /// Posts a trigger message into a runtime swarm (SPEC-0005 Stage 2).
    /// Returns `Ok(true)` if posted, `Ok(false)` if the target swarm was missing or closed.
    async fn post_swarm_trigger(
        &self,
        _principal: &Principal,
        _req: SwarmTriggerRequest,
    ) -> Result<bool, Problem> {
        Err(Problem::new(ProblemKind::Unavailable)
            .with_detail("swarm triggers are not configured on this launcher"))
    }

    /// The task's state, with its result once terminal.
    ///
    /// See [`TaskSnapshot`] for what each state carries. A failed task's
    /// message is the reason a workflow step or script run fails with.
    async fn task_state(&self, task: &TaskId) -> Result<TaskSnapshot, Problem>;

    /// Cancels a task through the task engine's cancel (§8.5), as
    /// `principal`. A task that is already terminal is not an error: the
    /// workflow only needs it stopped.
    async fn cancel_task(&self, principal: &Principal, task: &TaskId) -> Result<(), Problem>;

    /// Creates (or reuses a keyed) runtime `Swarm` and posts the workflow
    /// `swarm` step's kickoff message (SPEC-0005 Stage 3). Idempotent on
    /// `req.idempotency_key`.
    async fn start_swarm_step(
        &self,
        _principal: &Principal,
        _req: StartSwarmStepRequest,
    ) -> Result<SwarmStepStartOutcome, Problem> {
        Err(Problem::new(ProblemKind::Unavailable)
            .with_detail("workflow swarm steps are not configured on this launcher"))
    }

    /// Reads the current state, quiescence, `to: ["owner"]` messages after
    /// `kickoff_seq`, work items, and spend summary of `swarm`.
    async fn swarm_step_state(
        &self,
        _swarm: &SwarmId,
        _kickoff_seq: i64,
    ) -> Result<SwarmStepSnapshot, Problem> {
        Err(Problem::new(ProblemKind::Unavailable)
            .with_detail("workflow swarm steps are not configured on this launcher"))
    }

    /// Closes the `cancel` swarms owned by `run`, which just ended
    /// (INV-SWARM-OWN-1). Runs after the end commits; the engine's sweep
    /// closes any a crash here leaves open.
    async fn close_owned_swarms(&self, _run: &str) -> Result<(), Problem> {
        Ok(())
    }

    /// Closes a runtime swarm owned by a workflow `swarm` step (auto-close on
    /// completion, step timeout, or workflow cancellation). Already-closed
    /// swarms succeed idempotently.
    async fn close_swarm_step(
        &self,
        _principal: &Principal,
        _swarm: &SwarmId,
    ) -> Result<(), Problem> {
        Err(Problem::new(ProblemKind::Unavailable)
            .with_detail("workflow swarm steps are not configured on this launcher"))
    }
}

/// The idempotency key of one agent-step attempt (W4).
pub fn idempotency_key(workflow_run_id: &str, step_path: &str, attempt: i32) -> String {
    format!("{workflow_run_id}/{step_path}/{attempt}")
}
