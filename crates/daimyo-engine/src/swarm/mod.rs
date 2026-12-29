//! Runtime Swarms: dynamic multi-session coordination (SPEC-0005 Stage 1B).
//!
//! A `Swarm` is a runtime-only, project-scoped PostgreSQL resource (no CRD, no
//! topology engine): a bounded set of swarm-owned ordinary `Session`s, an
//! append-only addressed message log feeding `queue_completion_batch`, a
//! domain-agnostic CAS work-item ledger (`swarm_items`), one spend ceiling,
//! one TTL, one SSE stream, and one atomic `:close`.

#![allow(clippy::result_large_err)]

pub mod governance;
pub mod machine;
pub mod sandbox;
use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use daimyo_authz::{Action, AuthzRequest, Decision, Resource};
use daimyo_config::resolve_endpoint;
use daimyo_kernel::board::{Dependencies, DependencyState};
use daimyo_store::{
    agents, approvals, idempotency, session_jobs, sessions, swarms, tasks, workflow_steps,
};
use daimyo_types::crd::{AgentSpec, AgentTrust};
use daimyo_types::ids::{
    AgentName, OperationName, OrgName, ProjectName, RevisionId, SessionId, SwarmId, SwarmItemId,
    TaskId,
};
use daimyo_types::jobs::JobKind;
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::session::{
    SessionClosedPolicy, SessionMissingPolicy, SessionState, SwarmBusyPolicy, validate_session_key,
};
use daimyo_types::swarm::{
    DEFAULT_SWARM_ITEM_LEASE_SECS, DEFAULT_SWARM_MAX_HOPS, DEFAULT_SWARM_MAX_MEMBERS,
    MAX_SWARM_ITEM_LEASE_SECS, MIN_SWARM_TURN_USD, OWNER_ALIAS, SwarmAuthorKind, SwarmEventKind,
    SwarmItemStatus, SwarmState, format_untrusted_swarm_item, format_untrusted_swarm_message,
    validate_metadata, validate_swarm_alias,
};
use daimyo_types::task::TaskState;
use rand::SeedableRng;
use rand::rngs::StdRng;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::postgres::PgConnection;
use tracing::warn;

use crate::admission;
use crate::audit::{self, AuditRecord};
use crate::deps::EngineDeps;
use crate::session::{
    self, admit_hot, close_in, emit_state, load_revision, parse, require_operation,
    resolve_problem, resolve_session_owner, runtime_class,
};
use crate::view::Page;

/// Scope of idempotency keys for swarm creation.
const SWARM_SCOPE: &str = "swarms";
/// Scope of idempotency keys for member additions.
const SWARM_MEMBER_SCOPE: &str = "swarm-members";
/// Scope of idempotency keys for posted swarm messages.
const SWARM_MESSAGE_SCOPE: &str = "swarm-messages";

/// Default swarm TTL when neither `ttl` nor a budget is given (4 hours).
const DEFAULT_SWARM_TTL: Duration = Duration::from_secs(4 * 60 * 60);
/// Minimum swarm TTL when specified (60 seconds).
const MIN_SWARM_TTL: Duration = Duration::from_secs(60);
/// Maximum swarm TTL when specified (30 days).
const MAX_SWARM_TTL: Duration = Duration::from_secs(30 * 24 * 60 * 60);
/// Maximum causal hop ceiling configurable on a swarm.
const MAX_SWARM_HOPS_LIMIT: u32 = 32;
/// Maximum member count configurable on a swarm.
const MAX_SWARM_MEMBERS_LIMIT: u32 = 128;
/// Maximum UTF-8 byte size of one posted message body (256 KiB).
const MAX_MESSAGE_BODY_BYTES: usize = 256 * 1024;
/// Maximum UTF-8 byte size of an item title.
const MAX_ITEM_TITLE_BYTES: usize = 256;
/// Maximum UTF-8 byte size of an item description (64 KiB).
const MAX_ITEM_DESC_BYTES: usize = 64 * 1024;
/// Maximum number of `blockedBy` dependencies on one item.
const MAX_ITEM_BLOCKERS: usize = 32;
/// Maximum number of `to` recipients on one message.
const MAX_MESSAGE_RECIPIENTS: usize = 64;

/// Request to create a runtime `Swarm` (SPEC-0005 §5.2).
#[derive(Clone, Debug, PartialEq)]
pub struct CreateSwarm {
    /// Owning organization.
    pub org: OrgName,
    /// Owning project.
    pub project: ProjectName,
    /// Swarm lifetime; defaults to 4h, capped at 30d.
    pub ttl: Option<Duration>,
    /// Optional hard total spend cap in USD across all turns in the swarm.
    pub budget_usd: Option<f64>,
    /// Optional default per-turn spend cap in USD.
    pub member_turn_budget_usd: Option<f64>,
    /// Maximum causal hops for agent-originated wakes (default 6).
    pub max_hops: Option<u32>,
    /// Maximum active members permitted (default 32).
    pub max_members: Option<u32>,
    /// Optional runtime-agnostic cap on concurrently hot member sessions.
    pub max_concurrent_sessions: Option<u32>,
    /// Optional human/group approvers assigned to rolled-up member tool approvals.
    pub approvers: Vec<String>,
    /// Optional opaque JSON metadata object (<= 8 KiB).
    pub metadata: Option<Value>,
    /// Initial member roster; eagerly validated and created cold unless `warm: true`.
    pub members: Vec<CreateSwarmMember>,
    /// Caller-supplied idempotency key.
    pub idempotency_key: String,
    /// Optional stable lookup key scoped to `(org, project, owner)` (SPEC-0005 Stage 2).
    pub key: Option<String>,
    /// Behavior when `key` matches a previously closed swarm (defaults to `Recreate`).
    pub on_closed: SessionClosedPolicy,
    /// Optional accounting binding naming an org-owned `Budget` resource (used
    /// directly or as the parent of this swarm's `budget_usd` ceiling, §8.3 / §0.2 item 9).
    pub accounting: Option<daimyo_types::budget::AccountingBinding>,
    /// The workflow run that owns the swarm (INV-SWARM-OWN-1): pending or
    /// running, in the swarm's org and project, readable by the caller.
    pub owner_run_id: Option<String>,
    /// What the owner's end does: `cancel` closes the swarm, `abandon`
    /// leaves it to its TTL. Defaults to `cancel` with an owner; refused
    /// without one.
    pub on_parent_close: Option<daimyo_types::crd::ClosePolicy>,
    /// Everything else the swarm starts with, set up in its create
    /// transaction: any refusal creates nothing.
    pub bootstrap: SwarmBootstrap,
}

/// What a swarm is created with beyond its members, all in one
/// transaction through the same checks as the individual endpoints
/// (`PUT …/persistence`, `…/governance`, `…/roles`,
/// `…/workflow-members/{alias}`, `…/machine`, data-store attachments and
/// subscriptions), so a half-configured swarm never exists.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SwarmBootstrap {
    /// The key of a held place in a lease group. It ends with the swarm from
    /// now on; without a held place there is no swarm.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub place: Option<String>,
    /// The priority of the swarm's turns in their lease group, 1 (first) to 5.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub priority: Option<i16>,
    /// The fairness key of the swarm's turns.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fairness_key: Option<String>,
    /// Optional explicit order within a priority, inherited by member turns.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order_key: Option<String>,
    /// No time expiry; members renewed under their alias (needs a budget).
    #[serde(default)]
    pub persistent: bool,
    /// Close when the collective machine completes successfully.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub close_on_machine_complete: bool,
    /// Hierarchical and rolling governance.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub governance: Option<governance::Governance>,
    /// Elastic role pools on the swarm itself, reconciled with or without
    /// a machine.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub roles: BTreeMap<String, machine::RoleSpec>,
    /// Workflow members by alias.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub workflow_members: BTreeMap<String, BootstrapWorkflowMember>,
    /// The collective machine (its own `roles` disjoint from `roles`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub machine: Option<machine::SwarmMachineSpec>,
    /// Native shell and file tools for the members of some roles, in
    /// containers of one pod of a swarm-shared sandbox class (roadmap #17).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sandbox: Option<daimyo_types::swarm::SwarmSandboxSpec>,
    /// Data stores attached to the swarm (its members use them).
    #[serde(default, alias = "attachments", skip_serializing_if = "Vec::is_empty")]
    pub stores: Vec<BootstrapStore>,
    /// Store subscriptions of the swarm's machine (needs `machine`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub subscriptions: Vec<BootstrapSubscription>,
    /// External trigger subscriptions of the swarm's machine by name
    /// (needs `machine`; INV-TRIG-1).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub triggers: BTreeMap<String, crate::machine_host::triggers::TriggerSubscription>,
}

/// A workflow member in a swarm's bootstrap.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BootstrapWorkflowMember {
    /// A workflow in the swarm's project.
    pub workflow: String,
    /// `abandon` (default) or `cancel`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_parent_close: Option<daimyo_types::crd::ClosePolicy>,
}

/// A data store attached in a swarm's bootstrap.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BootstrapStore {
    /// The store.
    pub store: String,
    /// `read` (default) or `write`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access: Option<String>,
    /// Top-level fields disclosed; all when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fields: Option<Vec<String>>,
    /// Opt into memory upkeep.
    #[serde(default)]
    pub upkeep: bool,
}

/// A store subscription of the swarm's machine in its bootstrap.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BootstrapSubscription {
    /// The store.
    pub store: String,
    /// One collection or document; `*` (default) for all.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub collection: Option<String>,
}

impl Default for CreateSwarm {
    fn default() -> Self {
        Self {
            org: OrgName::new("default").expect("valid org"),
            project: ProjectName::new("default").expect("valid project"),
            ttl: None,
            budget_usd: None,
            member_turn_budget_usd: None,
            max_hops: None,
            max_members: None,
            max_concurrent_sessions: None,
            approvers: Vec::new(),
            metadata: None,
            members: Vec::new(),
            idempotency_key: String::new(),
            key: None,
            on_closed: SessionClosedPolicy::Recreate,
            accounting: None,
            owner_run_id: None,
            on_parent_close: None,
            bootstrap: SwarmBootstrap::default(),
        }
    }
}

impl From<&daimyo_types::swarm::StartSwarmStepRequest> for CreateSwarm {
    fn from(req: &daimyo_types::swarm::StartSwarmStepRequest) -> Self {
        let members = req
            .members
            .iter()
            .cloned()
            .map(|m| CreateSwarmMember {
                agent: m.agent,
                operation: m.operation,
                endpoint: m.endpoint,
                alias: m.alias,
                idle_ttl: m.idle_ttl,
                turn_budget_usd: m.turn_budget_usd,
                warm: m.warm,
                reply_to: m.reply_to,
                memory: Vec::new(),
                declared_memory: m.memory,
                idempotency_key: None,
            })
            .collect();
        Self {
            org: req.org.clone(),
            project: req.project.clone(),
            ttl: req.ttl,
            budget_usd: req.budget_usd,
            accounting: None,
            member_turn_budget_usd: req.member_turn_budget_usd,
            max_hops: req.max_hops,
            max_members: req.max_members,
            max_concurrent_sessions: req.max_concurrent_sessions,
            approvers: req.approvers.clone(),
            metadata: req.metadata.clone(),
            members,
            idempotency_key: format!("{}/create", req.idempotency_key),
            key: req.key.clone(),
            on_closed: req.on_closed,
            ..Default::default()
        }
    }
}

/// Request to add one member session to a `Swarm`.
#[derive(Clone, Debug, PartialEq)]
pub struct CreateSwarmMember {
    /// Agent name (must live in the swarm's project).
    pub agent: AgentName,
    /// Turn operation on `agent`.
    pub operation: OperationName,
    /// Endpoint to resolve revision from; `stable` when absent.
    pub endpoint: Option<String>,
    /// Unique member alias; defaults to `agent` name. `"owner"` is reserved.
    pub alias: Option<String>,
    /// Idle TTL for the member session.
    pub idle_ttl: Option<Duration>,
    /// Optional per-turn spend cap override (USD) for this member.
    pub turn_budget_usd: Option<f64>,
    /// Whether to start hot immediately (default `false`: created `cold`).
    pub warm: bool,
    /// Auto-post target alias for external members (defaults to `"owner"`).
    pub reply_to: Option<String>,
    /// Request-time memory attachments for this member (refused for external agents).
    pub memory: Vec<daimyo_types::memory::MemoryAttachment>,
    /// Spec-declared memory mounts for this member (e.g. from a workflow `swarm` step).
    pub declared_memory: Vec<daimyo_types::memory::MemoryMount>,
    /// Idempotency key for standalone `POST /v1/swarms/{id}/members`.
    pub idempotency_key: Option<String>,
}

/// Filters for [`Swarms::list`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ListSwarms {
    /// Owning organization.
    pub org: OrgName,
    /// Owning project.
    pub project: ProjectName,
    /// Optional state filter.
    pub state: Option<SwarmState>,
    /// Optional stable lookup key filter (SPEC-0005 Stage 2).
    pub key: Option<String>,
    /// Page size.
    pub limit: u32,
    /// Keyset cursor (`id < cursor`).
    pub cursor: Option<String>,
}

/// Request to post a message to a swarm (SPEC-0005 §5.2–5.3).
#[derive(Clone, Debug, PartialEq)]
pub struct PostSwarmMessage {
    /// Target aliases (`[]` = log only, `["owner"]` = SSE stream only, `[alias...]` = deliver).
    pub to: Vec<String>,
    /// Message text body.
    pub body: String,
    /// Optional file inputs validated against the caller.
    pub files: Vec<daimyo_types::files::FileInput>,
    /// Optional correlation id echoed in event payload and XML wrapper.
    pub correlation_id: Option<String>,
    /// Optional opaque JSON metadata object (<= 8 KiB).
    pub metadata: Option<Value>,
    /// Optional steer flag; defaults to `false`, and only the swarm owner may set `true`.
    pub steer: Option<bool>,
    /// Caller-supplied idempotency key.
    pub idempotency_key: String,
}

/// Request to create one work item in `swarm_items`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct CreateSwarmItem {
    /// Short summary title.
    pub title: String,
    /// Detailed context/instructions.
    pub description: String,
    /// Optional assigned member alias.
    pub assignee: Option<String>,
    /// Optional dependency item ids in this swarm.
    pub blocked_by: Vec<SwarmItemId>,
    /// Whether completing the last blocker wakes `assignee` (default `true`).
    pub wake_on_unblock: Option<bool>,
    /// Optional opaque JSON metadata object (<= 8 KiB).
    pub metadata: Option<Value>,
    /// Structured input for the assignee (<= 64 KiB): a workflow member's
    /// run receives it as `input.input`.
    pub input: Option<Value>,
    /// JSON Schema the item's `done` result must satisfy.
    pub result_schema: Option<Value>,
    /// Key, unique in the swarm (INV-BOARD-10): a second item with the
    /// same key is refused.
    pub key: Option<String>,
    /// Group behind one barrier (INV-BOARD-11): the swarm's machine hears
    /// `board/group_settled` once the group settles.
    pub group: Option<String>,
}

/// Request to optimistically update one work item in `swarm_items`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct PatchSwarmItemReq {
    /// Expected current version (CAS; `409 Conflict` on mismatch).
    pub version: i64,
    /// Updated title.
    pub title: Option<String>,
    /// Updated description.
    pub description: Option<String>,
    /// Updated status.
    pub status: Option<SwarmItemStatus>,
    /// `Some(Some(alias))` assigns, `Some(None)` unassigns, `None` unchanged.
    pub assignee: Option<Option<String>>,
    /// Optional lease duration when claiming/renewing `in_progress` (default 15m, max 24h).
    pub lease_ttl: Option<Duration>,
    /// Replaced dependency list.
    pub blocked_by: Option<Vec<SwarmItemId>>,
    /// Updated unblock-wake flag.
    pub wake_on_unblock: Option<bool>,
    /// `Some(Some(val))` sets result, `Some(None)` clears, `None` unchanged.
    pub result: Option<Option<Value>>,
    /// Replaced metadata object.
    pub metadata: Option<Value>,
}

/// API projection of one swarm member session.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SwarmMemberView {
    /// Member alias inside the swarm.
    pub alias: String,
    /// Underlying session id.
    pub session_id: SessionId,
    /// Agent name.
    pub agent: AgentName,
    /// Turn operation name.
    pub operation: OperationName,
    /// Pinned revision.
    pub revision: RevisionId,
    /// Current session state (`hot`, `cold`, `closed`).
    pub state: SessionState,
    /// Auto-post target alias (used by external members).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reply_to: Option<String>,
    /// Optional per-turn spend cap override (USD).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn_budget_usd: Option<f64>,
    /// When the member was added.
    pub created_at: DateTime<Utc>,
    /// When the member session closed, if closed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<DateTime<Utc>>,
}

/// Outcome of [`Swarms::post_workflow_kickoff`] when posting a workflow `swarm`
/// step kickoff into a potentially busy keyed swarm.
#[derive(Clone, Debug, PartialEq)]
pub enum WorkflowKickoffOutcome {
    /// Kickoff message posted cleanly (or matched idempotently).
    Posted(SwarmMessageResult),
    /// Swarm is currently busy and `onBusy: queue` deferred this kickoff.
    Busy,
    /// Swarm is currently busy and `onBusy: drop` dropped this kickoff.
    DroppedBusy,
}

/// API projection of a runtime `Swarm`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SwarmView {
    /// Swarm id.
    pub id: SwarmId,
    /// Owning org.
    pub org: OrgName,
    /// Owning project.
    pub project: ProjectName,
    /// `sub` of the owning principal.
    pub owner: String,
    /// Current lifecycle state.
    pub state: SwarmState,
    /// Scheduling inputs set on this swarm, before inheritance.
    #[serde(default)]
    pub rank: crate::places::Rank,
    /// Sandbox declaration, or null if this swarm has none.
    #[serde(default)]
    pub sandbox: Option<Value>,
    /// Configured lifetime in seconds; absent when bounded only by budget.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl: Option<i64>,
    /// Deadline when the swarm closes automatically; absent when unbounded in time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<DateTime<Utc>>,
    /// Optional total spend cap in USD.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub budget_usd: Option<f64>,
    /// Optional default per-turn spend cap in USD.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub member_turn_budget_usd: Option<f64>,
    /// Accumulated settled spend in USD.
    pub settled_spend_usd: f64,
    /// Spend currently reserved by active turns in USD.
    pub reserved_spend_usd: f64,
    /// Maximum causal hops.
    pub max_hops: u32,
    /// Maximum active members.
    pub max_members: u32,
    /// Optional per-swarm concurrently hot session cap.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub max_concurrent_sessions: Option<u32>,
    /// Approver principals assigned to member tool approvals.
    pub approvers: Vec<String>,
    /// Opaque JSON metadata object.
    pub metadata: Value,
    /// Latest event sequence number.
    pub seq: i64,
    /// Creation time.
    pub created_at: DateTime<Utc>,
    /// Last update time.
    pub updated_at: DateTime<Utc>,
    /// Close time, if closed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<DateTime<Utc>>,
    /// Optional stable lookup key scoped to `(org, project, owner)` (SPEC-0005 Stage 2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// Accounting binding / backing `Budget` resource for this swarm (§8.3 / §0.2 item 9).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accounting: Option<daimyo_types::budget::AccountingBinding>,
    /// First recorded workflow owner, stable across continuation handoffs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_workflow_run_id: Option<String>,
    /// The workflow run that owns the swarm, when one does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_run_id: Option<String>,
    /// What the owner's end does to the swarm (`cancel` or `abandon`);
    /// present with `ownerRunId`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_parent_close: Option<daimyo_types::crd::ClosePolicy>,
    /// Member roster.
    pub members: Vec<SwarmMemberView>,
}

/// API projection of one `swarm_events` row.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SwarmEventView {
    /// Swarm id.
    pub swarm_id: SwarmId,
    /// Sequence number (also the SSE `id`).
    pub seq: i64,
    /// Event kind.
    pub kind: SwarmEventKind,
    /// Actor alias, `"owner"`, or `"engine"`.
    pub actor: String,
    /// Verified author identity class (`user`, `service`, `member`, `engine`).
    pub author_kind: SwarmAuthorKind,
    /// Verified principal subject (`user:...`, `service:...`, `session:...`, or `"engine"`).
    pub author_principal: String,
    /// Structured event payload.
    pub payload: Value,
    /// Recording timestamp.
    pub created_at: DateTime<Utc>,
}

/// Outcome for one target recipient of a posted swarm message.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SwarmDeliveryView {
    /// Recipient alias (`"owner"` or member alias).
    pub alias: String,
    /// Underlying member session id (`None` when `alias == "owner"`).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub session_id: Option<SessionId>,
    /// Delivery status: `"queued"`, `"owner_stream"`, or `"dropped_max_hops"`.
    pub status: String,
    /// Enqueued delivery id when `status == "queued"`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub delivery_id: Option<String>,
    /// Stamped causal hop count.
    pub hop: u32,
}

/// Response to `POST /v1/swarms/{id}/messages`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SwarmMessageResult {
    /// Sequence number of the recorded `swarm.message` event.
    pub seq: i64,
    /// Recorded event.
    pub event: SwarmEventView,
    /// Delivery outcomes for each target in `to`.
    pub deliveries: Vec<SwarmDeliveryView>,
}

/// API projection of one `swarm_items` row.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SwarmItemView {
    /// Board input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<Value>,
    /// Board result schema.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_schema: Option<Value>,
    /// Board failure.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<Value>,
    /// Cancellation detail, when supplied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cancel_reason: Option<String>,
    /// Board completion.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completion: Option<Value>,
    /// Who accepted the finished item (INV-BOARD-9).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accepted_by: Option<String>,
    /// When it was accepted.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accepted_at: Option<DateTime<Utc>>,
    /// Key, unique in the swarm (INV-BOARD-10).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// Group (INV-BOARD-11).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    /// Item id.
    pub id: SwarmItemId,
    /// Owning swarm id.
    pub swarm_id: SwarmId,
    /// Short summary title.
    pub title: String,
    /// Detailed context.
    pub description: String,
    /// Current status.
    pub status: SwarmItemStatus,
    /// Assigned member alias, if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub assignee: Option<String>,
    /// Lease expiry timestamp while `status == in_progress`; expired leases can be reclaimed.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub lease_expires_at: Option<DateTime<Utc>>,
    /// Creator alias or `"owner"`.
    pub created_by: String,
    /// Dependency item ids.
    pub blocked_by: Vec<SwarmItemId>,
    /// Satisfaction of blockedBy, independent of this item's own status.
    pub dependency_state: String,
    /// Sorted terminal causes, at most 32 distinct item IDs.
    pub unsatisfied_by: Vec<String>,
    /// Whether completing the last blocker wakes `assignee`.
    pub wake_on_unblock: bool,
    /// Optional structured result payload.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    /// Opaque metadata object.
    pub metadata: Value,
    /// Optimistic CAS version.
    pub version: i64,
    /// Creation timestamp.
    pub created_at: DateTime<Utc>,
    /// Last update timestamp.
    pub updated_at: DateTime<Utc>,
}

/// Point-in-time snapshot of a swarm for workflow `swarm` step reconciliation
/// (SPEC-0005 Stage 3).
#[derive(Clone, Debug, PartialEq)]
pub struct SwarmStepSnapshotInfo {
    /// Current lifecycle state (`open`, `closing`, `closed`).
    pub state: SwarmState,
    /// Whether the swarm is currently quiescent (no active turns, deliveries,
    /// open approvals, or unexpired `in_progress` items).
    pub quiescent: bool,
    /// Messages addressed to `"owner"` strictly after the step's kickoff seq.
    pub owner_messages: Vec<Value>,
    /// Current work items in the swarm.
    pub items: Vec<SwarmItemView>,
    /// Settled spend accumulated by this swarm in USD.
    pub settled_spend_usd: f64,
}

/// Control-plane operations over runtime `Swarm`s.
pub struct Swarms {
    deps: Arc<EngineDeps>,
}

impl Swarms {
    /// Creates a new `Swarms` service backed by `deps`.
    pub fn new(deps: Arc<EngineDeps>) -> Self {
        Self { deps }
    }

    /// Creates a runtime `Swarm` and eagerly validates/inserts its initial
    /// `members[]` (cold by default unless `warm: true`) in one transaction.
    pub async fn create(
        &self,
        principal: &Principal,
        req: &CreateSwarm,
    ) -> Result<SwarmView, Problem> {
        self.create_with_missing_policy(principal, req, SessionMissingPolicy::Create)
            .await
    }

    /// Like [`Swarms::create`], honoring `on_missing` when `req.key` is set and
    /// no swarm currently exists for that key (used by workflow `swarm` steps).
    pub async fn create_with_missing_policy(
        &self,
        principal: &Principal,
        req: &CreateSwarm,
        on_missing: SessionMissingPolicy,
    ) -> Result<SwarmView, Problem> {
        let tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        self.create_in(tx, principal, req, on_missing, false).await
    }

    /// Use savepoints on the workflow connection for owner admission, bootstrap
    /// and kickoff. The surrounding step savepoint rolls them all back together.
    pub async fn create_owned_in(
        &self,
        conn: &mut sqlx::Transaction<'_, sqlx::Postgres>,
        principal: &Principal,
        owner: &str,
        policy: daimyo_types::crd::ClosePolicy,
        req: daimyo_types::swarm::StartSwarmStepRequest,
        mut bootstrap: Value,
    ) -> Result<SwarmId, Problem> {
        let mut create = CreateSwarm::from(&req);
        create.owner_run_id = Some(owner.to_owned());
        create.on_parent_close = Some(policy);
        let fields = bootstrap
            .as_object_mut()
            .ok_or_else(|| invalid("swarm.bootstrap must evaluate to an object"))?;
        if let Some(metadata) = fields.remove("metadata") {
            let mut metadata = metadata
                .as_object()
                .cloned()
                .ok_or_else(|| invalid("swarm metadata must be an object"))?;
            if let Some(Value::Object(system)) = create.metadata.take() {
                metadata.extend(system);
            }
            create.metadata = Some(Value::Object(metadata));
        }
        if let Some(members) = fields.remove("members") {
            // Runtime data must never introduce CEL or spec-only memory grants.
            let roster: Vec<daimyo_types::crd::SwarmStepMember> =
                serde_json::from_value(members)
                    .map_err(|e| invalid(format!("invalid bootstrap members: {e}")))?;
            for m in roster {
                if !m.memory.is_empty() {
                    return Err(invalid("declare member memory on the workflow step"));
                }
                create.members.push(CreateSwarmMember {
                    agent: m
                        .agent
                        .parse()
                        .map_err(|_| invalid("invalid member agent"))?,
                    operation: m
                        .operation
                        .parse()
                        .map_err(|_| invalid("invalid member operation"))?,
                    endpoint: m.endpoint,
                    alias: m.alias,
                    idle_ttl: m.idle_ttl.map(|t| t.to_std()),
                    turn_budget_usd: m.turn_budget_usd,
                    warm: m.warm,
                    reply_to: m.reply_to,
                    memory: Vec::new(),
                    declared_memory: Vec::new(),
                    idempotency_key: None,
                });
            }
        }
        create.bootstrap = serde_json::from_value(bootstrap)
            .map_err(|e| invalid(format!("invalid swarm bootstrap: {e}")))?;
        let tx = sqlx::Acquire::begin(&mut *conn)
            .await
            .map_err(unavailable)?;
        let view = self
            .create_in(tx, principal, &create, SessionMissingPolicy::Create, true)
            .await?;
        if view.owner_run_id.as_deref() != Some(owner) {
            return Err(
                Problem::new(ProblemKind::Conflict).with_detail("swarm belongs to another run")
            );
        }
        if !req.to.is_empty() {
            let kickoff = PostSwarmMessage {
                to: req.to,
                body: req.prompt,
                files: Vec::new(),
                correlation_id: None,
                metadata: None,
                steer: None,
                idempotency_key: format!("{}/kickoff", req.idempotency_key),
            };
            let tx = sqlx::Acquire::begin(conn).await.map_err(unavailable)?;
            self.post_message_in(tx, principal, &view.id, &kickoff, None)
                .await?;
        }
        Ok(view.id)
    }

    async fn create_in(
        &self,
        mut tx: sqlx::Transaction<'_, sqlx::Postgres>,
        principal: &Principal,
        req: &CreateSwarm,
        on_missing: SessionMissingPolicy,
        require_new_key: bool,
    ) -> Result<SwarmView, Problem> {
        let caller = admission::caller_context(&mut tx, principal).await;
        let sub = principal.sub();
        let swarm_hash = swarm_create_hash(req);
        let swarm_key_ref = idempotency::KeyRef {
            org_id: req.org.as_str(),
            scope: SWARM_SCOPE,
            principal: &sub,
            key: &req.idempotency_key,
        };

        if let Some((existing, held_hash)) = idempotency::held_with_hash(&mut tx, swarm_key_ref)
            .await
            .map_err(unavailable)?
        {
            if held_hash.as_deref().is_some_and(|h| h != swarm_hash) {
                return Err(admission::idempotency_conflict_problem());
            }
            let id = parse::<SwarmId>("swarm", &existing)?;
            let row = load_swarm(&mut tx, &id).await?;
            authorize_swarm(&self.deps, principal, Action::SwarmRead, &row, &caller).await?;
            let view = load_swarm_view(&mut tx, &row).await?;
            tx.commit().await.map_err(unavailable)?;
            return Ok(view);
        }
        // Rolling-deploy compatibility: existing non-accounting callers retrying
        // a pre-deploy org-scoped (`principal = ''`) swarm key replay the first
        // swarm rather than creating a duplicate (§8.3 forbids adopting legacy
        // hashless mappings for Cicada accounting bindings).
        if req.accounting.is_none()
            && let Some((existing, held_hash)) = idempotency::held_with_hash(
                &mut tx,
                idempotency::KeyRef {
                    org_id: req.org.as_str(),
                    scope: SWARM_SCOPE,
                    principal: "",
                    key: &req.idempotency_key,
                },
            )
            .await
            .map_err(unavailable)?
        {
            if held_hash.as_deref().is_some_and(|h| h != swarm_hash) {
                return Err(admission::idempotency_conflict_problem());
            }
            let id = parse::<SwarmId>("swarm", &existing)?;
            let row = load_swarm(&mut tx, &id).await?;
            authorize_swarm(&self.deps, principal, Action::SwarmRead, &row, &caller).await?;
            let view = load_swarm_view(&mut tx, &row).await?;
            tx.commit().await.map_err(unavailable)?;
            return Ok(view);
        }

        authorize(
            &self.deps,
            principal,
            Action::SwarmCreate,
            Resource::Project {
                org: req.org.clone(),
                project: req.project.clone(),
            },
            &caller,
        )
        .await?
        .or_deny()?;

        // Preserve origin/main clamping (`60s..=30d`) for explicit `ttl` so
        // REST, MCP, and workflow callers passing out-of-range values never
        // break on deploy (review round 2 §1.3). When `ttl` is omitted:
        // - if the swarm has a budget (`budget_usd` or `accounting`), expiry is
        //   optional (`None`, stored with non-null sentinels for old readers);
        // - otherwise, default to `DEFAULT_SWARM_TTL` (4 hours).
        let validated_ttl = match req.ttl {
            Some(ttl) => Some(ttl.clamp(MIN_SWARM_TTL, MAX_SWARM_TTL)),
            None => {
                if req.budget_usd.is_some() || req.accounting.is_some() {
                    None
                } else {
                    Some(DEFAULT_SWARM_TTL)
                }
            }
        };
        validate_positive_usd("budgetUsd", req.budget_usd)?;
        validate_positive_usd("memberTurnBudgetUsd", req.member_turn_budget_usd)?;
        if let Some(acct) = &req.accounting {
            acct.validate().map_err(invalid)?;
            if let Some(payer) = &acct.budget_org
                && payer != &req.org
            {
                return Err(Problem::new(ProblemKind::PolicyDenied).with_detail(format!(
                    "cross-org budget binding ({payer} != {}) is not configured",
                    req.org
                )));
            }
            if daimyo_store::budgets::get(&mut tx, req.org.as_str(), &acct.budget_id)
                .await
                .map_err(unavailable)?
                .is_none()
            {
                return Err(Problem::new(ProblemKind::NotFound)
                    .with_detail(format!("budget {} not found", acct.budget_id)));
            }
        }
        let max_hops = req.max_hops.unwrap_or(DEFAULT_SWARM_MAX_HOPS);
        if max_hops == 0 || max_hops > MAX_SWARM_HOPS_LIMIT {
            return Err(invalid(format!(
                "maxHops must be between 1 and {MAX_SWARM_HOPS_LIMIT}"
            )));
        }
        let max_members = req.max_members.unwrap_or(DEFAULT_SWARM_MAX_MEMBERS);
        if max_members == 0 || max_members > MAX_SWARM_MEMBERS_LIMIT {
            return Err(invalid(format!(
                "maxMembers must be between 1 and {MAX_SWARM_MEMBERS_LIMIT}"
            )));
        }
        if let Some(cap) = req.max_concurrent_sessions
            && cap == 0
        {
            return Err(invalid("maxConcurrentSessions must be at least 1"));
        }
        if req.members.len() > max_members as usize {
            return Err(invalid(format!(
                "members count ({}) exceeds maxMembers ({max_members})",
                req.members.len()
            )));
        }
        validate_approvers(&req.approvers)?;
        crate::places::check_rank(
            req.bootstrap.priority,
            req.bootstrap.fairness_key.as_deref(),
        )?;
        crate::places::check_order_key(req.bootstrap.order_key.as_deref())?;
        let close_policy = owned_close_policy(req)?;
        if let Some(run) = &req.owner_run_id {
            admit_owner_run(&self.deps, &mut tx, principal, &caller, req, run).await?;
        }
        let metadata = req.metadata.clone().unwrap_or_else(|| json!({}));
        validate_metadata(&metadata).map_err(invalid)?;

        let (owner, _) = resolve_session_owner(&mut tx, principal).await?;
        if let Some(raw_key) = req.key.as_deref() {
            validate_session_key(raw_key).map_err(invalid)?;
            swarms::lock_key_scope(&mut tx, &req.org, &req.project, &owner, raw_key)
                .await
                .map_err(unavailable)?;
            if let Some(existing) =
                swarms::find_by_key_active(&mut tx, &req.org, &req.project, &owner, raw_key)
                    .await
                    .map_err(unavailable)?
            {
                if require_new_key {
                    return Err(Problem::new(ProblemKind::Conflict)
                        .with_detail("owned swarm requires an unused active key"));
                }
                let existing_id = existing.swarm_id().map_err(row_unreadable)?;
                if swarms::finishing(&mut tx, &existing_id)
                    .await
                    .map_err(unavailable)?
                {
                    return Err(Problem::new(ProblemKind::Conflict)
                        .with_detail("the previous swarm is closing; retry the keyed wake")
                        .with_extra("code", json!("swarm_key_closing"))
                        .with_extra("retryAfter", json!(1)));
                }
                match idempotency::claim(&mut tx, swarm_key_ref, existing_id.as_str(), &swarm_hash)
                    .await
                    .map_err(unavailable)?
                {
                    idempotency::Claim::Owned => {}
                    idempotency::Claim::Held {
                        request_hash: held, ..
                    } => {
                        if held.as_deref().is_some_and(|h| h != swarm_hash) {
                            return Err(admission::idempotency_conflict_problem());
                        }
                    }
                }
                carry_place(&mut tx, req, &existing_id).await?;
                let view = load_swarm_view(&mut tx, &existing).await?;
                tx.commit().await.map_err(unavailable)?;
                return Ok(view);
            }
            let latest =
                swarms::find_by_key_latest(&mut tx, &req.org, &req.project, &owner, raw_key)
                    .await
                    .map_err(unavailable)?;
            if latest.is_some() {
                if req.on_closed != SessionClosedPolicy::Recreate {
                    return Err(Problem::new(ProblemKind::Conflict)
                        .with_detail(format!("swarm key {raw_key:?} was previously closed"))
                        .with_extra("code", json!("swarm_key_closed")));
                }
            } else if on_missing == SessionMissingPolicy::Drop {
                return Err(Problem::new(ProblemKind::NotFound)
                    .with_detail(format!("swarm key {raw_key:?} does not exist"))
                    .with_extra("code", json!("swarm_key_missing")));
            }
        }
        let id = SwarmId::generate();
        match idempotency::claim(&mut tx, swarm_key_ref, id.as_str(), &swarm_hash)
            .await
            .map_err(unavailable)?
        {
            idempotency::Claim::Owned => {}
            idempotency::Claim::Held {
                resource_id,
                request_hash: held,
            } => {
                if held.as_deref().is_some_and(|h| h != swarm_hash) {
                    return Err(admission::idempotency_conflict_problem());
                }
                let existing_id = parse::<SwarmId>("swarm", &resource_id)?;
                let row = load_swarm(&mut tx, &existing_id).await?;
                authorize_swarm(&self.deps, principal, Action::SwarmRead, &row, &caller).await?;
                let view = load_swarm_view(&mut tx, &row).await?;
                tx.commit().await.map_err(unavailable)?;
                return Ok(view);
            }
        }
        let (ttl_s, expires_at) = match validated_ttl {
            Some(ttl) => (
                Some(i64::try_from(ttl.as_secs()).unwrap_or(i64::MAX)),
                Some(
                    Utc::now()
                        + chrono::Duration::from_std(ttl)
                            .unwrap_or_else(|_| chrono::Duration::days(30)),
                ),
            ),
            None => (None, None),
        };

        swarms::insert(
            &mut tx,
            &swarms::NewSwarm {
                id: id.clone(),
                org: req.org.clone(),
                project: req.project.clone(),
                owner: owner.clone(),
                ttl_s,
                expires_at,
                budget_usd: req.budget_usd,
                member_turn_budget_usd: req.member_turn_budget_usd,
                max_hops: max_hops as i32,
                max_members: max_members as i32,
                max_concurrent_sessions: req.max_concurrent_sessions.map(|v| v as i32),
                approvers: req.approvers.clone(),
                metadata: metadata.clone(),
                swarm_key: req.key.clone(),
            },
        )
        .await
        .map_err(unavailable)?;
        carry_place(&mut tx, req, &id).await?;
        rank_swarm(&mut tx, principal, req, &id).await?;
        daimyo_store::swarm_ownership::set(
            &mut tx,
            id.as_str(),
            req.owner_run_id.as_deref(),
            close_policy.as_str(),
        )
        .await
        .map_err(unavailable)?;

        // Back the swarm ceiling on an org-owned `Budget` resource (`00-read-first.md` §0.2 item 9):
        // - If `budget_usd` is set, create `swarm:<id>` with optional parent = `accounting.budget_id`.
        // - Else if `accounting` is set, bind directly to `accounting.budget_id`.
        let effective_budget_id: Option<String> = if let Some(usd) = req.budget_usd {
            let limit_microusd = daimyo_types::budget::usd_f64_to_microusd(usd).map_err(invalid)?;
            let swarm_budget_id = format!("swarm:{id}");
            crate::budgets::ensure_internal_budget_in_tx(
                &mut tx,
                &req.org,
                &swarm_budget_id,
                req.accounting.as_ref().map(|a| a.budget_id.as_str()),
                limit_microusd,
                &principal.sub(),
            )
            .await?;
            Some(swarm_budget_id)
        } else {
            req.accounting.as_ref().map(|a| a.budget_id.clone())
        };
        if effective_budget_id.is_some() || req.accounting.is_some() {
            daimyo_store::budgets::set_swarm_accounting(
                &mut tx,
                &id,
                effective_budget_id.as_deref(),
                req.accounting.as_ref().and_then(|a| a.label.as_deref()),
            )
            .await
            .map_err(unavailable)?;
        }

        let (author_kind, author_principal) = author_of(principal);
        swarms::append_event(
            &mut tx,
            &id,
            &req.org,
            &req.project,
            SwarmEventKind::State,
            OWNER_ALIAS,
            author_kind,
            &author_principal,
            match &req.owner_run_id {
                Some(run) => json!({
                    "state": SwarmState::Open.as_str(),
                    "originWorkflowRunId": run,
                    "ownerRunId": run,
                    "onParentClose": close_policy.as_str(),
                }),
                None => json!({ "state": SwarmState::Open.as_str() }),
            },
            true,
        )
        .await
        .map_err(unavailable)?;

        let swarm_row = load_swarm(&mut tx, &id).await?;
        let mut seen_aliases = HashSet::new();
        for member in &req.members {
            let alias = resolved_alias(member)?;
            if !seen_aliases.insert(alias.clone()) {
                return Err(invalid(format!("duplicate member alias {alias:?}")));
            }
            insert_member_in_tx(&self.deps, &mut tx, principal, &caller, &swarm_row, member)
                .await?;
        }
        self.bootstrap_in(&mut tx, principal, &caller, &id, &req.bootstrap)
            .await?;

        audit::append_in(
            &mut tx,
            &AuditRecord {
                org: req.org.clone(),
                principal: principal.sub(),
                act: daimyo_authz::act_chain(principal),
                action: "swarm::create".to_owned(),
                resource: format!("projects/{}/swarms/{id}", req.project),
                decision: audit::Decision::Allow,
                policy_ids: Vec::new(),
                request_id: None,
                detail: json!({
                    "swarm": id.as_str(),
                    "members": req.members.len(),
                }),
            },
        )
        .await
        .map_err(unavailable)?;

        let updated = load_swarm(&mut tx, &id).await?;
        let view = load_swarm_view(&mut tx, &updated).await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(view)
    }

    /// Applies a new swarm's [`SwarmBootstrap`] inside its create
    /// transaction, each part through its endpoint's own checks.
    async fn bootstrap_in(
        &self,
        tx: &mut PgConnection,
        principal: &Principal,
        caller: &daimyo_authz::AuthzContext,
        id: &SwarmId,
        b: &SwarmBootstrap,
    ) -> Result<(), Problem> {
        if (!b.subscriptions.is_empty() || !b.triggers.is_empty()) && b.machine.is_none() {
            return Err(invalid("subscriptions and triggers need a machine"));
        }
        if b.close_on_machine_complete {
            if b.machine.is_none() {
                return Err(invalid(
                    "closeOnMachineComplete requires a collective machine",
                ));
            }
            let row = load_swarm(tx, id).await?;
            authorize_swarm(&self.deps, principal, Action::SwarmClose, &row, caller).await?;
            swarms::enable_machine_close(tx, id)
                .await
                .map_err(unavailable)?;
        }
        if b.persistent {
            let row = load_swarm(tx, id).await?;
            self.set_persistent_in(tx, principal, caller, &row, true)
                .await?;
        }
        if let Some(spec) = &b.governance {
            let row = load_swarm(tx, id).await?;
            self.put_governance_in(tx, principal, caller, &row, spec)
                .await?;
        }
        if !b.roles.is_empty() {
            let row = load_swarm(tx, id).await?;
            self.put_roles_in(tx, principal, caller, &row, &b.roles)
                .await?;
        }
        if let Some(sandbox) = &b.sandbox {
            let row = load_swarm(tx, id).await?;
            self.put_sandbox_in(tx, principal, caller, &row, sandbox)
                .await?;
        }
        for (alias, member) in &b.workflow_members {
            let row = load_swarm(tx, id).await?;
            self.add_workflow_member_in(
                tx,
                principal,
                caller,
                &row,
                alias,
                &member.workflow,
                member.on_parent_close.unwrap_or_default(),
            )
            .await?;
        }
        let instance = match &b.machine {
            Some(spec) => {
                let row = load_swarm(tx, id).await?;
                Some(
                    self.attach_machine_in(tx, principal, caller, row, spec)
                        .await?
                        .instance_id,
                )
            }
            None => None,
        };
        let stores = crate::stores::DataStores::new(self.deps.clone());
        for s in &b.stores {
            stores
                .attach_in(
                    tx,
                    principal,
                    &s.store,
                    &crate::stores::AttachDataStore {
                        workload_kind: "swarm".to_owned(),
                        workload_id: id.to_string(),
                        access: s.access.clone(),
                        fields: s.fields.clone(),
                        upkeep: s.upkeep,
                    },
                )
                .await?;
        }
        if instance.is_some() {
            for (name, trigger) in &b.triggers {
                let row = load_swarm(tx, id).await?;
                self.put_trigger_in(tx, principal, caller, &row, name, trigger)
                    .await?;
            }
        }
        if let Some(instance) = instance {
            for sub in &b.subscriptions {
                stores
                    .subscribe_in(
                        tx,
                        principal,
                        &sub.store,
                        sub.collection.as_deref().unwrap_or("*"),
                        &instance,
                    )
                    .await?;
            }
        }
        Ok(())
    }

    /// Reads an engine-internal snapshot of `id` for workflow `swarm` step
    /// reconciliation: lifecycle state, quiescence, `to: ["owner"]` messages
    /// strictly after `after_seq`, items, and settled spend (SPEC-0005 Stage 3).
    pub async fn step_snapshot(
        &self,
        id: &SwarmId,
        after_seq: i64,
    ) -> Result<SwarmStepSnapshotInfo, Problem> {
        let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
        let row = load_swarm(&mut conn, id).await?;
        let quiescent = swarms::is_quiescent(&mut conn, id)
            .await
            .map_err(unavailable)?;
        let mut owner_messages = Vec::new();
        let mut cursor = after_seq;
        for _ in 0..4 {
            let batch = swarms::messages(&mut conn, id, cursor, None, 500)
                .await
                .map_err(unavailable)?;
            let count = batch.len();
            for ev in batch {
                cursor = ev.seq;
                let addressed_to_owner = ev
                    .payload
                    .get("to")
                    .and_then(Value::as_array)
                    .is_some_and(|to| to.iter().any(|v| v.as_str() == Some(OWNER_ALIAS)));
                if addressed_to_owner {
                    owner_messages.push(json!({
                        "seq": ev.seq,
                        "from": ev.actor,
                        "authorKind": ev.author_kind.as_str(),
                        "authorPrincipal": ev.author_principal,
                        "body": ev.payload.get("body").cloned().unwrap_or(Value::Null),
                        "correlationId": ev.payload.get("correlationId").cloned().unwrap_or(Value::Null),
                        "metadata": ev.payload.get("metadata").cloned().unwrap_or_else(|| json!({})),
                        "createdAt": ev.created_at,
                    }));
                }
            }
            if count < 500 {
                break;
            }
        }
        let item_rows = swarms::list_items(&mut conn, id, None, None)
            .await
            .map_err(unavailable)?;
        let items = item_views(&item_rows)?;
        let settled_spend_usd = swarm_settled_spend_usd(&mut conn, &row)
            .await
            .unwrap_or(row.settled_spend_usd);
        Ok(SwarmStepSnapshotInfo {
            state: row.state,
            quiescent,
            owner_messages,
            items,
            settled_spend_usd,
        })
    }

    /// Reads one swarm and its member roster.
    pub async fn get(&self, principal: &Principal, id: &SwarmId) -> Result<SwarmView, Problem> {
        Ok(self.get_with_conn(principal, id).await?.0)
    }

    /// Reads one swarm and returns the post-auth connection for callers that
    /// immediately issue follow-up queries (avoiding a pool round-trip).
    async fn get_with_conn(
        &self,
        principal: &Principal,
        id: &SwarmId,
    ) -> Result<(SwarmView, sqlx::pool::PoolConnection<sqlx::Postgres>), Problem> {
        let (row, caller) = {
            let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
            let row = load_swarm(&mut conn, id).await?;
            let caller = admission::caller_context(&mut conn, principal).await;
            (row, caller)
        };
        authorize_swarm(&self.deps, principal, Action::SwarmRead, &row, &caller).await?;
        let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
        let view = load_swarm_view(&mut conn, &row).await?;
        Ok((view, conn))
    }

    /// Lists swarms in a project that the caller may read, newest first.
    pub async fn list(
        &self,
        principal: &Principal,
        query: &ListSwarms,
    ) -> Result<Page<SwarmView>, Problem> {
        let caller = {
            let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
            admission::caller_context(&mut conn, principal).await
        };
        authorize(
            &self.deps,
            principal,
            Action::SwarmRead,
            Resource::Project {
                org: query.org.clone(),
                project: query.project.clone(),
            },
            &caller,
        )
        .await?
        .or_deny()?;

        let authorizer = self.deps.authz.authorizer(principal.org()).await?;
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let limit = query.limit.clamp(1, 200) as usize;
        let mut items = Vec::with_capacity(limit);
        let mut cursor = query.cursor.clone();
        let mut next_cursor = None;
        'pages: loop {
            let rows = swarms::list(
                &mut tx,
                &swarms::SwarmFilter {
                    org: Some(&query.org),
                    project: Some(&query.project),
                    state: query.state,
                    key: query.key.as_deref(),
                    cursor: cursor.as_deref(),
                    limit: limit as i64,
                },
            )
            .await
            .map_err(unavailable)?;
            for row in &rows {
                let decision = authorizer.evaluate(&AuthzRequest {
                    principal: principal.clone(),
                    action: Action::SwarmRead,
                    resource: swarm_resource_of(row)?,
                    context: caller.clone(),
                });
                if !decision.allowed {
                    continue;
                }
                items.push(load_swarm_view(&mut tx, row).await?);
                if items.len() == limit {
                    next_cursor = Some(row.id.clone());
                    break 'pages;
                }
            }
            if rows.len() < limit {
                break;
            }
            cursor = rows.last().map(|r| r.id.clone());
        }
        Ok(Page { items, next_cursor })
    }

    /// Adds one member session to an open swarm.
    pub async fn add_member(
        &self,
        principal: &Principal,
        id: &SwarmId,
        req: &CreateSwarmMember,
    ) -> Result<SwarmMemberView, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let caller = admission::caller_context(&mut tx, principal).await;
        let swarm = lock_swarm(&mut tx, id).await?;
        authorize_swarm(&self.deps, principal, Action::SwarmManage, &swarm, &caller).await?;
        ensure_open(&swarm)?;

        let key = req.idempotency_key.as_deref().filter(|k| !k.is_empty());
        if let Some(key) = key
            && let Some(existing) =
                idempotency::get(&mut tx, &swarm.org_id, SWARM_MEMBER_SCOPE, key)
                    .await
                    .map_err(unavailable)?
        {
            let sid = parse::<SessionId>("session", &existing)?;
            let row = sessions::get(&mut tx, &sid)
                .await
                .map_err(unavailable)?
                .ok_or_else(|| not_found_member(&existing))?;
            let view = member_view_of(&row)?;
            tx.commit().await.map_err(unavailable)?;
            return Ok(view);
        }

        let active = swarms::count_active_members(&mut tx, id)
            .await
            .map_err(unavailable)?;
        if active >= i64::from(swarm.max_members) {
            return Err(
                Problem::new(ProblemKind::QuotaExceeded).with_detail(format!(
                    "swarm {id} already has {active} active members (maxMembers {})",
                    swarm.max_members
                )),
            );
        }
        let alias = resolved_alias(req)?;
        if swarms::find_member_by_alias(&mut tx, id, &alias)
            .await
            .map_err(unavailable)?
            .is_some()
        {
            return Err(Problem::new(ProblemKind::Conflict).with_detail(format!(
                "swarm {id} already has an active member with alias {alias:?}"
            )));
        }

        let view =
            insert_member_in_tx(&self.deps, &mut tx, principal, &caller, &swarm, req).await?;
        if let Some(key) = key {
            idempotency::insert(
                &mut tx,
                &swarm.org_id,
                SWARM_MEMBER_SCOPE,
                key,
                view.session_id.as_str(),
            )
            .await
            .map_err(unavailable)?;
        }
        tx.commit().await.map_err(unavailable)?;
        Ok(view)
    }

    /// Lists members of `id`.
    pub async fn list_members(
        &self,
        principal: &Principal,
        id: &SwarmId,
    ) -> Result<Vec<SwarmMemberView>, Problem> {
        let (row, caller) = {
            let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
            let row = load_swarm(&mut conn, id).await?;
            let caller = admission::caller_context(&mut conn, principal).await;
            (row, caller)
        };
        authorize_swarm(&self.deps, principal, Action::SwarmRead, &row, &caller).await?;
        let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
        let rows = swarms::list_members(&mut conn, id)
            .await
            .map_err(unavailable)?;
        rows.iter().map(member_view_of).collect()
    }

    /// Closes one member session by alias and emits `swarm.member` (`removed`).
    pub async fn remove_member(
        &self,
        principal: &Principal,
        id: &SwarmId,
        alias: &str,
    ) -> Result<SwarmMemberView, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let caller = admission::caller_context(&mut tx, principal).await;
        let swarm = lock_swarm(&mut tx, id).await?;
        authorize_swarm(&self.deps, principal, Action::SwarmManage, &swarm, &caller).await?;
        let Some(member) = swarms::find_member_by_alias(&mut tx, id, alias)
            .await
            .map_err(unavailable)?
        else {
            return Err(not_found_member(alias));
        };
        let sid = member.session_id().map_err(row_unreadable)?;
        let ended = close_in(&mut tx, &sid, &member).await?;
        daimyo_store::swarm_persistence::forget_member(&mut tx, id.as_str(), alias)
            .await
            .map_err(unavailable)?;
        let org = swarm.org().map_err(row_unreadable)?;
        let project = swarm.project_name().map_err(row_unreadable)?;
        let (author_kind, author_principal) = author_of(principal);
        let released = swarms::release_member_leases(&mut tx, id, alias)
            .await
            .map_err(unavailable)?;
        let edges = if released.iter().any(|r| !r.blocked_by.is_empty()) {
            swarms::all_item_edges(&mut tx, id)
                .await
                .map_err(unavailable)?
        } else {
            Vec::new()
        };
        let graph = dependencies(&edges);
        for item in &released {
            let view = item_view_of(item, &graph)?;
            swarms::append_event(
                &mut tx,
                id,
                &org,
                &project,
                SwarmEventKind::Item,
                "engine",
                SwarmAuthorKind::Engine,
                "engine",
                json!({
                    "action": "lease_released",
                    "reason": "member_removed",
                    "previousAssignee": alias,
                    "item": view,
                }),
                true,
            )
            .await
            .map_err(unavailable)?;
        }
        swarms::append_event(
            &mut tx,
            id,
            &org,
            &project,
            SwarmEventKind::Member,
            OWNER_ALIAS,
            author_kind,
            &author_principal,
            json!({
                "action": "removed",
                "alias": alias,
                "sessionId": sid.as_str(),
            }),
            true,
        )
        .await
        .map_err(unavailable)?;
        maybe_emit_idle(&mut tx, &swarm).await?;
        let closed_row = sessions::get(&mut tx, &sid)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| not_found_member(alias))?;
        let view = member_view_of(&closed_row)?;
        tx.commit().await.map_err(unavailable)?;
        crate::session::release_closed(&self.deps, sid, ended);
        Ok(view)
    }

    /// Posts a message to a swarm identified by `swarm_id` or active `swarm_key`
    /// (used by Stage 2 `TriggerSpec.swarm`). Returns `Ok(None)` if the target
    /// swarm does not exist or is closed so triggers drop cleanly without retry loops.
    pub async fn post_to_target(
        &self,
        principal: &Principal,
        org: &OrgName,
        project: &ProjectName,
        swarm_id: Option<&SwarmId>,
        swarm_key: Option<&str>,
        req: &PostSwarmMessage,
    ) -> Result<Option<SwarmMessageResult>, Problem> {
        let target_id = match (swarm_id, swarm_key) {
            (Some(id), None) => {
                let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
                let Some(row) = swarms::get(&mut conn, id).await.map_err(unavailable)? else {
                    return Ok(None);
                };
                if row.state != SwarmState::Open {
                    return Ok(None);
                }
                id.clone()
            }
            (None, Some(key)) => {
                validate_session_key(key).map_err(invalid)?;
                let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
                let (owner, _) = resolve_session_owner(&mut conn, principal).await?;
                let found = match swarms::find_by_key_active(&mut conn, org, project, &owner, key)
                    .await
                    .map_err(unavailable)?
                {
                    Some(row) => Some(row),
                    None => swarms::find_by_key_active_in_project(&mut conn, org, project, key)
                        .await
                        .map_err(unavailable)?,
                };
                let Some(row) = found else {
                    return Ok(None);
                };
                if row.state != SwarmState::Open {
                    return Ok(None);
                }
                row.swarm_id().map_err(row_unreadable)?
            }
            _ => {
                return Err(invalid(
                    "swarm trigger target must set exactly one of id or key",
                ));
            }
        };
        let res = self.post_message(principal, &target_id, req).await?;
        Ok(Some(res))
    }

    /// Posts a message to `id` (SPEC-0005 §5.3).
    pub async fn post_message(
        &self,
        principal: &Principal,
        id: &SwarmId,
        req: &PostSwarmMessage,
    ) -> Result<SwarmMessageResult, Problem> {
        match self.post_message_inner(principal, id, req, None).await? {
            WorkflowKickoffOutcome::Posted(res) => Ok(res),
            WorkflowKickoffOutcome::Busy | WorkflowKickoffOutcome::DroppedBusy => {
                unreachable!("non-workflow post_message never enforces SwarmBusyPolicy")
            }
        }
    }

    /// Posts a workflow `swarm` step kickoff message atomically under the swarm
    /// row lock, enforcing `on_busy` against both active swarm turns and any
    /// `running` `workflow_steps` row awaiting `id`.
    pub async fn post_workflow_kickoff(
        &self,
        principal: &Principal,
        id: &SwarmId,
        req: &PostSwarmMessage,
        on_busy: SwarmBusyPolicy,
    ) -> Result<WorkflowKickoffOutcome, Problem> {
        self.post_message_inner(principal, id, req, Some(on_busy))
            .await
    }

    async fn post_message_inner(
        &self,
        principal: &Principal,
        id: &SwarmId,
        req: &PostSwarmMessage,
        on_busy: Option<SwarmBusyPolicy>,
    ) -> Result<WorkflowKickoffOutcome, Problem> {
        let tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        self.post_message_in(tx, principal, id, req, on_busy).await
    }

    async fn post_message_in(
        &self,
        mut tx: sqlx::Transaction<'_, sqlx::Postgres>,
        principal: &Principal,
        id: &SwarmId,
        req: &PostSwarmMessage,
        on_busy: Option<SwarmBusyPolicy>,
    ) -> Result<WorkflowKickoffOutcome, Problem> {
        if req.body.trim().is_empty() {
            return Err(invalid("message body must not be empty"));
        }
        if req.body.len() > MAX_MESSAGE_BODY_BYTES {
            return Err(invalid(format!(
                "message body exceeds {} bytes",
                MAX_MESSAGE_BODY_BYTES
            )));
        }
        if req.to.len() > MAX_MESSAGE_RECIPIENTS {
            return Err(invalid(format!(
                "message targets at most {MAX_MESSAGE_RECIPIENTS} recipients"
            )));
        }
        let metadata = req.metadata.clone().unwrap_or_else(|| json!({}));
        validate_metadata(&metadata).map_err(invalid)?;

        let caller = admission::caller_context(&mut tx, principal).await;
        let swarm = lock_swarm(&mut tx, id).await?;
        authorize_swarm(&self.deps, principal, Action::SwarmPost, &swarm, &caller).await?;
        ensure_open(&swarm)?;

        let sub = principal.sub();
        let msg_hash = swarm_message_hash(id, req);
        let msg_key_ref = idempotency::KeyRef {
            org_id: &swarm.org_id,
            scope: SWARM_MESSAGE_SCOPE,
            principal: &sub,
            key: &req.idempotency_key,
        };
        if let Some((existing, held_hash)) = idempotency::held_with_hash(&mut tx, msg_key_ref)
            .await
            .map_err(unavailable)?
        {
            if held_hash.as_deref().is_some_and(|h| h != msg_hash) {
                return Err(admission::idempotency_conflict_problem());
            }
            if let Ok(parsed) = serde_json::from_str::<SwarmMessageResult>(&existing) {
                tx.commit().await.map_err(unavailable)?;
                return Ok(WorkflowKickoffOutcome::Posted(parsed));
            }
        }
        // Rolling-deploy compatibility for pre-deploy org-scoped (`principal = ''`)
        // swarm-message keys (only when no accounting binding is attached to the swarm).
        let swarm_has_accounting = daimyo_store::budgets::get_swarm_accounting(&mut tx, id)
            .await
            .map_err(unavailable)?
            .and_then(|(budget_id, _)| budget_id)
            .is_some();
        if !swarm_has_accounting
            && let Some((existing, held_hash)) = idempotency::held_with_hash(
                &mut tx,
                idempotency::KeyRef {
                    org_id: &swarm.org_id,
                    scope: SWARM_MESSAGE_SCOPE,
                    principal: "",
                    key: &req.idempotency_key,
                },
            )
            .await
            .map_err(unavailable)?
        {
            if held_hash.as_deref().is_some_and(|h| h != msg_hash) {
                return Err(admission::idempotency_conflict_problem());
            }
            if let Ok(parsed) = serde_json::from_str::<SwarmMessageResult>(&existing) {
                tx.commit().await.map_err(unavailable)?;
                return Ok(WorkflowKickoffOutcome::Posted(parsed));
            }
        }

        if let Some(policy) = on_busy
            && policy != SwarmBusyPolicy::Inject
        {
            let quiescent = swarms::is_quiescent(&mut tx, id)
                .await
                .map_err(unavailable)?;
            let has_running_step = workflow_steps::has_running_for_swarm(&mut tx, id.as_str())
                .await
                .map_err(unavailable)?;
            if !quiescent || has_running_step {
                tx.commit().await.map_err(unavailable)?;
                return Ok(match policy {
                    SwarmBusyPolicy::Queue => WorkflowKickoffOutcome::Busy,
                    SwarmBusyPolicy::Drop => WorkflowKickoffOutcome::DroppedBusy,
                    SwarmBusyPolicy::Inject => unreachable!(),
                });
            }
        }

        let org = swarm.org().map_err(row_unreadable)?;
        let project = swarm.project_name().map_err(row_unreadable)?;
        crate::files::check_inputs(&mut tx, &self.deps, principal, &org, &req.files, None).await?;

        let (actor, next_hop, is_owner) = resolve_actor_and_hop(&mut tx, principal, &swarm).await?;
        // A machine signal posted to a plain member keeps its causal hop
        // (#13); a stated hop can only raise the computed one.
        let next_hop = req
            .metadata
            .as_ref()
            .and_then(|m| m.get("causalHop"))
            .and_then(Value::as_u64)
            .and_then(|h| u32::try_from(h).ok())
            .map_or(next_hop, |h| next_hop.max(h));
        if req.steer == Some(true) && !is_owner {
            return Err(Problem::new(ProblemKind::PolicyDenied)
                .with_detail("only the swarm owner may set steer: true"));
        }

        // Deduplicate recipients while preserving order and validating targets.
        let mut unique_to = Vec::with_capacity(req.to.len());
        let mut seen = HashSet::new();
        let mut targets: Vec<(String, Option<sessions::SessionRow>)> = Vec::new();
        for target in &req.to {
            if !seen.insert(target.clone()) {
                continue;
            }
            unique_to.push(target.clone());
            if target == OWNER_ALIAS {
                targets.push((target.clone(), None));
            } else {
                let member = swarms::find_member_by_alias(&mut tx, id, target)
                    .await
                    .map_err(unavailable)?
                    .ok_or_else(|| not_found_member(target))?;
                targets.push((target.clone(), Some(member)));
            }
        }

        // Enforce active workflow `SwarmStep.outputSchema` on member replies
        // addressed to `"owner"`, returning actionable schema errors in-turn so
        // the agent can repair immediately without failing the workflow step.
        if !is_owner
            && unique_to.iter().any(|target| target == OWNER_ALIAS)
            && let Some(schema) = workflow_steps::running_swarm_output_schema(&mut tx, id.as_str())
                .await
                .map_err(unavailable)?
        {
            validate_owner_message_schema(&req.body, &schema)?;
        }

        let msg_payload = json!({
            "to": unique_to,
            "body": req.body,
            "files": req.files,
            "correlationId": req.correlation_id,
            "metadata": metadata,
            "hop": next_hop,
            "steer": req.steer.unwrap_or(false),
        });
        let (author_kind, author_principal) = author_of(principal);
        let event_row = swarms::append_event(
            &mut tx,
            id,
            &org,
            &project,
            SwarmEventKind::Message,
            &actor,
            author_kind,
            &author_principal,
            msg_payload,
            true,
        )
        .await
        .map_err(unavailable)?;

        let mut deliveries = Vec::with_capacity(targets.len());
        let max_hops = u32::try_from(swarm.max_hops).unwrap_or(DEFAULT_SWARM_MAX_HOPS);
        for (alias, member) in targets {
            let Some(member) = member else {
                deliveries.push(SwarmDeliveryView {
                    alias,
                    session_id: None,
                    status: "owner_stream".to_owned(),
                    delivery_id: None,
                    hop: next_hop,
                });
                continue;
            };
            let sid = member.session_id().map_err(row_unreadable)?;
            if next_hop > max_hops {
                swarms::append_event(
                    &mut tx,
                    id,
                    &org,
                    &project,
                    SwarmEventKind::MessageDropped,
                    "engine",
                    SwarmAuthorKind::Engine,
                    "engine",
                    json!({
                        "seq": event_row.seq,
                        "from": actor,
                        "to": alias,
                        "sessionId": sid.as_str(),
                        "hop": next_hop,
                        "maxHops": max_hops,
                        "reason": "max_hops",
                    }),
                    true,
                )
                .await
                .map_err(unavailable)?;
                deliveries.push(SwarmDeliveryView {
                    alias,
                    session_id: Some(sid),
                    status: "dropped_max_hops".to_owned(),
                    delivery_id: None,
                    hop: next_hop,
                });
                continue;
            }
            let xml = format_untrusted_swarm_message(
                id,
                &actor,
                event_row.seq,
                next_hop,
                req.correlation_id.as_deref(),
                &req.body,
            );
            // Owner-only in-turn steering when explicitly requested and the member
            // session has a running steerable turn; otherwise enqueue normally.
            if req.steer == Some(true)
                && is_owner
                && member.state == SessionState::Hot
                && let Some(_steered) = session::admit_steer_for_swarm(
                    &self.deps,
                    &mut tx,
                    principal,
                    &member,
                    json!({ "prompt": xml }),
                    &format!("{}:{alias}", req.idempotency_key),
                )
                .await?
            {
                deliveries.push(SwarmDeliveryView {
                    alias,
                    session_id: Some(sid),
                    status: "steered".to_owned(),
                    delivery_id: None,
                    hop: next_hop,
                });
                continue;
            }
            // Session machines already receive `message` events in their durable inbox via
            // `deliver_swarm_event` and own dispatching their own `runTurn`; enqueuing a
            // `JobKind::SwarmMessage` delivery too would double-dispatch every message.
            if has_active_session_machine(&mut tx, &sid).await? {
                deliveries.push(SwarmDeliveryView {
                    alias,
                    session_id: Some(sid),
                    status: "queued".to_owned(),
                    delivery_id: None,
                    hop: next_hop,
                });
                continue;
            }
            let native_id = format!("swarm-{}-msg-{}-{}", id, event_row.seq, alias);
            let delivery_id = session_jobs::enqueue_swarm_delivery(
                &mut tx,
                &sid,
                &swarm.org_id,
                JobKind::SwarmMessage,
                &native_id,
                &format!("swarm message from {actor}"),
                &xml,
                json!({
                    "swarmId": id.as_str(),
                    "from": actor,
                    "to": alias,
                    "seq": event_row.seq,
                    "hop": next_hop,
                    "correlationId": req.correlation_id,
                    "body": req.body,
                    "files": req.files,
                    "metadata": metadata,
                    "xml": xml,
                }),
            )
            .await
            .map_err(unavailable)?;
            daimyo_store::log_wake::notify_session(&mut tx, sid.as_str())
                .await
                .map_err(unavailable)?;
            daimyo_store::log_wake::notify_work(&mut tx, "sessions")
                .await
                .map_err(unavailable)?;
            deliveries.push(SwarmDeliveryView {
                alias,
                session_id: Some(sid),
                status: "queued".to_owned(),
                delivery_id: Some(delivery_id),
                hop: next_hop,
            });
        }

        let result = SwarmMessageResult {
            seq: event_row.seq,
            event: event_view_of(&event_row)?,
            deliveries,
        };
        if let Ok(encoded) = serde_json::to_string(&result) {
            match idempotency::claim(&mut tx, msg_key_ref, &encoded, &msg_hash)
                .await
                .map_err(unavailable)?
            {
                idempotency::Claim::Owned => {}
                idempotency::Claim::Held {
                    resource_id,
                    request_hash: held,
                } => {
                    if held.as_deref().is_some_and(|h| h != msg_hash) {
                        return Err(admission::idempotency_conflict_problem());
                    }
                    if let Ok(parsed) = serde_json::from_str::<SwarmMessageResult>(&resource_id) {
                        tx.commit().await.map_err(unavailable)?;
                        return Ok(WorkflowKickoffOutcome::Posted(parsed));
                    }
                }
            }
        }
        tx.commit().await.map_err(unavailable)?;
        Ok(WorkflowKickoffOutcome::Posted(result))
    }

    /// Reads `swarm.message` events after `after_seq`.
    pub async fn list_messages(
        &self,
        principal: &Principal,
        id: &SwarmId,
        after_seq: i64,
        from: Option<&str>,
        limit: u32,
    ) -> Result<Vec<SwarmEventView>, Problem> {
        let (row, caller) = {
            let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
            let row = load_swarm(&mut conn, id).await?;
            let caller = admission::caller_context(&mut conn, principal).await;
            (row, caller)
        };
        authorize_swarm(&self.deps, principal, Action::SwarmRead, &row, &caller).await?;
        let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
        let rows = swarms::messages(
            &mut conn,
            id,
            after_seq,
            from,
            i64::from(limit.clamp(1, 200)),
        )
        .await
        .map_err(unavailable)?;
        rows.iter().map(event_view_of).collect()
    }

    /// Creates one work item in `swarm_items` (with `blockedBy` existence + cycle checks).
    pub async fn create_item(
        &self,
        principal: &Principal,
        id: &SwarmId,
        req: &CreateSwarmItem,
    ) -> Result<SwarmItemView, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let view = self.create_item_in(&mut tx, principal, id, req).await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(view)
    }

    async fn create_item_in(
        &self,
        conn: &mut PgConnection,
        principal: &Principal,
        id: &SwarmId,
        req: &CreateSwarmItem,
    ) -> Result<SwarmItemView, Problem> {
        validate_item_request(req)?;
        let caller = admission::caller_context(conn, principal).await;
        let swarm = lock_swarm(conn, id).await?;
        authorize_swarm(&self.deps, principal, Action::SwarmPost, &swarm, &caller).await?;
        ensure_open(&swarm)?;
        let mut edges = swarms::all_item_edges(conn, id)
            .await
            .map_err(unavailable)?;
        if let Some(key) = &req.key
            && !swarms::items_by_key(conn, id, std::slice::from_ref(key))
                .await
                .map_err(unavailable)?
                .is_empty()
        {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail(format!("swarm {id} already has an item keyed {key}")));
        }
        insert_item_locked(conn, principal, &swarm, req, &mut edges).await
    }

    /// Creates a keyed batch of items, a DAG, in one transaction on `conn`
    /// (INV-BOARD-10): `blockedBy` entries name batch keys, existing keys or
    /// item ids; keys the swarm already holds are skipped. Returns every
    /// batch key's item id. `items` come planned (dependencies first) by
    /// `daimyo_kernel::fanout::plan`, which this checks again; each comes
    /// with the keys or ids it waits on.
    pub(crate) async fn create_items_in(
        &self,
        conn: &mut PgConnection,
        principal: &Principal,
        id: &SwarmId,
        items: &[(CreateSwarmItem, Vec<String>)],
    ) -> Result<BTreeMap<String, String>, Problem> {
        let specs: Vec<daimyo_kernel::fanout::Spec> = items
            .iter()
            .map(|(i, waits_on)| {
                Ok(daimyo_kernel::fanout::Spec {
                    key: i
                        .key
                        .clone()
                        .ok_or_else(|| invalid("every fanned-out item has a key"))?,
                    blocked_by: waits_on.clone(),
                })
            })
            .collect::<Result<_, Problem>>()?;
        let order = daimyo_kernel::fanout::plan(&specs, daimyo_kernel::fanout::MAX_FANOUT)
            .map_err(invalid)?;
        if order.iter().enumerate().any(|(n, i)| n != *i) {
            return Err(invalid("fanned-out items come dependencies first"));
        }
        for (item, waits_on) in items {
            validate_item_request(item)?;
            if waits_on.len() > MAX_ITEM_BLOCKERS {
                return Err(invalid(format!(
                    "blockedBy carries at most {MAX_ITEM_BLOCKERS} dependencies"
                )));
            }
        }
        let mut tx = sqlx::Acquire::begin(conn).await.map_err(unavailable)?;
        let caller = admission::caller_context(&mut tx, principal).await;
        let swarm = lock_swarm(&mut tx, id).await?;
        authorize_swarm(&self.deps, principal, Action::SwarmPost, &swarm, &caller).await?;
        ensure_open(&swarm)?;
        let mut edges = swarms::all_item_edges(&mut tx, id)
            .await
            .map_err(unavailable)?;
        // Keys this batch holds or references that already exist.
        let mut wanted: Vec<String> = specs.iter().map(|s| s.key.clone()).collect();
        wanted.extend(specs.iter().flat_map(|s| s.blocked_by.iter().cloned()));
        let mut ids = swarms::items_by_key(&mut tx, id, &wanted)
            .await
            .map_err(unavailable)?;
        let mut out = BTreeMap::new();
        for (spec, (item, _)) in specs.iter().zip(items) {
            if let Some(existing) = ids.get(&spec.key) {
                out.insert(spec.key.clone(), existing.clone());
                continue;
            }
            let blocked_by = spec
                .blocked_by
                .iter()
                .map(|b| match ids.get(b) {
                    Some(id) => parse::<SwarmItemId>("swarm item", id),
                    None => b.parse::<SwarmItemId>().map_err(|_| {
                        invalid(format!(
                            "item {} waits on {b}, which is neither a key nor an item id",
                            spec.key
                        ))
                    }),
                })
                .collect::<Result<Vec<_>, _>>()?;
            let req = CreateSwarmItem {
                blocked_by,
                ..item.clone()
            };
            let view = insert_item_locked(&mut tx, principal, &swarm, &req, &mut edges).await?;
            ids.insert(spec.key.clone(), view.id.to_string());
            out.insert(spec.key.clone(), view.id.to_string());
        }
        tx.commit().await.map_err(unavailable)?;
        Ok(out)
    }
}

/// Why the board refuses an item whatever its state. Carries sizes and the
/// item's key only: never its content or an error message.
#[derive(Clone, Debug, Serialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct BoardRefusal {
    pub category: BoardRefusalCategory,
    pub item_key: Option<String>,
    pub actual_bytes: Option<usize>,
    pub limit_bytes: Option<usize>,
}

#[derive(Clone, Copy, Debug, Serialize)]
#[serde(rename_all = "snake_case")]
pub(crate) enum BoardRefusalCategory {
    ItemTooLarge,
    InvalidItem,
}

impl BoardRefusalCategory {
    pub(crate) fn as_str(self) -> &'static str {
        match self {
            Self::ItemTooLarge => "item_too_large",
            Self::InvalidItem => "invalid_item",
        }
    }
}

impl BoardRefusal {
    fn invalid_item(key: Option<&str>) -> Self {
        Self {
            category: BoardRefusalCategory::InvalidItem,
            item_key: key.map(str::to_owned),
            actual_bytes: None,
            limit_bytes: None,
        }
    }
}

/// Runs a new item's request-only checks and names what they refuse.
pub(crate) fn refuse_item(req: &CreateSwarmItem, key: Option<&str>) -> Option<BoardRefusal> {
    if req.description.len() > MAX_ITEM_DESC_BYTES {
        return Some(BoardRefusal {
            category: BoardRefusalCategory::ItemTooLarge,
            item_key: key.map(str::to_owned),
            actual_bytes: Some(req.description.len()),
            limit_bytes: Some(MAX_ITEM_DESC_BYTES),
        });
    }
    validate_item_request(req)
        .is_err()
        .then(|| BoardRefusal::invalid_item(key))
}

/// The request-only checks of a new item.
fn validate_item_request(req: &CreateSwarmItem) -> Result<(), Problem> {
    validate_item_text(&req.title, &req.description)?;
    if req.blocked_by.len() > MAX_ITEM_BLOCKERS {
        return Err(invalid(format!(
            "blockedBy carries at most {MAX_ITEM_BLOCKERS} dependencies"
        )));
    }
    let metadata = req.metadata.clone().unwrap_or_else(|| json!({}));
    validate_metadata(&metadata).map_err(invalid)?;
    let input = req.input.clone().filter(|input| !input.is_null());
    let result_schema = req.result_schema.clone().filter(|s| !s.is_null());
    if let Some(schema) = &result_schema {
        jsonschema::validator_for(schema)
            .map_err(|e| invalid(format!("resultSchema does not compile: {e}")))?;
    }
    if let Some(input) = &input {
        daimyo_types::swarm::validate_item_input(input).map_err(invalid)?;
    }
    for (what, name) in [("key", &req.key), ("group", &req.group)] {
        if let Some(name) = name
            && !daimyo_kernel::fanout::valid_key(name)
        {
            return Err(invalid(format!(
                "item {what} {name:?} is not 1-128 of A-Z a-z 0-9 _ . : -"
            )));
        }
    }
    Ok(())
}

/// Inserts one validated item into a locked, open, authorized swarm,
/// checking its blockers against `edges` (which gains its own).
async fn insert_item_locked(
    tx: &mut PgConnection,
    principal: &Principal,
    swarm: &swarms::SwarmRow,
    req: &CreateSwarmItem,
    edges: &mut Vec<(String, Vec<String>, SwarmItemStatus)>,
) -> Result<SwarmItemView, Problem> {
    let id: &SwarmId = &parse("swarm", &swarm.id)?;
    let mut metadata = req.metadata.clone().unwrap_or_else(|| json!({}));
    let role = req
        .assignee
        .as_deref()
        .and_then(|a| a.strip_prefix("role:"));
    if let Some(role) = role {
        validate_swarm_alias(role).map_err(invalid)?;
        if let Some(obj) = metadata.as_object_mut() {
            obj.insert("role".to_owned(), json!(role));
        }
    }
    let assignee = req.assignee.clone().filter(|_| role.is_none());
    let input = req.input.clone().filter(|input| !input.is_null());
    let result_schema = req.result_schema.clone().filter(|s| !s.is_null());
    let org = swarm.org().map_err(row_unreadable)?;
    let project = swarm.project_name().map_err(row_unreadable)?;
    let (actor, next_hop, _) = resolve_actor_and_hop(&mut *tx, principal, swarm).await?;

    let assignee_row = match &assignee {
        Some(alias) => session_assignee(&mut *tx, id, alias).await?,
        None => None,
    };

    let item_id = SwarmItemId::generate();
    let blocked_by = dedup_ids(&req.blocked_by);
    validate_blockers(item_id.as_str(), &blocked_by, edges)?;
    let graph = dependencies(if blocked_by.is_empty() { &[] } else { edges });
    let all_blockers_done = graph.resolve(&blocked_by).0 == DependencyState::Ready;

    let status = if all_blockers_done {
        SwarmItemStatus::Open
    } else {
        SwarmItemStatus::Blocked
    };
    let wake_on_unblock = req.wake_on_unblock.unwrap_or(true);
    let stored = swarms::insert_item(
        &mut *tx,
        &swarms::NewSwarmItem {
            id: item_id.clone(),
            swarm_id: id.clone(),
            org: org.clone(),
            title: req.title.clone(),
            description: req.description.clone(),
            status,
            assignee: assignee.clone(),
            created_by: actor.clone(),
            blocked_by,
            wake_on_unblock,
            metadata,
            input,
            result_schema,
            item_key: req.key.clone(),
            item_group: req.group.clone(),
        },
    )
    .await
    .map_err(unavailable)?;
    let view = item_view_of(&stored, &graph)?;
    edges.push((stored.id.clone(), stored.blocked_by.clone(), stored.status));
    let (author_kind, author_principal) = author_of(principal);
    swarms::append_event(
        &mut *tx,
        id,
        &org,
        &project,
        SwarmEventKind::Item,
        &actor,
        author_kind,
        &author_principal,
        json!({
            "action": "created",
            "item": view,
        }),
        true,
    )
    .await
    .map_err(unavailable)?;

    if let Some(member) = assignee_row
        && all_blockers_done
        && assignee.as_deref() != Some(actor.as_str())
    {
        enqueue_item_wake(
            &mut *tx, swarm, &org, &project, &member, &stored, "assigned", &actor, next_hop,
        )
        .await?;
    }
    Ok(view)
}

impl Swarms {
    /// Apply the same swarm policy for workflow and interactive board operations.
    pub async fn authorize_board(
        &self,
        principal: &Principal,
        id: &SwarmId,
        write: bool,
    ) -> Result<(), Problem> {
        let (row, caller) = {
            let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
            let row = load_swarm(&mut conn, id).await?;
            let caller = admission::caller_context(&mut conn, principal).await;
            (row, caller)
        };
        let action = if write {
            Action::SwarmPost
        } else {
            Action::SwarmRead
        };
        authorize_swarm(&self.deps, principal, action, &row, &caller).await
    }

    /// Reads one work item.
    pub async fn get_item(
        &self,
        principal: &Principal,
        id: &SwarmId,
        item_id: &SwarmItemId,
    ) -> Result<SwarmItemView, Problem> {
        let mut tx = self
            .deps
            .store
            .engine_snapshot()
            .await
            .map_err(unavailable)?;
        let view = self.get_item_in(&mut tx, principal, id, item_id).await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(view)
    }

    async fn get_item_in(
        &self,
        conn: &mut PgConnection,
        principal: &Principal,
        id: &SwarmId,
        item_id: &SwarmItemId,
    ) -> Result<SwarmItemView, Problem> {
        let row = load_swarm(conn, id).await?;
        let caller = admission::caller_context(conn, principal).await;
        authorize_swarm(&self.deps, principal, Action::SwarmRead, &row, &caller).await?;
        let item = swarms::get_item(conn, id, item_id)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| not_found_item(item_id))?;
        single_item_view(conn, id, &item).await
    }

    /// `POST /v1/swarms/{id}/items/{item_id}/accept`: accepts a finished
    /// item as the caller (INV-BOARD-9): the owner, or a member other than
    /// the one that did the work (a reviewer). Accepting again as the same
    /// acceptor is a no-op; memory upkeep learns only from accepted items.
    pub async fn accept_item(
        &self,
        principal: &Principal,
        id: &SwarmId,
        item_id: &SwarmItemId,
    ) -> Result<SwarmItemView, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let caller = admission::caller_context(&mut tx, principal).await;
        let swarm = lock_swarm(&mut tx, id).await?;
        authorize_swarm(&self.deps, principal, Action::SwarmPost, &swarm, &caller).await?;
        let (actor, _, _) = resolve_actor_and_hop(&mut tx, principal, &swarm).await?;
        let view = accept_in(&mut tx, &swarm, item_id, &actor, principal).await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(view)
    }

    /// Accepts as a named engine acceptor (`machine:<instance>`), with
    /// `principal`'s authority over the swarm.
    pub(crate) async fn accept_as_in(
        &self,
        conn: &mut PgConnection,
        principal: &Principal,
        id: &SwarmId,
        item_id: &SwarmItemId,
        acceptor: &str,
    ) -> Result<SwarmItemView, Problem> {
        let caller = admission::caller_context(conn, principal).await;
        let swarm = lock_swarm(conn, id).await?;
        authorize_swarm(&self.deps, principal, Action::SwarmPost, &swarm, &caller).await?;
        accept_in(conn, &swarm, item_id, acceptor, principal).await
    }

    /// Lists work items of `id`, optionally filtered by `status` and/or `assignee`.
    pub async fn list_items(
        &self,
        principal: &Principal,
        id: &SwarmId,
        status: Option<SwarmItemStatus>,
        assignee: Option<&str>,
    ) -> Result<Vec<SwarmItemView>, Problem> {
        let (row, caller) = {
            let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
            let row = load_swarm(&mut conn, id).await?;
            let caller = admission::caller_context(&mut conn, principal).await;
            (row, caller)
        };
        authorize_swarm(&self.deps, principal, Action::SwarmRead, &row, &caller).await?;
        // A filtered row and its hidden predecessors must describe one
        // snapshot, even if a concurrent patch changes the dependency DAG.
        let mut tx = self
            .deps
            .store
            .engine_snapshot()
            .await
            .map_err(unavailable)?;
        let rows = swarms::list_items(&mut tx, id, status, assignee)
            .await
            .map_err(unavailable)?;
        let items = if status.is_none() && assignee.is_none() {
            item_views(&rows)?
        } else {
            let edges = swarms::all_item_edges(&mut tx, id)
                .await
                .map_err(unavailable)?;
            let graph = dependencies(&edges);
            rows.iter()
                .map(|row| item_view_of(row, &graph))
                .collect::<Result<_, _>>()?
        };
        tx.commit().await.map_err(unavailable)?;
        Ok(items)
    }

    /// Lists one page of at most `limit` work items matching `filter`, newest
    /// first, that follow the item `after`. The second value is the id to pass
    /// as `after` for the next page, `None` on the last one.
    ///
    /// Items keep their place while they change, so a walk sees each item
    /// that matches throughout exactly once. Items created during the walk
    /// belong before its first page and are not seen.
    pub async fn list_item_summaries(
        &self,
        principal: &Principal,
        id: &SwarmId,
        filter: &swarms::ItemFilter,
        after: Option<&SwarmItemId>,
        limit: u32,
    ) -> Result<(Vec<swarms::ItemSummaryRow>, Option<String>), Problem> {
        let mut tx = self
            .deps
            .store
            .engine_snapshot()
            .await
            .map_err(unavailable)?;
        let row = load_swarm(&mut tx, id).await?;
        let caller = admission::caller_context(&mut tx, principal).await;
        authorize_swarm(&self.deps, principal, Action::SwarmRead, &row, &caller).await?;
        if let Some(after) = after
            && swarms::get_item(&mut tx, id, after)
                .await
                .map_err(unavailable)?
                .is_none()
        {
            return Err(Problem::new(ProblemKind::InvalidInput)
                .with_detail("the cursor is not one a previous page of this swarm returned"));
        }
        let limit = limit.max(1);
        // One row past the page says whether another follows.
        let mut items =
            swarms::list_item_summaries(&mut tx, id, filter, after, i64::from(limit) + 1)
                .await
                .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;
        let more = items.len() > limit as usize;
        items.truncate(limit as usize);
        let next = items.last().filter(|_| more).map(|item| item.id.clone());
        Ok((items, next))
    }

    /// Optimistically patches one work item (CAS on `version`, cycle check on
    /// `blockedBy`, assign/unblock wakes with unified hop accounting, and
    /// quiescence check on completion).
    pub async fn patch_item(
        &self,
        principal: &Principal,
        id: &SwarmId,
        item_id: &SwarmItemId,
        req: &PatchSwarmItemReq,
    ) -> Result<SwarmItemView, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let view = self
            .patch_item_in(&mut tx, principal, id, item_id, req)
            .await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(view)
    }

    async fn patch_item_in(
        &self,
        conn: &mut PgConnection,
        principal: &Principal,
        id: &SwarmId,
        item_id: &SwarmItemId,
        req: &PatchSwarmItemReq,
    ) -> Result<SwarmItemView, Problem> {
        if let Some(title) = &req.title {
            validate_item_text(title, req.description.as_deref().unwrap_or(""))?;
        } else if let Some(desc) = &req.description
            && desc.len() > MAX_ITEM_DESC_BYTES
        {
            return Err(invalid(format!(
                "item description exceeds {MAX_ITEM_DESC_BYTES} bytes"
            )));
        }
        if let Some(meta) = &req.metadata {
            validate_metadata(meta).map_err(invalid)?;
        }
        if let Some(blockers) = &req.blocked_by
            && blockers.len() > MAX_ITEM_BLOCKERS
        {
            return Err(invalid(format!(
                "blockedBy carries at most {MAX_ITEM_BLOCKERS} dependencies"
            )));
        }

        if let Some(lease) = req.lease_ttl
            && (lease.is_zero() || lease.as_secs() > MAX_SWARM_ITEM_LEASE_SECS)
        {
            return Err(invalid(format!(
                "leaseTtl must be between 1s and {MAX_SWARM_ITEM_LEASE_SECS}s"
            )));
        }

        let caller = admission::caller_context(conn, principal).await;
        let swarm = lock_swarm(conn, id).await?;
        authorize_swarm(&self.deps, principal, Action::SwarmPost, &swarm, &caller).await?;
        ensure_open(&swarm)?;

        let org = swarm.org().map_err(row_unreadable)?;
        let project = swarm.project_name().map_err(row_unreadable)?;
        let (actor, next_hop, is_owner) = resolve_actor_and_hop(conn, principal, &swarm).await?;
        let (author_kind, author_principal) = author_of(principal);

        let existing = swarms::get_item(conn, id, item_id)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| not_found_item(item_id))?;
        if existing.version != req.version {
            return Err(Problem::new(ProblemKind::Conflict).with_detail(format!(
                "swarm item {item_id} is at version {}, expected {}",
                existing.version, req.version
            )));
        }

        let now = Utc::now();
        let lease_active = existing.status == SwarmItemStatus::InProgress
            && existing.lease_expires_at.is_some_and(|exp| exp > now);
        let next_status = req.status.unwrap_or(existing.status);
        // The kernel decides which updates a caller may make (INV-BOARD-1, 2).
        let update = daimyo_kernel::board::Update {
            from: existing.status.into(),
            to: next_status.into(),
            lease_active,
            by_owner: is_owner,
            by_assignee: existing.assignee.as_deref() == Some(actor.as_str()),
            reassigns: req.assignee.is_some(),
            sets_result: req.result.is_some(),
        };
        match daimyo_kernel::board::update(&update) {
            Ok(()) => {}
            Err(daimyo_kernel::board::Refusal::Leased) => {
                let holder = existing.assignee.as_deref().unwrap_or("another member");
                let until = existing
                    .lease_expires_at
                    .map(|exp| format!(" until {}", exp.to_rfc3339()))
                    .unwrap_or_default();
                return Err(Problem::new(ProblemKind::Conflict).with_detail(format!(
                    "swarm item {item_id} is leased by {holder:?}{until}"
                )));
            }
            Err(daimyo_kernel::board::Refusal::Reserved) => {
                return Err(invalid("cancel_requested is reserved for board.cancel"));
            }
            Err(daimyo_kernel::board::Refusal::PendingCancel) => {
                return Err(Problem::new(ProblemKind::Conflict).with_detail(
                    "pending cancellation requires done or canceled from the assignee or owner",
                ));
            }
            Err(daimyo_kernel::board::Refusal::Settled) => {
                return Err(Problem::new(ProblemKind::Conflict)
                    .with_detail("board completion is immutable"));
            }
        }
        if next_status == SwarmItemStatus::Done
            && let Some(schema) = &existing.result_schema
        {
            let validator =
                jsonschema::validator_for(schema).map_err(|e| invalid(e.to_string()))?;
            let result = req
                .result
                .as_ref()
                .unwrap_or(&existing.result)
                .as_ref()
                .unwrap_or(&Value::Null);
            validator
                .validate(result)
                .map_err(|e| invalid(format!("resultSchema at {}: {e}", e.instance_path())))?;
        }
        daimyo_store::board::set_actor(conn, &actor)
            .await
            .map_err(unavailable)?;
        let lease_expired = existing.status == SwarmItemStatus::InProgress
            && existing.lease_expires_at.is_some_and(|exp| exp <= now);
        // When a member moves an unassigned or expired-lease item to `in_progress`
        // without an explicit `assignee`, automatically claim it for that member.
        let effective_assignee = match &req.assignee {
            Some(explicit) => Some(explicit.clone()),
            None if !is_owner
                && next_status == SwarmItemStatus::InProgress
                && (existing.assignee.is_none() || lease_expired) =>
            {
                Some(Some(actor.clone()))
            }
            None => None,
        };

        let next_lease_expires_at = if next_status == SwarmItemStatus::InProgress {
            if let Some(ttl) = req.lease_ttl {
                Some(Some(
                    now + chrono::Duration::from_std(ttl)
                        .map_err(|_| invalid("leaseTtl out of range"))?,
                ))
            } else if req.status == Some(SwarmItemStatus::InProgress)
                || existing.status != SwarmItemStatus::InProgress
                || lease_expired
                || existing.lease_expires_at.is_none()
            {
                Some(Some(
                    now + chrono::Duration::seconds(DEFAULT_SWARM_ITEM_LEASE_SECS as i64),
                ))
            } else {
                None
            }
        } else if existing.lease_expires_at.is_some() {
            Some(None)
        } else {
            None
        };

        let assignee_row = match &effective_assignee {
            Some(Some(alias)) => session_assignee(conn, id, alias).await?,
            _ => None,
        };

        let edges = swarms::all_item_edges(conn, id)
            .await
            .map_err(unavailable)?;
        let new_blocked_by = req.blocked_by.as_ref().map(|ids| dedup_ids(ids));
        if let Some(blockers) = &new_blocked_by {
            validate_blockers(item_id.as_str(), blockers, &edges)?;
        }

        let updated = swarms::patch_item_cas(
            conn,
            id,
            item_id,
            req.version,
            &swarms::PatchSwarmItem {
                title: req.title.clone(),
                description: req.description.clone(),
                status: req.status,
                assignee: effective_assignee,
                lease_expires_at: next_lease_expires_at,
                blocked_by: new_blocked_by.clone(),
                wake_on_unblock: req.wake_on_unblock,
                result: req.result.clone(),
                metadata: req.metadata.clone(),
            },
        )
        .await
        .map_err(unavailable)?
        .ok_or_else(|| {
            Problem::new(ProblemKind::Conflict)
                .with_detail(format!("swarm item {item_id} changed concurrently"))
        })?;

        let view = item_view_of(&updated, &dependencies(&edges))?;
        swarms::append_event(
            conn,
            id,
            &org,
            &project,
            SwarmEventKind::Item,
            &actor,
            author_kind,
            &author_principal,
            json!({
                "action": "updated",
                "item": view,
            }),
            true,
        )
        .await
        .map_err(unavailable)?;

        // Recompute edge statuses after this patch for unblock checks.
        let mut status_map: HashMap<String, SwarmItemStatus> =
            edges.iter().map(|(id, _, st)| (id.clone(), *st)).collect();
        status_map.insert(updated.id.clone(), updated.status);

        // 1. Assignment wake: if assignee newly changed to a non-self member and item isn't blocked.
        let assignee_changed = updated.assignee != existing.assignee;
        if assignee_changed
            && !updated.status.is_terminal()
            && let Some(member) = assignee_row
            && updated.assignee.as_deref() != Some(actor.as_str())
            && updated
                .blocked_by
                .iter()
                .all(|dep| status_map.get(dep) == Some(&SwarmItemStatus::Done))
        {
            enqueue_item_wake(
                conn, &swarm, &org, &project, &member, &updated, "assigned", &actor, next_hop,
            )
            .await?;
        }

        // 2. Unblock wake: if this item just transitioned to Done, wake newly unblocked dependents.
        if existing.status != SwarmItemStatus::Done && updated.status == SwarmItemStatus::Done {
            let dependents = swarms::dependents_of(conn, id, &updated.id)
                .await
                .map_err(unavailable)?;
            for dep in dependents {
                let unblocked = dep
                    .blocked_by
                    .iter()
                    .all(|blocker| status_map.get(blocker) == Some(&SwarmItemStatus::Done));
                if !unblocked {
                    continue;
                }
                // Move implicitly blocked items to open once all blockers are done.
                if dep.status == SwarmItemStatus::Blocked {
                    let dep_id = parse::<SwarmItemId>("swarm item", &dep.id)?;
                    let _ = swarms::patch_item_cas(
                        conn,
                        id,
                        &dep_id,
                        dep.version,
                        &swarms::PatchSwarmItem {
                            status: Some(SwarmItemStatus::Open),
                            ..Default::default()
                        },
                    )
                    .await
                    .map_err(unavailable)?;
                }
                if dep.wake_on_unblock
                    && let Some(alias) = &dep.assignee
                    && let Some(member) = swarms::find_member_by_alias(conn, id, alias)
                        .await
                        .map_err(unavailable)?
                {
                    enqueue_item_wake(
                        conn,
                        &swarm,
                        &org,
                        &project,
                        &member,
                        &dep,
                        "unblocked",
                        &actor,
                        next_hop,
                    )
                    .await?;
                }
            }
        }

        if updated.status.is_terminal() {
            maybe_emit_idle(conn, &swarm).await?;
        }

        Ok(view)
    }

    /// Reads recent events for `/events/recent`.
    pub async fn recent_events(
        &self,
        principal: &Principal,
        id: &SwarmId,
        limit: u32,
    ) -> Result<Vec<SwarmEventView>, Problem> {
        let (row, caller) = {
            let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
            let row = load_swarm(&mut conn, id).await?;
            let caller = admission::caller_context(&mut conn, principal).await;
            (row, caller)
        };
        authorize_swarm(&self.deps, principal, Action::SwarmRead, &row, &caller).await?;
        let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
        let rows = swarms::recent_events(&mut conn, id, i64::from(limit.clamp(1, 500)))
            .await
            .map_err(unavailable)?;
        rows.iter().map(event_view_of).collect()
    }

    /// Reads events strictly after `after_seq` (used by SSE stream resume).
    pub async fn events_after(
        &self,
        principal: &Principal,
        id: &SwarmId,
        after_seq: i64,
        limit: u32,
    ) -> Result<Vec<SwarmEventView>, Problem> {
        let (row, caller) = {
            let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
            let row = load_swarm(&mut conn, id).await?;
            let caller = admission::caller_context(&mut conn, principal).await;
            (row, caller)
        };
        authorize_swarm(&self.deps, principal, Action::SwarmRead, &row, &caller).await?;
        let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
        let rows = swarms::events_after(&mut conn, id, after_seq, i64::from(limit.clamp(1, 500)))
            .await
            .map_err(unavailable)?;
        rows.iter().map(event_view_of).collect()
    }

    /// Authorizes `swarm::read` for opening an SSE stream and returns the swarm row.
    pub async fn authorize_stream(
        &self,
        principal: &Principal,
        id: &SwarmId,
    ) -> Result<SwarmView, Problem> {
        self.get(principal, id).await
    }

    /// Atomically closes `id` and all its member sessions in a single transaction,
    /// canceling open turns, live jobs, and open approvals; async teardown reaps
    /// pods and revokes grants after commit (SPEC-0005 §5.2).
    pub async fn close(&self, principal: &Principal, id: &SwarmId) -> Result<SwarmView, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let caller = admission::caller_context(&mut tx, principal).await;
        let swarm = lock_swarm(&mut tx, id).await?;
        authorize_swarm(&self.deps, principal, Action::SwarmClose, &swarm, &caller).await?;
        if swarm.state == SwarmState::Closed {
            return Err(closed_swarm(id));
        }

        let (author_kind, author_principal) = author_of(principal);
        let to_release = close_swarm_in(
            &mut tx,
            &swarm,
            OWNER_ALIAS,
            author_kind,
            &author_principal,
            "owner",
        )
        .await?;
        audit::append_in(
            &mut tx,
            &AuditRecord {
                org: swarm.org().map_err(row_unreadable)?,
                principal: principal.sub(),
                act: daimyo_authz::act_chain(principal),
                action: "swarm::close".to_owned(),
                resource: format!("projects/{}/swarms/{id}", swarm.project),
                decision: audit::Decision::Allow,
                policy_ids: Vec::new(),
                request_id: None,
                detail: json!({ "swarm": id.as_str() }),
            },
        )
        .await
        .map_err(unavailable)?;

        let closed = load_swarm(&mut tx, id).await?;
        let view = load_swarm_view(&mut tx, &closed).await?;
        tx.commit().await.map_err(unavailable)?;
        for (sid, ended) in to_release {
            crate::session::release_closed(&self.deps, sid, ended);
        }
        Ok(view)
    }

    /// Reuse the owner/expiry close transaction and post-commit teardown.
    /// Terminal effects may still be dispatching when the pump commits.
    pub(crate) async fn close_completed(deps: &Arc<EngineDeps>) -> Result<bool, Problem> {
        let mut after = String::new();
        let mut worked = false;
        for _ in 0..16 {
            let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
            let Some(raw) = swarms::claim_completed(&mut tx, &after)
                .await
                .map_err(unavailable)?
            else {
                break;
            };
            after = raw;
            let id = parse::<SwarmId>("swarm", &after)?;
            let swarm = load_swarm(&mut tx, &id).await?;
            let ended = match close_swarm_in(
                &mut tx,
                &swarm,
                "engine",
                SwarmAuthorKind::Engine,
                "engine",
                "machine_completed",
            )
            .await
            {
                Ok(ended) => ended,
                Err(problem) => {
                    warn!(swarm = %id, ?problem, "machine completion close will retry");
                    continue;
                }
            };
            tx.commit().await.map_err(unavailable)?;
            for (sid, tasks) in ended {
                crate::session::release_closed(deps, sid, tasks);
            }
            worked = true;
        }
        Ok(worked)
    }

    /// Closes an expired open swarm from the background TTL sweeper.
    pub(crate) async fn close_expired(deps: &Arc<EngineDeps>, id: &SwarmId) {
        let Ok(mut tx) = deps.store.engine_tx().await else {
            return;
        };
        let Ok(Some(swarm)) = swarms::lock(&mut tx, id).await else {
            return;
        };
        if swarm.state != SwarmState::Open
            || swarm
                .effective_expires_at()
                .is_none_or(|exp| Utc::now() < exp)
        {
            return;
        }
        let Ok(to_release) = close_swarm_in(
            &mut tx,
            &swarm,
            "engine",
            SwarmAuthorKind::Engine,
            "engine",
            "expired",
        )
        .await
        else {
            return;
        };
        if tx.commit().await.is_err() {
            return;
        }
        for (sid, ended) in to_release {
            crate::session::release_closed(deps, sid, ended);
        }
    }
}

/// Atomically closes `swarm` and all active member sessions inside `conn`'s TX.
async fn close_swarm_in(
    conn: &mut PgConnection,
    swarm: &swarms::SwarmRow,
    actor: &str,
    author_kind: SwarmAuthorKind,
    author_principal: &str,
    reason: &str,
) -> Result<Vec<(SessionId, Vec<TaskId>)>, Problem> {
    let id = swarm.swarm_id().map_err(row_unreadable)?;
    let org = swarm.org().map_err(row_unreadable)?;
    let project = swarm.project_name().map_err(row_unreadable)?;
    if swarm.state == SwarmState::Open {
        swarms::transition(conn, &id, SwarmState::Open, SwarmState::Closing)
            .await
            .map_err(unavailable)?;
    }

    let canceled_approvals = approvals::cancel_open_by_swarm(conn, &id)
        .await
        .map_err(unavailable)?;
    for approval in &canceled_approvals {
        swarms::append_event(
            conn,
            &id,
            &org,
            &project,
            SwarmEventKind::Approval,
            actor,
            author_kind,
            author_principal,
            json!({
                "approvalId": approval.id,
                "state": "canceled",
                "sessionId": approval.session_id,
                "tool": approval.tool,
            }),
            true,
        )
        .await
        .map_err(unavailable)?;
    }

    let members = swarms::list_members(conn, &id).await.map_err(unavailable)?;
    let mut to_release = Vec::new();
    for member in members {
        if member.state.is_terminal() {
            continue;
        }
        let sid = member.session_id().map_err(row_unreadable)?;
        let Some((state, _)) = sessions::lock_state(conn, &sid)
            .await
            .map_err(unavailable)?
        else {
            continue;
        };
        if state.is_terminal() {
            continue;
        }
        let mut fresh = member;
        fresh.state = state;
        let ended = close_in(conn, &sid, &fresh).await?;
        to_release.push((sid, ended));
    }

    crate::machine_host::close_host(conn, machine::HOST, id.as_str()).await?;
    // After its machine, which hears nothing more of its board.
    daimyo_store::board_members::close(conn, id.as_str(), reason)
        .await
        .map_err(unavailable)?;
    daimyo_store::swarm_sandboxes::detach_all(conn, id.as_str())
        .await
        .map_err(unavailable)?;
    swarms::transition(conn, &id, SwarmState::Closing, SwarmState::Closed)
        .await
        .map_err(unavailable)?;
    swarms::append_event(
        conn,
        &id,
        &org,
        &project,
        SwarmEventKind::State,
        actor,
        author_kind,
        author_principal,
        json!({
            "state": SwarmState::Closed.as_str(),
            "reason": reason,
        }),
        true,
    )
    .await
    .map_err(unavailable)?;
    Ok(to_release)
}

/// Reserves tail-safe per-turn spend for a swarm member session, drawing on
/// the swarm's backing `Budget` resource and any parent budget chain under
/// sorted row locks (SPEC-0005 §5.5, `00-read-first.md` §0.2 item 9).
pub(crate) async fn reserve_turn_budget(
    conn: &mut PgConnection,
    row: &sessions::SessionRow,
    task_id: &TaskId,
) -> Result<Option<(SwarmId, Option<f64>)>, Problem> {
    let Some(swarm_id_str) = row.swarm_id.as_deref() else {
        return Ok(None);
    };
    let swarm_id = parse::<SwarmId>("swarm", swarm_id_str)?;
    let swarm = lock_swarm(conn, &swarm_id).await?;
    ensure_open(&swarm)?;

    let turn_cap = row
        .swarm_turn_budget_usd
        .or(swarm.member_turn_budget_usd)
        .or(swarm.budget_usd);
    // Governance (#18): rolling caps, member allocations and concurrency
    // bound the turn further; the swarm row lock serializes the check.
    let governed =
        governance::turn_headroom(conn, swarm_id.as_str(), row.swarm_alias.as_deref()).await?;
    if let Some(left) = governed
        && left < MIN_SWARM_TURN_USD
    {
        return Err(Problem::new(ProblemKind::BudgetExceeded)
            .with_detail(format!(
                "swarm {swarm_id} governance leaves {left:.4} USD for this turn"
            ))
            .with_extra("code", json!("swarm_governance_exhausted"))
            .with_extra("remainingUsd", json!(left.max(0.0))));
    }
    let turn_cap = match (turn_cap, governed) {
        (Some(cap), Some(left)) => Some(cap.min(left)),
        (cap, left) => cap.or(left),
    };

    // Prefer the swarm's backing `Budget` resource (which enforces both the
    // swarm's ceiling and its parent hierarchy under sorted row locks).
    if let Some((Some(budget_id), _)) = daimyo_store::budgets::get_swarm_accounting(conn, &swarm_id)
        .await
        .map_err(unavailable)?
    {
        let org = swarm.org().map_err(row_unreadable)?;
        let desired_cap =
            turn_cap.and_then(|usd| daimyo_types::budget::usd_f64_to_microusd(usd).ok());
        let res =
            match crate::budgets::reserve_for_task(conn, &org, &budget_id, task_id, desired_cap)
                .await
            {
                Ok(res) => res,
                Err(mut problem) => {
                    if problem.kind == ProblemKind::BudgetExceeded
                        && problem.extra.get("code").and_then(Value::as_str)
                            == Some("budget_exhausted")
                    {
                        problem
                            .extra
                            .insert("code".to_owned(), json!("swarm_budget_exhausted"));
                    }
                    return Err(problem);
                }
            };
        let min_turn_microusd =
            daimyo_types::budget::usd_f64_to_microusd(MIN_SWARM_TURN_USD).unwrap_or(10_000);
        if res.effective_cap_microusd < min_turn_microusd {
            return Err(Problem::new(ProblemKind::BudgetExceeded)
                .with_detail(format!(
                    "swarm {swarm_id} budget exhausted (remaining {:.4} USD)",
                    daimyo_types::budget::microusd_to_usd_f64(res.effective_cap_microusd)
                ))
                .with_extra("code", json!("swarm_budget_exhausted"))
                .with_extra(
                    "remainingUsd",
                    json!(daimyo_types::budget::microusd_to_usd_f64(
                        res.effective_cap_microusd
                    )),
                ));
        }
        return Ok(Some((
            swarm_id,
            Some(daimyo_types::budget::microusd_to_usd_f64(
                res.effective_cap_microusd,
            )),
        )));
    }

    let Some(total_budget) = swarm.budget_usd else {
        return Ok(Some((swarm_id, turn_cap)));
    };
    let reserved = swarms::reserved_spend_usd(conn, &swarm_id)
        .await
        .map_err(unavailable)?;
    let remaining = total_budget - swarm.settled_spend_usd - reserved;
    let effective = match turn_cap {
        Some(cap) => cap.min(remaining),
        None => remaining,
    };
    if !effective.is_finite() || effective < MIN_SWARM_TURN_USD {
        return Err(Problem::new(ProblemKind::BudgetExceeded)
            .with_detail(format!(
                "swarm {swarm_id} budget exhausted (remaining {:.4} USD)",
                remaining.max(0.0)
            ))
            .with_extra("code", json!("swarm_budget_exhausted"))
            .with_extra("remainingUsd", json!(remaining.max(0.0))));
    }
    Ok(Some((swarm_id, Some(effective))))
}

/// Checks per-swarm `maxConcurrentSessions` before waking a cold swarm member
/// session (SPEC-0005 D4). Returns `QuotaExceeded` without evicting any org
/// session when the swarm is already at its hot-session cap.
pub(crate) async fn check_swarm_hot_cap(
    conn: &mut PgConnection,
    row: &sessions::SessionRow,
) -> Result<(), Problem> {
    let Some(swarm_id_str) = row.swarm_id.as_deref() else {
        return Ok(());
    };
    let swarm_id = parse::<SwarmId>("swarm", swarm_id_str)?;
    let Some(swarm) = swarms::get(conn, &swarm_id).await.map_err(unavailable)? else {
        return Ok(());
    };
    let Some(cap) = swarm.max_concurrent_sessions else {
        return Ok(());
    };
    let hot = swarms::count_hot_members_runtime(conn, &swarm_id, &row.runtime)
        .await
        .map_err(unavailable)?;
    if hot >= i64::from(cap) {
        return Err(Problem::new(ProblemKind::QuotaExceeded)
            .with_detail(format!(
                "swarm {swarm_id} has {hot} hot sessions, maxConcurrentSessions is {cap}"
            ))
            .with_extra("limit", json!("swarm_sessions"))
            .with_extra("retry_after", json!(5)));
    }
    Ok(())
}

/// Validates a member's `to: ["owner"]` message body against the active
/// workflow `SwarmStep.outputSchema`.
fn validate_owner_message_schema(body: &str, schema: &Value) -> Result<(), Problem> {
    let parsed: Value = serde_json::from_str(body).map_err(|err| {
        invalid(format!(
            "message to \"owner\" must be raw JSON (no markdown fences) matching outputSchema: {err}"
        ))
    })?;
    let validator = jsonschema::validator_for(schema)
        .map_err(|err| invalid(format!("invalid workflow swarm outputSchema: {err}")))?;
    let problems: Vec<String> = validator
        .iter_errors(&parsed)
        .take(5)
        .map(|err| format!("{}: {err}", err.instance_path()))
        .collect();
    if !problems.is_empty() {
        return Err(invalid(format!(
            "message to \"owner\" failed outputSchema validation: {}",
            problems.join("; ")
        )));
    }
    Ok(())
}

/// Settles one terminal swarm turn: adds its spend to `swarms.settled_spend_usd`,
/// auto-posts final output to `replyTo` for external members, and emits
/// `swarm.idle` when the swarm becomes quiescent (SPEC-0005 §5.3 & §5.5).
pub(crate) async fn on_turn_settled(deps: &EngineDeps, task: &tasks::TaskRow, settled_usd: f64) {
    let Ok(task_id) = task.task_id() else {
        return;
    };
    let Ok(mut tx) = deps.store.engine_tx().await else {
        return;
    };
    let Ok(Some((Some(swarm_id_str), _reserved, hop))) =
        tasks::swarm_turn_info(&mut tx, &task_id).await
    else {
        return;
    };
    let Ok(swarm_id) = SwarmId::new(swarm_id_str) else {
        return;
    };
    let Ok(Some(swarm)) = swarms::lock(&mut tx, &swarm_id).await else {
        return;
    };
    // Single ledger (review 5.1): budget-backed swarms settle exclusively onto
    // their backing `Budget` resource (and any parent intent budget); pre-migration
    // swarms with no backing `Budget` keep updating `swarms.settled_spend_usd`.
    if let Ok(org) = swarm.org()
        && let Ok(Some((Some(budget_id), label))) =
            daimyo_store::budgets::get_swarm_accounting(&mut tx, &swarm_id).await
    {
        let settled_microusd =
            daimyo_types::budget::usd_f64_to_microusd(settled_usd.max(0.0)).unwrap_or(0);
        if let Err(err) = crate::budgets::record_task_cost_in_tx(
            &mut tx,
            &org,
            &budget_id,
            &task_id,
            label.as_deref(),
            None,
            settled_microusd,
            true,
            None,
        )
        .await
        {
            warn!(swarm = %swarm_id, error = ?err, "failed to settle swarm turn onto backing budget");
        }
    } else if settled_usd > 0.0
        && let Err(err) = swarms::add_settled_spend(&mut tx, &swarm_id, settled_usd).await
    {
        warn!(swarm = %swarm_id, error = %err, "failed to add swarm settled spend");
    }

    let reason = match task.failure_reason {
        Some(daimyo_types::task::FailureReason::Budget) => "budget_exhausted",
        Some(daimyo_types::task::FailureReason::Limits) => "max_turns",
        Some(daimyo_types::task::FailureReason::Start) => "delivery_failed",
        _ => "abandoned",
    };
    match daimyo_store::board::end_turn(&mut tx, task_id.as_str(), reason).await {
        Ok(changes) => {
            for item in changes {
                if let Err(e) = board_update(&mut tx, &swarm, &item).await {
                    warn!(error=?e,"board update announcement failed");
                }
            }
        }
        Err(e) => warn!(error=%e,"board turn settlement failed"),
    }
    // External member auto-post to `replyTo` (default `"owner"`).
    if swarm.state == SwarmState::Open
        && task.state == TaskState::Succeeded
        && let Some(sid_str) = task.session_id.as_deref()
        && let Ok(sid) = SessionId::new(sid_str)
        && let Ok(Some(srow)) = sessions::get(&mut tx, &sid).await
        && let Ok(org) = swarm.org()
        && let Ok(project) = swarm.project_name()
        && let Ok(agent) = AgentName::new(&srow.agent)
        && let Ok(rev) = RevisionId::new(&srow.revision)
        && let Ok(compiled) = load_revision(&mut tx, &org, &agent, &rev).await
        && compiled.trust == AgentTrust::External
    {
        let alias = srow
            .swarm_alias
            .clone()
            .unwrap_or_else(|| srow.agent.clone());
        let reply_to = srow
            .swarm_reply_to
            .clone()
            .unwrap_or_else(|| OWNER_ALIAS.to_owned());
        let body = extract_result_text(task.result.as_ref());
        if !body.is_empty() {
            let next_hop = u32::try_from(hop.max(0)).unwrap_or(0).saturating_add(1);
            let max_hops = u32::try_from(swarm.max_hops).unwrap_or(DEFAULT_SWARM_MAX_HOPS);
            let member_principal = format!("session:{org}/{project}/{}/{sid}", srow.agent);
            if let Ok(ev) = swarms::append_event(
                &mut tx,
                &swarm_id,
                &org,
                &project,
                SwarmEventKind::Message,
                &alias,
                SwarmAuthorKind::Member,
                &member_principal,
                json!({
                    "to": [&reply_to],
                    "body": body,
                    "hop": next_hop,
                    "autoPosted": true,
                }),
                true,
            )
            .await
                && reply_to != OWNER_ALIAS
            {
                if next_hop > max_hops {
                    let _ = swarms::append_event(
                        &mut tx,
                        &swarm_id,
                        &org,
                        &project,
                        SwarmEventKind::MessageDropped,
                        "engine",
                        SwarmAuthorKind::Engine,
                        "engine",
                        json!({
                            "seq": ev.seq,
                            "from": alias,
                            "to": reply_to,
                            "hop": next_hop,
                            "maxHops": max_hops,
                            "reason": "max_hops",
                        }),
                        true,
                    )
                    .await;
                } else if let Ok(Some(target)) =
                    swarms::find_member_by_alias(&mut tx, &swarm_id, &reply_to).await
                    && let Ok(target_sid) = target.session_id()
                    && !has_active_session_machine(&mut tx, &target_sid)
                        .await
                        .unwrap_or(false)
                {
                    let xml = format_untrusted_swarm_message(
                        &swarm_id, &alias, ev.seq, next_hop, None, &body,
                    );
                    let native_id = format!("swarm-{}-ext-{}-{}", swarm_id, ev.seq, reply_to);
                    let _ = session_jobs::enqueue_swarm_delivery(
                        &mut tx,
                        &target_sid,
                        &swarm.org_id,
                        JobKind::SwarmMessage,
                        &native_id,
                        &format!("swarm reply from {alias}"),
                        &xml,
                        json!({
                            "swarmId": swarm_id.as_str(),
                            "from": alias,
                            "to": reply_to,
                            "seq": ev.seq,
                            "hop": next_hop,
                            "body": body,
                            "autoPosted": true,
                            "xml": xml,
                        }),
                    )
                    .await;
                    let _ =
                        daimyo_store::log_wake::notify_session(&mut tx, target_sid.as_str()).await;
                    let _ = daimyo_store::log_wake::notify_work(&mut tx, "sessions").await;
                }
            }
        }
    }

    if swarm.state == SwarmState::Open {
        let _ = maybe_emit_idle(&mut tx, &swarm).await;
    }
    let _ = tx.commit().await;
}

/// Checks quiescence for `swarm_id` inside an existing transaction (used on
/// delivery refusals and approval resolutions).
pub async fn maybe_emit_idle_by_id(conn: &mut PgConnection, swarm_id: &SwarmId) {
    let Ok(Some(swarm)) = swarms::get(conn, swarm_id).await else {
        return;
    };
    if swarm.state != SwarmState::Open {
        return;
    }
    let _ = maybe_emit_idle(conn, &swarm).await;
}

/// Emits `swarm.idle` once when `swarm` reaches quiescence (active turns = 0,
/// runnable deliveries = 0, open approvals = 0, `in_progress` items = 0).
async fn maybe_emit_idle(conn: &mut PgConnection, swarm: &swarms::SwarmRow) -> Result<(), Problem> {
    if swarm.state != SwarmState::Open {
        return Ok(());
    }
    let id = swarm.swarm_id().map_err(row_unreadable)?;
    if !swarms::is_quiescent(conn, &id).await.map_err(unavailable)? {
        return Ok(());
    }
    if swarms::last_event_kind(conn, &id)
        .await
        .map_err(unavailable)?
        == Some(SwarmEventKind::Idle)
    {
        return Ok(());
    }
    let org = swarm.org().map_err(row_unreadable)?;
    let project = swarm.project_name().map_err(row_unreadable)?;
    let settled_spend_usd = swarm_settled_spend_usd(conn, swarm)
        .await
        .unwrap_or(swarm.settled_spend_usd);
    swarms::append_event(
        conn,
        &id,
        &org,
        &project,
        SwarmEventKind::Idle,
        "engine",
        SwarmAuthorKind::Engine,
        "engine",
        json!({
            "settledSpendUsd": settled_spend_usd,
        }),
        true,
    )
    .await
    .map_err(unavailable)?;
    Ok(())
}

/// Eagerly validates and inserts one member session inside the caller's TX.
/// The admission request of a member, for renewal (#19).
fn member_spec_json(req: &CreateSwarmMember) -> Value {
    json!({
        "agent": req.agent,
        "operation": req.operation,
        "endpoint": req.endpoint,
        "idleTtlSecs": req.idle_ttl.map(|d| d.as_secs()),
        "turnBudgetUsd": req.turn_budget_usd,
        "replyTo": req.reply_to,
        "memory": req.memory,
        "declaredMemory": req.declared_memory,
    })
}

/// Rebuilds a member's admission request from its recorded spec.
pub(crate) fn member_from_spec(alias: &str, spec: &Value) -> Result<CreateSwarmMember, String> {
    let field = |name: &str| spec.get(name).cloned().unwrap_or(Value::Null);
    Ok(CreateSwarmMember {
        agent: serde_json::from_value(field("agent")).map_err(|e| e.to_string())?,
        operation: serde_json::from_value(field("operation")).map_err(|e| e.to_string())?,
        endpoint: serde_json::from_value(field("endpoint")).map_err(|e| e.to_string())?,
        alias: Some(alias.to_owned()),
        idle_ttl: spec
            .get("idleTtlSecs")
            .and_then(Value::as_u64)
            .map(Duration::from_secs),
        turn_budget_usd: spec.get("turnBudgetUsd").and_then(Value::as_f64),
        warm: false,
        reply_to: serde_json::from_value(field("replyTo")).map_err(|e| e.to_string())?,
        memory: serde_json::from_value(field("memory")).unwrap_or_default(),
        declared_memory: serde_json::from_value(field("declaredMemory")).unwrap_or_default(),
        idempotency_key: None,
    })
}

/// The session member an item is assigned to; `None` for a workflow
/// member, whose items the workflow host dispatches as runs (#12).
async fn session_assignee(
    conn: &mut PgConnection,
    id: &SwarmId,
    alias: &str,
) -> Result<Option<sessions::SessionRow>, Problem> {
    if let Some(row) = swarms::find_member_by_alias(conn, id, alias)
        .await
        .map_err(unavailable)?
    {
        return Ok(Some(row));
    }
    if daimyo_store::board_members::is_member(conn, id.as_str(), alias)
        .await
        .map_err(unavailable)?
    {
        return Ok(None);
    }
    Err(not_found_member(alias))
}

async fn insert_member_in_tx(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    principal: &Principal,
    caller: &daimyo_authz::AuthzContext,
    swarm: &swarms::SwarmRow,
    req: &CreateSwarmMember,
) -> Result<SwarmMemberView, Problem> {
    let swarm_id = swarm.swarm_id().map_err(row_unreadable)?;
    let org = swarm.org().map_err(row_unreadable)?;
    let project = swarm.project_name().map_err(row_unreadable)?;
    let alias = resolved_alias(req)?;
    validate_positive_usd("turnBudgetUsd", req.turn_budget_usd)?;
    if let Some(reply_to) = &req.reply_to
        && reply_to != OWNER_ALIAS
    {
        validate_swarm_alias(reply_to).map_err(invalid)?;
    }

    governance::check_member_agent(conn, swarm_id.as_str(), &req.agent).await?;
    let agent_row = agents::get(conn, org.as_str(), req.agent.as_str())
        .await
        .map_err(unavailable)?
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound)
                .with_detail(format!("agent {} not found", req.agent))
        })?;
    if agent_row.project != project.as_str() {
        return Err(invalid(format!(
            "agent {} belongs to project {}, expected swarm project {}",
            req.agent, agent_row.project, project
        )));
    }
    let spec: AgentSpec = serde_json::from_value(agent_row.spec).map_err(|err| {
        Problem::new(ProblemKind::Unavailable)
            .with_detail(format!("agent spec did not parse: {err}"))
    })?;
    let Some(sessions_spec) = spec.sessions.clone().filter(|s| s.enabled) else {
        return Err(invalid(format!(
            "agent {} does not serve sessions",
            req.agent
        )));
    };

    let endpoint = req.endpoint.as_deref().unwrap_or("stable");
    let revision = resolve_endpoint(
        conn,
        org.as_str(),
        req.agent.as_str(),
        endpoint,
        &mut StdRng::try_from_rng(&mut rand::rngs::SysRng).expect("system entropy"),
    )
    .await
    .map_err(|err| resolve_problem(err, req.agent.as_str(), endpoint))?;
    let compiled = crate::session::placement_revision(conn, &org, &req.agent, &revision).await?;
    require_operation(&compiled, &req.operation, &revision)?;

    authorize(
        deps,
        principal,
        Action::SessionCreate,
        Resource::Operation {
            org: org.clone(),
            project: project.clone(),
            agent: req.agent.clone(),
            operation: req.operation.clone(),
        },
        caller,
    )
    .await?
    .or_deny()?;

    crate::memory::check_external_memory(
        compiled.trust,
        !req.memory.is_empty() || !req.declared_memory.is_empty(),
    )?;
    let mut attached =
        crate::memory::authorize_attachments(deps, principal, &org, &project, &req.memory, None)
            .await?;
    let declared =
        crate::memory::resolve_declared(deps, &org, &project, &req.declared_memory).await?;
    for mount in declared {
        if !attached
            .iter()
            .any(|existing| existing.store == mount.store)
        {
            attached.push(mount);
        }
    }

    let idle = req
        .idle_ttl
        .unwrap_or_else(|| sessions_spec.idle_ttl())
        .min(Duration::from_secs(24 * 60 * 60));
    let (member_max_lifetime_s, member_expires_at) = match swarm.effective_expires_at() {
        Some(exp) => {
            let max_secs = 30 * 24 * 60 * 60;
            let secs = (exp - Utc::now()).num_seconds().clamp(60, max_secs);
            let capped_exp = Utc::now() + chrono::Duration::seconds(secs);
            (secs, exp.min(capped_exp))
        }
        None => {
            let lifetime = sessions_spec
                .max_lifetime()
                .min(Duration::from_secs(30 * 24 * 60 * 60));
            let secs = i64::try_from(lifetime.as_secs()).unwrap_or(i64::MAX);
            let exp = Utc::now()
                + chrono::Duration::from_std(lifetime)
                    .unwrap_or_else(|_| chrono::Duration::days(30));
            (secs, exp)
        }
    };
    let runtime = runtime_class(&compiled);
    let initial_state =
        if req.warm {
            if let Some(cap) = swarm.max_concurrent_sessions {
                let hot = swarms::count_hot_members_runtime(conn, &swarm_id, runtime)
                    .await
                    .map_err(unavailable)?;
                if hot >= i64::from(cap) {
                    return Err(Problem::new(ProblemKind::QuotaExceeded).with_detail(format!(
                    "swarm {swarm_id} has {hot} hot sessions, maxConcurrentSessions is {cap}"
                )));
                }
            }
            admit_hot(conn, deps, &org, runtime, None).await?;
            SessionState::Hot
        } else {
            SessionState::Cold
        };

    let sid = SessionId::generate();
    sessions::insert(
        conn,
        &sessions::NewSession {
            id: sid.clone(),
            org: org.clone(),
            project: project.clone(),
            agent: req.agent.clone(),
            revision: revision.clone(),
            turn_operation: req.operation.clone(),
            owner: swarm.owner.clone(),
            state: initial_state,
            idle_ttl_s: i64::try_from(idle.as_secs()).unwrap_or(i64::MAX),
            max_lifetime_s: member_max_lifetime_s,
            expires_at: member_expires_at,
        },
    )
    .await
    .map_err(unavailable)?;
    sessions::set_runtime(conn, &sid, runtime)
        .await
        .map_err(unavailable)?;
    let reply_to = req
        .reply_to
        .as_deref()
        .or_else(|| (compiled.trust == AgentTrust::External).then_some(OWNER_ALIAS));
    sessions::set_swarm(conn, &sid, &swarm_id, &alias, reply_to, req.turn_budget_usd)
        .await
        .map_err(unavailable)?;
    crate::memory::record_attachments(
        conn,
        &org,
        &daimyo_types::workload::Workload::Session(sid.clone()),
        &attached,
    )
    .await
    .map_err(unavailable)?;
    emit_state(conn, &org, &project, &req.agent, &sid, initial_state).await?;

    let (author_kind, author_principal) = author_of(principal);
    swarms::append_event(
        conn,
        &swarm_id,
        &org,
        &project,
        SwarmEventKind::Member,
        OWNER_ALIAS,
        author_kind,
        &author_principal,
        json!({
            "action": "added",
            "alias": alias,
            "sessionId": sid.as_str(),
            "agent": req.agent.as_str(),
            "operation": req.operation.as_str(),
            "revision": revision.as_str(),
            "state": initial_state.as_str(),
        }),
        true,
    )
    .await
    .map_err(unavailable)?;

    let row = sessions::get(conn, &sid)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| unavailable("inserted member session disappeared"))?;
    // Recorded so a persistent swarm can renew the alias (#19).
    daimyo_store::swarm_persistence::record_member(
        conn,
        swarm_id.as_str(),
        org.as_str(),
        &alias,
        &member_spec_json(req),
        &serde_json::to_value(principal).unwrap_or_default(),
    )
    .await
    .map_err(unavailable)?;
    // A member whose compiled revision declares a session machine runs it
    // (#11) with the same revision's capability ceiling.
    if let Some((def, ceiling)) = crate::session::compiled_session_machine(&compiled, None) {
        crate::machine_host::attach(
            deps,
            conn,
            principal,
            &row,
            def,
            ceiling,
            None,
            &format!("member:{sid}"),
        )
        .await?;
    }
    member_view_of(&row)
}

/// Returns true when `sid` is governed by an active Session Machine.
///
/// Active Session Machines already receive `board` and `message` events in
/// `machine_inbox` via `deliver_swarm_event` and own dispatching their own
/// `runTurn`; enqueuing legacy `session_jobs` swarm deliveries in parallel
/// causes double-dispatch on every board item and message.
async fn has_active_session_machine(
    conn: &mut PgConnection,
    sid: &SessionId,
) -> Result<bool, Problem> {
    Ok(
        crate::machine_host::instance_of_host(conn, "session", sid.as_str())
            .await?
            .is_some_and(|inst| inst.status == "active"),
    )
}

#[allow(clippy::too_many_arguments)]
async fn enqueue_item_wake(
    conn: &mut PgConnection,
    swarm: &swarms::SwarmRow,
    org: &OrgName,
    project: &ProjectName,
    member: &sessions::SessionRow,
    item: &swarms::SwarmItemRow,
    reason: &str,
    actor: &str,
    hop: u32,
) -> Result<(), Problem> {
    let swarm_id = swarm.swarm_id().map_err(row_unreadable)?;
    let sid = member.session_id().map_err(row_unreadable)?;
    if has_active_session_machine(conn, &sid).await? {
        return Ok(());
    }
    let alias = member
        .swarm_alias
        .as_deref()
        .unwrap_or(member.agent.as_str());
    let max_hops = u32::try_from(swarm.max_hops).unwrap_or(DEFAULT_SWARM_MAX_HOPS);
    if hop > max_hops {
        swarms::append_event(
            conn,
            &swarm_id,
            org,
            project,
            SwarmEventKind::MessageDropped,
            "engine",
            SwarmAuthorKind::Engine,
            "engine",
            json!({
                "itemId": item.id,
                "from": actor,
                "to": alias,
                "sessionId": sid.as_str(),
                "hop": hop,
                "maxHops": max_hops,
                "reason": "max_hops",
            }),
            true,
        )
        .await
        .map_err(unavailable)?;
        return Ok(());
    }
    let body = if !item.description.is_empty() {
        item.description.clone()
    } else if let Some(input) = &item.input {
        serde_json::to_string(input).unwrap_or_default()
    } else {
        String::new()
    };
    let xml =
        format_untrusted_swarm_item(&swarm_id, &item.id, reason, actor, hop, &item.title, &body);
    let native_id = format!(
        "swarm-{}-item-{}-v{}-{}",
        swarm_id, item.id, item.version, reason
    );
    session_jobs::enqueue_swarm_delivery(
        conn,
        &sid,
        &swarm.org_id,
        JobKind::SwarmItem,
        &native_id,
        &format!("swarm item {reason}: {}", item.title),
        &xml,
        json!({
            "swarmId": swarm_id.as_str(),
            "itemId": item.id,
            "reason": reason,
            "from": actor,
            "to": alias,
            "hop": hop,
            "title": item.title,
            "description": body,
            "input": item.input,
            "xml": xml,
        }),
    )
    .await
    .map_err(unavailable)?;
    daimyo_store::log_wake::notify_session(conn, sid.as_str())
        .await
        .map_err(unavailable)?;
    daimyo_store::log_wake::notify_work(conn, "sessions")
        .await
        .map_err(unavailable)?;
    Ok(())
}

/// Resolves `(actor_alias, next_hop, is_owner)` for a caller acting on `swarm`.
async fn resolve_actor_and_hop(
    conn: &mut PgConnection,
    principal: &Principal,
    swarm: &swarms::SwarmRow,
) -> Result<(String, u32, bool), Problem> {
    if let Some(identity) = principal.swarm() {
        if identity.id.as_str() != swarm.id {
            return Err(Problem::new(ProblemKind::PolicyDenied)
                .with_detail("workload token belongs to a different swarm"));
        }
        let current_hop = match principal.workload() {
            Some(daimyo_types::workload::Workload::Session(sid)) => {
                tasks::active_session_swarm_hop(conn, sid)
                    .await
                    .map_err(unavailable)?
            }
            Some(daimyo_types::workload::Workload::Task(tid)) => tasks::swarm_turn_info(conn, tid)
                .await
                .map_err(unavailable)?
                .map(|(_, _, h)| h)
                .unwrap_or(0),
            None => 0,
        };
        let next_hop = u32::try_from(current_hop.max(0))
            .unwrap_or(0)
            .saturating_add(1);
        return Ok((identity.alias.clone(), next_hop, false));
    }
    // Owner (or authorized human/service) always resets causal hop = 0.
    Ok((OWNER_ALIAS.to_owned(), 0, true))
}

fn resolved_alias(member: &CreateSwarmMember) -> Result<String, Problem> {
    let alias = member
        .alias
        .clone()
        .unwrap_or_else(|| member.agent.to_string());
    validate_swarm_alias(&alias).map_err(invalid)?;
    Ok(alias)
}

fn validate_positive_usd(field: &str, value: Option<f64>) -> Result<(), Problem> {
    if let Some(v) = value
        && (!v.is_finite() || v <= 0.0)
    {
        return Err(invalid(format!("{field} must be a positive finite number")));
    }
    Ok(())
}

fn validate_approvers(approvers: &[String]) -> Result<(), Problem> {
    for a in approvers {
        let trimmed = a.trim();
        if trimmed.is_empty() {
            return Err(invalid("approvers entries must not be empty"));
        }
        if trimmed.starts_with("task:") || trimmed.starts_with("session:") {
            return Err(invalid(format!(
                "workload principal {trimmed:?} cannot be a swarm approver"
            )));
        }
    }
    Ok(())
}

fn validate_item_text(title: &str, description: &str) -> Result<(), Problem> {
    if title.trim().is_empty() {
        return Err(invalid("item title must not be empty"));
    }
    if title.len() > MAX_ITEM_TITLE_BYTES {
        return Err(invalid(format!(
            "item title exceeds {MAX_ITEM_TITLE_BYTES} bytes"
        )));
    }
    if description.len() > MAX_ITEM_DESC_BYTES {
        return Err(invalid(format!(
            "item description exceeds {MAX_ITEM_DESC_BYTES} bytes"
        )));
    }
    Ok(())
}

fn dedup_ids(ids: &[SwarmItemId]) -> Vec<String> {
    let mut out = Vec::with_capacity(ids.len());
    let mut seen = HashSet::new();
    for id in ids {
        if seen.insert(id.as_str()) {
            out.push(id.to_string());
        }
    }
    out
}

/// Validates that all `blocked_by` ids exist in the swarm and introduce no
/// self-loop or directed cycle in the dependency graph.
fn validate_blockers(
    item_id: &str,
    blocked_by: &[String],
    edges: &[(String, Vec<String>, SwarmItemStatus)],
) -> Result<(), Problem> {
    if blocked_by.is_empty() {
        return Ok(());
    }
    let graph: HashMap<&str, &[String]> = edges
        .iter()
        .map(|(id, deps, _)| (id.as_str(), deps.as_slice()))
        .collect();
    for dep in blocked_by {
        if dep == item_id {
            return Err(invalid("a swarm item cannot depend on itself"));
        }
        if !graph.contains_key(dep.as_str()) {
            return Err(invalid(format!(
                "blockedBy references unknown swarm item {dep}"
            )));
        }
    }
    // Cycle check: from each `dep`, DFS over existing `blocked_by` edges; if we
    // can reach `item_id`, adding `item_id -> dep` creates a cycle.
    let mut stack: Vec<&str> = blocked_by.iter().map(String::as_str).collect();
    let mut visited = HashSet::new();
    while let Some(node) = stack.pop() {
        if node == item_id {
            return Err(invalid("blockedBy would create a dependency cycle"));
        }
        if !visited.insert(node) {
            continue;
        }
        if let Some(nexts) = graph.get(node) {
            for next in *nexts {
                stack.push(next.as_str());
            }
        }
    }
    Ok(())
}

fn dependencies(edges: &[(String, Vec<String>, SwarmItemStatus)]) -> Dependencies<'_> {
    Dependencies::new(
        edges
            .iter()
            .map(|(id, deps, status)| (id.as_str(), (*status).into(), deps.as_slice())),
    )
}

fn item_views(rows: &[swarms::SwarmItemRow]) -> Result<Vec<SwarmItemView>, Problem> {
    let graph = Dependencies::new(
        rows.iter()
            .map(|r| (r.id.as_str(), r.status.into(), r.blocked_by.as_slice())),
    );
    rows.iter().map(|row| item_view_of(row, &graph)).collect()
}

async fn single_item_view(
    conn: &mut PgConnection,
    id: &SwarmId,
    row: &swarms::SwarmItemRow,
) -> Result<SwarmItemView, Problem> {
    let edges = if row.blocked_by.is_empty() {
        Vec::new()
    } else {
        swarms::all_item_edges(conn, id)
            .await
            .map_err(unavailable)?
    };
    item_view_of(row, &dependencies(&edges))
}

fn extract_result_text(result: Option<&Value>) -> String {
    match result {
        None | Some(Value::Null) => String::new(),
        Some(Value::String(s)) => s.clone(),
        Some(Value::Object(map)) => {
            if let Some(Value::String(text)) = map.get("text") {
                text.clone()
            } else {
                Value::Object(map.clone()).to_string()
            }
        }
        Some(other) => other.to_string(),
    }
}

async fn load_swarm(conn: &mut PgConnection, id: &SwarmId) -> Result<swarms::SwarmRow, Problem> {
    swarms::get(conn, id)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| not_found_swarm(id))
}

async fn lock_swarm(conn: &mut PgConnection, id: &SwarmId) -> Result<swarms::SwarmRow, Problem> {
    swarms::lock(conn, id)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| not_found_swarm(id))
}

/// Reads the swarm's settled spend from its single authoritative ledger (5.1):
/// the backing `Budget` resource when budget-backed, or legacy
/// `swarms.settled_spend_usd` for pre-migration swarms with no backing Budget.
pub(crate) async fn swarm_settled_spend_usd(
    conn: &mut PgConnection,
    row: &swarms::SwarmRow,
) -> Result<f64, String> {
    let id = row.swarm_id().map_err(|e| e.to_string())?;
    if let Some((Some(budget_id), _)) = daimyo_store::budgets::get_swarm_accounting(conn, &id)
        .await
        .map_err(|e| e.to_string())?
        && let Some(b) = daimyo_store::budgets::get(conn, &row.org_id, &budget_id)
            .await
            .map_err(|e| e.to_string())?
    {
        return Ok(daimyo_types::budget::microusd_to_usd_f64(
            daimyo_kernel::budget::report(
                b.limit_microusd,
                b.settled_microusd,
                b.provider_spend_microusd,
            )
            .reported
            .max(0),
        ));
    }
    Ok(row.settled_spend_usd)
}

async fn load_swarm_view(
    conn: &mut PgConnection,
    row: &swarms::SwarmRow,
) -> Result<SwarmView, Problem> {
    let id = row.swarm_id().map_err(row_unreadable)?;
    let swarm_acct = daimyo_store::budgets::get_swarm_accounting(conn, &id)
        .await
        .map_err(unavailable)?;
    let (accounting, reserved) = match swarm_acct {
        Some((Some(budget_id), label)) => {
            let reserved = if budget_id == format!("swarm:{id}") {
                let micro = daimyo_store::budgets::sum_reserved(conn, &row.org_id, &budget_id)
                    .await
                    .map_err(unavailable)?;
                daimyo_types::budget::microusd_to_usd_f64(micro)
            } else {
                swarms::reserved_spend_usd(conn, &id)
                    .await
                    .map_err(unavailable)?
            };
            (
                Some(daimyo_types::budget::AccountingBinding {
                    budget_id,
                    budget_org: None,
                    label,
                    operation: None,
                }),
                reserved,
            )
        }
        _ => (
            None,
            swarms::reserved_spend_usd(conn, &id)
                .await
                .map_err(unavailable)?,
        ),
    };
    let settled_spend_usd = swarm_settled_spend_usd(conn, row)
        .await
        .unwrap_or(row.settled_spend_usd);
    let members = swarms::list_members(conn, &id)
        .await
        .map_err(unavailable)?
        .iter()
        .map(member_view_of)
        .collect::<Result<Vec<_>, _>>()?;
    let (origin_workflow_run_id, owner_run_id, on_parent_close) =
        match daimyo_store::swarm_ownership::get(conn, id.as_str())
            .await
            .map_err(unavailable)?
        {
            Some((origin, run, policy)) => (
                Some(origin),
                Some(run),
                Some(if policy == "cancel" {
                    daimyo_types::crd::ClosePolicy::Cancel
                } else {
                    daimyo_types::crd::ClosePolicy::Abandon
                }),
            ),
            None => (None, None, None),
        };
    Ok(SwarmView {
        id,
        org: row.org().map_err(row_unreadable)?,
        project: row.project_name().map_err(row_unreadable)?,
        owner: row.owner.clone(),
        state: row.state,
        rank: crate::places::Rank {
            priority: row.priority,
            fairness_key: row.fairness_key.clone(),
            order_key: row.order_key.clone(),
        },
        sandbox: row.sandbox.clone(),
        ttl: row.effective_ttl_s(),
        expires_at: row.effective_expires_at(),
        budget_usd: row.budget_usd,
        member_turn_budget_usd: row.member_turn_budget_usd,
        settled_spend_usd,
        reserved_spend_usd: reserved,
        max_hops: u32::try_from(row.max_hops).unwrap_or(DEFAULT_SWARM_MAX_HOPS),
        max_members: u32::try_from(row.max_members).unwrap_or(DEFAULT_SWARM_MAX_MEMBERS),
        max_concurrent_sessions: row
            .max_concurrent_sessions
            .and_then(|v| u32::try_from(v).ok()),
        approvers: row.approvers.clone(),
        metadata: row.metadata.clone(),
        seq: row.seq,
        created_at: row.created_at,
        updated_at: row.updated_at,
        ended_at: row.ended_at,
        key: row.swarm_key.clone(),
        accounting,
        origin_workflow_run_id,
        owner_run_id,
        on_parent_close,
        members,
    })
}

fn member_view_of(row: &sessions::SessionRow) -> Result<SwarmMemberView, Problem> {
    Ok(SwarmMemberView {
        alias: row.swarm_alias.clone().unwrap_or_else(|| row.agent.clone()),
        session_id: row.session_id().map_err(row_unreadable)?,
        agent: parse("agent", &row.agent)?,
        operation: parse("operation", &row.turn_operation)?,
        revision: parse("revision", &row.revision)?,
        state: row.state,
        reply_to: row.swarm_reply_to.clone(),
        turn_budget_usd: row.swarm_turn_budget_usd,
        created_at: row.created_at,
        ended_at: row.ended_at,
    })
}

/// Derives the verified `(author_kind, author_principal)` from the authenticated caller.
fn author_of(principal: &Principal) -> (SwarmAuthorKind, String) {
    let kind = match principal {
        Principal::User { .. } => SwarmAuthorKind::User,
        Principal::Service { .. } => SwarmAuthorKind::Service,
        Principal::Workload { .. } => SwarmAuthorKind::Member,
    };
    (kind, principal.sub())
}

fn event_view_of(row: &swarms::SwarmEventRow) -> Result<SwarmEventView, Problem> {
    Ok(SwarmEventView {
        swarm_id: parse("swarm", &row.swarm_id)?,
        seq: row.seq,
        kind: row.kind,
        actor: row.actor.clone(),
        author_kind: row.author_kind,
        author_principal: row.author_principal.clone(),
        payload: row.payload.clone(),
        created_at: row.created_at,
    })
}

fn item_view_of(
    row: &swarms::SwarmItemRow,
    graph: &Dependencies<'_>,
) -> Result<SwarmItemView, Problem> {
    let blocked_by = row
        .blocked_by
        .iter()
        .map(|s| parse::<SwarmItemId>("swarm item", s))
        .collect::<Result<Vec<_>, _>>()?;
    let (state, unsatisfied_by) = graph.resolve(&row.blocked_by);
    Ok(SwarmItemView {
        dependency_state: state.as_str().into(),
        unsatisfied_by,
        input: row.input.clone(),
        result_schema: row.result_schema.clone(),
        failure: row.failure.clone(),
        cancel_reason: row.cancel_reason.clone(),
        completion: row.completion.clone(),
        accepted_by: row.accepted_by.clone(),
        accepted_at: row.accepted_at,
        key: row.item_key.clone(),
        group: row.item_group.clone(),
        id: parse("swarm item", &row.id)?,
        swarm_id: parse("swarm", &row.swarm_id)?,
        title: row.title.clone(),
        description: row.description.clone(),
        status: row.status,
        assignee: row.assignee.clone(),
        lease_expires_at: row.lease_expires_at,
        created_by: row.created_by.clone(),
        blocked_by,
        wake_on_unblock: row.wake_on_unblock,
        result: row.result.clone(),
        metadata: row.metadata.clone(),
        version: row.version,
        created_at: row.created_at,
        updated_at: row.updated_at,
    })
}

fn ensure_open(swarm: &swarms::SwarmRow) -> Result<(), Problem> {
    if swarm.state != SwarmState::Open
        || swarm
            .effective_expires_at()
            .is_some_and(|exp| Utc::now() >= exp)
    {
        return Err(Problem::new(ProblemKind::Conflict)
            .with_detail(format!("swarm {} is not open", swarm.id)));
    }
    Ok(())
}

fn swarm_resource_of(row: &swarms::SwarmRow) -> Result<Resource, Problem> {
    Ok(Resource::Swarm {
        org: row.org().map_err(row_unreadable)?,
        project: row.project_name().map_err(row_unreadable)?,
        swarm: row.swarm_id().map_err(row_unreadable)?,
        owner: row.owner.clone(),
        state: row.state.as_str().to_owned(),
    })
}

pub(crate) async fn authorize_swarm_row(
    deps: &EngineDeps,
    principal: &Principal,
    action: Action,
    row: &swarms::SwarmRow,
    caller: &daimyo_authz::AuthzContext,
) -> Result<(), Problem> {
    authorize_swarm(deps, principal, action, row, caller).await
}

/// The close policy a new swarm stores: `onParentClose` needs an owner,
/// and an owner without one means `cancel` (owning a swarm is owning its
/// lifetime; `abandon` must be asked for).
fn owned_close_policy(req: &CreateSwarm) -> Result<daimyo_kernel::member::ClosePolicy, Problem> {
    use daimyo_kernel::member::ClosePolicy;
    match (&req.owner_run_id, req.on_parent_close) {
        (None, Some(_)) => Err(invalid("onParentClose needs ownerRunId")),
        (None, None) => Ok(ClosePolicy::Abandon),
        (Some(_), None | Some(daimyo_types::crd::ClosePolicy::Cancel)) => Ok(ClosePolicy::Cancel),
        (Some(_), Some(daimyo_types::crd::ClosePolicy::Abandon)) => Ok(ClosePolicy::Abandon),
    }
}

/// Admits `run` as a new swarm's owner: it is in the swarm's org and
/// project, still pending or running (share-locked until the swarm
/// commits, so it cannot end unseen), and the caller started it or may
/// read it.
/// Gives a new swarm the priority and fairness key the request sets, else
/// those of the run or agent that starts it.
async fn rank_swarm(
    conn: &mut PgConnection,
    principal: &Principal,
    req: &CreateSwarm,
    swarm: &SwarmId,
) -> Result<(), Problem> {
    use daimyo_store::lease_groups::{Ranked, rank_set_by, set_rank};

    // A workflow's `swarm` step names its run in the metadata it adds.
    let step_run = req
        .metadata
        .as_ref()
        .filter(|_| matches!(principal, Principal::Service { .. }))
        .and_then(|m| m["workflowRunId"].as_str());
    let from = if let Some(run) = req.owner_run_id.as_deref().or(step_run) {
        Some(Ranked::Run(run))
    } else if let Some(task) = principal.task_id() {
        Some(Ranked::Task(task.as_str()))
    } else {
        principal.swarm().map(|s| Ranked::Swarm(s.id.as_str()))
    };
    let (mut priority, mut key, inherited_order) = match from {
        Some(from) => rank_set_by(conn, from).await.map_err(unavailable)?,
        None => (None, None, None),
    };
    priority = req.bootstrap.priority.or(priority);
    key = req.bootstrap.fairness_key.clone().or(key);
    let order_key = req
        .bootstrap
        .order_key
        .as_ref()
        .or(inherited_order.as_ref());
    if priority.is_none() && key.is_none() && order_key.is_none() {
        return Ok(());
    }
    set_rank(
        conn,
        req.org.as_str(),
        Ranked::Swarm(swarm.as_str()),
        priority,
        key.as_deref(),
        order_key.map(String::as_str),
    )
    .await
    .map_err(unavailable)
}

/// Lets the place the request names live as long as `swarm`.
async fn carry_place(
    conn: &mut PgConnection,
    req: &CreateSwarm,
    swarm: &SwarmId,
) -> Result<(), Problem> {
    let Some(key) = &req.bootstrap.place else {
        return Ok(());
    };
    daimyo_store::lease_groups::carry(
        conn,
        req.org.as_str(),
        req.project.as_str(),
        key,
        swarm.as_str(),
    )
    .await
    .map_err(unavailable)?
    .map_err(crate::places::refused)
}

async fn admit_owner_run(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    principal: &Principal,
    caller: &daimyo_authz::AuthzContext,
    req: &CreateSwarm,
    run: &str,
) -> Result<(), Problem> {
    let missing = || {
        Problem::new(ProblemKind::NotFound).with_detail(format!(
            "workflow run {run} not found in project {}",
            req.project
        ))
    };
    let (state, starter, workflow) = daimyo_store::swarm_ownership::lock_owner(
        conn,
        req.org.as_str(),
        req.project.as_str(),
        run,
    )
    .await
    .map_err(unavailable)?
    .ok_or_else(missing)?;
    if starter != principal.sub() {
        let allowed = authorize(
            deps,
            principal,
            Action::WorkflowRead,
            Resource::WorkflowRun {
                org: req.org.clone(),
                project: req.project.clone(),
                workflow,
                id: run.to_owned(),
                owner: starter,
            },
            caller,
        )
        .await?
        .allowed;
        if !allowed {
            return Err(missing());
        }
    }
    if daimyo_kernel::member::RunEnd::of(&state) != Some(daimyo_kernel::member::RunEnd::Live) {
        return Err(Problem::new(ProblemKind::Conflict)
            .with_detail(format!("workflow run {run} is {state}"))
            .with_extra("code", json!("owner_run_ended")));
    }
    Ok(())
}

/// Closes the open `cancel` swarms whose owner run ended
/// (INV-SWARM-OWN-1): those of `run` right after it ends, or (`None`) any
/// the engine missed, e.g. after a crash between the run's end and this
/// close. Each closes in its own transaction, as the engine, exactly as an
/// owner close does (members, approvals, machine, scoped stores and their
/// grants, sandboxes; `cancel` workflow members follow). Returns how many
/// closed.
pub async fn close_owned(deps: &Arc<EngineDeps>, run: Option<&str>) -> Result<usize, Problem> {
    let candidates = {
        let mut conn = deps.store.engine_conn().await.map_err(unavailable)?;
        daimyo_store::swarm_ownership::candidates(&mut conn, run, 64)
            .await
            .map_err(unavailable)?
    };
    let mut closed = 0;
    for (swarm, policy, owner_state) in candidates {
        let (Some(policy), Some(owner)) = (
            daimyo_kernel::member::ClosePolicy::parse(&policy),
            daimyo_kernel::member::RunEnd::of(&owner_state),
        ) else {
            continue;
        };
        if !daimyo_kernel::member::owner_closes(policy, owner, true) {
            continue;
        }
        let id = parse::<SwarmId>("swarm", &swarm)?;
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        let Some(row) = swarms::lock(&mut tx, &id).await.map_err(unavailable)? else {
            continue;
        };
        if row.state != SwarmState::Open {
            continue;
        }
        let to_release = close_swarm_in(
            &mut tx,
            &row,
            "engine",
            SwarmAuthorKind::Engine,
            "engine",
            "owner_ended",
        )
        .await?;
        tx.commit().await.map_err(unavailable)?;
        for (sid, ended) in to_release {
            crate::session::release_closed(deps, sid, ended);
        }
        closed += 1;
    }
    Ok(closed)
}

fn swarm_create_hash(req: &CreateSwarm) -> String {
    let members: Vec<Value> = req
        .members
        .iter()
        .map(|m| {
            json!({
                "agent": m.agent.as_str(),
                "operation": m.operation.as_str(),
                "endpoint": m.endpoint,
                "alias": m.alias,
                "idleTtl": m.idle_ttl.map(|d| d.as_secs()),
                "turnBudgetUsd": m.turn_budget_usd,
                "warm": m.warm,
                "replyTo": m.reply_to,
                "memory": &m.memory,
                "declaredMemory": &m.declared_memory,
            })
        })
        .collect();
    let shape = json!({
        "project": req.project.as_str(),
        "ttl": req.ttl.map(|d| d.as_secs()),
        "budgetUsd": req.budget_usd,
        "memberTurnBudgetUsd": req.member_turn_budget_usd,
        "maxHops": req.max_hops,
        "maxMembers": req.max_members,
        "maxConcurrentSessions": req.max_concurrent_sessions,
        "approvers": &req.approvers,
        "metadata": &req.metadata,
        "members": members,
        "key": &req.key,
        "onClosed": req.on_closed,
        "accounting": &req.accounting,
        "ownerRunId": &req.owner_run_id,
        "onParentClose": req.on_parent_close,
        "bootstrap": &req.bootstrap,
    });
    idempotency::request_hash(&shape)
}

fn swarm_message_hash(swarm_id: &SwarmId, req: &PostSwarmMessage) -> String {
    let shape = json!({
        "swarmId": swarm_id.as_str(),
        "to": &req.to,
        "body": &req.body,
        "files": &req.files,
        "correlationId": &req.correlation_id,
        "metadata": &req.metadata,
        "steer": req.steer,
    });
    idempotency::request_hash(&shape)
}

async fn authorize_swarm(
    deps: &EngineDeps,
    principal: &Principal,
    action: Action,
    row: &swarms::SwarmRow,
    caller: &daimyo_authz::AuthzContext,
) -> Result<(), Problem> {
    authorize(deps, principal, action, swarm_resource_of(row)?, caller)
        .await?
        .or_deny()
}

async fn authorize(
    deps: &EngineDeps,
    principal: &Principal,
    action: Action,
    resource: Resource,
    caller: &daimyo_authz::AuthzContext,
) -> Result<Decision, Problem> {
    let authorizer = deps.authz.authorizer(principal.org()).await?;
    authorizer
        .authorize(
            &deps.store,
            &AuthzRequest {
                principal: principal.clone(),
                action,
                resource,
                context: caller.clone(),
            },
            None,
        )
        .await
        .map_err(unavailable)
}

trait DecisionExt {
    fn or_deny(self) -> Result<(), Problem>;
}

impl DecisionExt for Decision {
    fn or_deny(self) -> Result<(), Problem> {
        if self.allowed {
            Ok(())
        } else {
            Err(Problem::new(ProblemKind::PolicyDenied)
                .with_detail("the request is not permitted")
                .with_extra("policies", json!(self.policy_ids)))
        }
    }
}

fn invalid(detail: impl Into<String>) -> Problem {
    Problem::new(ProblemKind::InvalidInput).with_detail(detail)
}

fn not_found_swarm(id: &SwarmId) -> Problem {
    Problem::new(ProblemKind::NotFound).with_detail(format!("swarm {id} not found"))
}

fn not_found_member(alias: &str) -> Problem {
    Problem::new(ProblemKind::NotFound).with_detail(format!("swarm member {alias:?} not found"))
}

/// Accepts `item_id` as `acceptor` in the caller's transaction and records
/// a swarm `item` event (which the swarm's machine hears). Shared by the
/// API, the swarm machine (`settleBoard` outcome `accepted`) and workflows
/// (`board.accept`).
pub(crate) async fn accept_in(
    conn: &mut PgConnection,
    swarm: &swarms::SwarmRow,
    item_id: &SwarmItemId,
    acceptor: &str,
    principal: &Principal,
) -> Result<SwarmItemView, Problem> {
    let id = swarm.swarm_id().map_err(row_unreadable)?;
    let accepted = match daimyo_store::board::accept(conn, id.as_str(), item_id.as_str(), acceptor)
        .await
        .map_err(unavailable)?
    {
        None => return Err(not_found_item(item_id)),
        Some(daimyo_store::board::Acceptance::Refused) => {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail(format!(
                    "item {item_id} is not done, or {acceptor} did the work: \
                     acceptance is a ruling by someone else"
                ))
                .with_extra("code", json!("not_acceptable")));
        }
        Some(daimyo_store::board::Acceptance::Already(by)) if by != acceptor => {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail(format!("item {item_id} was already accepted by {by}"))
                .with_extra("code", json!("already_accepted")));
        }
        Some(daimyo_store::board::Acceptance::Already(_)) => false,
        Some(daimyo_store::board::Acceptance::Accepted) => true,
    };
    let row = swarms::get_item(conn, &id, item_id)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| not_found_item(item_id))?;
    let view = single_item_view(conn, &id, &row).await?;
    if accepted {
        // A board `accepted` event: the swarm's machine hears it, and so
        // does the member whose work it was.
        let (author_kind, author_principal) = author_of(principal);
        swarms::append_event(
            conn,
            &id,
            &swarm.org().map_err(row_unreadable)?,
            &swarm.project_name().map_err(row_unreadable)?,
            SwarmEventKind::Item,
            acceptor,
            author_kind,
            &author_principal,
            json!({"action": "accepted", "item": view}),
            true,
        )
        .await
        .map_err(unavailable)?;
    }
    Ok(view)
}

fn not_found_item(id: &SwarmItemId) -> Problem {
    Problem::new(ProblemKind::NotFound).with_detail(format!("swarm item {id} not found"))
}

fn closed_swarm(id: &SwarmId) -> Problem {
    Problem::new(ProblemKind::Conflict).with_detail(format!("swarm {id} is already closed"))
}

fn unavailable(err: impl std::fmt::Display) -> Problem {
    warn!(error = %err, "store error during swarm operation");
    Problem::new(ProblemKind::Unavailable).with_detail("the request could not be completed")
}

fn row_unreadable(err: impl std::fmt::Display) -> Problem {
    Problem::new(ProblemKind::Unavailable)
        .with_detail(format!("stored swarm record could not be read: {err}"))
}

/// Publish automatic board changes through the same ledger and inbox as a patch.
async fn board_update(
    conn: &mut PgConnection,
    swarm: &swarms::SwarmRow,
    raw: &str,
) -> Result<(), Problem> {
    let id = swarm.swarm_id().map_err(row_unreadable)?;
    let item = parse::<SwarmItemId>("swarm item", raw)?;
    let row = swarms::get_item(conn, &id, &item)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| not_found_item(&item))?;
    let view = single_item_view(conn, &id, &row).await?;
    swarms::append_event(
        conn,
        &id,
        &swarm.org().map_err(row_unreadable)?,
        &swarm.project_name().map_err(row_unreadable)?,
        SwarmEventKind::Item,
        "engine",
        SwarmAuthorKind::Engine,
        "engine",
        json!({"action":"updated","item":view}),
        true,
    )
    .await
    .map_err(unavailable)?;
    Ok(())
}

/// Service leases and deliver cooperative item cancellation to hot members.
pub async fn sweep_board(deps: &EngineDeps) -> Result<(), Problem> {
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    for (raw, item) in daimyo_store::board::sweep(&mut tx)
        .await
        .map_err(unavailable)?
    {
        let id = parse::<SwarmId>("swarm", &raw)?;
        let swarm = load_swarm(&mut tx, &id).await?;
        board_update(&mut tx, &swarm, &item).await?;
    }
    for (item, id, alias, owner, org) in daimyo_store::board::steers(&mut tx)
        .await
        .map_err(unavailable)?
    {
        let swarm = SwarmId::new(id).map_err(unavailable)?;
        if let Some(row) = swarms::find_member_by_alias(&mut tx, &swarm, &alias)
            .await
            .map_err(unavailable)?
            && row.state == SessionState::Hot
        {
            let principal = Principal::Service {
                org: org.parse().map_err(unavailable)?,
                id: owner,
            };
            session::admit_steer_for_swarm(deps,&mut tx,&principal,&row,json!({"prompt":format!("Stop work on board item {item} and release its resources. If its status is cancel_requested, acknowledge by marking it canceled.")}),&format!("board-cancel-{item}")).await?;
        }
    }
    tx.commit().await.map_err(unavailable)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn cycle_detection_rejects_self_and_indirect_cycles() {
        let edges = vec![
            ("A".into(), vec!["B".into()], SwarmItemStatus::Open),
            ("B".into(), vec!["C".into()], SwarmItemStatus::Open),
            ("C".into(), vec![], SwarmItemStatus::Open),
        ];
        // Self-loop
        assert!(validate_blockers("A", &["A".into()], &edges).is_err());
        // Direct cycle C -> B (since B -> C)
        assert!(validate_blockers("C", &["B".into()], &edges).is_err());
        // Transitive cycle C -> A (since A -> B -> C)
        assert!(validate_blockers("C", &["A".into()], &edges).is_err());
        // Unknown dependency
        assert!(validate_blockers("C", &["Z".into()], &edges).is_err());
        // Valid DAG edge D -> A
        assert!(validate_blockers("D", &["A".into()], &edges).is_ok());
    }
}
