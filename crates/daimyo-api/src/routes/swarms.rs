//! Runtime Swarm routes: create, list, read, members, messages, work items,
//! SSE stream, and atomic `:close` (SPEC-0005 §5.2).

use std::sync::Arc;
use std::time::Duration;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Utc};
use daimyo_engine::swarm::{
    CreateSwarm, CreateSwarmItem, CreateSwarmMember, ListSwarms, PatchSwarmItemReq,
    PostSwarmMessage, SwarmDeliveryView, SwarmEventView, SwarmItemView, SwarmMemberView,
    SwarmMessageResult, SwarmView,
};
use daimyo_types::ids::{
    AgentName, OperationName, OrgName, ProjectName, RevisionId, SessionId, SwarmId, SwarmItemId,
};
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::session::{SessionClosedPolicy, SessionState};
use daimyo_types::swarm::{SwarmAuthorKind, SwarmEventKind, SwarmItemStatus, SwarmState};
use serde::{Deserialize, Deserializer, Serialize};
use serde_json::{Value, json};

use crate::dto::Page;
use crate::extract::{Json, Path, Query};
use crate::state::{ApiState, not_found};

/// How often a caught-up swarm SSE stream re-reads `swarm_events` when no
/// `LogWake` notification arrived.
pub const LOG_BACKSTOP: Duration = Duration::from_secs(30);

/// Path parameters for project-scoped swarm routes.
#[derive(Deserialize, utoipa::IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct SwarmProjectPath {
    /// Organization owning the swarm.
    #[param(value_type = String)]
    pub org: OrgName,
    /// Project owning the swarm.
    #[param(value_type = String)]
    pub project: ProjectName,
}

/// Request body entry for one initial or added swarm member.
#[derive(Clone, Debug, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreateSwarmMemberRequest {
    /// Agent name in the swarm's project.
    #[schema(value_type = String)]
    pub agent: AgentName,
    /// Turn operation on `agent`.
    #[schema(value_type = String)]
    pub operation: OperationName,
    /// Endpoint to resolve revision from (`stable` when absent).
    #[serde(default)]
    pub endpoint: Option<String>,
    /// Unique member alias; defaults to `agent` name. `"owner"` is reserved.
    #[serde(default)]
    pub alias: Option<String>,
    /// Idle TTL for the member session, e.g. `10m`.
    #[serde(default)]
    pub idle_ttl: Option<String>,
    /// Optional per-turn spend cap override (USD) for this member.
    #[serde(default)]
    pub turn_budget_usd: Option<f64>,
    /// Whether to start hot immediately (default `false`: cold-born).
    #[serde(default)]
    pub warm: bool,
    /// Auto-post target alias for external members (defaults to `"owner"`).
    #[serde(default)]
    pub reply_to: Option<String>,
    /// Request-time memory attachments for this member (refused for external agents).
    #[serde(default)]
    #[schema(value_type = Vec<Object>)]
    pub memory: Vec<daimyo_types::memory::MemoryAttachment>,
}

/// Request body of `POST /v1/orgs/{org}/projects/{project}/swarms`.
#[derive(Clone, Debug, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreateSwarmRequest {
    /// The key of a held place in a lease group; it ends with the swarm.
    #[serde(default)]
    pub place: Option<String>,
    /// The priority of the swarm's turns in their lease group, 1 (first) to 5.
    #[serde(default)]
    pub priority: Option<i16>,
    /// The fairness key of the swarm's turns.
    #[serde(default)]
    pub fairness_key: Option<String>,
    /// Ascending byte order within a priority. Actual wait time still counts toward promotion.
    #[serde(default)]
    pub order_key: Option<String>,
    /// Swarm lifetime, e.g. `4h` (default `4h`, max `30d`).
    #[serde(default)]
    pub ttl: Option<String>,
    /// Optional hard total spend cap in USD across all turns in the swarm.
    #[serde(default)]
    pub budget_usd: Option<f64>,
    /// Optional default per-turn spend cap in USD.
    #[serde(default)]
    pub member_turn_budget_usd: Option<f64>,
    /// Maximum causal hops for agent-originated wakes (default 6, max 32).
    #[serde(default)]
    pub max_hops: Option<u32>,
    /// Maximum active members permitted (default 32, max 128).
    #[serde(default)]
    pub max_members: Option<u32>,
    /// Optional runtime-agnostic cap on concurrently hot member sessions.
    #[serde(default)]
    pub max_concurrent_sessions: Option<u32>,
    /// Optional human/group approvers assigned to rolled-up member tool approvals.
    #[serde(default)]
    pub approvers: Vec<String>,
    /// Optional opaque JSON metadata object (<= 8 KiB).
    #[serde(default)]
    #[schema(value_type = Option<Object>)]
    pub metadata: Option<Value>,
    /// Initial member roster; eagerly validated and created cold unless `warm: true`.
    #[serde(default)]
    pub members: Vec<CreateSwarmMemberRequest>,
    /// Optional stable lookup key scoped to `(org, project, owner)` (SPEC-0005 Stage 2).
    #[serde(default)]
    pub key: Option<String>,
    /// Behavior when `key` matches a previously closed swarm (`recreate` default, `drop`, or `reject`).
    #[serde(default)]
    #[schema(value_type = Option<String>)]
    pub on_closed: Option<SessionClosedPolicy>,
    /// Optional accounting binding naming an org-owned `Budget` resource (§8.3 / §0.2 item 9).
    #[serde(default)]
    #[schema(value_type = Option<Object>)]
    pub accounting: Option<daimyo_types::budget::AccountingBinding>,
    /// A pending or running workflow run in this project that owns the
    /// swarm. The run continuing hands the swarm to its successor; the run
    /// ending (succeeded, failed, canceled, timed out) applies
    /// `onParentClose`.
    #[serde(default)]
    pub owner_run_id: Option<String>,
    /// `cancel` (the default with `ownerRunId`): the swarm closes with its
    /// owner, and with it its members, machine, `scope: swarm` stores and
    /// their grants, sandboxes and `cancel` workflow members. `abandon`:
    /// it stays open to its TTL. Refused without `ownerRunId`.
    #[serde(default)]
    #[schema(value_type = Option<String>)]
    pub on_parent_close: Option<daimyo_types::crd::ClosePolicy>,
    /// Persistent from the start (`PUT …/persistence`; needs a budget).
    #[serde(default)]
    pub persistent: bool,
    /// Close after successful collective machine completion and final effect dispatch.
    #[serde(default)]
    pub close_on_machine_complete: bool,
    /// Governance from the start (`PUT …/governance`).
    #[serde(default)]
    #[schema(value_type = Option<Object>)]
    pub governance: Option<daimyo_engine::swarm::governance::Governance>,
    /// Elastic role pools on the swarm itself (`PUT …/roles`), reconciled
    /// with or without a machine: `{<role>: {agent, operation, min, max,
    /// scaleOn: board, idleTtl, idleRetire}}`.
    #[serde(default)]
    #[schema(value_type = Object)]
    pub roles: std::collections::BTreeMap<String, daimyo_engine::swarm::machine::RoleSpec>,
    /// Workflow members by alias (`PUT …/workflow-members/{alias}`).
    #[serde(default)]
    pub workflow_members: std::collections::BTreeMap<String, WorkflowMemberRequest>,
    /// Native shell and file tools for the members of some roles
    /// (`PUT …/sandbox`): `{class: <swarm-shared SandboxClass>, roles: [..]}`.
    #[serde(default)]
    #[schema(value_type = Option<Object>)]
    pub sandbox: Option<daimyo_types::swarm::SwarmSandboxSpec>,
    /// The collective machine (`PUT …/machine`).
    #[serde(default)]
    #[schema(value_type = Option<SwarmMachineDoc>)]
    pub machine: Option<daimyo_engine::swarm::machine::SwarmMachineSpec>,
    /// Data stores attached to the swarm: `[{store, access, fields,
    /// upkeep}]` (`attachments` is an alias).
    #[serde(default, alias = "attachments")]
    #[schema(value_type = Vec<Object>)]
    pub stores: Vec<daimyo_engine::swarm::BootstrapStore>,
    /// Store subscriptions of the machine: `[{store, collection}]`.
    #[serde(default)]
    #[schema(value_type = Vec<Object>)]
    pub subscriptions: Vec<daimyo_engine::swarm::BootstrapSubscription>,
    /// External trigger subscriptions of the machine by name: `{<name>:
    /// {subject, filter}}` (`PUT …/triggers/{name}`).
    #[serde(default)]
    #[schema(value_type = Object)]
    pub triggers: std::collections::BTreeMap<
        String,
        daimyo_engine::machine_host::triggers::TriggerSubscription,
    >,
}

/// Query parameters of `GET /v1/orgs/{org}/projects/{project}/swarms`.
#[derive(Clone, Debug, Default, Deserialize, utoipa::IntoParams)]
#[serde(rename_all = "camelCase")]
#[into_params(parameter_in = Query)]
pub struct ListSwarmsQuery {
    /// Restrict to one swarm state (`open`, `closing`, `closed`).
    #[serde(default)]
    #[param(value_type = Option<String>)]
    pub state: Option<SwarmState>,
    /// Restrict to swarms with this lookup key (SPEC-0005 Stage 2).
    #[serde(default)]
    pub key: Option<String>,
    /// Maximum swarms per page (default 50, max 200).
    #[serde(default)]
    pub limit: Option<u32>,
    /// Keyset cursor returned by the previous page.
    #[serde(default)]
    pub cursor: Option<String>,
}

/// Request body of `POST /v1/swarms/{id}/messages`.
#[derive(Clone, Debug, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PostSwarmMessageRequest {
    /// Target aliases (`[]` = log only, `["owner"]` = SSE stream, `[alias...]` = deliver).
    #[serde(default)]
    pub to: Vec<String>,
    /// Message text body.
    pub body: String,
    /// Optional org file inputs validated against the caller.
    #[serde(default)]
    #[schema(value_type = Array<Object>)]
    pub files: Vec<daimyo_types::files::FileInput>,
    /// Optional correlation id echoed in event payload and XML wrapper.
    #[serde(default)]
    pub correlation_id: Option<String>,
    /// Optional opaque JSON metadata object (<= 8 KiB).
    #[serde(default)]
    #[schema(value_type = Option<Object>)]
    pub metadata: Option<Value>,
    /// Optional steer flag (defaults to `false`; only the swarm owner may set `true`).
    #[serde(default)]
    pub steer: Option<bool>,
}

/// Query parameters of `GET /v1/swarms/{id}/messages`.
#[derive(Clone, Debug, Default, Deserialize, utoipa::IntoParams)]
#[serde(rename_all = "camelCase")]
#[into_params(parameter_in = Query)]
pub struct ListSwarmMessagesQuery {
    /// Return messages strictly after this sequence number (default 0).
    #[serde(default)]
    pub after: Option<i64>,
    /// Optional sender alias filter (member alias or `"owner"`).
    #[serde(default)]
    pub from: Option<String>,
    /// Maximum messages to return (default 50, max 200).
    #[serde(default)]
    pub limit: Option<u32>,
}

/// Request body of `POST /v1/swarms/{id}/items`.
#[derive(Clone, Debug, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreateSwarmItemRequest {
    /// Short summary title.
    pub title: String,
    /// Detailed context/instructions.
    #[serde(default)]
    pub description: String,
    /// Optional active member alias to assign (wakes if unblocked).
    #[serde(default)]
    pub assignee: Option<String>,
    /// Optional dependency item ids in this swarm.
    #[serde(default)]
    #[schema(value_type = Vec<String>)]
    pub blocked_by: Vec<SwarmItemId>,
    /// Whether completing the last blocker wakes `assignee` (default `true`).
    #[serde(default)]
    pub wake_on_unblock: Option<bool>,
    /// Optional opaque JSON metadata object (<= 8 KiB).
    #[serde(default)]
    #[schema(value_type = Option<Object>)]
    pub metadata: Option<Value>,
    /// Structured input for the assignee (<= 64 KiB); a workflow member's run
    /// receives it as `input.input`.
    #[serde(default)]
    #[schema(value_type = Option<Object>)]
    pub input: Option<Value>,
    /// JSON Schema the item's `done` result must satisfy.
    #[serde(default)]
    #[schema(value_type = Option<Object>)]
    pub result_schema: Option<Value>,
    /// Key, unique in the swarm (`[A-Za-z0-9_.:-]{1,128}`); a second
    /// item with the same key is refused with 409.
    #[serde(default)]
    pub key: Option<String>,
    /// Group: once every item of the group is `done`, or one fails or is
    /// canceled, the swarm's machine hears `board/group_settled`.
    #[serde(default)]
    pub group: Option<String>,
}

/// Request body of `PATCH /v1/swarms/{id}/items/{item_id}`.
#[derive(Clone, Debug, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PatchSwarmItemRequest {
    /// Expected current version for compare-and-swap (`409` on mismatch).
    pub version: i64,
    /// Updated title.
    #[serde(default)]
    pub title: Option<String>,
    /// Updated description.
    #[serde(default)]
    pub description: Option<String>,
    /// Updated status (`open`, `in_progress`, `blocked`, `done`, `failed`, `canceled`).
    #[serde(default)]
    #[schema(value_type = Option<String>)]
    pub status: Option<SwarmItemStatus>,
    /// Set to an alias to assign, `null` to unassign, or omit to keep unchanged.
    #[serde(default, deserialize_with = "deserialize_double_option")]
    #[schema(value_type = Option<String>, nullable = true)]
    pub assignee: Option<Option<String>>,
    /// Optional lease duration when claiming/renewing `in_progress`, e.g. `15m` (max `24h`).
    #[serde(default)]
    pub lease_ttl: Option<String>,
    /// Replacement dependency item ids (cycles rejected with `422`).
    #[serde(default)]
    #[schema(value_type = Option<Vec<String>>)]
    pub blocked_by: Option<Vec<SwarmItemId>>,
    /// Updated unblock-wake flag.
    #[serde(default)]
    pub wake_on_unblock: Option<bool>,
    /// Set to any JSON value, `null` to clear, or omit to keep unchanged.
    #[serde(default, deserialize_with = "deserialize_double_option")]
    #[schema(value_type = Option<Object>, nullable = true)]
    pub result: Option<Option<Value>>,
    /// Replacement opaque JSON metadata object (<= 8 KiB).
    #[serde(default)]
    #[schema(value_type = Option<Object>)]
    pub metadata: Option<Value>,
}

/// Query parameters of `GET /v1/swarms/{id}/items`.
#[derive(Clone, Debug, Default, Deserialize, utoipa::IntoParams)]
#[serde(rename_all = "camelCase")]
#[into_params(parameter_in = Query)]
pub struct ListSwarmItemsQuery {
    /// Optional status filter.
    #[serde(default)]
    #[param(value_type = Option<String>)]
    pub status: Option<SwarmItemStatus>,
    /// Optional member alias filter.
    #[serde(default)]
    pub assignee: Option<String>,
    /// Only items of this group. This and the parameters below select the
    /// paged answer.
    #[serde(default)]
    pub group: Option<String>,
    /// Only items whose key starts with this text.
    #[serde(default)]
    pub key_prefix: Option<String>,
    /// Page size, 1 to 200 (default 50).
    #[serde(default)]
    pub limit: Option<u32>,
    /// The previous page's `nextCursor`.
    #[serde(default)]
    pub cursor: Option<String>,
}

impl ListSwarmItemsQuery {
    /// Whether the request asks for one page of summaries.
    pub(crate) fn paged(&self) -> bool {
        self.group.is_some()
            || self.key_prefix.is_some()
            || self.limit.is_some()
            || self.cursor.is_some()
    }
}

/// One work item in a paged list; `GET /v1/swarms/{id}/items/{item_id}` reads
/// the rest.
#[derive(Clone, Debug, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SwarmItemSummaryDoc {
    /// Item id.
    pub id: String,
    /// Key, unique in the swarm.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// Group behind one barrier.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    /// Short summary title.
    pub title: String,
    /// Current status (`open`, `in_progress`, `cancel_requested`, `blocked`, `done`, `failed`, `canceled`).
    #[schema(value_type = String)]
    pub status: SwarmItemStatus,
    /// Assigned member alias, if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub assignee: Option<String>,
    /// Creation timestamp.
    #[schema(value_type = String, format = DateTime)]
    pub created_at: DateTime<Utc>,
}

/// The answer of `GET /v1/swarms/{id}/items`: every matching item in full as a
/// bare array, oldest first; or, when the request sets `group`, `keyPrefix`,
/// `limit` or `cursor`, one page of summaries, newest first.
#[derive(Clone, Debug, Serialize, utoipa::ToSchema)]
#[serde(untagged)]
pub enum SwarmItemsDoc {
    /// Every matching item.
    All(Vec<SwarmItemDoc>),
    /// One page of summaries.
    Page(Page<SwarmItemSummaryDoc>),
}

/// Reads one page of a swarm's items; `cursor` is one a previous page gave.
pub(crate) async fn items_page(
    state: &ApiState,
    principal: &daimyo_types::principal::Principal,
    id: &SwarmId,
    query: ListSwarmItemsQuery,
) -> Result<Page<SwarmItemSummaryDoc>, daimyo_types::problem::Problem> {
    let after = crate::dto::decode_cursor(query.cursor)?
        .map(|position| {
            position.parse::<SwarmItemId>().map_err(|_| {
                daimyo_types::problem::Problem::new(
                    daimyo_types::problem::ProblemKind::InvalidInput,
                )
                .with_detail("the cursor is not one a previous page returned")
            })
        })
        .transpose()?;
    let filter = daimyo_store::swarms::ItemFilter {
        status: query.status,
        assignee: query.assignee,
        group: query.group,
        key_prefix: query.key_prefix,
    };
    let (items, next) = state
        .swarms()
        .list_item_summaries(
            principal,
            id,
            &filter,
            after.as_ref(),
            query.limit.unwrap_or(50).clamp(1, 200),
        )
        .await?;
    Ok(Page {
        items: items
            .into_iter()
            .map(|item| SwarmItemSummaryDoc {
                id: item.id,
                key: item.key,
                group: item.group,
                title: item.title,
                status: item.status,
                assignee: item.assignee,
                created_at: item.created_at,
            })
            .collect(),
        next_cursor: crate::dto::encode_cursor(next),
    })
}

/// Query parameters of `GET /v1/swarms/{id}/events`.
#[derive(Clone, Debug, Default, Deserialize, utoipa::IntoParams)]
#[serde(rename_all = "camelCase")]
#[into_params(parameter_in = Query)]
pub struct SwarmEventsQuery {
    /// Resume strictly after this event sequence number (takes precedence over `Last-Event-ID`).
    #[serde(default)]
    pub after: Option<i64>,
}

/// Query parameters of `GET /v1/swarms/{id}/events/recent`.
#[derive(Clone, Debug, Default, Deserialize, utoipa::IntoParams)]
#[serde(rename_all = "camelCase")]
#[into_params(parameter_in = Query)]
pub struct SwarmRecentEventsQuery {
    /// Maximum recent events to return (default 100, max 500).
    #[serde(default)]
    pub limit: Option<u32>,
}

/// One swarm member session as the API returns it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SwarmMemberDoc {
    /// Member alias inside the swarm.
    pub alias: String,
    /// Underlying session id.
    #[schema(value_type = String)]
    pub session_id: SessionId,
    /// Agent name.
    #[schema(value_type = String)]
    pub agent: AgentName,
    /// Turn operation name.
    #[schema(value_type = String)]
    pub operation: OperationName,
    /// Pinned revision.
    #[schema(value_type = String)]
    pub revision: RevisionId,
    /// Current session state (`hot`, `cold`, `closed`).
    #[schema(value_type = String)]
    pub state: SessionState,
    /// Auto-post target alias (used by external members).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reply_to: Option<String>,
    /// Optional per-turn spend cap override (USD).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_budget_usd: Option<f64>,
    /// When the member was added.
    #[schema(value_type = String, format = DateTime)]
    pub created_at: DateTime<Utc>,
    /// When the member session closed, if closed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub ended_at: Option<DateTime<Utc>>,
}

/// One runtime `Swarm` as the API returns it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SwarmDoc {
    /// Swarm id.
    #[schema(value_type = String)]
    pub id: SwarmId,
    /// Owning organization.
    #[schema(value_type = String)]
    pub org: OrgName,
    /// Owning project.
    #[schema(value_type = String)]
    pub project: ProjectName,
    /// `sub` of the owning principal.
    pub owner: String,
    /// Current lifecycle state (`open`, `closing`, `closed`).
    #[schema(value_type = String)]
    pub state: SwarmState,
    /// Scheduling inputs set on this swarm, before inheritance.
    #[serde(default)]
    #[schema(value_type = crate::routes::places::RankDoc)]
    pub rank: daimyo_engine::places::Rank,
    /// Sandbox declaration, or null if this swarm has none.
    #[serde(default)]
    pub sandbox: Option<Value>,
    /// Configured lifetime in seconds; absent when bounded only by budget.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl: Option<i64>,
    /// Deadline when the swarm closes automatically; absent when unbounded in time.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub expires_at: Option<DateTime<Utc>>,
    /// Optional total spend cap in USD.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub budget_usd: Option<f64>,
    /// Optional default per-turn spend cap in USD.
    #[serde(default, skip_serializing_if = "Option::is_none")]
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
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent_sessions: Option<u32>,
    /// Approver principals assigned to member tool approvals.
    pub approvers: Vec<String>,
    /// Opaque JSON metadata object.
    #[schema(value_type = Object)]
    pub metadata: Value,
    /// Latest event sequence number.
    pub seq: i64,
    /// Creation time.
    #[schema(value_type = String, format = DateTime)]
    pub created_at: DateTime<Utc>,
    /// Last update time.
    #[schema(value_type = String, format = DateTime)]
    pub updated_at: DateTime<Utc>,
    /// Close time, if closed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub ended_at: Option<DateTime<Utc>>,
    /// Optional stable lookup key scoped to `(org, project, owner)` (SPEC-0005 Stage 2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// Accounting binding / backing `Budget` resource for this swarm (§8.3 / §0.2 item 9).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Object>)]
    pub accounting: Option<daimyo_types::budget::AccountingBinding>,
    /// First recorded workflow owner, stable across continuation handoffs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub origin_workflow_run_id: Option<String>,
    /// The workflow run that owns the swarm, when one does.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub owner_run_id: Option<String>,
    /// What the owner's end does (`cancel` or `abandon`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>)]
    pub on_parent_close: Option<daimyo_types::crd::ClosePolicy>,
    /// Member roster.
    pub members: Vec<SwarmMemberDoc>,
}

/// One durable swarm event as the API and SSE stream return it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SwarmEventDoc {
    /// Swarm id.
    #[schema(value_type = String)]
    pub swarm_id: SwarmId,
    /// Monotone sequence number (also SSE `id`).
    pub seq: i64,
    /// Event kind (`swarm.state`, `swarm.message`, `swarm.member`, `swarm.item`,
    /// `swarm.approval`, `swarm.message_dropped`, `swarm.idle`).
    #[schema(value_type = String)]
    pub kind: SwarmEventKind,
    /// Actor alias, `"owner"`, or `"engine"`.
    pub actor: String,
    /// Verified author identity class (`user`, `service`, `member`, `engine`).
    #[schema(value_type = String)]
    pub author_kind: SwarmAuthorKind,
    /// Verified principal subject (`user:...`, `service:...`, `session:...`, or `"engine"`).
    pub author_principal: String,
    /// Owned swarm.state open events include originWorkflowRunId, ownerRunId
    /// and onParentClose. An ownershipTransferred action carries swarmId,
    /// originWorkflowRunId, fromOwnerRunId and ownerRunId without changing state.
    #[schema(value_type = Object)]
    pub payload: Value,
    /// Recording timestamp.
    #[schema(value_type = String, format = DateTime)]
    pub created_at: DateTime<Utc>,
}

/// Delivery outcome for one recipient of a posted swarm message.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SwarmDeliveryDoc {
    /// Recipient alias (`"owner"` or member alias).
    pub alias: String,
    /// Underlying member session id (`None` for `"owner"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>)]
    pub session_id: Option<SessionId>,
    /// Delivery status (`queued`, `owner_stream`, `dropped_max_hops`).
    pub status: String,
    /// Enqueued delivery id when `status == "queued"`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_id: Option<String>,
    /// Stamped causal hop count.
    pub hop: u32,
}

/// Response of `POST /v1/swarms/{id}/messages`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SwarmMessageDoc {
    /// Sequence number of the recorded `swarm.message` event.
    pub seq: i64,
    /// Recorded event.
    pub event: SwarmEventDoc,
    /// Delivery outcomes for each recipient in `to`.
    pub deliveries: Vec<SwarmDeliveryDoc>,
}

/// One work item in `swarm_items`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SwarmItemDoc {
    /// Item id.
    #[schema(value_type = String)]
    pub id: SwarmItemId,
    /// Owning swarm id.
    #[schema(value_type = String)]
    pub swarm_id: SwarmId,
    /// Short summary title.
    pub title: String,
    /// Detailed context.
    pub description: String,
    /// Current status (`open`, `in_progress`, `cancel_requested`, `blocked`, `done`, `failed`, `canceled`).
    #[schema(value_type = String)]
    pub status: SwarmItemStatus,
    /// Assigned member alias, if any.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignee: Option<String>,
    /// Lease expiry timestamp while `status == in_progress`; expired leases can be reclaimed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub lease_expires_at: Option<DateTime<Utc>>,
    /// Creator alias or `"owner"`.
    pub created_by: String,
    /// Dependency item ids.
    #[schema(value_type = Vec<String>)]
    pub blocked_by: Vec<SwarmItemId>,
    /// Satisfaction of blockedBy (ready, waiting, impossible), independent of this item's own status.
    pub dependency_state: String,
    /// Sorted terminal causes, at most 32 distinct item IDs.
    #[schema(max_items = 32)]
    pub unsatisfied_by: Vec<String>,
    /// Whether completing the last blocker wakes `assignee`.
    pub wake_on_unblock: bool,
    /// Optional structured result payload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Object>)]
    pub result: Option<Value>,
    /// Opaque metadata object.
    #[schema(value_type = Object)]
    pub metadata: Value,
    /// Optimistic CAS version.
    pub version: i64,
    /// Creation timestamp.
    #[schema(value_type = String, format = DateTime)]
    pub created_at: DateTime<Utc>,
    /// Last update timestamp.
    #[schema(value_type = String, format = DateTime)]
    pub updated_at: DateTime<Utc>,
    /// Who accepted the finished item: `owner`, a member alias,
    /// `machine:<instance>` or `workflow:<run>`. Memory upkeep learns only
    /// from accepted items.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub accepted_by: Option<String>,
    /// When it was accepted.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub accepted_at: Option<DateTime<Utc>>,
    /// Key, unique in the swarm.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// Group behind one barrier.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
}

/// One work item in full: what `GET /v1/swarms/{id}/items/{item_id}` answers.
#[derive(Clone, Debug, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SwarmItemDetailDoc {
    /// The item as lists show it.
    #[serde(flatten)]
    pub item: SwarmItemDoc,
    /// The input the item was created with.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Object>)]
    pub input: Option<Value>,
    /// The JSON Schema its result must match.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Object>)]
    pub result_schema: Option<Value>,
    /// Why it failed.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Object>)]
    pub failure: Option<Value>,
    /// Why it was canceled.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub cancel_reason: Option<String>,
    /// How it settled.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Object>)]
    pub completion: Option<Value>,
}

/// `POST /v1/orgs/{org}/projects/{project}/swarms`.
#[utoipa::path(
    post,
    path = "/v1/orgs/{org}/projects/{project}/swarms",
    tag = "swarms",
    params(SwarmProjectPath),
    request_body = CreateSwarmRequest,
    responses(
        (status = 201, description = "The created swarm (or replay of an idempotent request).", body = SwarmDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "Unknown agent or operation in members[].", body = crate::dto::ProblemDoc),
        (status = 409, description = "The named place is not held.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid input or missing Idempotency-Key.", body = crate::dto::ProblemDoc),
        (status = 429, description = "Warm member exceeded hot-session quota.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn create_swarm(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<SwarmProjectPath>,
    headers: HeaderMap,
    Json(body): Json<CreateSwarmRequest>,
) -> Response {
    let Some(key) = idempotency_key(&headers) else {
        return crate::problem_response(missing_key());
    };
    let ttl = match parse_duration(body.ttl.as_deref()) {
        Ok(d) => d,
        Err(()) => return crate::problem_response(bad_duration("ttl")),
    };
    let mut members = Vec::with_capacity(body.members.len());
    for m in body.members {
        match member_req(m, None) {
            Ok(req) => members.push(req),
            Err(problem) => return crate::problem_response(problem),
        }
    }
    let req = CreateSwarm {
        org: path.org,
        project: path.project,
        ttl,
        budget_usd: body.budget_usd,
        member_turn_budget_usd: body.member_turn_budget_usd,
        max_hops: body.max_hops,
        max_members: body.max_members,
        max_concurrent_sessions: body.max_concurrent_sessions,
        approvers: body.approvers,
        metadata: body.metadata,
        members,
        idempotency_key: key,
        key: body.key,
        on_closed: body.on_closed.unwrap_or(SessionClosedPolicy::Recreate),
        accounting: body.accounting,
        owner_run_id: body.owner_run_id,
        on_parent_close: body.on_parent_close,
        bootstrap: daimyo_engine::swarm::SwarmBootstrap {
            place: body.place,
            priority: body.priority,
            fairness_key: body.fairness_key,
            order_key: body.order_key,
            persistent: body.persistent,
            close_on_machine_complete: body.close_on_machine_complete,
            governance: body.governance,
            roles: body.roles,
            workflow_members: body
                .workflow_members
                .into_iter()
                .map(|(alias, m)| {
                    (
                        alias,
                        daimyo_engine::swarm::BootstrapWorkflowMember {
                            workflow: m.workflow,
                            on_parent_close: m.on_parent_close,
                        },
                    )
                })
                .collect(),
            machine: body.machine,
            sandbox: body.sandbox,
            stores: body.stores,
            subscriptions: body.subscriptions,
            triggers: body.triggers,
        },
    };
    match state.swarms().create(&principal, &req).await {
        Ok(view) => (StatusCode::CREATED, Json(swarm_doc(&view))).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/orgs/{org}/projects/{project}/swarms`.
#[utoipa::path(
    get,
    path = "/v1/orgs/{org}/projects/{project}/swarms",
    tag = "swarms",
    params(SwarmProjectPath, ListSwarmsQuery),
    responses(
        (status = 200, description = "A page of swarms.", body = Page<SwarmDoc>),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid cursor or query parameter.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_swarms(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<SwarmProjectPath>,
    Query(query): Query<ListSwarmsQuery>,
) -> Response {
    let cursor = match crate::dto::decode_cursor(query.cursor) {
        Ok(cursor) => cursor,
        Err(problem) => return crate::problem_response(problem),
    };
    let req = ListSwarms {
        org: path.org,
        project: path.project,
        state: query.state,
        key: query.key,
        limit: query.limit.unwrap_or(50).clamp(1, 200),
        cursor,
    };
    match state.swarms().list(&principal, &req).await {
        Ok(page) => Json(Page {
            items: page.items.iter().map(swarm_doc).collect(),
            next_cursor: crate::dto::encode_cursor(page.next_cursor),
        })
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/swarms/{id}`.
#[utoipa::path(
    get,
    path = "/v1/swarms/{id}",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id")),
    responses(
        (status = 200, description = "The swarm and its member roster.", body = SwarmDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_swarm(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
) -> Response {
    let Ok(id) = id.parse::<SwarmId>() else {
        return crate::problem_response(not_found("swarm", id));
    };
    match state.swarms().get(&principal, &id).await {
        Ok(view) => Json(swarm_doc(&view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/swarms/{id}:close` (dispatched from `/v1/swarms/{id}`).
pub async fn swarm_action(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
) -> Response {
    close_swarm(State(state), axum::Extension(principal), Path(id)).await
}

/// `POST /v1/swarms/{id}:close`.
#[utoipa::path(
    post,
    path = "/v1/swarms/{id}:close",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id")),
    responses(
        (status = 200, description = "The closed swarm and its closed member sessions.", body = SwarmDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm.", body = crate::dto::ProblemDoc),
        (status = 409, description = "Swarm is already closed.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn close_swarm(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
) -> Response {
    let Some(id) = id
        .strip_suffix(":close")
        .and_then(|raw| raw.parse::<SwarmId>().ok())
    else {
        return crate::problem_response(
            Problem::new(ProblemKind::NotFound).with_detail("unknown action; use :close"),
        );
    };
    match state.swarms().close(&principal, &id).await {
        Ok(view) => Json(swarm_doc(&view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/swarms/{id}/members`.
#[utoipa::path(
    post,
    path = "/v1/swarms/{id}/members",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id")),
    request_body = CreateSwarmMemberRequest,
    responses(
        (status = 201, description = "The added member session.", body = SwarmMemberDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm, agent, or operation.", body = crate::dto::ProblemDoc),
        (status = 409, description = "Duplicate alias, swarm closed, or maxMembers reached.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid member configuration.", body = crate::dto::ProblemDoc),
        (status = 429, description = "Warm member exceeded hot-session quota.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn add_member(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(body): Json<CreateSwarmMemberRequest>,
) -> Response {
    let Ok(id) = id.parse::<SwarmId>() else {
        return crate::problem_response(not_found("swarm", id));
    };
    let req = match member_req(body, idempotency_key(&headers)) {
        Ok(req) => req,
        Err(problem) => return crate::problem_response(problem),
    };
    match state.swarms().add_member(&principal, &id, &req).await {
        Ok(view) => (StatusCode::CREATED, Json(member_doc(&view))).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/swarms/{id}/members`.
#[utoipa::path(
    get,
    path = "/v1/swarms/{id}/members",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id")),
    responses(
        (status = 200, description = "Members of the swarm.", body = Vec<SwarmMemberDoc>),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_members(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
) -> Response {
    let Ok(id) = id.parse::<SwarmId>() else {
        return crate::problem_response(not_found("swarm", id));
    };
    match state.swarms().list_members(&principal, &id).await {
        Ok(members) => Json(members.iter().map(member_doc).collect::<Vec<_>>()).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `DELETE /v1/swarms/{id}/members/{alias}`.
#[utoipa::path(
    delete,
    path = "/v1/swarms/{id}/members/{alias}",
    tag = "swarms",
    params(
        ("id" = String, Path, description = "Swarm id"),
        ("alias" = String, Path, description = "Active member alias"),
    ),
    responses(
        (status = 200, description = "The closed member session (any in-progress work item leases are released).", body = SwarmMemberDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm or active member.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn remove_member(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path((id, alias)): Path<(String, String)>,
) -> Response {
    let Ok(id) = id.parse::<SwarmId>() else {
        return crate::problem_response(not_found("swarm", id));
    };
    match state.swarms().remove_member(&principal, &id, &alias).await {
        Ok(view) => Json(member_doc(&view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/swarms/{id}/messages`.
#[utoipa::path(
    post,
    path = "/v1/swarms/{id}/messages",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id")),
    request_body = PostSwarmMessageRequest,
    responses(
        (status = 201, description = "The recorded message and per-recipient delivery outcomes.", body = SwarmMessageDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied (e.g. non-owner steer: true or external member).", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm or target member alias.", body = crate::dto::ProblemDoc),
        (status = 409, description = "Swarm is not open.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid body, metadata, or missing Idempotency-Key.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn post_message(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(body): Json<PostSwarmMessageRequest>,
) -> Response {
    let Ok(id) = id.parse::<SwarmId>() else {
        return crate::problem_response(not_found("swarm", id));
    };
    let Some(key) = idempotency_key(&headers) else {
        return crate::problem_response(missing_key());
    };
    let req = PostSwarmMessage {
        to: body.to,
        body: body.body,
        files: body.files,
        correlation_id: body.correlation_id,
        metadata: body.metadata,
        steer: body.steer,
        idempotency_key: key,
    };
    match state.swarms().post_message(&principal, &id, &req).await {
        Ok(res) => (StatusCode::CREATED, Json(message_doc(&res))).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/swarms/{id}/messages`.
#[utoipa::path(
    get,
    path = "/v1/swarms/{id}/messages",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id"), ListSwarmMessagesQuery),
    responses(
        (status = 200, description = "Recorded swarm.message events.", body = Vec<SwarmEventDoc>),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_messages(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
    Query(query): Query<ListSwarmMessagesQuery>,
) -> Response {
    let Ok(id) = id.parse::<SwarmId>() else {
        return crate::problem_response(not_found("swarm", id));
    };
    match state
        .swarms()
        .list_messages(
            &principal,
            &id,
            query.after.unwrap_or(0).max(0),
            query.from.as_deref(),
            query.limit.unwrap_or(50),
        )
        .await
    {
        Ok(events) => Json(events.iter().map(event_doc).collect::<Vec<_>>()).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/swarms/{id}/items`.
#[utoipa::path(
    post,
    path = "/v1/swarms/{id}/items",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id")),
    request_body = CreateSwarmItemRequest,
    responses(
        (status = 201, description = "The created work item.", body = SwarmItemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm, assignee, or dependency item.", body = crate::dto::ProblemDoc),
        (status = 409, description = "Swarm is not open.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid title, metadata, or dependency cycle.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn create_item(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
    Json(body): Json<CreateSwarmItemRequest>,
) -> Response {
    let Ok(id) = id.parse::<SwarmId>() else {
        return crate::problem_response(not_found("swarm", id));
    };
    let req = CreateSwarmItem {
        title: body.title,
        description: body.description,
        assignee: body.assignee,
        blocked_by: body.blocked_by,
        wake_on_unblock: body.wake_on_unblock,
        metadata: body.metadata,
        input: body.input,
        result_schema: body.result_schema,
        key: body.key,
        group: body.group,
    };
    match state.swarms().create_item(&principal, &id, &req).await {
        Ok(item) => (StatusCode::CREATED, Json(item_doc(&item))).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/swarms/{id}/items`: every matching item in full, oldest first; or
/// with `group`, `keyPrefix`, `limit` or `cursor`, one page `{items,
/// nextCursor}` of summaries, newest first.
#[utoipa::path(
    get,
    path = "/v1/swarms/{id}/items",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id"), ListSwarmItemsQuery),
    responses(
        (status = 200, description = "Work items in the swarm.", body = SwarmItemsDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid cursor or query parameter.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_items(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
    Query(query): Query<ListSwarmItemsQuery>,
) -> Response {
    let Ok(id) = id.parse::<SwarmId>() else {
        return crate::problem_response(not_found("swarm", id));
    };
    if query.paged() {
        return match items_page(&state, &principal, &id, query).await {
            Ok(page) => Json(SwarmItemsDoc::Page(page)).into_response(),
            Err(problem) => crate::problem_response(problem),
        };
    }
    match state
        .swarms()
        .list_items(&principal, &id, query.status, query.assignee.as_deref())
        .await
    {
        Ok(items) => Json(SwarmItemsDoc::All(items.iter().map(item_doc).collect())).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/swarms/{id}/items/{item_id}/accept`.
///
/// Accepts a `done` item as the caller: the owner, or a member other than
/// the one that did the work (a reviewer). Memory upkeep learns only from
/// accepted items. Repeating it as the same acceptor is a no-op.
#[utoipa::path(
    post,
    path = "/v1/swarms/{id}/items/{item_id}/accept",
    tag = "swarms",
    params(
        ("id" = String, Path, description = "Swarm id"),
        ("item_id" = String, Path, description = "Work item id"),
    ),
    responses(
        (status = 200, description = "The accepted work item.", body = SwarmItemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm or work item.", body = crate::dto::ProblemDoc),
        (status = 409, description = "Not done, accepted by its own worker, or already accepted by another.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn accept_item(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path((id, item_id)): Path<(String, String)>,
) -> Response {
    let Ok(id) = id.parse::<SwarmId>() else {
        return crate::problem_response(not_found("swarm", id));
    };
    let Ok(item_id) = item_id.parse::<SwarmItemId>() else {
        return crate::problem_response(not_found("swarm item", item_id));
    };
    match state.swarms().accept_item(&principal, &id, &item_id).await {
        Ok(item) => Json(item_doc(&item)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/swarms/{id}/items/{item_id}`.
#[utoipa::path(
    get,
    path = "/v1/swarms/{id}/items/{item_id}",
    tag = "swarms",
    params(
        ("id" = String, Path, description = "Swarm id"),
        ("item_id" = String, Path, description = "Work item id"),
    ),
    responses(
        (status = 200, description = "The work item in full.", body = SwarmItemDetailDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm or work item.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_item(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path((id, item_id)): Path<(String, String)>,
) -> Response {
    let Ok(id) = id.parse::<SwarmId>() else {
        return crate::problem_response(not_found("swarm", id));
    };
    let Ok(item_id) = item_id.parse::<SwarmItemId>() else {
        return crate::problem_response(not_found("swarm item", item_id));
    };
    match state.swarms().get_item(&principal, &id, &item_id).await {
        Ok(item) => Json(SwarmItemDetailDoc {
            item: item_doc(&item),
            input: item.input,
            result_schema: item.result_schema,
            failure: item.failure,
            cancel_reason: item.cancel_reason,
            completion: item.completion,
        })
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `PATCH /v1/swarms/{id}/items/{item_id}`.
#[utoipa::path(
    patch,
    path = "/v1/swarms/{id}/items/{item_id}",
    tag = "swarms",
    params(
        ("id" = String, Path, description = "Swarm id"),
        ("item_id" = String, Path, description = "Work item id"),
    ),
    request_body = PatchSwarmItemRequest,
    responses(
        (status = 200, description = "The updated work item.", body = SwarmItemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm, work item, assignee, or dependency.", body = crate::dto::ProblemDoc),
        (status = 409, description = "CAS version mismatch, active lease held by another member, or swarm closed.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid input or dependency cycle.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn patch_item(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path((id, item_id)): Path<(String, String)>,
    Json(body): Json<PatchSwarmItemRequest>,
) -> Response {
    let Ok(id) = id.parse::<SwarmId>() else {
        return crate::problem_response(not_found("swarm", id));
    };
    let Ok(item_id) = item_id.parse::<SwarmItemId>() else {
        return crate::problem_response(not_found("swarm item", item_id));
    };
    let lease_ttl = match parse_duration(body.lease_ttl.as_deref()) {
        Ok(d) => d,
        Err(()) => return crate::problem_response(bad_duration("leaseTtl")),
    };
    let req = PatchSwarmItemReq {
        version: body.version,
        title: body.title,
        description: body.description,
        status: body.status,
        assignee: body.assignee,
        lease_ttl,
        blocked_by: body.blocked_by,
        wake_on_unblock: body.wake_on_unblock,
        result: body.result,
        metadata: body.metadata,
    };
    match state
        .swarms()
        .patch_item(&principal, &id, &item_id, &req)
        .await
    {
        Ok(item) => Json(item_doc(&item)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/swarms/{id}/events` — resumable Server-Sent Events stream of all
/// durable swarm events (`Last-Event-ID` or `?after=`).
#[utoipa::path(
    get,
    path = "/v1/swarms/{id}/events",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id"), SwarmEventsQuery),
    responses(
        (status = 200, description = "Server-Sent Events stream of SwarmEventDoc frames.", content_type = "text/event-stream"),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn swarm_events(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Query(query): Query<SwarmEventsQuery>,
) -> Response {
    swarm_events_with_ping(
        State(state),
        axum::Extension(principal),
        Path(id),
        headers,
        Query(query),
        Duration::from_secs(15),
        LOG_BACKSTOP,
    )
    .await
}

/// Swarm SSE handler with configurable keepalive and backstop periods.
pub async fn swarm_events_with_ping(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Query(query): Query<SwarmEventsQuery>,
    ping_period: Duration,
    backstop_period: Duration,
) -> Response {
    let Ok(swarm_id) = id.parse::<SwarmId>() else {
        return crate::problem_response(not_found("swarm", id));
    };
    if let Err(problem) = state.swarms().authorize_stream(&principal, &swarm_id).await {
        return crate::problem_response(problem);
    }
    let mut after = query
        .after
        .or_else(|| last_event_id(&headers))
        .unwrap_or(0)
        .max(0);
    // Register listener BEFORE building the body so events appended right after
    // headers flush wake the stream without waiting for the backstop interval.
    let mut wake =
        daimyo_store::log_wake::LogWake::work(state.store(), &format!("swarm:{swarm_id}"));
    let frames = async_stream::stream! {
        let mut backstop = tokio::time::interval(backstop_period);
        backstop.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut ping = tokio::time::interval_at(tokio::time::Instant::now() + ping_period, ping_period);
        ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut replay = true;
        loop {
            if replay {
                match swarm_log_page(state.store(), &swarm_id, after, 500).await {
                    Ok((closed, page)) => {
                        let full = page.len() == 500;
                        let mut saw_closed = false;
                        for ev in page {
                            if ev.kind == SwarmEventKind::State
                                && ev.payload.get("state").and_then(Value::as_str)
                                    == Some(SwarmState::Closed.as_str())
                            {
                                saw_closed = true;
                            }
                            after = ev.seq;
                            if let Ok(frame) = sse_frame(&ev) {
                                yield Ok::<_, std::convert::Infallible>(frame);
                            }
                        }
                        if full {
                            continue;
                        }
                        if closed || saw_closed {
                            break;
                        }
                        replay = false;
                        backstop.reset();
                        wake.drain();
                    }
                    Err(error) => {
                        tracing::warn!(error = %error, %swarm_id, "swarm event stream failed");
                        yield Ok(crate::sse_comment("stream error"));
                        break;
                    }
                }
            }
            tokio::select! {
                _ = backstop.tick() => { replay = true; }
                _ = wake.changed() => { replay = true; }
                _ = ping.tick() => { yield Ok(crate::sse_comment("ping")); }
            }
        }
    };
    crate::sse_response(axum::body::Body::from_stream(frames))
}

/// `GET /v1/swarms/{id}/events/recent`.
#[utoipa::path(
    get,
    path = "/v1/swarms/{id}/events/recent",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id"), SwarmRecentEventsQuery),
    responses(
        (status = 200, description = "Most recent durable swarm events, oldest first.", body = Vec<SwarmEventDoc>),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn swarm_recent_events(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
    Query(query): Query<SwarmRecentEventsQuery>,
) -> Response {
    let Ok(id) = id.parse::<SwarmId>() else {
        return crate::problem_response(not_found("swarm", id));
    };
    match state
        .swarms()
        .recent_events(&principal, &id, query.limit.unwrap_or(100))
        .await
    {
        Ok(events) => Json(events.iter().map(event_doc).collect::<Vec<_>>()).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

async fn swarm_log_page(
    store: &daimyo_store::Store,
    swarm_id: &SwarmId,
    after: i64,
    limit: i64,
) -> Result<(bool, Vec<SwarmEventDoc>), String> {
    let mut conn = store.engine_conn().await.map_err(|e| e.to_string())?;
    // Read the state before the events. A close commits both at once, so a
    // `closed` answer guarantees that the page below sees the closing event.
    // The other order can end a stream without it.
    let closed = daimyo_store::swarms::get(&mut conn, swarm_id)
        .await
        .map_err(|e| e.to_string())?
        .is_none_or(|row| row.state == SwarmState::Closed);
    let rows = daimyo_store::swarms::events_after(&mut conn, swarm_id, after, limit)
        .await
        .map_err(|e| e.to_string())?;
    let mut docs = Vec::with_capacity(rows.len());
    for row in rows {
        docs.push(SwarmEventDoc {
            swarm_id: row.swarm_id.parse().map_err(|e| format!("{e}"))?,
            seq: row.seq,
            kind: row.kind,
            actor: row.actor,
            author_kind: row.author_kind,
            author_principal: row.author_principal,
            payload: row.payload,
            created_at: row.created_at,
        });
    }
    Ok((closed, docs))
}

fn sse_frame(ev: &SwarmEventDoc) -> Result<String, serde_json::Error> {
    let data = serde_json::to_string(ev)?;
    Ok(format!(
        "id: {}\nevent: {}\ndata: {}\n\n",
        ev.seq,
        ev.kind.as_str(),
        data
    ))
}

fn member_req(
    m: CreateSwarmMemberRequest,
    idempotency_key: Option<String>,
) -> Result<CreateSwarmMember, Problem> {
    let idle_ttl = match parse_duration(m.idle_ttl.as_deref()) {
        Ok(d) => d,
        Err(()) => return Err(bad_duration("idleTtl")),
    };
    Ok(CreateSwarmMember {
        agent: m.agent,
        operation: m.operation,
        endpoint: m.endpoint,
        alias: m.alias,
        idle_ttl,
        turn_budget_usd: m.turn_budget_usd,
        warm: m.warm,
        reply_to: m.reply_to,
        memory: m.memory,
        declared_memory: Vec::new(),
        idempotency_key,
    })
}

fn parse_duration(value: Option<&str>) -> Result<Option<Duration>, ()> {
    match value {
        None => Ok(None),
        Some(raw) => daimyo_types::crd::Duration::parse(raw)
            .map(|d| Some(Duration::from_secs(d.as_secs())))
            .map_err(|_| ()),
    }
}

fn idempotency_key(headers: &HeaderMap) -> Option<String> {
    headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn last_event_id(headers: &HeaderMap) -> Option<i64> {
    headers
        .get("last-event-id")
        .and_then(|v| v.to_str().ok())
        .and_then(|s| s.trim().parse::<i64>().ok())
}

fn missing_key() -> Problem {
    Problem::new(ProblemKind::InvalidInput)
        .with_detail("the Idempotency-Key header is required")
        .with_extra(
            "errors",
            json!([{ "header": "Idempotency-Key", "message": "is required" }]),
        )
}

fn bad_duration(field: &str) -> Problem {
    Problem::new(ProblemKind::InvalidInput)
        .with_detail(format!("{field} must be a duration such as 15m, 4h or 7d"))
        .with_extra(
            "errors",
            json!([{ "field": field, "message": "expected a duration such as 15m" }]),
        )
}

fn deserialize_double_option<'de, T, D>(deserializer: D) -> Result<Option<Option<T>>, D::Error>
where
    T: Deserialize<'de>,
    D: Deserializer<'de>,
{
    Deserialize::deserialize(deserializer).map(Some)
}

/// Converts [`SwarmView`] into [`SwarmDoc`].
pub fn swarm_doc(view: &SwarmView) -> SwarmDoc {
    SwarmDoc {
        id: view.id.clone(),
        org: view.org.clone(),
        project: view.project.clone(),
        owner: view.owner.clone(),
        state: view.state,
        rank: view.rank.clone(),
        sandbox: view.sandbox.clone(),
        ttl: view.ttl,
        expires_at: view.expires_at,
        budget_usd: view.budget_usd,
        member_turn_budget_usd: view.member_turn_budget_usd,
        settled_spend_usd: view.settled_spend_usd,
        reserved_spend_usd: view.reserved_spend_usd,
        max_hops: view.max_hops,
        max_members: view.max_members,
        max_concurrent_sessions: view.max_concurrent_sessions,
        approvers: view.approvers.clone(),
        metadata: view.metadata.clone(),
        seq: view.seq,
        created_at: view.created_at,
        updated_at: view.updated_at,
        ended_at: view.ended_at,
        key: view.key.clone(),
        accounting: view.accounting.clone(),
        origin_workflow_run_id: view.origin_workflow_run_id.clone(),
        owner_run_id: view.owner_run_id.clone(),
        on_parent_close: view.on_parent_close,
        members: view.members.iter().map(member_doc).collect(),
    }
}

/// Converts [`SwarmMemberView`] into [`SwarmMemberDoc`].
pub fn member_doc(view: &SwarmMemberView) -> SwarmMemberDoc {
    SwarmMemberDoc {
        alias: view.alias.clone(),
        session_id: view.session_id.clone(),
        agent: view.agent.clone(),
        operation: view.operation.clone(),
        revision: view.revision.clone(),
        state: view.state,
        reply_to: view.reply_to.clone(),
        turn_budget_usd: view.turn_budget_usd,
        created_at: view.created_at,
        ended_at: view.ended_at,
    }
}

/// Converts [`SwarmEventView`] into [`SwarmEventDoc`].
pub fn event_doc(view: &SwarmEventView) -> SwarmEventDoc {
    SwarmEventDoc {
        swarm_id: view.swarm_id.clone(),
        seq: view.seq,
        kind: view.kind,
        actor: view.actor.clone(),
        author_kind: view.author_kind,
        author_principal: view.author_principal.clone(),
        payload: view.payload.clone(),
        created_at: view.created_at,
    }
}

fn delivery_doc(view: &SwarmDeliveryView) -> SwarmDeliveryDoc {
    SwarmDeliveryDoc {
        alias: view.alias.clone(),
        session_id: view.session_id.clone(),
        status: view.status.clone(),
        delivery_id: view.delivery_id.clone(),
        hop: view.hop,
    }
}

/// Converts [`SwarmMessageResult`] into [`SwarmMessageDoc`].
pub fn message_doc(view: &SwarmMessageResult) -> SwarmMessageDoc {
    SwarmMessageDoc {
        seq: view.seq,
        event: event_doc(&view.event),
        deliveries: view.deliveries.iter().map(delivery_doc).collect(),
    }
}

/// Converts [`SwarmItemView`] into [`SwarmItemDoc`].
pub fn item_doc(view: &SwarmItemView) -> SwarmItemDoc {
    SwarmItemDoc {
        id: view.id.clone(),
        swarm_id: view.swarm_id.clone(),
        title: view.title.clone(),
        description: view.description.clone(),
        status: view.status,
        assignee: view.assignee.clone(),
        lease_expires_at: view.lease_expires_at,
        created_by: view.created_by.clone(),
        blocked_by: view.blocked_by.clone(),
        dependency_state: view.dependency_state.clone(),
        unsatisfied_by: view.unsatisfied_by.clone(),
        wake_on_unblock: view.wake_on_unblock,
        result: view.result.clone(),
        metadata: view.metadata.clone(),
        version: view.version,
        created_at: view.created_at,
        updated_at: view.updated_at,
        accepted_by: view.accepted_by.clone(),
        accepted_at: view.accepted_at,
        key: view.key.clone(),
        group: view.group.clone(),
    }
}

fn swarm_id_or_404(id: String) -> Result<SwarmId, Response> {
    id.parse::<SwarmId>()
        .map_err(|_| crate::problem_response(not_found("swarm", id)))
}

/// Machine attachment and bootstrap body. Generate the graph from the
/// same type as the Agent CRD so actions and their options stay in sync.
#[derive(utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct SwarmMachineDoc {
    #[schema(schema_with=machine_schema)]
    machine: Value,
    roles: Option<Value>,
    input: Option<Value>,
    grants_from: Option<String>,
}

fn machine_schema() -> utoipa::openapi::schema::Schema {
    inline_schema::<daimyo_types::machine::MachineDef>()
}

pub(super) fn inline_schema<T: schemars::JsonSchema>() -> utoipa::openapi::schema::Schema {
    let schema = schemars::generate::SchemaSettings::draft2020_12()
        .with(|s| s.inline_subschemas = true)
        // Utoipa drops JSON Schema const. Preserve the discriminants of
        // documented variants (including event kinds) as singleton enums.
        .with_transform(schemars::transform::ReplaceConstValue::default())
        .into_generator()
        .into_root_schema_for::<T>();
    serde_json::from_value(schema.to_value()).expect("the generated schema is OpenAPI 3.1")
}

/// `PUT /v1/swarms/{id}/machine`.
///
/// Attaches a collective machine to an open swarm, with optional role
/// pools: `{machine, roles: {<role>: {agent, operation, min, max, scaleOn,
/// idleTtl, idleRetire}}, input}`. The machine sees `members`, `board` and
/// `leases`; every swarm event reaches its inbox. Static validation runs
/// first; a swarm machine may not run turns.
#[utoipa::path(
    put,
    path = "/v1/swarms/{id}/machine",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id")),
    request_body = SwarmMachineDoc,
    responses(
        (status = 200, description = "The machine read model after its start.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The swarm is closed or already runs a machine.", body = crate::dto::ProblemDoc),
        (status = 422, description = "The machine is invalid; `issues` lists why.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn put_swarm_machine(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
    Json(spec): Json<daimyo_engine::swarm::machine::SwarmMachineSpec>,
) -> Response {
    let id = match swarm_id_or_404(id) {
        Ok(id) => id,
        Err(response) => return response,
    };
    match state.swarms().attach_machine(&principal, &id, &spec).await {
        Ok(view) => Json(view).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/swarms/{id}/machine`: the swarm machine's flat read model.
#[utoipa::path(
    get,
    path = "/v1/swarms/{id}/machine",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id")),
    responses(
        (status = 200, description = "The machine read model.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm, or it runs no machine.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_swarm_machine(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
) -> Response {
    let id = match swarm_id_or_404(id) {
        Ok(id) => id,
        Err(response) => return response,
    };
    match state.swarms().machine(&principal, &id).await {
        Ok(view) => Json(view).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// Body of `POST /v1/swarms/{id}/inbox`.
#[derive(Debug, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SwarmInboxRequest {
    /// Roll back a new signal if the machine leaves it pending (HTTP 409).
    #[serde(default)]
    pub strict: bool,
    /// `signal` (the default) or `message`.
    #[serde(default)]
    pub kind: Option<String>,
    /// The signal's name.
    #[serde(default)]
    pub name: Option<String>,
    /// The payload.
    #[serde(default)]
    #[schema(value_type = Object)]
    pub input: Value,
}

/// `POST /v1/swarms/{id}/inbox`: a signal or message to the swarm machine.
#[utoipa::path(
    post,
    path = "/v1/swarms/{id}/inbox",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id")),
    request_body = SwarmInboxRequest,
    responses(
        (status = 200, description = "The inbox item, settled or pending.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm, or it runs no machine.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid input or a missing Idempotency-Key.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn post_swarm_inbox(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
    headers: HeaderMap,
    Json(body): Json<SwarmInboxRequest>,
) -> Response {
    let id = match swarm_id_or_404(id) {
        Ok(id) => id,
        Err(response) => return response,
    };
    let Some(key) = headers
        .get("idempotency-key")
        .and_then(|v| v.to_str().ok())
        .map(str::trim)
        .filter(|v| !v.is_empty())
    else {
        return crate::problem_response(
            Problem::new(ProblemKind::InvalidInput).with_detail("Idempotency-Key is required"),
        );
    };
    let item = daimyo_engine::machine_host::DeliverItem {
        kind: body.kind.unwrap_or_else(|| "signal".to_owned()),
        name: body.name,
        input: body.input,
        idempotency_key: key.to_owned(),
    };
    match state
        .swarms()
        .deliver_with_policy(&principal, &id, &item, body.strict)
        .await
    {
        Ok(delivered) => Json(json!({
            "item": delivered.item,
            "duplicate": delivered.duplicate,
        }))
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// Live board projections in the flat view. Other diagnostics are additive.
#[derive(utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct SwarmFlatViewDoc {
    swarm: SwarmDoc,
    #[schema(schema_with=brief_schema)]
    board: Value,
    #[schema(schema_with=groups_schema)]
    board_groups: Value,
}

fn brief_schema() -> utoipa::openapi::schema::Schema {
    inline_schema::<Vec<daimyo_types::swarm::BoardBrief>>()
}

fn groups_schema() -> utoipa::openapi::schema::Schema {
    inline_schema::<std::collections::BTreeMap<String, daimyo_types::swarm::BoardGroup>>()
}

/// `GET /v1/swarms/{id}/view`: the swarm on one screen.
///
/// The swarm, its machine, members with their session and machine state,
/// board items, leases in the swarm's scope and any circular waits.
#[utoipa::path(
    get,
    path = "/v1/swarms/{id}/view",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id")),
    responses(
        (status = 200, description = "The flat swarm view.", body = SwarmFlatViewDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_swarm_view(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
) -> Response {
    let id = match swarm_id_or_404(id) {
        Ok(id) => id,
        Err(response) => return response,
    };
    match state.swarms().flat_view(&principal, &id).await {
        Ok(view) => Json(view).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// Body of `PUT /v1/swarms/{id}/workflow-members/{alias}`.
#[derive(Clone, Debug, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkflowMemberRequest {
    /// A workflow in the swarm's project.
    pub workflow: String,
    /// What the swarm closing does to the member's running runs: `abandon`
    /// (default: they finish and settle their items) or `cancel`. An
    /// explicit item cancel cancels its run either way.
    #[serde(default)]
    #[schema(value_type = Option<String>)]
    pub on_parent_close: Option<daimyo_types::crd::ClosePolicy>,
}

/// `PUT /v1/swarms/{id}/workflow-members/{alias}`: a workflow member.
///
/// Board items assigned to `alias` start one run of the workflow each, as
/// the caller, with `{item, input}` as the run input; the run's end settles
/// the item (`succeeded` → done with its output, `failed`/`timed_out` →
/// failed, `canceled` → canceled). Canceling the item cancels the run.
#[utoipa::path(
    put,
    path = "/v1/swarms/{id}/workflow-members/{alias}",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id"),
           ("alias" = String, Path, description = "Member alias")),
    request_body = WorkflowMemberRequest,
    responses(
        (status = 200, description = "The workflow member.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm or workflow.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The alias is taken or the swarm is closed.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn put_workflow_member(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path((id, alias)): Path<(String, String)>,
    Json(body): Json<WorkflowMemberRequest>,
) -> Response {
    let id = match swarm_id_or_404(id) {
        Ok(id) => id,
        Err(response) => return response,
    };
    match state
        .swarms()
        .add_workflow_member(
            &principal,
            &id,
            &alias,
            &body.workflow,
            body.on_parent_close.unwrap_or_default(),
        )
        .await
    {
        Ok(member) => Json(member).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `DELETE /v1/swarms/{id}/workflow-members/{alias}`.
#[utoipa::path(
    delete,
    path = "/v1/swarms/{id}/workflow-members/{alias}",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id"),
           ("alias" = String, Path, description = "Member alias")),
    responses(
        (status = 204, description = "Removed; its waiting items failed `member_unavailable`."),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm or member.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn delete_workflow_member(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path((id, alias)): Path<(String, String)>,
) -> Response {
    let id = match swarm_id_or_404(id) {
        Ok(id) => id,
        Err(response) => return response,
    };
    match state
        .swarms()
        .remove_workflow_member(&principal, &id, &alias)
        .await
    {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// Body of `PUT /v1/swarms/{id}/sandboxes/{name}`.
#[derive(Debug, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SwarmSandboxRequest {
    /// A sandbox the caller owns.
    pub sandbox: String,
    /// Member aliases that may use it; `["*"]` for every member.
    pub members: Vec<String>,
}

/// `PUT /v1/swarms/{id}/sandboxes/{name}`: attaches a sandbox.
///
/// The named members use it with their own task identity: exec, file read
/// and write. Only its owner may delete it. Re-putting the same sandbox
/// under the same name changes `members`. Closing the swarm detaches it.
#[utoipa::path(
    put,
    path = "/v1/swarms/{id}/sandboxes/{name}",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id"),
           ("name" = String, Path, description = "Attachment name")),
    request_body = SwarmSandboxRequest,
    responses(
        (status = 200, description = "The attachment.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied, or the caller does not own the sandbox.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm or sandbox.", body = crate::dto::ProblemDoc),
        (status = 409, description = "Already attached elsewhere, or the swarm or sandbox ended.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn put_swarm_sandbox(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path((id, name)): Path<(String, String)>,
    Json(body): Json<SwarmSandboxRequest>,
) -> Response {
    let id = match swarm_id_or_404(id) {
        Ok(id) => id,
        Err(response) => return response,
    };
    match state
        .swarms()
        .attach_sandbox(&principal, &id, &name, &body.sandbox, &body.members)
        .await
    {
        Ok(view) => Json(view).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `DELETE /v1/swarms/{id}/sandboxes/{name}`: detaches a sandbox.
#[utoipa::path(
    delete,
    path = "/v1/swarms/{id}/sandboxes/{name}",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id"),
           ("name" = String, Path, description = "Attachment name")),
    responses(
        (status = 204, description = "Detached; the sandbox itself remains."),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm or attachment.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn delete_swarm_sandbox(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path((id, name)): Path<(String, String)>,
) -> Response {
    let id = match swarm_id_or_404(id) {
        Ok(id) => id,
        Err(response) => return response,
    };
    match state.swarms().detach_sandbox(&principal, &id, &name).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `PUT /v1/swarms/{id}/governance`: hierarchical and rolling governance.
///
/// `{rolling: [{window, usd}], members: {<alias>|role:<name>|*: {budgetUsd,
/// rolling}}, maxConcurrentTurns, maxConcurrentRuns, agents}`. Explicit
/// alias allocations may not sum past the swarm budget. Member turns are
/// refused (`402`/`429`) or clamped to the least headroom.
#[utoipa::path(
    put,
    path = "/v1/swarms/{id}/governance",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id")),
    request_body = Object,
    responses(
        (status = 200, description = "The governance and its usage now.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid governance.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn put_swarm_governance(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
    Json(spec): Json<daimyo_engine::swarm::governance::Governance>,
) -> Response {
    let id = match swarm_id_or_404(id) {
        Ok(id) => id,
        Err(response) => return response,
    };
    match state.swarms().put_governance(&principal, &id, &spec).await {
        Ok(view) => Json(view).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/swarms/{id}/governance`: the governance and its usage.
#[utoipa::path(
    get,
    path = "/v1/swarms/{id}/governance",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id")),
    responses(
        (status = 200, description = "The governance and its usage now.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_swarm_governance(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
) -> Response {
    let id = match swarm_id_or_404(id) {
        Ok(id) => id,
        Err(response) => return response,
    };
    match state.swarms().governance(&principal, &id).await {
        Ok(view) => Json(view).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// Body of `PUT /v1/swarms/{id}/persistence`.
#[derive(Debug, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SwarmPersistenceRequest {
    /// Whether the swarm is persistent.
    pub persistent: bool,
}

/// `PUT /v1/swarms/{id}/persistence`: an indefinitely addressable team.
///
/// A persistent swarm has no time expiry; members sleep cold and a member
/// whose session ends is renewed under the same alias. It needs a budget.
#[utoipa::path(
    put,
    path = "/v1/swarms/{id}/persistence",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id")),
    request_body = SwarmPersistenceRequest,
    responses(
        (status = 200, description = "The new setting.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The swarm is closed.", body = crate::dto::ProblemDoc),
        (status = 422, description = "The swarm has no budget.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn put_swarm_persistence(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
    Json(body): Json<SwarmPersistenceRequest>,
) -> Response {
    let id = match swarm_id_or_404(id) {
        Ok(id) => id,
        Err(response) => return response,
    };
    match state
        .swarms()
        .set_persistent(&principal, &id, body.persistent)
        .await
    {
        Ok(view) => Json(view).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// Body of `PUT /v1/swarms/{id}/roles`.
#[derive(Debug, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SwarmRolesRequest {
    /// Role pools by name; `{}` removes them (recruited members stay).
    #[schema(value_type = Object)]
    pub roles: std::collections::BTreeMap<String, daimyo_engine::swarm::machine::RoleSpec>,
}

/// `PUT /v1/swarms/{id}/roles`: elastic role pools on the swarm itself.
///
/// Reconciled like a machine's roles (`min` members, board-by-role
/// dispatch, `scaleOn: board` growth to `max`, idle retirement), with or
/// without a machine, as the caller. Names must not be the machine's.
#[utoipa::path(
    put,
    path = "/v1/swarms/{id}/roles",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id")),
    request_body = SwarmRolesRequest,
    responses(
        (status = 200, description = "The swarm's role pools.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The swarm is closed, or its machine declares a role of the same name.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid roles; `issues` lists why.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn put_swarm_roles(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
    Json(body): Json<SwarmRolesRequest>,
) -> Response {
    let id = match swarm_id_or_404(id) {
        Ok(id) => id,
        Err(response) => return response,
    };
    match state.swarms().put_roles(&principal, &id, &body.roles).await {
        Ok(view) => Json(view).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `PUT /v1/swarms/{id}/triggers/{name}`: the swarm's machine hears
/// matching external events (see the session route of the same name).
#[utoipa::path(
    put,
    path = "/v1/swarms/{id}/triggers/{name}",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id"),
           ("name" = String, Path, description = "Subscription name")),
    request_body = crate::routes::sessions::TriggerSubscriptionRequest,
    responses(
        (status = 200, description = "The subscription.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm, or it runs no active machine.", body = crate::dto::ProblemDoc),
        (status = 409, description = "Too many subscriptions.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid subscription; `issues` lists why.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn put_swarm_trigger(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path((id, name)): Path<(String, String)>,
    Json(body): Json<crate::routes::sessions::TriggerSubscriptionRequest>,
) -> Response {
    let id = match swarm_id_or_404(id) {
        Ok(id) => id,
        Err(response) => return response,
    };
    match state
        .swarms()
        .put_trigger(&principal, &id, &name, &body.into())
        .await
    {
        Ok(sub) => Json(sub).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `DELETE /v1/swarms/{id}/triggers/{name}`.
#[utoipa::path(
    delete,
    path = "/v1/swarms/{id}/triggers/{name}",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id"),
           ("name" = String, Path, description = "Subscription name")),
    responses(
        (status = 204, description = "Removed."),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm, machine or subscription.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn delete_swarm_trigger(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path((id, name)): Path<(String, String)>,
) -> Response {
    let id = match swarm_id_or_404(id) {
        Ok(id) => id,
        Err(response) => return response,
    };
    match state.swarms().delete_trigger(&principal, &id, &name).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/swarms/{id}/machine/continue`: explicit continuation across Machine lifetimes.
#[utoipa::path(
    post,
    path = "/v1/swarms/{id}/machine/continue",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id")),
    request_body = Object,
    responses(
        (status = 201, description = "Continuation created.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm, or it runs no active machine.", body = crate::dto::ProblemDoc),
        (status = 409, description = "Continuation conflict.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid continuation request.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn continue_swarm_machine(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
    Json(body): Json<daimyo_engine::machine_host::continuation::ContinueMachineRequest>,
) -> Response {
    let id = match swarm_id_or_404(id) {
        Ok(id) => id,
        Err(response) => return response,
    };
    match state
        .swarms()
        .continue_machine(&principal, &id, &body)
        .await
    {
        Ok(report) => (StatusCode::CREATED, Json(report)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/swarms/{id}/machine/explain`: the swarm machine's dry run
/// (see the session route of the same name; an `external` probe also
/// reports whether the named trigger subscription takes the event).
#[utoipa::path(
    post,
    path = "/v1/swarms/{id}/machine/explain",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id")),
    request_body = crate::routes::sessions::MachineExplainRequest,
    responses(
        (status = 200, description = "The dry run.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm, or it runs no active machine.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid probe.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn explain_swarm_machine(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
    Json(body): Json<crate::routes::sessions::MachineExplainRequest>,
) -> Response {
    let id = match swarm_id_or_404(id) {
        Ok(id) => id,
        Err(response) => return response,
    };
    let probe = body
        .kind
        .map(|kind| daimyo_engine::machine_host::DeliverItem {
            kind,
            name: body.name,
            input: body.input,
            idempotency_key: String::new(),
        });
    match state
        .swarms()
        .explain_machine(&principal, &id, probe.as_ref())
        .await
    {
        Ok(report) => Json(report).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `PUT /v1/swarms/{id}/sandbox`: native shell and file tools for the
/// members of some roles (roadmap #17).
///
/// Each member of a named role gets its own container of one pod of the
/// swarm-shared sandbox `class`, bound on its first call and reset when it
/// closes. Needs `swarm::manage` on the swarm and `sandbox::create` on the
/// class; the pod is created as the caller, lazily.
#[utoipa::path(
    put,
    path = "/v1/swarms/{id}/sandbox",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id")),
    request_body(content = Object, description = "`{class, roles: [..]}`"),
    responses(
        (status = 200, description = "The swarm's sandbox.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm or class.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The swarm is closed, or the class is not ready.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid sandbox, or a class that is not swarm-shared.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn put_swarm_sandbox_declaration(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
    Json(body): Json<daimyo_types::swarm::SwarmSandboxSpec>,
) -> Response {
    let id = match swarm_id_or_404(id) {
        Ok(id) => id,
        Err(response) => return response,
    };
    match state
        .swarms()
        .put_sandbox_declaration(&principal, &id, &body)
        .await
    {
        Ok(view) => Json(view).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/swarms/{id}/sandbox`: the declaration, the pod and its slots.
#[utoipa::path(
    get,
    path = "/v1/swarms/{id}/sandbox",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id")),
    responses(
        (status = 200, description = "`{swarm, sandbox, pod?, slots?, rescues?}`.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_swarm_sandbox_declaration(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
) -> Response {
    let id = match swarm_id_or_404(id) {
        Ok(id) => id,
        Err(response) => return response,
    };
    match state
        .swarms()
        .get_sandbox_declaration(&principal, &id)
        .await
    {
        Ok(view) => Json(view).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `DELETE /v1/swarms/{id}/sandbox`: removes the declaration; the pod goes with
/// the next sweep.
#[utoipa::path(
    delete,
    path = "/v1/swarms/{id}/sandbox",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id")),
    responses(
        (status = 200, description = "`{swarm, sandbox: null}`.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn delete_swarm_sandbox_declaration(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
) -> Response {
    let id = match swarm_id_or_404(id) {
        Ok(id) => id,
        Err(response) => return response,
    };
    match state
        .swarms()
        .delete_sandbox_declaration(&principal, &id)
        .await
    {
        Ok(view) => Json(view).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// The member session's own swarm, or a 403 for any other caller or swarm.
fn own_swarm(principal: &daimyo_types::principal::Principal, id: &str) -> Result<(), Response> {
    match principal {
        daimyo_types::principal::Principal::Workload {
            swarm: Some(identity),
            ..
        } if identity.id.as_str() == id => Ok(()),
        _ => Err(crate::problem_response(
            daimyo_types::problem::Problem::new(daimyo_types::problem::ProblemKind::PolicyDenied)
                .with_detail("sandbox calls are made by the swarm's own member sessions"),
        )),
    }
}

/// Validates the runner's sandbox protocol version header (`x-daimyo-sandbox-protocol`).
/// Logs when absent (for backwards compatibility during rolling upgrades) and
/// refuses explicit incompatible versions with `426 Upgrade Required`.
fn check_sandbox_protocol(headers: &axum::http::HeaderMap) -> Result<(), Response> {
    let Some(raw) = headers.get(daimyo_sandbox::SWARM_SANDBOX_PROTOCOL_HEADER) else {
        tracing::warn!(
            expected = daimyo_sandbox::SWARM_SANDBOX_PROTOCOL_VERSION,
            "sandbox request arrived without protocol version header; possible runner image skew"
        );
        return Ok(());
    };
    let parsed = raw.to_str().ok().and_then(|s| s.trim().parse::<u32>().ok());
    if parsed != Some(daimyo_sandbox::SWARM_SANDBOX_PROTOCOL_VERSION) {
        tracing::warn!(
            received = ?raw,
            expected = daimyo_sandbox::SWARM_SANDBOX_PROTOCOL_VERSION,
            "refusing incompatible sandbox protocol version"
        );
        let problem =
            daimyo_types::problem::Problem::new(daimyo_types::problem::ProblemKind::Conflict)
                .with_detail(format!(
                    "sandbox protocol version mismatch: runner sent {:?}, server expects {}",
                    raw.to_str().unwrap_or("<non-utf8>"),
                    daimyo_sandbox::SWARM_SANDBOX_PROTOCOL_VERSION
                ));
        let mut resp = crate::problem_response(problem);
        *resp.status_mut() = axum::http::StatusCode::UPGRADE_REQUIRED;
        return Err(resp);
    }
    Ok(())
}

#[cfg(test)]
mod sandbox_protocol_tests {
    use super::*;

    #[test]
    fn refuses_incompatible_protocol_version_and_accepts_current() {
        let mut bad = axum::http::HeaderMap::new();
        bad.insert(
            daimyo_sandbox::SWARM_SANDBOX_PROTOCOL_HEADER,
            axum::http::HeaderValue::from_static("1"),
        );
        let resp = check_sandbox_protocol(&bad).unwrap_err();
        assert_eq!(resp.status(), axum::http::StatusCode::UPGRADE_REQUIRED);

        let mut ok = axum::http::HeaderMap::new();
        ok.insert(
            daimyo_sandbox::SWARM_SANDBOX_PROTOCOL_HEADER,
            axum::http::HeaderValue::from_str(
                &daimyo_sandbox::SWARM_SANDBOX_PROTOCOL_VERSION.to_string(),
            )
            .unwrap(),
        );
        assert!(check_sandbox_protocol(&ok).is_ok());

        // Absent header logs a warning during rolling rollout without crashing.
        assert!(check_sandbox_protocol(&axum::http::HeaderMap::new()).is_ok());
    }
}

/// `GET /v1/swarms/{id}/sandbox/me`: what the calling member's shell and file
/// tools run against, `enabled: false` when its role has no member container.
#[utoipa::path(
    get,
    path = "/v1/swarms/{id}/sandbox/me",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id")),
    responses(
        (status = 200, description = "`{enabled, protocolVersion, description, commands}`.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Not a member session of this swarm.", body = crate::dto::ProblemDoc),
        (status = 426, description = "Incompatible sandbox protocol version.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_swarm_sandbox_me(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    headers: axum::http::HeaderMap,
    Path(id): Path<String>,
) -> Response {
    if let Err(response) = own_swarm(&principal, &id) {
        return response;
    }
    if let Err(response) = check_sandbox_protocol(&headers) {
        return response;
    }
    match state.sandbox().swarm_sandbox_describe(&principal).await {
        Ok(info) => Json(info).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/swarms/{id}/sandbox/calls`: one shell command or file operation
/// of the calling member, in its own container (bound on first use).
///
/// The body is `{op: exec|read|write|glob|grep|start|readJob|stopJob, ..}`; the reply is
/// `{result: exec|content|written|paths|matches|jobStarted|jobChunk|jobStopped|notFound|tooLarge|conflict|failed, ..}`,
/// byte fields base64.
#[utoipa::path(
    post,
    path = "/v1/swarms/{id}/sandbox/calls",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id")),
    request_body(content = Object, description = "One call"),
    responses(
        (status = 200, description = "The call's result.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Not a member session of this swarm with a member container.", body = crate::dto::ProblemDoc),
        (status = 409, description = "Every container is held, or this member's is being reset; `retry_after` says when to retry.", body = crate::dto::ProblemDoc),
        (status = 426, description = "Incompatible sandbox protocol version.", body = crate::dto::ProblemDoc),
        (status = 503, description = "The pod is starting or unreachable.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn post_swarm_sandbox_call(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    headers: axum::http::HeaderMap,
    Path(id): Path<String>,
    Json(body): Json<daimyo_sandbox::SwarmSandboxRequest>,
) -> Response {
    if let Err(response) = own_swarm(&principal, &id) {
        return response;
    }
    if let Err(response) = check_sandbox_protocol(&headers) {
        return response;
    }
    match state.sandbox().swarm_sandbox_call(&principal, body).await {
        Ok(reply) => Json(reply).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// The query of a sandbox sync.
#[derive(Debug, Default, serde::Deserialize)]
pub struct SandboxSyncQuery {
    /// The member's turn is over.
    #[serde(default)]
    park: bool,
}

/// `POST /v1/swarms/{id}/sandbox/sync`: a sync point of the calling member's
/// container. What changed in its writable workspace mounts there is committed
/// as their next versions; `{committed: n}`. `park=true` says the member's turn
/// is over, so that its container may be given to a member who waits.
#[utoipa::path(
    post,
    path = "/v1/swarms/{id}/sandbox/sync",
    tag = "swarms",
    params(
        ("id" = String, Path, description = "Swarm id"),
        ("park" = Option<bool>, Query, description = "The member's turn is over."),
    ),
    responses(
        (status = 200, description = "`{committed}`: how many mounts got a new version.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Not a member session of this swarm.", body = crate::dto::ProblemDoc),
        (status = 409, description = "Member workspace is being prepared or released.", body = crate::dto::ProblemDoc),
        (status = 503, description = "Storage or the pod is unreachable.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn post_swarm_sandbox_sync(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
    Query(query): Query<SandboxSyncQuery>,
) -> Response {
    if let Err(response) = own_swarm(&principal, &id) {
        return response;
    }
    match state
        .sandbox()
        .swarm_sandbox_sync(&principal, query.park)
        .await
    {
        Ok(committed) => Json(serde_json::json!({ "committed": committed })).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/swarms/{id}/sandbox/tunnel`: streams a `daimyo-sidecar tunnel`
/// exec inside the swarm pod's `tunnel` container for the lifetime of the
/// HTTP response. Closing the connection closes the tunnel cleanly.
#[utoipa::path(
    post,
    path = "/v1/swarms/{id}/sandbox/tunnel",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id")),
    request_body(content = Object, description = "Tunnel grant start payload"),
    responses(
        (status = 200, description = "Heartbeat stream keeping the tunnel alive."),
        (status = 400, description = "Invalid tunnel request.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Not a member session of this swarm with a member container.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The swarm pod is not ready yet.", body = crate::dto::ProblemDoc),
        (status = 503, description = "The pod predates the tunnel container or is unreachable.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn post_swarm_sandbox_tunnel(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<String>,
    Json(body): Json<daimyo_sandbox::SwarmTunnelRequest>,
) -> Response {
    if let Err(response) = own_swarm(&principal, &id) {
        return response;
    }
    match state.sandbox().swarm_sandbox_tunnel(&principal, body).await {
        Ok(stream) => (
            [(
                axum::http::header::CONTENT_TYPE,
                "text/plain; charset=utf-8",
            )],
            axum::body::Body::from_stream(stream),
        )
            .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// Inspect or recover the swarm controller.
///
/// Select an action from history, checkpoint, simulate, replay, restore, reconcile, drain, recover, upgrade. Drain immediately stops dispatch.
/// Recover accepts machine, state, data, evidence and optional redeliver (event ids).
/// Machine views expose supervision with fault, deadlines, operations and recent alerts.
/// Omit the token to preview a change. Reconciliation requires evidence.
#[utoipa::path(
    post,
    path = "/v1/swarms/{id}/machine/execution",
    tag = "swarms",
    params(("id" = String, Path, description = "Swarm id")),
    request_body = Object,
    responses(
        (status = 200, description = "Execution report or preview.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "Unknown host, controller or checkpoint.", body = crate::dto::ProblemDoc),
        (status = 409, description = "Incompatible state or stale preview.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid command.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn swarm_execution(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<SwarmId>,
    Json(request): Json<daimyo_engine::machine_host::history::Request>,
) -> Response {
    match state.swarms().execution(&principal, &id, request).await {
        Ok(report) => Json(report).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}
