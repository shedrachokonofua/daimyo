//! Session routes: create, list, read, message, stream, close, upgrade and warm (§14.1).

use std::sync::Arc;
use std::time::Duration;

use axum::extract::State;
use axum::http::{HeaderMap, StatusCode};
use axum::response::{IntoResponse, Response};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, SessionId};
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::session::{SessionClosedPolicy, SessionState};
use serde_json::json;

/// How often a caught-up session stream re-reads the log when no wake
/// arrived (§11a.6).
///
/// The wake is the prompt path. This only covers a notification missed while
/// the replica's one listener was reconnecting, so it is far slower than the
/// old one-second poll and an idle stream costs one read per interval.
pub const LOG_BACKSTOP: Duration = Duration::from_secs(30);

use crate::dto::{Page, TaskView as TaskDoc};
use crate::extract::{Bytes, Json, Path, Query};
use crate::state::{ApiState, not_found};
use daimyo_engine::session::{
    CreateSession, CreateSessionAlarm, ImportSession, ImportSessions, ImportTurn, ListSessions,
    SendMessage, SessionAlarmView, SessionView,
};

/// Path parameters of the session-creation route.
#[derive(serde::Deserialize, utoipa::IntoParams)]
#[serde(rename_all = "camelCase")]
pub struct SessionPath {
    /// Organization the session belongs to.
    #[param(value_type = String)]
    pub org: OrgName,
    /// Project the agent belongs to.
    #[param(value_type = String)]
    pub project: ProjectName,
    /// Agent the session converses with.
    #[param(value_type = String)]
    pub agent: AgentName,
}

/// The body of `POST …/sessions` (§14.1).
#[derive(Clone, Debug, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreateSessionRequest {
    /// The operation every turn invokes.
    #[schema(value_type = String)]
    pub operation: OperationName,
    /// Endpoint to resolve the revision from; `stable` when absent.
    #[serde(default)]
    pub endpoint: Option<String>,
    /// Idle time after which a hot session goes cold, e.g. `10m`.
    #[serde(default)]
    pub idle_ttl: Option<String>,
    /// How long the session may live, e.g. `7d`.
    #[serde(default)]
    pub max_lifetime: Option<String>,
    /// The first turn's input, when the caller sends one with the creation.
    #[serde(default)]
    #[schema(value_type = Option<Object>)]
    pub message: Option<serde_json::Value>,
    /// File inputs staged into `/workspace/inputs` for the initial `message` (§8.6).
    /// Rejected with 422 when non-empty without an initial `message`.
    #[serde(default)]
    #[schema(value_type = Array<Object>)]
    pub files: Vec<daimyo_types::files::FileInput>,
    /// Grade the first turn's result against a rubric (§6.4).
    #[serde(default)]
    #[schema(value_type = Option<Object>)]
    pub outcome: Option<daimyo_types::outcome::OutcomeRequest>,
    /// The memory stores to attach (SPEC-0004), added to the ones the agent's
    /// spec lists: each entry a store name, or `{store, access, instructions}`.
    /// A store must exist and be the caller's to attach.
    #[serde(default)]
    #[schema(value_type = Vec<Object>)]
    pub memory: Vec<daimyo_types::memory::MemoryAttachment>,
    /// Optional stable lookup key scoped to `(org, project, agent, owner)` (SPEC-0005 Stage 2).
    /// Creating with an active key reuses that session (and queues `message` if supplied).
    #[serde(default)]
    pub key: Option<String>,
    /// Behavior when `key` matches a previously closed session (`recreate` default, `drop`, or `reject`).
    #[serde(default)]
    #[schema(value_type = Option<String>)]
    pub on_closed: Option<SessionClosedPolicy>,
    /// Optional expected revision id; returns `409 revision_changed` on drift (§8.6).
    #[serde(default)]
    #[schema(value_type = Option<String>)]
    pub expected_revision: Option<daimyo_types::ids::RevisionId>,
    /// Optional narrow-only grant subset retained from the pinned revision (§8.6).
    #[serde(default)]
    #[schema(value_type = Option<Vec<Object>>)]
    pub grant_scope: Option<Vec<daimyo_types::crd::GrantSpec>>,
    /// Optional accounting binding fixed for the session's lifetime (§8.3).
    #[serde(default)]
    #[schema(value_type = Option<Object>)]
    pub accounting: Option<daimyo_types::budget::AccountingBinding>,
}
/// Query of `GET /v1/sessions/{id}/jobs/{job_id}/output`.
#[derive(Clone, Debug, Default, serde::Deserialize, utoipa::IntoParams, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
#[into_params(parameter_in = Query)]
pub struct JobOutputQuery {
    /// Byte cursor already consumed by the caller.
    #[serde(default)]
    pub cursor: Option<u64>,
    /// Maximum bytes to return, capped by the engine.
    #[serde(default)]
    pub limit: Option<u32>,
}

/// The body of `POST /v1/sessions/{id}/messages` (§14.1).
#[derive(Clone, Debug, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SendMessageRequest {
    /// The turn's input.
    #[schema(value_type = Object)]
    pub input: serde_json::Value,
    /// Cancels the running turn and runs this message next (§11a.3).
    #[serde(default)]
    pub interrupt: bool,
    /// Whether to steer a running turn instead of queueing a new one (§14.1).
    /// Omitted or `true` steers when the runtime supports it; `false` always queues.
    /// `true` together with `interrupt: true` is rejected with 422.
    #[serde(default)]
    pub steer: Option<bool>,
    /// Objects copied into `/workspace/inputs` before the turn's agent runs
    /// (§11c.2): at most 32 entries. Each must name a key or prefix the caller
    /// may read; an unreadable or missing object refuses the message.
    #[serde(default)]
    #[schema(value_type = Array<Object>)]
    pub files: Vec<daimyo_types::files::FileInput>,
    /// Grade this turn's result against a rubric (§6.4).
    #[serde(default)]
    #[schema(value_type = Option<Object>)]
    pub outcome: Option<daimyo_types::outcome::OutcomeRequest>,
    /// Optional model override for this turn (harness agents only).
    #[serde(default)]
    pub model: Option<String>,
    /// Optional reasoning effort override for this turn (supported harnesses only).
    #[serde(default)]
    pub reasoning_effort: Option<String>,
    /// Optional narrow-only grant subset retained from the session's ceiling (§8.6).
    #[serde(default)]
    #[schema(value_type = Option<Vec<Object>>)]
    pub grant_scope: Option<Vec<daimyo_types::crd::GrantSpec>>,
    /// Optional per-turn accounting binding (must match session budget/label if set, §8.3).
    #[serde(default)]
    #[schema(value_type = Option<Object>)]
    pub accounting: Option<daimyo_types::budget::AccountingBinding>,
    /// Optional caller dispatch assignment UUID for this turn (§8.3).
    #[serde(default)]
    pub assignment: Option<String>,
}

/// Metadata returned when a message was admitted as an in-turn steer rather
/// than queued as a new turn (§14.1).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SteerDoc {
    /// Stable identifier of the steered message, matching session steer events.
    pub message_id: String,
    /// The running turn this steer targets.
    pub target_turn: u32,
}

/// One turn as the messages route returns it: the session, the turn's task and
/// the turn number (§14.1).
#[derive(Clone, Debug, PartialEq, serde::Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct TurnDoc {
    /// The session after the message was queued.
    pub session: SessionDoc,
    /// The task the turn is.
    pub task: TaskDoc,
    /// This turn's number.
    pub turn: u32,
    /// Present when this send was admitted as an in-turn steer rather than a new turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub steer: Option<SteerDoc>,
}

/// One session as the API returns it (§11a.1).
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionDoc {
    /// Session id.
    #[schema(value_type = String)]
    pub id: SessionId,
    /// Owning organization.
    #[schema(value_type = String)]
    pub org: OrgName,
    /// Project the agent belongs to.
    #[schema(value_type = String)]
    pub project: ProjectName,
    /// Agent the session converses with.
    #[schema(value_type = String)]
    pub agent: AgentName,
    /// The operation every turn invokes.
    #[schema(value_type = String)]
    pub operation: OperationName,
    /// Revision the session pinned.
    #[schema(value_type = String)]
    pub revision: daimyo_types::ids::RevisionId,
    /// `sub` of the owning principal.
    pub owner: String,
    /// Current state.
    #[schema(value_type = String)]
    pub state: SessionState,
    /// Seconds a hot session survives with no turn before going cold.
    pub idle_ttl: i64,
    /// Seconds the session may live overall.
    pub max_lifetime: i64,
    /// When the session must be closed by.
    #[schema(value_type = String, format = DateTime)]
    pub expires_at: chrono::DateTime<chrono::Utc>,
    /// S3 key of the latest saved workspace, once snapshotted.
    pub workspace_ref: Option<String>,
    /// The agent's last checkpoint event payload, once it emitted one.
    #[schema(value_type = Option<Object>)]
    pub checkpoint: Option<serde_json::Value>,
    /// The next turn number the session will hand out.
    pub next_turn: i32,
    /// When the session was created.
    #[schema(value_type = String, format = DateTime)]
    pub created_at: chrono::DateTime<chrono::Utc>,
    /// When the session row was last written.
    #[schema(value_type = String, format = DateTime)]
    pub updated_at: chrono::DateTime<chrono::Utc>,
    /// When the session reached `closed`.
    #[schema(value_type = Option<String>, format = DateTime)]
    pub ended_at: Option<chrono::DateTime<chrono::Utc>>,
    /// The session this one was forked from (§11a.7); absent for an original.
    #[schema(value_type = Option<String>)]
    pub forked_from: Option<SessionId>,
    /// The parent turn the fork's context ends at (§11a.7).
    pub forked_at_turn: Option<u32>,
    /// Whether this revision can run background jobs, and which kinds (§11a.9).
    pub background_jobs: crate::dto::BackgroundJobCapabilityDoc,
    /// Whether this session's runtime can deliver in-turn steers (§14.1).
    pub steer: crate::dto::SteerCapabilityDoc,
    /// Live agent and command jobs, independent of the foreground turn.
    pub job_counts: crate::dto::JobCountsDoc,
    /// Owning runtime swarm id when this session is a swarm member (SPEC-0005).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>)]
    pub swarm_id: Option<daimyo_types::ids::SwarmId>,
    /// Member alias inside `swarm_id`, when this session is a swarm member.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swarm_alias: Option<String>,
    /// Optional stable lookup key scoped to `(org, project, agent, owner)` (SPEC-0005 Stage 2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// Canonical SHA-256 hex digest of the effective grants admitted for this session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_grant_digest: Option<String>,
    /// Grant epoch bound to this session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grant_epoch: Option<i64>,
    /// Accounting binding fixed for this session's lifetime, when present (§8.3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Object>)]
    pub accounting: Option<daimyo_types::budget::AccountingBinding>,
}

/// State filter accepted by `GET /v1/sessions` (`open` matches `hot` or `cold`).
#[derive(Clone, Copy, Debug, PartialEq, Eq, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum SessionStateFilter {
    /// Hot sessions.
    Hot,
    /// Cold sessions.
    Cold,
    /// Closed sessions.
    Closed,
    /// Non-closed (`hot` or `cold`) sessions.
    Open,
}

/// Request body of `POST /v1/sessions/{id}/alarms` (SPEC-0005 Stage 2).
#[derive(Clone, Debug, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreateSessionAlarmRequest {
    /// Optional stable alarm name; replaces any open alarm with the same name.
    #[serde(default)]
    pub name: Option<String>,
    /// Seconds from now until the alarm fires (5..=2592000; mutually exclusive with `fireAt`).
    #[serde(default)]
    pub delay_seconds: Option<u64>,
    /// Absolute UTC RFC3339 timestamp when the alarm fires (mutually exclusive with `delaySeconds`).
    #[serde(default)]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub fire_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Message delivered back to the session when the alarm fires (<= 4 KiB).
    pub message: String,
    /// Optional opaque structured JSON payload echoed in the alarm delivery (<= 8 KiB).
    #[serde(default)]
    #[schema(value_type = Option<Object>)]
    pub payload: Option<serde_json::Value>,
}

/// One open durable `session_alarm` timer as returned by the API (SPEC-0005 Stage 2).
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionAlarmDoc {
    /// Alarm (timer) id.
    pub id: String,
    /// Session id the alarm will wake.
    #[schema(value_type = String)]
    pub session_id: SessionId,
    /// When the alarm will fire.
    #[schema(value_type = String, format = DateTime)]
    pub due_at: chrono::DateTime<chrono::Utc>,
    /// Message delivered when the alarm fires.
    pub message: String,
    /// Optional opaque structured payload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Object>)]
    pub payload: Option<serde_json::Value>,
    /// When the alarm was scheduled.
    #[schema(value_type = String, format = DateTime)]
    pub created_at: chrono::DateTime<chrono::Utc>,
}

/// Response of `GET /v1/sessions/{id}/alarms`.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SessionAlarmListDoc {
    /// Open alarms for the session, soonest first.
    pub items: Vec<SessionAlarmDoc>,
}

/// Query parameters of `GET /v1/sessions`.
#[derive(Clone, Debug, Default, serde::Deserialize, utoipa::IntoParams)]
#[serde(rename_all = "camelCase")]
#[into_params(parameter_in = Query)]
pub struct ListSessionsQuery {
    /// Restrict to one organization.
    #[serde(default)]
    #[param(value_type = Option<String>)]
    pub org: Option<OrgName>,
    /// Restrict to one agent.
    #[serde(default)]
    #[param(value_type = Option<String>)]
    pub agent: Option<AgentName>,
    /// Restrict to one state (`hot`, `cold`, `closed`, or `open` for `hot` + `cold`).
    #[serde(default)]
    #[param(value_type = Option<String>)]
    pub state: Option<SessionStateFilter>,
    /// Restrict to sessions forked from this one (§11a.7).
    #[serde(default)]
    #[param(value_type = Option<String>)]
    pub forked_from: Option<SessionId>,
    /// Restrict to member sessions of this runtime swarm (SPEC-0005).
    #[serde(default)]
    #[param(value_type = Option<String>)]
    pub swarm: Option<daimyo_types::ids::SwarmId>,
    /// Restrict to sessions with this lookup key (SPEC-0005 Stage 2).
    #[serde(default)]
    pub key: Option<String>,
    /// Restrict to sessions with these comma-separated ids (at most 200).
    #[serde(default)]
    pub id: Option<String>,
    /// Maximum number of sessions; defaults to 50, capped at 200.
    #[serde(default)]
    pub limit: Option<u32>,
    /// Keyset cursor returned by the previous page.
    #[serde(default)]
    pub cursor: Option<String>,
}

/// `POST /v1/orgs/{org}/projects/{project}/agents/{agent}/sessions`.
///
/// Requires an `Idempotency-Key` header; a repeated key returns the session
/// the first call created (§11a.3).
#[utoipa::path(
    post,
    path = "/v1/orgs/{org}/projects/{project}/agents/{agent}/sessions",
    tag = "sessions",
    params(SessionPath),
    request_body = CreateSessionRequest,
    responses(
        (status = 200, description = "The session, new or already created.", body = SessionDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid input.", body = crate::dto::ProblemDoc),
        (status = 429, description = "The hot-session quota is exhausted.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn create_session(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<SessionPath>,
    headers: HeaderMap,
    Json(body): Json<CreateSessionRequest>,
) -> Response {
    let Some(key) = idempotency_key(&headers) else {
        return crate::problem_response(missing_key());
    };
    let Some(idle_ttl) = parse_duration(body.idle_ttl.as_deref(), "idleTtl") else {
        return crate::problem_response(bad_duration("idleTtl"));
    };
    let Some(max_lifetime) = parse_duration(body.max_lifetime.as_deref(), "maxLifetime") else {
        return crate::problem_response(bad_duration("maxLifetime"));
    };
    let outcome =
        match crate::outcome::resolve_for(&state, &path.org, &path.project, body.outcome.as_ref())
            .await
        {
            Ok(outcome) => outcome,
            Err(problem) => return crate::problem_response(problem),
        };
    let request = CreateSession {
        memory: body.memory,
        org: path.org,
        project: path.project,
        agent: path.agent,
        operation: body.operation,
        endpoint: body.endpoint,
        idle_ttl,
        max_lifetime,
        message: body.message,
        files: body.files,
        idempotency_key: key,
        trigger: daimyo_types::task::TriggerKind::Api,
        outcome,
        key: body.key,
        on_closed: body.on_closed.unwrap_or(SessionClosedPolicy::Recreate),
        expected_revision: body.expected_revision,
        grant_scope: body.grant_scope,
        accounting: body.accounting,
    };
    match state.sessions().create(&principal, &request).await {
        Ok(session) => (StatusCode::OK, Json(session_doc(&session))).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// The body of `POST …/sessions:import` (§11a.2).
#[derive(Clone, Debug, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ImportSessionsRequest {
    /// The operation each turn is recorded under.
    #[schema(value_type = String)]
    pub operation: OperationName,
    /// The past conversations: at most 200.
    pub sessions: Vec<ImportSessionDoc>,
    /// The memory stores every imported session held (SPEC-0004): each a
    /// store name, or `{store, access, instructions}`. A store's dreams and
    /// recall then read these conversations.
    #[serde(default)]
    #[schema(value_type = Vec<Object>)]
    pub memory: Vec<daimyo_types::memory::MemoryAttachment>,
}

/// One past conversation of an import.
#[derive(Clone, Debug, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ImportSessionDoc {
    /// When the conversation started.
    pub created_at: chrono::DateTime<chrono::Utc>,
    /// When it ended; the last turn's `at` when absent.
    #[serde(default)]
    pub ended_at: Option<chrono::DateTime<chrono::Utc>>,
    /// Its turns, oldest first: at most 500.
    pub turns: Vec<ImportTurnDoc>,
}

/// One exchange of an imported conversation.
#[derive(Clone, Debug, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ImportTurnDoc {
    /// When it was said: not before the turn or the session start that
    /// precedes it, and not after the session's end.
    pub at: chrono::DateTime<chrono::Utc>,
    /// What the person said.
    #[serde(default)]
    pub prompt: String,
    /// What the agent answered.
    #[serde(default)]
    pub reply: String,
}

/// The answer of `POST …/sessions:import`.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ImportedSessionsDoc {
    /// The sessions created, in request order.
    pub sessions: Vec<ImportedSessionDoc>,
}

/// One session an import created.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ImportedSessionDoc {
    /// The new session's id.
    #[schema(value_type = String)]
    pub id: SessionId,
    /// When the conversation started.
    pub created_at: chrono::DateTime<chrono::Utc>,
    /// How many turns it holds.
    pub turns: usize,
}

/// `POST /v1/orgs/{org}/projects/{project}/agents/{agent}/sessions:import`.
///
/// Files past conversations as closed sessions of the agent, owned by the
/// caller, with the times they had (§11a.2). Nothing runs: each turn is
/// recorded as asked and answered, and archived as a lived turn is, so
/// whatever reads sessions afterwards reads these too. Authorized as creating
/// a session on the agent.
#[utoipa::path(
    post,
    path = "/v1/orgs/{org}/projects/{project}/agents/{agent}/sessions:import",
    tag = "sessions",
    params(SessionPath),
    request_body = ImportSessionsRequest,
    responses(
        (status = 201, description = "The sessions created.", body = ImportedSessionsDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "Unknown agent or operation.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid input.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn import_sessions(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<SessionPath>,
    Json(body): Json<ImportSessionsRequest>,
) -> Response {
    let request = ImportSessions {
        memory: body.memory,
        org: path.org,
        project: path.project,
        agent: path.agent,
        operation: body.operation,
        sessions: body
            .sessions
            .into_iter()
            .map(|session| ImportSession {
                created_at: session.created_at,
                ended_at: session.ended_at,
                turns: session
                    .turns
                    .into_iter()
                    .map(|turn| ImportTurn {
                        at: turn.at,
                        prompt: turn.prompt,
                        reply: turn.reply,
                    })
                    .collect(),
            })
            .collect(),
    };
    match state.sessions().import(&principal, &request).await {
        Ok(sessions) => (
            StatusCode::CREATED,
            Json(ImportedSessionsDoc {
                sessions: sessions
                    .into_iter()
                    .map(|session| ImportedSessionDoc {
                        id: session.id,
                        created_at: session.created_at,
                        turns: session.turns,
                    })
                    .collect(),
            }),
        )
            .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/sessions`.
#[utoipa::path(
    get,
    path = "/v1/sessions",
    tag = "sessions",
    params(ListSessionsQuery),
    responses(
        (status = 200, description = "A page of sessions.", body = Page<SessionDoc>),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid query parameter.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_sessions(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Query(query): Query<ListSessionsQuery>,
) -> Response {
    let ids =
        match crate::routes::tasks::parse_id_filter::<SessionId>(query.id.as_deref(), "session") {
            Ok(ids) => ids,
            Err(problem) => return crate::problem_response(problem),
        };
    let (state_filter, open_only) = match query.state {
        Some(SessionStateFilter::Hot) => (Some(SessionState::Hot), false),
        Some(SessionStateFilter::Cold) => (Some(SessionState::Cold), false),
        Some(SessionStateFilter::Closed) => (Some(SessionState::Closed), false),
        Some(SessionStateFilter::Open) => (None, true),
        None => (None, false),
    };
    let request = ListSessions {
        org: query.org,
        agent: query.agent,
        state: state_filter,
        forked_from: query.forked_from,
        swarm: query.swarm,
        key: query.key,
        open_only,
        ids,
        limit: query.limit.unwrap_or(50).clamp(1, 200),
        cursor: match crate::dto::decode_cursor(query.cursor) {
            Ok(cursor) => cursor,
            Err(problem) => return crate::problem_response(problem),
        },
    };
    match state.sessions().list(&principal, &request).await {
        Ok(page) => Json(Page {
            items: page.items.iter().map(session_doc).collect(),
            next_cursor: crate::dto::encode_cursor(page.next_cursor),
        })
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/sessions/{id}`.
#[utoipa::path(
    get,
    path = "/v1/sessions/{id}",
    tag = "sessions",
    params(("id" = String, Path, description = "Session id")),
    responses(
        (status = 200, description = "The session.", body = SessionDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_session(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(session): Path<SessionId>,
) -> Response {
    match state.sessions().get(&principal, &session).await {
        Ok(view) => Json(session_doc(&view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/sessions/{id}/messages`.
///
/// Sends input to a running Molecule turn when it has no files, outcome or
/// interrupt; otherwise queues the next turn (§14.1). If the running turn
/// ends before delivery, the input runs as the next turn. A repeated
/// `Idempotency-Key` returns the same admission.
#[utoipa::path(
    post,
    path = "/v1/sessions/{id}/messages",
    tag = "sessions",
    params(("id" = String, Path, description = "Session id")),
    request_body = SendMessageRequest,
    responses(
        (status = 200, description = "The turn: the session, its task and the turn number.", body = TurnDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The session is closed.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid input.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn send_message(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(session): Path<SessionId>,
    headers: HeaderMap,
    Json(body): Json<SendMessageRequest>,
) -> Response {
    let Some(key) = idempotency_key(&headers) else {
        return crate::problem_response(missing_key());
    };
    // A turn's outcome covers that turn only (§6.4); its scope is the
    // session's org and project.
    let outcome = match body.outcome.as_ref() {
        None => None,
        Some(request) => {
            let view = match state.sessions().get(&principal, &session).await {
                Ok(view) => view,
                Err(problem) => return crate::problem_response(problem),
            };
            match crate::outcome::resolve_for(&state, &view.org, &view.project, Some(request)).await
            {
                Ok(outcome) => outcome,
                Err(problem) => return crate::problem_response(problem),
            }
        }
    };
    let message = SendMessage {
        input: body.input,
        interrupt: body.interrupt,
        steer: body.steer,
        idempotency_key: key,
        trigger: daimyo_types::task::TriggerKind::Api,
        files: body.files,
        outcome,
        model: body.model,
        reasoning_effort: body.reasoning_effort,
        grant_scope: body.grant_scope,
        accounting: body.accounting,
        assignment: body.assignment,
    };
    match state.sessions().send(&principal, &session, &message).await {
        Ok(turn) => Json(turn_doc(&turn)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/sessions/{id}/events` — the session's CloudEvents as SSE (§14.1).
///
/// The stream spans every turn. `Last-Event-ID` (or the `after` query
/// parameter) resumes the replay; the SSE `id` is the session-wide sequence.
/// Live `delta` frames have no id and are never replayed. Idle connections
/// receive a `ping` comment every 15 seconds.
#[utoipa::path(
    get,
    path = "/v1/sessions/{id}/events",
    tag = "sessions",
    params(("id" = String, Path, description = "Session id"), crate::routes::tasks::AfterQuery),
    responses(
        (status = 200, description = "The session's events as server-sent events.", body = String, content_type = "text/event-stream"),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn session_events(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(session): Path<SessionId>,
    headers: HeaderMap,
    Query(query): Query<crate::routes::tasks::AfterQuery>,
) -> Response {
    session_events_with_ping(
        State(state),
        axum::Extension(principal),
        Path(session),
        headers,
        Query(query),
        Duration::from_secs(15),
        LOG_BACKSTOP,
    )
    .await
}

/// The session stream handler with an injectable keepalive period.
#[doc(hidden)]
pub async fn session_events_with_ping(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(session): Path<SessionId>,
    headers: HeaderMap,
    Query(query): Query<crate::routes::tasks::AfterQuery>,
    ping_period: Duration,
    backstop_period: Duration,
) -> Response {
    let view = match state.sessions().get(&principal, &session).await {
        Ok(view) => view,
        Err(problem) => return crate::problem_response(problem),
    };
    // Live delivery is optional; a disconnected broker must not block replay.
    // Subscribe before replay so finals can suppress deltas queued during it.
    let client = state.nats.client_for_org(&view.org);
    let mut live = match tokio::time::timeout(Duration::from_secs(1), async {
        let live = client
            .subscribe(daimyo_types::events::session_live_subject(
                &view.org, &session,
            ))
            .await
            .map_err(|error| error.to_string())?;
        client.flush().await.map_err(|error| error.to_string())?;
        Ok::<_, String>(live)
    })
    .await
    {
        Ok(Ok(live)) => Some(live),
        Ok(Err(error)) => {
            tracing::warn!(%session, %error, "live subscription unavailable; replaying durable events only");
            None
        }
        Err(_) => {
            tracing::warn!(%session, "live subscription timed out; replaying durable events only");
            None
        }
    };
    let mut after = query
        .after
        .or_else(|| last_event_id(&headers))
        .unwrap_or(0)
        .max(0);
    // Subscribe before the body is built. The stream is only polled once
    // its first byte is read, and a test (or a client) appends the moment the
    // response comes back; the listener has to be up by then.
    let mut wake = daimyo_store::log_wake::LogWake::session(state.store(), session.as_str());
    let frames = async_stream::stream! {
        use futures::StreamExt;
        let mut finalized = std::collections::HashMap::<(u32, u32), std::collections::HashSet<String>>::new();
        // The log grows by wake (§11a.6). This interval only backstops a
        // wake missed while the replica's subscription was reconnecting.
        let mut backstop = tokio::time::interval(backstop_period);
        backstop.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut ping = tokio::time::interval_at(tokio::time::Instant::now() + ping_period, ping_period);
        ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        let mut replay = true;
        loop {
            if replay {
                match daimyo_engine::session::session_log_page(state.store(), &session, after, 500).await {
                    Ok((closed, page)) => {
                        let full = page.len() == 500;
                        for event in page {
                            if let Some((turn, msg, block)) = finalized_block(&event) {
                                finalized.entry((turn, block)).or_default().insert(msg);
                            }
                            after = event.sequence;
                            yield Ok::<_, std::convert::Infallible>(sse_frame(&event));
                        }
                        if full { continue; }
                        if closed { break; }
                        replay = false;
                        backstop.reset();
                        wake.drain();
                    }
                    Err(error) => {
                        tracing::warn!(error = ?error, "session event stream failed");
                        yield Ok(sse_comment("stream error"));
                        break;
                    }
                }
            }
            tokio::select! {
                _ = backstop.tick() => { replay = true; }
                _ = wake.changed() => { replay = true; }
                _ = ping.tick() => { yield Ok(sse_comment("ping")); }
                message = async {
                    match live.as_mut() {
                        Some(live) => live.next().await,
                        None => std::future::pending().await,
                    }
                } => {
                    let Some(message) = message else { live = None; continue; };
                    let Ok(delta) = serde_json::from_slice::<daimyo_types::events::SessionLiveDelta>(&message.payload) else { continue; };
                    if let daimyo_types::contract::AgentEvent::TextDelta { ref msg, block, .. } = delta.event
                        && !finalized.get(&(delta.turn, block)).is_some_and(|messages| messages.contains(msg))
                        && let Ok(data) = serde_json::to_string(&delta)
                    {
                        yield Ok(format!("event: delta\ndata: {data}\n\n"));
                    }
                }
            }
        }
    };
    crate::sse_response(axum::body::Body::from_stream(frames))
}

/// `GET /v1/sessions/{id}/events/recent` — finite tail or incremental page of
/// a session's durable CloudEvents as JSON.
#[utoipa::path(
    get,
    path = "/v1/sessions/{id}/events/recent",
    tag = "sessions",
    params(("id" = String, Path, description = "Session id"), crate::routes::tasks::RecentEventsQuery),
    responses(
        (status = 200, description = "Recent durable events for the session.", body = crate::routes::tasks::RecentEventsDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid query parameter.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn session_recent_events(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(session): Path<SessionId>,
    Query(query): Query<crate::routes::tasks::RecentEventsQuery>,
) -> Response {
    let parsed = match crate::routes::tasks::parse_recent_query(&query) {
        Ok(parsed) => parsed,
        Err(problem) => return crate::problem_response(problem),
    };
    if let Err(problem) = state.sessions().get(&principal, &session).await {
        return crate::problem_response(problem);
    }
    match daimyo_engine::session::session_recent_events(
        state.store(),
        &session,
        parsed.after,
        parsed.kinds.as_deref(),
        parsed.limit,
    )
    .await
    {
        Ok(recent) => Json(crate::routes::tasks::RecentEventsDoc {
            head_sequence: recent.head_sequence,
            events: recent.events,
            has_more: recent.has_more,
        })
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

fn finalized_block(event: &daimyo_types::events::CloudEvent) -> Option<(u32, String, u32)> {
    let data = &event.data;
    if !matches!(data.get("type")?.as_str()?, "text" | "reasoning") {
        return None;
    }
    Some((
        u32::try_from(data.get("turn")?.as_u64()?).ok()?,
        data.get("msg")?.as_str()?.to_owned(),
        u32::try_from(data.get("block")?.as_u64()?).ok()?,
    ))
}

/// `POST /v1/sessions/{id}:close`, `POST /v1/sessions/{id}:upgrade`,
/// `POST /v1/sessions/{id}:fork` and `POST /v1/sessions/{id}:warm`.
///
/// All suffixes arrive inside the `{id}` segment, so one route handler
/// strips the one it finds and dispatches. The functions below stay
/// separate because each is an OpenAPI operation.
pub async fn session_action(
    state: State<Arc<ApiState>>,
    principal: axum::Extension<daimyo_types::principal::Principal>,
    Path(session): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if session.ends_with(":revoke-grants") {
        return revoke_session_grants(state, principal, Path(session), body).await;
    }
    if session.ends_with(":rewind") {
        return rewind_session(state, principal, Path(session), headers, body).await;
    }
    if session.ends_with(":fork") {
        return fork_session(state, principal, Path(session), headers, body).await;
    }
    if session.ends_with(":warm") {
        return warm_session(state, principal, Path(session)).await;
    }
    if session.ends_with(":upgrade") {
        upgrade_session(state, principal, Path(session)).await
    } else {
        close_session(state, principal, Path(session)).await
    }
}

/// `POST /v1/sessions/{id}:revoke-grants` — durably revokes session grants and
/// fences the live sidecar (§8.6). Returns 200 when `drained`, 202 while `revoking`.
#[utoipa::path(
    post,
    path = "/v1/sessions/{id}:revoke-grants",
    tag = "sessions",
    params(("id" = String, Path, description = "Session id")),
    request_body = crate::dto::RevokeGrantsRequest,
    responses(
        (status = 200, description = "Session grants revoked and drained.", body = crate::dto::GrantStateDoc),
        (status = 202, description = "Revocation persisted; drain still in progress.", body = crate::dto::GrantStateDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session.", body = crate::dto::ProblemDoc),
        (status = 409, description = "Epoch or digest mismatch.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn revoke_session_grants(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(session): Path<String>,
    body: Bytes,
) -> Response {
    let Some(session) = action_target(&session, ":revoke-grants") else {
        return crate::problem_response(not_found("session", session));
    };
    if body.0.is_empty() {
        return crate::problem_response(
            Problem::new(ProblemKind::InvalidInput)
                .with_detail("revoke-grants requires a JSON body with epoch and effectiveDigest"),
        );
    }
    let req: crate::dto::RevokeGrantsRequest = match serde_json::from_slice(&body.0) {
        Ok(req) => req,
        Err(error) => {
            return crate::problem_response(
                Problem::new(ProblemKind::InvalidInput)
                    .with_detail(format!("invalid revoke-grants request: {error}")),
            );
        }
    };
    match state
        .sessions()
        .revoke_grants(
            &principal,
            &session,
            &daimyo_engine::RevokeGrants {
                epoch: Some(req.epoch),
                effective_digest: Some(req.effective_digest),
            },
        )
        .await
    {
        Ok(view) => {
            let status = if view.state == daimyo_store::grant_state::GrantDrainState::Drained {
                StatusCode::OK
            } else {
                StatusCode::ACCEPTED
            };
            (status, Json(crate::dto::GrantStateDoc::from(view))).into_response()
        }
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/sessions/{id}/grant-state` — reads durable grant revocation and drain state (§8.6).
#[utoipa::path(
    get,
    path = "/v1/sessions/{id}/grant-state",
    tag = "sessions",
    params(("id" = String, Path, description = "Session id")),
    responses(
        (status = 200, description = "Durable grant revocation and drain state.", body = crate::dto::GrantStateDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_session_grant_state(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(session): Path<SessionId>,
) -> Response {
    match state.sessions().grant_state(&principal, &session).await {
        Ok(view) => Json(crate::dto::GrantStateDoc::from(view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/sessions/{id}:close`.
///
/// The `:close` suffix arrives inside the `{id}` segment and is stripped here.
#[utoipa::path(
    post,
    path = "/v1/sessions/{id}:close",
    tag = "sessions",
    params(("id" = String, Path, description = "Session id")),
    responses(
        (status = 200, description = "The closed session.", body = SessionDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn close_session(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(session): Path<String>,
) -> Response {
    let Some(session) = action_target(&session, ":close") else {
        return crate::problem_response(not_found("session", session));
    };
    match state.sessions().close(&principal, &session).await {
        Ok(view) => Json(session_doc(&view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/sessions/{id}:upgrade`.
///
/// Moves the session to its endpoint's current revision, effective before its
/// next turn; a running turn finishes on the existing pod (§11a.1).
#[utoipa::path(
    post,
    path = "/v1/sessions/{id}:upgrade",
    tag = "sessions",
    params(("id" = String, Path, description = "Session id")),
    responses(
        (status = 200, description = "The session after the upgrade was recorded.", body = SessionDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The session is closed.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn upgrade_session(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(session): Path<String>,
) -> Response {
    let Some(session) = action_target(&session, ":upgrade") else {
        return crate::problem_response(not_found("session", session));
    };
    match state.sessions().upgrade(&principal, &session).await {
        Ok(view) => Json(session_doc(&view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/sessions/{id}:warm`.
///
/// Wakes a cold session without sending a message: the session moves to
/// `hot` and its supervisor launches the pod (restoring the workspace),
/// so a later message overlaps no cold start. No turn is queued and
/// nothing is written to the transcript. A warmed session with no
/// message goes cold again after its `idleTtl`, counted from the warm.
/// Already hot is a no-op `200`; cold answers `202` once admitted.
#[utoipa::path(
    post,
    path = "/v1/sessions/{id}:warm",
    tag = "sessions",
    params(("id" = String, Path, description = "Session id")),
    responses(
        (status = 200, description = "The session was already hot; nothing was launched.", body = SessionDoc),
        (status = 202, description = "The cold session was admitted to hot and its pod is starting.", body = SessionDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The session is closed.", body = crate::dto::ProblemDoc),
        (status = 429, description = "The hot-session quota is exhausted.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn warm_session(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(session): Path<String>,
) -> Response {
    let Some(session) = action_target(&session, ":warm") else {
        return crate::problem_response(not_found("session", session));
    };
    // The engine reports whether this call moved the session cold→hot,
    // decided under the session row's lock: 202 for that transition,
    // 200 for the already-hot no-op. Not-found and forbidden come from
    // the engine's own load and `session::use` authorization.
    match state.sessions().warm_session(&principal, &session).await {
        Ok(warmed) => {
            let status = if warmed.launched {
                StatusCode::ACCEPTED
            } else {
                StatusCode::OK
            };
            (status, Json(session_doc(&warmed.view))).into_response()
        }
        Err(problem) => crate::problem_response(problem),
    }
}
/// `GET /v1/sessions/{id}/jobs`.
#[utoipa::path(
    get,
    path = "/v1/sessions/{id}/jobs",
    tag = "sessions",
    params(("id" = String, Path, description = "Session id")),
    responses(
        (status = 200, description = "The session's background jobs as an object with a jobs array.", body = crate::dto::JobListDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_jobs(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(session): Path<String>,
) -> Response {
    let Ok(session) = session.parse::<SessionId>() else {
        return crate::problem_response(not_found("session", session));
    };
    match daimyo_engine::session::jobs::list(&state.engine, &principal, &session).await {
        Ok(jobs) => Json(serde_json::json!({"jobs": jobs})).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/sessions/{id}/job-events` from the session workload token.
#[utoipa::path(
    post,
    path = "/v1/sessions/{id}/job-events",
    tag = "sessions",
    params(("id" = String, Path, description = "Session id")),
    request_body = crate::dto::JobReportDoc,
    responses(
        (status = 200, description = "The job after the report was applied.", body = crate::dto::BackgroundJobDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "The caller is not this session's workload.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The report's generation or origin was rejected.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn report_job(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(session): Path<String>,
    Json(report): Json<daimyo_types::jobs::JobReport>,
) -> Response {
    let Ok(session) = session.parse::<SessionId>() else {
        return crate::problem_response(not_found("session", session));
    };
    match daimyo_engine::session::jobs::report(&state.engine, &principal, &session, &report).await {
        Ok(job) => Json(job).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/sessions/{id}/jobs/{job_id}`.
#[utoipa::path(
    get,
    path = "/v1/sessions/{id}/jobs/{job_id}",
    tag = "sessions",
    params(
        ("id" = String, Path, description = "Session id"),
        ("job_id" = String, Path, description = "Job id"),
    ),
    responses(
        (status = 200, description = "The job.", body = crate::dto::BackgroundJobDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session or job.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_job(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path((session, job_id)): Path<(String, String)>,
) -> Response {
    let Ok(session) = session.parse::<SessionId>() else {
        return crate::problem_response(not_found("session", session));
    };
    match daimyo_engine::session::jobs::get(&state.engine, &principal, &session, &job_id).await {
        Ok(job) => Json(job).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/sessions/{id}/jobs/{job_id}/output`.
#[utoipa::path(
    get,
    path = "/v1/sessions/{id}/jobs/{job_id}/output",
    tag = "sessions",
    params(
        ("id" = String, Path, description = "Session id"),
        ("job_id" = String, Path, description = "Job id"),
        JobOutputQuery,
    ),
    responses(
        (status = 200, description = "The job, including retained output.", body = crate::dto::JobOutputDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session or job.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn job_output(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path((session, job_id)): Path<(String, String)>,
    Query(query): Query<JobOutputQuery>,
) -> Response {
    let Ok(session) = session.parse::<SessionId>() else {
        return crate::problem_response(not_found("session", session));
    };
    match daimyo_engine::session::jobs::output(
        &state.engine,
        &principal,
        &session,
        &job_id,
        query.cursor.unwrap_or(0),
        query.limit,
    )
    .await
    {
        Ok(output) => Json(output).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/sessions/{id}/jobs/{job_id}` with `:stop` inside the segment.
///
/// Matchit rejects a static suffix after a parameter, so the suffix arrives
/// inside `job_id` and is stripped by [`stop_job`].
pub async fn job_action(
    state: State<Arc<ApiState>>,
    principal: axum::Extension<daimyo_types::principal::Principal>,
    Path((session, job_id)): Path<(String, String)>,
) -> Response {
    if !job_id.ends_with(":stop") {
        return crate::problem_response(not_found("job", job_id));
    }
    stop_job(state, principal, Path((session, job_id))).await
}

/// `POST /v1/sessions/{id}/jobs/{job_id}:stop`.
#[utoipa::path(
    post,
    path = "/v1/sessions/{id}/jobs/{job_id}:stop",
    tag = "sessions",
    params(
        ("id" = String, Path, description = "Session id"),
        ("job_id" = String, Path, description = "Job id, including the :stop suffix segment"),
    ),
    responses(
        (status = 200, description = "The job after stop was requested.", body = crate::dto::BackgroundJobDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 202, description = "Stop requested; native acknowledgement is pending.", body = crate::dto::BackgroundJobDoc),
        (status = 404, description = "No such session or job.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The session is closed.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn stop_job(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path((session, job_id)): Path<(String, String)>,
) -> Response {
    let Some(job_id) = job_id.strip_suffix(":stop") else {
        return crate::problem_response(not_found("job", job_id));
    };
    let Ok(session) = session.parse::<SessionId>() else {
        return crate::problem_response(not_found("session", session));
    };
    match daimyo_engine::session::jobs::stop(&state.engine, &principal, &session, job_id, None)
        .await
    {
        Ok((job, status)) => {
            // Recorded-but-unacknowledged stops are also 202: intent is
            // durable, native acknowledgement is still outstanding.
            let code = if status != daimyo_engine::session::jobs::StopStatus::Terminal {
                StatusCode::ACCEPTED
            } else {
                StatusCode::OK
            };
            (code, Json(job)).into_response()
        }
        Err(problem) => crate::problem_response(problem),
    }
}

/// The body of `POST /v1/sessions/{id}:rewind` (§11a.7).
#[derive(Clone, Debug, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RewindSessionRequest {
    /// Controller checkpoint from a restore preview.
    pub execution_checkpoint: Option<i64>,
    /// Token acknowledging the effects and resource versions in that preview.
    pub token: Option<String>,
    /// The turn that becomes the session's last active turn; `0` is the
    /// point before the first turn.
    pub to_turn: u32,
    /// `both` (default) restores the workspace to the journal at `toTurn`;
    /// `conversation` cuts only the transcript.
    #[serde(default)]
    pub restore: Option<String>,
    /// Queued as the next turn. The same body as
    /// `POST /v1/sessions/{id}/messages`: `input` and `files`.
    #[serde(default)]
    pub message: Option<RewindMessageBody>,
}

/// A message queued by a rewind or a fork (§11a.7).
#[derive(Clone, Debug, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RewindMessageBody {
    /// The turn's input.
    #[schema(value_type = Object)]
    pub input: serde_json::Value,
    /// Objects copied into `/workspace/inputs` before the turn runs (§11c.2).
    #[serde(default)]
    #[schema(value_type = Array<Object>)]
    pub files: Vec<daimyo_types::files::FileInput>,
}

/// `POST /v1/sessions/{id}:rewind`.
///
/// Makes `toTurn` the session's last active turn and appends a
/// `daimyo.session.v1` event naming the turns it dropped (§11a.7).
#[utoipa::path(
    post,
    path = "/v1/sessions/{id}:rewind",
    tag = "sessions",
    params(("id" = String, Path, description = "Session id")),
    request_body = RewindSessionRequest,
    responses(
        (status = 200, description = "The rewound session, with the queued turn when a message was sent.", body = RewindDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session.", body = crate::dto::ProblemDoc),
        (status = 409, description = "A turn is running or queued, or the session is closed.", body = crate::dto::ProblemDoc),
        (status = 422, description = "toTurn is past the session's turns, or the Idempotency-Key is missing.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn rewind_session(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(session): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let Some(session) = action_target(&session, ":rewind") else {
        return crate::problem_response(not_found("session", session));
    };
    let Some(key) = idempotency_key(&headers) else {
        return crate::problem_response(missing_key());
    };
    let request: RewindSessionRequest = match serde_json::from_slice(&body.0) {
        Ok(request) => request,
        Err(error) => {
            return crate::problem_response(
                Problem::new(ProblemKind::InvalidInput)
                    .with_detail(format!("the body is not a rewind request: {error}")),
            );
        }
    };
    let restore = match daimyo_engine::session::Restore::parse(request.restore.as_deref()) {
        Ok(restore) => restore,
        Err(problem) => return crate::problem_response(problem),
    };
    let message = request
        .message
        .map(|message| daimyo_engine::session::RewindMessage {
            input: message.input,
            files: message.files,
        });
    let checkpoint = match (request.execution_checkpoint, request.token) {
        (Some(id), Some(token)) => Some((id, token)),
        (None, None) => None,
        _ => {
            return crate::problem_response(
                Problem::new(ProblemKind::InvalidInput)
                    .with_detail("executionCheckpoint and token are required together"),
            );
        }
    };
    match state
        .sessions()
        .rewind_with_checkpoint(
            &principal,
            &session,
            &daimyo_engine::session::RewindSession {
                to_turn: request.to_turn,
                restore,
                message,
                idempotency_key: key,
            },
            checkpoint,
        )
        .await
    {
        Ok(rewound) => Json(RewindDoc {
            session: session_doc(&rewound.session),
            turn: rewound.turn.as_ref().map(turn_doc),
        })
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// The answer of `POST /v1/sessions/{id}:rewind` (§11a.7).
#[derive(Clone, Debug, serde::Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RewindDoc {
    /// The session after the rewind.
    pub session: SessionDoc,
    /// The turn the rewind queued, when the body carried a message.
    pub turn: Option<TurnDoc>,
}

/// The session an action request addresses, or `None` when the segment is not
/// a session id followed by `suffix`.
fn action_target(segment: &str, suffix: &str) -> Option<SessionId> {
    let id = segment.strip_suffix(suffix)?;
    SessionId::new(id).ok()
}

/// The required idempotency key, or `None` when the header is absent or empty.
fn idempotency_key(headers: &HeaderMap) -> Option<String> {
    headers
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

/// The `Last-Event-ID` header as a sequence number.
fn last_event_id(headers: &HeaderMap) -> Option<i64> {
    headers
        .get("last-event-id")
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.trim().parse().ok())
}

/// Parses an optional Kubernetes-style duration, or `None` when it is malformed.
fn parse_duration(value: Option<&str>, _field: &str) -> Option<Option<Duration>> {
    match value {
        None => Some(None),
        Some(value) => daimyo_types::crd::Duration::parse(value)
            .ok()
            .map(|duration| Some(Duration::from_secs(duration.as_secs()))),
    }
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
        .with_detail(format!("{field} must be a duration such as 10m, 24h or 7d"))
        .with_extra(
            "errors",
            json!([{ "field": field, "message": "expected a duration such as 10m" }]),
        )
}

/// The service's view, re-shaped as the API's document.
fn session_doc(view: &SessionView) -> SessionDoc {
    SessionDoc {
        id: view.id.clone(),
        org: view.org.clone(),
        project: view.project.clone(),
        agent: view.agent.clone(),
        operation: view.operation.clone(),
        revision: view.revision.clone(),
        owner: view.owner.clone(),
        state: view.state,
        idle_ttl: view.idle_ttl,
        max_lifetime: view.max_lifetime,
        expires_at: view.expires_at,
        workspace_ref: view.workspace_ref.clone(),
        checkpoint: view.checkpoint.clone(),
        next_turn: view.next_turn,
        created_at: view.created_at,
        updated_at: view.updated_at,
        ended_at: view.ended_at,
        forked_from: view.forked_from.clone(),
        forked_at_turn: view.forked_at_turn,
        background_jobs: crate::dto::BackgroundJobCapabilityDoc {
            supported: view.background_jobs.supported,
            kinds: view
                .background_jobs
                .kinds
                .iter()
                .map(|kind| kind.as_str().to_owned())
                .collect(),
        },
        steer: crate::dto::SteerCapabilityDoc {
            supported: view.steer.supported,
        },
        job_counts: crate::dto::JobCountsDoc {
            subagent: view.job_counts.subagent,
            command: view.job_counts.command,
            agent_call: view.job_counts.agent_call,
        },
        swarm_id: view.swarm_id.clone(),
        swarm_alias: view.swarm_alias.clone(),
        key: view.key.clone(),
        effective_grant_digest: view.effective_grant_digest.clone(),
        grant_epoch: view.grant_epoch,
        accounting: view.accounting.clone(),
    }
}

fn alarm_doc(view: &SessionAlarmView) -> SessionAlarmDoc {
    SessionAlarmDoc {
        id: view.id.clone(),
        session_id: view.session_id.clone(),
        due_at: view.due_at,
        message: view.message.clone(),
        payload: view.payload.clone(),
        created_at: view.created_at,
    }
}

/// `POST /v1/sessions/{id}/alarms`.
///
/// Schedules a durable `session_alarm` timer that wakes the session (even if
/// `cold`) at `dueAt` via `queue_completion_batch` (SPEC-0005 Stage 2).
#[utoipa::path(
    post,
    path = "/v1/sessions/{id}/alarms",
    tag = "sessions",
    params(("id" = String, Path, description = "Session id")),
    request_body = CreateSessionAlarmRequest,
    responses(
        (status = 201, description = "The scheduled alarm.", body = SessionAlarmDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied or external workload.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session.", body = crate::dto::ProblemDoc),
        (status = 409, description = "Session is closed or open alarm limit reached.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid delay, fireAt, message, or payload.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn create_alarm(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(session): Path<SessionId>,
    Json(body): Json<CreateSessionAlarmRequest>,
) -> Response {
    let req = CreateSessionAlarm {
        name: body.name,
        delay_seconds: body.delay_seconds,
        fire_at: body.fire_at,
        message: body.message,
        payload: body.payload,
    };
    match state
        .sessions()
        .create_alarm(&principal, &session, &req)
        .await
    {
        Ok(view) => (StatusCode::CREATED, Json(alarm_doc(&view))).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/sessions/{id}/alarms`.
///
/// Lists open (unfired, uncanceled) durable `session_alarm` timers for the session.
#[utoipa::path(
    get,
    path = "/v1/sessions/{id}/alarms",
    tag = "sessions",
    params(("id" = String, Path, description = "Session id")),
    responses(
        (status = 200, description = "Open alarms for the session.", body = SessionAlarmListDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied or external workload.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_alarms(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(session): Path<SessionId>,
) -> Response {
    match state.sessions().list_alarms(&principal, &session).await {
        Ok(items) => Json(SessionAlarmListDoc {
            items: items.iter().map(alarm_doc).collect(),
        })
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `DELETE /v1/sessions/{id}/alarms/{alarm_id}`.
///
/// Cancels one open durable `session_alarm` timer before it fires.
#[utoipa::path(
    delete,
    path = "/v1/sessions/{id}/alarms/{alarm_id}",
    tag = "sessions",
    params(
        ("id" = String, Path, description = "Session id"),
        ("alarm_id" = String, Path, description = "Alarm id"),
    ),
    responses(
        (status = 204, description = "The alarm was canceled."),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied or external workload.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session or open alarm.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn cancel_alarm(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path((session, alarm_id)): Path<(SessionId, String)>,
) -> Response {
    match state
        .sessions()
        .cancel_alarm(&principal, &session, &alarm_id)
        .await
    {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// The service's turn, re-shaped as the API's document.
fn turn_doc(turn: &daimyo_engine::session::TurnView) -> TurnDoc {
    TurnDoc {
        session: session_doc(&turn.session),
        task: super::tasks::task_doc(&turn.task),
        turn: turn.turn,
        steer: turn.steer.as_ref().map(|steer| SteerDoc {
            message_id: steer.message_id.clone(),
            target_turn: steer.target_turn,
        }),
    }
}

/// One SSE frame: `id` is the session-wide sequence, `event` the CloudEvent type.
fn sse_frame(event: &daimyo_types::events::CloudEvent) -> String {
    crate::sse_cloud_event(event.sequence, event)
}

use crate::sse_comment;

/// The body of `POST /v1/sessions/{id}:fork` (§8.7).
#[derive(Clone, Debug, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ForkSessionRequest {
    /// Copy controller state from this execution checkpoint, with fresh authority.
    #[serde(default)]
    pub execution_checkpoint: Option<i64>,
    /// The parent turn the fork's context ends at; the parent's last active
    /// turn when absent.
    #[serde(default)]
    pub at_turn: Option<u32>,
    /// Queued as the fork's first turn (§11a.7). The same body as a
    /// session message: `input` and `files`.
    #[serde(default)]
    pub message: Option<RewindMessageBody>,
}

/// `POST /v1/sessions/{id}:fork`.
///
/// Copies the session's workspace and journal up to a turn into a new
/// session that continues independently (§8.7).
#[utoipa::path(
    post,
    path = "/v1/sessions/{id}:fork",
    tag = "sessions",
    params(("id" = String, Path, description = "Session id")),
    request_body = ForkSessionRequest,
    responses(
        (status = 200, description = "The forked session.", body = SessionDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The session is closed.", body = crate::dto::ProblemDoc),
        (status = 422, description = "atTurn is outside the parent's turns, or the Idempotency-Key is missing.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn fork_session(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(session): Path<String>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let Some(session) = action_target(&session, ":fork") else {
        return crate::problem_response(not_found("session", session));
    };
    let Some(key) = idempotency_key(&headers) else {
        return crate::problem_response(missing_key());
    };
    let request: ForkSessionRequest = if body.0.is_empty() {
        ForkSessionRequest {
            execution_checkpoint: None,
            at_turn: None,
            message: None,
        }
    } else {
        match serde_json::from_slice(&body.0) {
            Ok(request) => request,
            Err(error) => {
                return crate::problem_response(
                    Problem::new(ProblemKind::InvalidInput)
                        .with_detail(format!("the body is not a fork request: {error}")),
                );
            }
        }
    };
    match state
        .sessions()
        .fork_with_checkpoint(
            &principal,
            &session,
            &daimyo_engine::session::fork::ForkSession {
                at_turn: request.at_turn,
                message: request
                    .message
                    .map(|message| daimyo_engine::session::RewindMessage {
                        input: message.input,
                        files: message.files,
                    }),
                idempotency_key: key,
            },
            request.execution_checkpoint,
        )
        .await
    {
        Ok(view) => Json(session_doc(&view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// Body of `POST /v1/sessions/{id}/inbox`.
#[derive(Debug, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct InboxRequest {
    /// Roll back a new signal if the machine leaves it pending (HTTP 409).
    #[serde(default)]
    pub strict: bool,
    /// `message` (the default) or `signal`.
    #[serde(default)]
    pub kind: Option<String>,
    /// The signal's name; required for a signal.
    #[serde(default)]
    pub name: Option<String>,
    /// The payload.
    #[serde(default)]
    #[schema(value_type = Object)]
    pub input: serde_json::Value,
}

/// What `POST /v1/sessions/{id}/inbox` did.
#[derive(Debug, serde::Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DeliveredDoc {
    /// The inbox item, settled or still pending.
    #[schema(value_type = Object)]
    pub item: serde_json::Value,
    /// Whether an earlier delivery with the same key holds it.
    pub duplicate: bool,
    /// The turn the machine's decision queued, if any.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub turn: Option<TurnDoc>,
}

/// Body of `POST /v1/sessions/{id}/machine/explain`: an optional probe.
#[derive(Debug, Default, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MachineExplainRequest {
    /// The item to try: `message`, `signal`, or `external` (an external
    /// trigger event: `name` is the subscription, `input` is `{subject,
    /// event}`, and the report says whether the subscription takes it);
    /// absent explains the pending inbox alone.
    #[serde(default)]
    pub kind: Option<String>,
    /// The signal's name.
    #[serde(default)]
    pub name: Option<String>,
    /// The payload.
    #[serde(default)]
    #[schema(value_type = Object)]
    pub input: serde_json::Value,
}

/// `GET /v1/sessions/{id}/machine`.
///
/// The session machine's flat read model: state, data, what the state
/// accepts, the pending and latest inbox items with their settlement and
/// provenance, the latest journal decisions with their bounded traces,
/// timers, and effects not applied.
#[utoipa::path(
    get,
    path = "/v1/sessions/{id}/machine",
    tag = "sessions",
    params(("id" = String, Path, description = "Session id")),
    responses(
        (status = 200, description = "The machine read model.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session, or it runs no machine.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_machine(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(session): Path<SessionId>,
) -> Response {
    match state.sessions().machine(&principal, &session).await {
        Ok(view) => Json(view).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/sessions/{id}/inbox`.
///
/// Delivers a message or a named signal into the session machine's durable
/// inbox with the caller's verified provenance, then settles the machine in
/// the same transaction. A repeated `Idempotency-Key` returns the first
/// item.
#[utoipa::path(
    post,
    path = "/v1/sessions/{id}/inbox",
    tag = "sessions",
    params(("id" = String, Path, description = "Session id")),
    request_body = InboxRequest,
    responses(
        (status = 200, description = "The item and the turn it started, if any.", body = DeliveredDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session, or it runs no machine.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The session is closed.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid input or a missing Idempotency-Key.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn post_inbox(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(session): Path<SessionId>,
    headers: HeaderMap,
    Json(body): Json<InboxRequest>,
) -> Response {
    let Some(key) = idempotency_key(&headers) else {
        return crate::problem_response(missing_key());
    };
    let item = daimyo_engine::machine_host::DeliverItem {
        kind: body.kind.unwrap_or_else(|| "message".to_owned()),
        name: body.name,
        input: body.input,
        idempotency_key: key,
    };
    match state
        .sessions()
        .deliver_with_policy(&principal, &session, &item, body.strict)
        .await
    {
        Ok(delivered) => Json(DeliveredDoc {
            item: serde_json::to_value(&delivered.item).unwrap_or_default(),
            duplicate: delivered.duplicate,
            turn: delivered.turn.as_ref().map(turn_doc),
        })
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/sessions/{id}/machine/explain`.
///
/// What the machine would do with its pending inbox plus the probe: each
/// decision's transition, settlements, effects and trace, decided by the
/// same kernel and written nowhere.
#[utoipa::path(
    post,
    path = "/v1/sessions/{id}/machine/explain",
    tag = "sessions",
    params(("id" = String, Path, description = "Session id")),
    request_body = MachineExplainRequest,
    responses(
        (status = 200, description = "The dry run.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session, or it runs no machine.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid probe.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn explain_machine(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(session): Path<SessionId>,
    body: Bytes,
) -> Response {
    let body: MachineExplainRequest = if body.0.iter().all(u8::is_ascii_whitespace) {
        MachineExplainRequest::default()
    } else {
        match serde_json::from_slice(&body.0) {
            Ok(body) => body,
            Err(error) => {
                return crate::problem_response(
                    Problem::new(ProblemKind::InvalidInput)
                        .with_detail(format!("the body is not a machine probe: {error}")),
                );
            }
        }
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
        .sessions()
        .explain_machine(&principal, &session, probe.as_ref())
        .await
    {
        Ok(report) => Json(report).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `DELETE /v1/sessions/{id}/alarms/by-name/{name}`.
#[utoipa::path(
    delete,
    path = "/v1/sessions/{id}/alarms/by-name/{name}",
    tag = "sessions",
    params(
        ("id" = String, Path, description = "Session id"),
        ("name" = String, Path, description = "Alarm name"),
    ),
    responses(
        (status = 204, description = "The alarm was canceled."),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied or external workload.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session or open alarm.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn cancel_alarm_by_name(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path((session, name)): Path<(SessionId, String)>,
) -> Response {
    match state
        .sessions()
        .cancel_alarm_by_name(&principal, &session, &name)
        .await
    {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/sessions/{id}/machine/continue`.
#[utoipa::path(
    post,
    path = "/v1/sessions/{id}/machine/continue",
    tag = "sessions",
    params(("id" = String, Path, description = "Session id")),
    request_body = Object,
    responses(
        (status = 201, description = "Continuation created.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session, or it runs no machine.", body = crate::dto::ProblemDoc),
        (status = 409, description = "Continuation conflict.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid continuation request.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn continue_machine(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(session): Path<SessionId>,
    Json(body): Json<daimyo_engine::machine_host::continuation::ContinueMachineRequest>,
) -> Response {
    match state
        .sessions()
        .continue_machine(&principal, &session, &body)
        .await
    {
        Ok(report) => (StatusCode::CREATED, Json(report)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// Body of `PUT …/triggers/{name}`: an external or typed trigger subscription.
#[derive(Debug, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TriggerSubscriptionRequest {
    /// NATS subject pattern under `daimyo.<org>.ext.` (`*`, `>` wildcards).
    #[serde(default)]
    pub subject: Option<String>,
    /// Typed event or observed-read source (mutually exclusive with `subject`).
    #[serde(default)]
    #[schema(value_type = Option<Object>)]
    pub source: Option<daimyo_types::trigger_source::TriggerSource>,
    /// CEL over `event` (the CloudEvent), `data` and `input`, e.g.
    /// `event.data.repo in data.repos`; every event on the source when absent.
    #[serde(default)]
    pub filter: Option<String>,
    /// Optional heartbeat, inactivity, budget, and pre-admission check policy.
    #[serde(default)]
    #[schema(value_type = Option<Object>)]
    pub policy: Option<daimyo_types::trigger_source::HeartbeatPolicy>,
    /// Optional hard expiry deadline (never silently renewed).
    #[serde(default)]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub expires_at: Option<chrono::DateTime<chrono::Utc>>,
}

impl From<TriggerSubscriptionRequest>
    for daimyo_engine::machine_host::triggers::TriggerSubscription
{
    fn from(r: TriggerSubscriptionRequest) -> Self {
        Self {
            subject: r.subject,
            source: r.source,
            filter: r.filter,
            policy: r.policy,
            expires_at: r.expires_at,
        }
    }
}

/// `PUT /v1/sessions/{id}/machine/triggers/{name}`: the session's machine
/// hears matching external events.
///
/// Each event on the org's `TRIGGERS-<org>` queue whose NATS subject
/// matches and whose filter passes reaches the inbox once as an `external`
/// item named `name` (`trust: external`), payload `{subscription, subject,
/// event}`.
#[utoipa::path(
    put,
    path = "/v1/sessions/{id}/machine/triggers/{name}",
    tag = "sessions",
    params(("id" = String, Path, description = "Session id"),
           ("name" = String, Path, description = "Subscription name")),
    request_body = TriggerSubscriptionRequest,
    responses(
        (status = 200, description = "The subscription.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session, or it runs no machine.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The machine is not active, or holds too many subscriptions.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid subscription; `issues` lists why.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn put_machine_trigger(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path((session, name)): Path<(SessionId, String)>,
    Json(body): Json<TriggerSubscriptionRequest>,
) -> Response {
    match state
        .sessions()
        .put_trigger(&principal, &session, &name, &body.into())
        .await
    {
        Ok(sub) => Json(sub).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `DELETE /v1/sessions/{id}/machine/triggers/{name}`.
#[utoipa::path(
    delete,
    path = "/v1/sessions/{id}/machine/triggers/{name}",
    tag = "sessions",
    params(("id" = String, Path, description = "Session id"),
           ("name" = String, Path, description = "Subscription name")),
    responses(
        (status = 204, description = "Removed."),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session, machine or subscription.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn delete_machine_trigger(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path((session, name)): Path<(SessionId, String)>,
) -> Response {
    match state
        .sessions()
        .delete_trigger(&principal, &session, &name)
        .await
    {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// Inspect or recover the session controller.
///
/// Select an action from history, checkpoint, simulate, replay, restore, reconcile, drain, recover. Drain immediately stops dispatch.
/// Omit the token to preview a change. Reconciliation requires evidence.
#[utoipa::path(
    post,
    path = "/v1/sessions/{id}/machine/execution",
    tag = "sessions",
    params(("id" = String, Path, description = "Session id")),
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
pub async fn session_execution(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(id): Path<SessionId>,
    Json(request): Json<daimyo_engine::machine_host::history::Request>,
) -> Response {
    match state.sessions().execution(&principal, &id, request).await {
        Ok(report) => Json(report).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}
