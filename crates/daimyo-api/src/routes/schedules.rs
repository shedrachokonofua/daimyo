//! Schedule routes (§12.6).
//!
//! `GET /v1/orgs/{org}/schedules` lists the org's schedules.
//! `POST /v1/orgs/{org}/schedules/{name}:pause`, `:resume` and `:run-now`
//! change one; the `:action` suffix arrives inside the `{name}` segment and
//! the handler strips it, the same way `/v1/tasks/{id}:cancel` does.
use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Utc};
use daimyo_authz::{
    Action, AuthzContext, AuthzRequest, ListDecision, Resource, admit_list, audit_list,
};
use daimyo_store::schedules::{self, KIND_AGENT, KIND_WORKFLOW, ScheduleRow};
use daimyo_types::crd::{ScheduleResourceSpec, ScheduleTargetSpec};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use serde::{Deserialize, Serialize};

use crate::dto::Page;
use crate::extract::{Json, Path, Query};
use crate::state::ApiState;

/// Path parameters of the schedule routes.
#[derive(Deserialize, utoipa::IntoParams)]
pub struct SchedulePath {
    /// The organization.
    #[param(value_type = String)]
    pub org: OrgName,
    /// The schedule name, with an optional `:pause`, `:resume` or `:run-now`.
    #[param(value_type = Option<String>)]
    pub name: Option<String>,
}

/// One schedule as the API returns it (§12.6).
#[derive(Clone, Debug, PartialEq, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleDoc {
    /// `agent` or `workflow`.
    pub kind: String,
    /// The agent or workflow the schedule belongs to.
    pub owner: String,
    /// Project the owner belongs to.
    pub project: String,
    /// Schedule name.
    pub name: String,
    /// Definition source: `spec` for nested schedules, `resource` for a Schedule CR.
    pub source: String,
    /// Agent operation target; absent for workflow schedules.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<ScheduleTargetDoc>)]
    pub target: Option<ScheduleTargetSpec>,
    /// The 5-field cron expression.
    pub cron: String,
    /// IANA timezone the cron is evaluated in.
    pub timezone: String,
    /// Whether firing is suspended.
    pub paused: bool,
    /// When the schedule is next due.
    pub next_fire_at: DateTime<Utc>,
    /// The slot most recently taken.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_slot: Option<String>,
    /// The task or workflow run the last fire started.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub last_run_id: Option<String>,
}

/// The agent operation addressed by a schedule.
#[derive(Serialize, utoipa::ToSchema)]
pub struct ScheduleTargetDoc {
    /// Target agent name.
    pub agent: String,
    /// Target operation name.
    pub operation: String,
    /// Endpoint; defaults to `stable`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub endpoint: Option<String>,
}

/// Query parameters of the schedule list.
#[derive(Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct ScheduleListQuery {
    /// Opaque cursor from the previous page.
    pub cursor: Option<String>,
    /// Page size.
    #[serde(default = "default_limit")]
    pub limit: i64,
}

/// The default page size.
fn default_limit() -> i64 {
    100
}

/// Which schedule a pause, resume or run-now addresses.
#[derive(Clone, Debug, PartialEq, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleTarget {
    /// `agent` or `workflow`.
    pub kind: String,
    /// The agent or workflow name.
    pub owner: String,
}

/// The run `:run-now` started.
#[derive(Clone, Debug, PartialEq, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleRunDoc {
    /// The task or workflow run id.
    pub run_id: String,
}

/// `GET /v1/orgs/{org}/schedules` — the schedules the caller may read (§12.6).
#[utoipa::path(
    get,
    path = "/v1/orgs/{org}/schedules",
    tag = "schedules",
    params(("org" = String, Path, description = "Organization name"), ScheduleListQuery),
    responses(
        (status = 200, description = "One page of schedules.", body = Page<ScheduleDoc>),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 422, description = "The cursor is not one a page returned.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_schedules(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(path): Path<SchedulePath>,
    Query(query): Query<ScheduleListQuery>,
) -> Response {
    let cursor = match crate::dto::decode_cursor(query.cursor) {
        Ok(cursor) => cursor,
        Err(problem) => return crate::problem_response(problem),
    };
    match schedules_page(
        &state,
        &principal,
        &path.org,
        cursor.as_deref(),
        query.limit,
    )
    .await
    {
        Ok((items, next)) => Json(Page {
            items,
            next_cursor: crate::dto::encode_cursor(next),
        })
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// The separator between the parts of a schedule's keyset position. Names are
/// DNS labels, which cannot hold it.
const KEY_SEPARATOR: char = '\u{1f}';

/// One page of the org's schedules the caller may read, and the cursor of the
/// next page (§12.6).
///
/// The page is filled in key order, skipping schedules the caller may not
/// read, so it holds up to `limit` readable schedules. The list is one
/// admission decision and is audited once, whatever the page holds (§7.4).
pub(crate) async fn schedules_page(
    state: &ApiState,
    principal: &Principal,
    org: &OrgName,
    cursor: Option<&str>,
    limit: i64,
) -> Result<(Vec<ScheduleDoc>, Option<String>), Problem> {
    let limit = limit.clamp(1, 100);
    let mut after = cursor.map(decode_position).transpose()?;
    let authorizer = state.engine.authz.authorizer(org).await?;
    admit_list(
        &authorizer,
        state.store(),
        principal,
        Action::ScheduleRead,
        org,
    )
    .await?;
    let mut tx = state
        .store()
        .engine_tx()
        .await
        .map_err(crate::state::unavailable_store)?;
    let mut items = Vec::new();
    let mut withheld = 0;
    let mut more = false;
    loop {
        let batch = schedules::list_page(
            &mut tx,
            org.as_str(),
            after
                .as_ref()
                .map(|(kind, owner, name)| (kind.as_str(), owner.as_str(), name.as_str())),
            limit,
        )
        .await
        .map_err(crate::state::unavailable_store)?;
        let full = batch.len() as i64 == limit;
        for row in batch {
            after = Some((row.kind.clone(), row.owner.clone(), row.name.clone()));
            let readable = match resource(org, &row) {
                Some(resource) => {
                    authorizer
                        .evaluate(&AuthzRequest {
                            principal: principal.clone(),
                            action: Action::ScheduleRead,
                            resource,
                            context: AuthzContext::default(),
                        })
                        .allowed
                }
                None => false,
            };
            if !readable {
                withheld += 1;
                continue;
            }
            items.push(ScheduleDoc::from(row));
            if items.len() as i64 == limit {
                more = true;
                break;
            }
        }
        if more || !full {
            break;
        }
    }
    drop(tx);
    audit_list(
        state.store(),
        principal,
        &ListDecision {
            action: Action::ScheduleRead,
            collection: &format!("orgs/{org}/schedules"),
            shown: items.len(),
            withheld,
        },
        None,
    )
    .await
    .map_err(crate::state::unavailable_store)?;
    let next = if more {
        after.map(|(kind, owner, name)| encode_position(&kind, &owner, &name))
    } else {
        None
    };
    Ok((items, next))
}

/// The keyset position of a cursor: `kind`, `owner` and `name`.
fn decode_position(position: &str) -> Result<(String, String, String), Problem> {
    let parts: Vec<&str> = position.split(KEY_SEPARATOR).collect();
    match parts.as_slice() {
        [kind, owner, name] => Ok(((*kind).to_owned(), (*owner).to_owned(), (*name).to_owned())),
        _ => Err(Problem::new(ProblemKind::InvalidInput)
            .with_detail("cursor is not one a previous page returned")),
    }
}

/// The cursor position of a schedule's keyset position.
fn encode_position(kind: &str, owner: &str, name: &str) -> String {
    format!("{kind}{KEY_SEPARATOR}{owner}{KEY_SEPARATOR}{name}")
}

/// `POST /v1/orgs/{org}/schedules/{name}:pause`, `:resume` or `:run-now`.
#[utoipa::path(
    post,
    path = "/v1/orgs/{org}/schedules/{name}:pause",
    tag = "schedules",
    params(
        ("org" = String, Path, description = "Organization name"),
        ("name" = String, Path, description = "Schedule name"),
    ),
    request_body = ScheduleTarget,
    responses(
        (status = 200, description = "The schedule after the change.", body = ScheduleDoc),
        (status = 404, description = "No such schedule.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn schedule_action(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(path): Path<SchedulePath>,
    Json(target): Json<ScheduleTarget>,
) -> Response {
    let Some(raw) = path.name.as_deref() else {
        return crate::problem_response(not_found_schedule(""));
    };
    let (name, action) = match raw.rsplit_once(':') {
        Some((name, action @ ("pause" | "resume" | "run-now"))) => (name, action),
        _ => return crate::problem_response(not_found_schedule(raw)),
    };
    let kind = match target.kind.as_str() {
        KIND_AGENT | KIND_WORKFLOW => target.kind.as_str(),
        _ => {
            return crate::problem_response(
                Problem::new(ProblemKind::InvalidInput)
                    .with_detail("kind must be \"agent\" or \"workflow\""),
            );
        }
    };
    let mut tx = match state.store().engine_tx().await {
        Ok(tx) => tx,
        Err(err) => return crate::problem_response(crate::state::unavailable(err.to_string())),
    };
    let Some(row) =
        (match schedules::get(&mut tx, path.org.as_str(), kind, &target.owner, name).await {
            Ok(row) => row,
            Err(err) => return crate::problem_response(crate::state::unavailable(err.to_string())),
        })
    else {
        return crate::problem_response(not_found_schedule(name));
    };
    let resource = match resource(&path.org, &row) {
        Some(resource) => resource,
        None => return crate::problem_response(not_found_schedule(name)),
    };
    let cedar = match action {
        "pause" => Action::SchedulePause,
        "resume" => Action::ScheduleResume,
        _ => Action::ScheduleRun,
    };
    let authorizer = match state.engine.authz.authorizer(&path.org).await {
        Ok(authorizer) => authorizer,
        Err(problem) => return crate::problem_response(problem),
    };
    let decision = match authorizer
        .authorize(
            state.store(),
            &AuthzRequest {
                principal: principal.clone(),
                action: cedar,
                resource,
                context: AuthzContext::default(),
            },
            None,
        )
        .await
    {
        Ok(decision) => decision,
        Err(err) => return crate::problem_response(crate::state::unavailable(err.to_string())),
    };
    if !decision.allowed {
        return crate::problem_response(
            Problem::new(ProblemKind::PolicyDenied)
                .with_detail("the schedule action is not allowed"),
        );
    }
    if action == "run-now" {
        drop(tx);
        return run_now(&state, &row).await;
    }
    let paused = action == "pause";
    let next = if paused {
        row.next_fire_at
    } else {
        match daimyo_cron::Schedule::parse(&row.cron, &row.timezone) {
            Ok(cron) => cron.next_after(Utc::now()),
            Err(err) => {
                return crate::problem_response(
                    Problem::new(ProblemKind::InvalidInput).with_detail(err.to_string()),
                );
            }
        }
    };
    if let Err(err) = schedules::set_paused(
        &mut tx,
        path.org.as_str(),
        kind,
        &target.owner,
        name,
        paused,
        next,
    )
    .await
    {
        return crate::problem_response(crate::state::unavailable(err.to_string()));
    }
    let updated = match schedules::get(&mut tx, path.org.as_str(), kind, &target.owner, name).await
    {
        Ok(Some(updated)) => updated,
        Ok(None) => return crate::problem_response(not_found_schedule(name)),
        Err(err) => return crate::problem_response(crate::state::unavailable(err.to_string())),
    };
    if let Err(err) = tx.commit().await {
        return crate::problem_response(crate::state::unavailable(err.to_string()));
    }
    (StatusCode::OK, Json(ScheduleDoc::from(updated))).into_response()
}

/// `POST /v1/orgs/{org}/schedules/{name}:resume`.
#[utoipa::path(
    post,
    path = "/v1/orgs/{org}/schedules/{name}:resume",
    tag = "schedules",
    params(
        ("org" = String, Path, description = "Organization name"),
        ("name" = String, Path, description = "Schedule name"),
    ),
    request_body = ScheduleTarget,
    responses(
        (status = 200, description = "The schedule after the change.", body = ScheduleDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such schedule.", body = crate::dto::ProblemDoc),
        (status = 422, description = "The body is invalid.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn resume_schedule(
    state: State<Arc<ApiState>>,
    principal: axum::Extension<Principal>,
    Path(path): Path<SchedulePath>,
    body: Json<ScheduleTarget>,
) -> Response {
    schedule_action(state, principal, Path(with_action(path, "resume")), body).await
}

/// `POST /v1/orgs/{org}/schedules/{name}:run-now`.
#[utoipa::path(
    post,
    path = "/v1/orgs/{org}/schedules/{name}:run-now",
    tag = "schedules",
    params(
        ("org" = String, Path, description = "Organization name"),
        ("name" = String, Path, description = "Schedule name"),
    ),
    request_body = ScheduleTarget,
    responses(
        (status = 200, description = "The run that was started.", body = ScheduleRunDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such schedule.", body = crate::dto::ProblemDoc),
        (status = 422, description = "The body is invalid.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn run_schedule_now(
    state: State<Arc<ApiState>>,
    principal: axum::Extension<Principal>,
    Path(path): Path<SchedulePath>,
    body: Json<ScheduleTarget>,
) -> Response {
    schedule_action(state, principal, Path(with_action(path, "run-now")), body).await
}

/// Appends `:action` to the schedule name, the suffix the shared handler reads.
fn with_action(mut path: SchedulePath, action: &str) -> SchedulePath {
    let name = path.name.unwrap_or_default();
    path.name = Some(format!("{name}:{action}"));
    path
}

/// Starts one run of a schedule immediately, outside the slot sequence (§12.6).
///
/// The key is `schedule/<kind>/<owner>/<name>/manual/<ulid>`, so a run-now
/// never collides with a slot and never moves `next_fire_at`. The run
/// belongs to the schedule's service principal, the way a slot fire does;
/// the caller is recorded by the Cedar check that admits this route.
async fn run_now(state: &ApiState, row: &ScheduleRow) -> Response {
    if row.source == "resource" && !row.target_ready {
        return crate::problem_response(
            Problem::new(ProblemKind::RevisionNotReady)
                .with_detail("the schedule target is not ready")
                .with_extra("reason", serde_json::json!("target-not-ready")),
        );
    }
    let org = match OrgName::new(row.org_id.clone()) {
        Ok(org) => org,
        Err(err) => return crate::problem_response(bad(err.to_string())),
    };
    let project = match ProjectName::new(row.project.clone()) {
        Ok(project) => project,
        Err(err) => return crate::problem_response(bad(err.to_string())),
    };
    let principal =
        match daimyo_workflow::schedule_principal(&org, &row.kind, &row.owner, &row.name) {
            Ok(principal) => principal,
            Err(err) => return crate::problem_response(bad(err)),
        };
    let input = match daimyo_workflow::schedule_input(row, Utc::now()) {
        Ok(input) => input,
        Err(err) => return crate::problem_response(bad(err)),
    };
    let key = format!(
        "schedule/{}/{}/{}/manual/{}",
        row.kind,
        row.owner,
        row.name,
        ulid::Ulid::generate()
    );
    let trigger = daimyo_types::task::TriggerInfo::new(
        daimyo_types::task::TriggerKind::Schedule,
        principal.sub(),
    );
    let run_id = if row.kind == KIND_WORKFLOW {
        match state
            .workflows
            .start(
                &principal,
                daimyo_workflow::StartWorkflow {
                    org,
                    project,
                    workflow: row.owner.clone(),
                    input,
                    idempotency_key: Some(key),
                    trigger,
                },
            )
            .await
        {
            Ok(view) => view.id,
            Err(problem) => return crate::problem_response(problem),
        }
    } else {
        let operation = match row
            .operation
            .clone()
            .and_then(|name| daimyo_types::ids::OperationName::new(name).ok())
        {
            Some(operation) => operation,
            None => {
                return crate::problem_response(bad("the schedule names no operation".to_owned()));
            }
        };
        let agent = match daimyo_types::ids::AgentName::new(row.owner.clone()) {
            Ok(agent) => agent,
            Err(err) => return crate::problem_response(bad(err.to_string())),
        };
        // A run asked for now holds what a fire of the schedule would.
        let declared: Vec<daimyo_types::memory::MemoryMount> =
            match serde_json::from_value(row.memory.clone()) {
                Ok(declared) => declared,
                Err(err) => {
                    return crate::problem_response(bad(format!(
                        "the schedule's memory list does not read: {err}"
                    )));
                }
            };
        match state
            .admission()
            .create_task_declared(
                &principal,
                &daimyo_engine::CreateTask {
                    memory: Vec::new(),
                    org,
                    project,
                    agent,
                    operation,
                    input,
                    endpoint: row.endpoint.clone(),
                    idempotency_key: key,
                    trigger,
                    deadline: None,
                    request_id: None,
                    files: Vec::new(),
                    outcome: None,
                    background: false,
                    parent_tool_call_id: None,
                    model: None,
                    reasoning_effort: None,
                    ..Default::default()
                },
                &declared,
            )
            .await
        {
            Ok(view) => view.id.to_string(),
            Err(problem) => return crate::problem_response(problem),
        }
    };
    Json(ScheduleRunDoc { run_id }).into_response()
}

/// An `invalid-input` problem.
fn bad(detail: String) -> Problem {
    Problem::new(ProblemKind::InvalidInput).with_detail(detail)
}
fn resource(org: &OrgName, row: &ScheduleRow) -> Option<Resource> {
    let project = ProjectName::new(row.project.clone()).ok()?;
    match row.kind.as_str() {
        KIND_AGENT | KIND_WORKFLOW => Some(Resource::Schedule {
            org: org.clone(),
            project,
            kind: row.kind.clone(),
            owner: row.owner.clone(),
            name: row.name.clone(),
        }),
        _ => None,
    }
}

/// A missing schedule.
fn not_found_schedule(name: &str) -> Problem {
    Problem::new(ProblemKind::NotFound).with_detail(format!("schedule {name} not found"))
}

impl From<ScheduleRow> for ScheduleDoc {
    /// The API view of a stored schedule.
    fn from(row: ScheduleRow) -> Self {
        let target = if row.kind == KIND_AGENT {
            row.operation.as_ref().and_then(|operation| {
                Some(ScheduleTargetSpec {
                    agent: AgentName::new(row.owner.clone()).ok()?,
                    operation: OperationName::new(operation.clone()).ok()?,
                    endpoint: row.endpoint.clone(),
                })
            })
        } else {
            None
        };
        Self {
            kind: row.kind,
            owner: row.owner,
            project: row.project,
            name: row.name,
            source: row.source,
            target,
            cron: row.cron,
            timezone: row.timezone,
            paused: row.paused,
            next_fire_at: row.next_fire_at,
            last_slot: row.last_slot,
            last_run_id: row.last_run_id,
        }
    }
}

impl ScheduleDoc {
    /// Builds an accepted definition without waiting for controller convergence.
    /// The caller supplies runtime only when it belongs to the applied CR UID.
    pub(crate) fn from_resource(
        _org: &str,
        name: &str,
        spec: &ScheduleResourceSpec,
        runtime: Option<&ScheduleRow>,
    ) -> Result<Self, Problem> {
        let timezone = spec.timezone.as_deref().unwrap_or("UTC");
        let cron = daimyo_cron::Schedule::parse(&spec.cron, timezone)
            .map_err(|error| bad(error.to_string()))?;
        let unchanged_cadence = runtime.filter(|row| {
            row.target_ready
                && row.cron == spec.cron
                && row.timezone == timezone
                && i64::from(row.jitter_secs)
                    == spec.jitter.map_or(0, |jitter| jitter.as_secs() as i64)
        });
        Ok(Self {
            kind: KIND_AGENT.to_owned(),
            owner: spec.target.agent.to_string(),
            project: spec.project.to_string(),
            name: name.to_owned(),
            source: "resource".to_owned(),
            target: Some(spec.target.clone()),
            cron: spec.cron.clone(),
            timezone: timezone.to_owned(),
            paused: runtime.is_some_and(|row| row.paused),
            next_fire_at: unchanged_cadence
                .map_or_else(|| cron.next_after(Utc::now()), |row| row.next_fire_at),
            last_slot: runtime.and_then(|row| row.last_slot.clone()),
            last_run_id: runtime.and_then(|row| row.last_run_id.clone()),
        })
    }
}
