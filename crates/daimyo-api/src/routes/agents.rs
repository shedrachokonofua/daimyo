//! Agent read routes (§14.1).

use std::sync::Arc;

use axum::Json;
use axum::extract::State;
use axum::response::{IntoResponse, Response};
use daimyo_authz::{
    Action, AuthzContext, AuthzRequest, ListDecision, Resource, admit_list, audit_list,
};
use daimyo_store::agents;
use daimyo_types::ids::{AgentName, OrgName, ProjectName};
use daimyo_types::principal::Principal;
use daimyo_types::problem::Problem;
use utoipa::IntoParams;

use crate::dto::{AgentView, Page, RevisionView};
use crate::extract::{Path, Query};
use crate::state::{
    ApiState, agent_endpoints, agent_operations, agent_revisions, not_found, unavailable,
};

/// Path parameters of the org-scoped agent routes.
#[derive(serde::Deserialize, IntoParams)]
pub struct AgentPath {
    /// The organization.
    #[param(value_type = String)]
    pub org: OrgName,
    /// The agent, when the route addresses one.
    #[param(value_type = Option<String>)]
    pub agent: Option<AgentName>,
}

/// Query parameters of the agent list.
#[derive(serde::Deserialize, IntoParams)]
#[into_params(parameter_in = Query)]
pub struct AgentListQuery {
    /// Opaque cursor from the previous page.
    pub cursor: Option<String>,
    /// Page size (1-100, default 100).
    #[serde(default = "default_limit")]
    pub limit: i64,
}

/// The default page size.
fn default_limit() -> i64 {
    100
}

/// `GET /v1/orgs/{org}/agents`: one page of the agents the caller may read.
///
/// Every agent in the answer is one the caller may read; a policy that forbids
/// one removes it from the list rather than failing the request. A caller of
/// another org is refused outright: the org boundary decides the list first.
#[utoipa::path(
    get,
    path = "/v1/orgs/{org}/agents",
    tag = "agents",
    params(("org" = String, Path, description = "Organization name"), AgentListQuery),
    responses(
        (status = 200, description = "A page of agents.", body = Page<AgentView>),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such organization.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 422, description = "The cursor is not one a page returned.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_agents(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(path): Path<AgentPath>,
    Query(query): Query<AgentListQuery>,
) -> Response {
    let after = match crate::dto::decode_cursor(query.cursor) {
        Ok(after) => after,
        Err(problem) => return crate::problem_response(problem),
    };
    match agents_page(&state, &principal, &path, after.as_deref(), query.limit).await {
        Ok((items, next)) => Json(Page {
            items,
            next_cursor: crate::dto::encode_cursor(next),
        })
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/orgs/{org}/agents/{agent}`: a one-item page holding the agent.
///
/// Answers like [`list_agents`] restricted to the named agent: 404 when the
/// org has no such agent, an empty page when policy forbids reading it.
#[utoipa::path(
    get,
    path = "/v1/orgs/{org}/agents/{agent}",
    tag = "agents",
    params(
        ("org" = String, Path, description = "Organization name"),
        ("agent" = String, Path, description = "Agent name"),
    ),
    responses(
        (status = 200, description = "A page holding the agent.", body = Page<AgentView>),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such organization or agent.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_agent(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(path): Path<AgentPath>,
) -> Response {
    match agents_page(&state, &principal, &path, None, 1).await {
        Ok((items, _)) => Json(Page::last(items)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// One page of the agents `path` addresses that the caller may read, and the
/// name the next page starts after (§14.1). Shared by REST and MCP.
///
/// Agents are taken in name order after `after`; the page skips those the
/// caller may not read and holds up to `limit` readable ones. The list is one
/// admission decision, audited once whatever the page holds (§7.4).
pub(crate) async fn agents_page(
    state: &ApiState,
    principal: &Principal,
    path: &AgentPath,
    after: Option<&str>,
    limit: i64,
) -> Result<(Vec<AgentView>, Option<String>), Problem> {
    let limit = usize::try_from(limit.clamp(1, 100)).expect("a clamped limit fits");
    let authorizer = state.engine.authz.authorizer(&path.org).await?;
    admit_list(
        &authorizer,
        state.store(),
        principal,
        Action::AgentRead,
        &path.org,
    )
    .await?;
    let mut rows = load_rows(state, path).await?;
    // Byte order, so the cursor comparison agrees with the sort whatever the
    // database collation.
    rows.sort_by(|left, right| left.name.cmp(&right.name));
    let mut rows = rows
        .into_iter()
        .filter(|row| after.is_none_or(|after| row.name.as_str() > after))
        .peekable();
    let mut items = Vec::new();
    let mut withheld = 0;
    let mut next = None;
    while let Some(row) = rows.next() {
        let Ok(project) = ProjectName::new(row.project.clone()) else {
            continue;
        };
        let Ok(name) = AgentName::new(row.name.clone()) else {
            continue;
        };
        let decision = authorizer.evaluate(&AuthzRequest {
            principal: principal.clone(),
            action: Action::AgentRead,
            resource: Resource::Agent {
                org: path.org.clone(),
                project: project.clone(),
                agent: name.clone(),
            },
            context: AuthzContext::default(),
        });
        if !decision.allowed {
            withheld += 1;
            continue;
        }
        let revisions = agent_revisions(state.store(), &path.org, &row.name).await?;
        let endpoints = agent_endpoints(state.store(), &path.org, &row.name).await?;
        let operations = agent_operations(state.store(), &path.org, &row.name, &endpoints).await?;
        let mut summary: crate::dto::AgentSpecSummary = serde::Deserialize::deserialize(&row.spec)
            .map_err(|err| unavailable(format!("invalid stored agent summary: {err}")))?;
        items.push(AgentView {
            name,
            project,
            model: summary.take_model(),
            trust: summary.trust,
            calls: summary.calls,
            grants: summary.grants,
            labels: row.labels,
            sessions: summary.sessions,
            description: summary.description,
            revisions: redact_conditions(revisions),
            endpoints,
            operations,
            compiled_revision_hash: None,
        });
        if items.len() == limit {
            if rows.peek().is_some() {
                next = Some(row.name);
            }
            break;
        }
    }
    audit_list(
        state.store(),
        principal,
        &ListDecision {
            action: Action::AgentRead,
            collection: &format!("orgs/{}/agents", path.org),
            shown: items.len(),
            withheld,
        },
        None,
    )
    .await
    .map_err(crate::state::unavailable_store)?;
    Ok((items, next))
}

/// Reads the agent rows the route addresses, or the problem that stopped it.
async fn load_rows(
    state: &ApiState,
    path: &AgentPath,
) -> Result<Vec<daimyo_store::agents::AgentRow>, daimyo_types::problem::Problem> {
    let mut tx = state
        .store()
        .org_tx(&path.org)
        .await
        .map_err(|err| unavailable(format!("database error: {err}")))?;
    match path.agent.as_ref() {
        Some(agent) => match agents::get(&mut tx, path.org.as_str(), agent.as_str()).await {
            Ok(Some(row)) => Ok(vec![row]),
            Ok(None) => Err(not_found("agent", agent)),
            Err(err) => Err(unavailable(format!("database error: {err}"))),
        },
        None => agents::list(&mut tx, path.org.as_str())
            .await
            .map_err(|err| unavailable(format!("database error: {err}"))),
    }
}

/// Drops conditions from the listing; they belong to the single-agent route.
fn redact_conditions(revisions: Vec<RevisionView>) -> Vec<RevisionView> {
    revisions
        .into_iter()
        .map(|mut revision| {
            revision.conditions.clear();
            revision
        })
        .collect()
}
