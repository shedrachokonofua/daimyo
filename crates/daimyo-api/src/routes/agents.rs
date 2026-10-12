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
use utoipa::IntoParams;

use crate::dto::{AgentView, Page, RevisionView};
use crate::extract::Path;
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

/// `GET /v1/orgs/{org}/agents`.
///
/// Every agent in the answer is one the caller may read; a policy that forbids
/// one removes it from the list rather than failing the request. A caller of
/// another org is refused outright: the org boundary decides the list first.
#[utoipa::path(
    get,
    path = "/v1/orgs/{org}/agents",
    tag = "agents",
    params(("org" = String, Path, description = "Organization name")),
    responses(
        (status = 200, description = "A page of agents.", body = Page<AgentView>),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such organization.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_agents(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(path): Path<AgentPath>,
) -> Response {
    let authorizer = match state.engine.authz.authorizer(&path.org).await {
        Ok(authorizer) => authorizer,
        Err(problem) => return crate::problem_response(problem),
    };
    if let Err(problem) = admit_list(
        &authorizer,
        state.store(),
        &principal,
        Action::AgentRead,
        &path.org,
    )
    .await
    {
        return crate::problem_response(problem);
    }
    let rows = match load_rows(&state, &path).await {
        Ok(rows) => rows,
        Err(problem) => return crate::problem_response(problem),
    };

    let mut items = Vec::with_capacity(rows.len());
    let mut withheld = 0;
    for row in rows {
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
                project,
                agent: name.clone(),
            },
            context: AuthzContext::default(),
        });
        if !decision.allowed {
            withheld += 1;
            continue;
        }
        let revisions = match agent_revisions(state.store(), &path.org, &row.name).await {
            Ok(revisions) => revisions,
            Err(problem) => return crate::problem_response(problem),
        };
        let endpoints = match agent_endpoints(state.store(), &path.org, &row.name).await {
            Ok(endpoints) => endpoints,
            Err(problem) => return crate::problem_response(problem),
        };
        let operations =
            match agent_operations(state.store(), &path.org, &row.name, &endpoints).await {
                Ok(operations) => operations,
                Err(problem) => return crate::problem_response(problem),
            };
        items.push(AgentView {
            name,
            project: ProjectName::new(row.project).expect("the project parsed above"),
            description: row
                .spec
                .get("description")
                .and_then(serde_json::Value::as_str)
                .map(str::to_owned),
            revisions: redact_conditions(revisions),
            endpoints,
            operations,
        });
    }
    if let Err(problem) = audit_list(
        state.store(),
        &principal,
        &ListDecision {
            action: Action::AgentRead,
            collection: &format!("orgs/{}/agents", path.org),
            shown: items.len(),
            withheld,
        },
        None,
    )
    .await
    {
        return crate::problem_response(crate::state::unavailable_store(problem));
    }
    Json(Page::last(items)).into_response()
}

/// `GET /v1/orgs/{org}/agents/{agent}` — a one-item page holding the agent.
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
    state: State<Arc<ApiState>>,
    principal: axum::Extension<Principal>,
    path: Path<AgentPath>,
) -> Response {
    list_agents(state, principal, path).await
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
