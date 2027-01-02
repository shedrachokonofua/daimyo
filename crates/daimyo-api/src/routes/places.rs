//! Lease group routes: the places apps hold by their own key, and who holds
//! and waits (docs/specs/2026-12-23-lease-groups-design.md).

use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use daimyo_engine::places::{Numbered, PutPlace, Rank};
use daimyo_types::ids::{OrgName, ProjectName};
use daimyo_types::principal::Principal;
use serde::{Deserialize, Serialize};

use crate::extract::{Json, Path, Query};
use crate::state::ApiState;

/// Path parameters of an app's place.
#[derive(Deserialize, utoipa::IntoParams)]
pub struct PlacePath {
    /// The organization.
    #[param(value_type = String)]
    pub org: OrgName,
    /// The project whose key it is.
    #[param(value_type = String)]
    pub project: ProjectName,
    /// The app's own key.
    pub key: String,
}

/// The ask a call is about. An outdated number is refused.
#[derive(Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct PlaceNumber {
    /// The place's `number`, as the last answer had it.
    pub number: i64,
}

/// What a place ends with: one of the two.
#[derive(utoipa::ToSchema)]
#[allow(dead_code)]
pub struct FollowsDoc {
    /// A workflow run, with its continuations.
    pub run: Option<String>,
    /// A swarm.
    pub swarm: Option<String>,
}

/// The signal a run gets when the place is granted.
#[derive(utoipa::ToSchema)]
#[allow(dead_code)]
pub struct WakeDoc {
    /// The workflow run.
    pub run: String,
    /// The signal's name. Its input is `{kind, key, group, number}`.
    pub name: String,
}

/// Body of `PUT …/places/{key}`. What is absent stays as it is.
#[derive(utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct PutPlaceDoc {
    /// The group; naming another one hands the place over.
    pub group: String,
    /// The number of the ask the caller knows. A handover, and asking again
    /// for a place that rests, need it.
    pub number: Option<i64>,
    /// 1 goes first, 5 last; 3 when never given.
    pub priority: Option<i16>,
    /// Shares the places of one priority evenly between keys. Everyone without
    /// a key counts as one key.
    pub fairness_key: Option<String>,
    /// When the work began: the order within a fairness key.
    #[schema(format = DateTime)]
    pub since: Option<String>,
    /// What the place ends with. A key that has a place already changes this
    /// with its `number` only.
    pub follows: Option<FollowsDoc>,
    /// Or, following nothing, when nobody asks for this long, e.g. `1h`
    /// (default `1h`, max `7d`).
    pub ttl: Option<String>,
    /// Whom to signal when the place is granted.
    pub wake: Option<WakeDoc>,
    /// Resumes a place resting in this group through the queue (respecting
    /// `capacity` and priority order), or registers an untracked
    /// open swarm (`registered`).
    pub continuing: Option<bool>,
}

/// One holder or waiter.
#[derive(utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct PlaceDoc {
    /// Group.
    pub group: String,
    /// `waiting`, `held` or `resting`.
    pub state: String,
    /// The key of an app's place.
    pub key: Option<String>,
    /// The number of its last ask.
    pub number: Option<i64>,
    /// What it ends with.
    pub follows: Option<FollowsDoc>,
    /// The task of an agent turn.
    pub task: Option<String>,
    /// Project.
    pub project: Option<String>,
    /// Agent of the turn.
    pub agent: Option<String>,
    /// Swarm of the turn.
    pub swarm: Option<String>,
    /// Session of the turn.
    pub session: Option<String>,
    /// 1 (first) to 5.
    pub priority: i16,
    /// Fairness key; absent for the shared one.
    pub fairness_key: Option<String>,
    /// Explicit order within this priority, when supplied.
    pub order_key: Option<String>,
    /// When the work began.
    #[schema(format = DateTime)]
    pub since: String,
    /// When it asked for a place in this group.
    #[schema(format = DateTime)]
    pub asked_at: String,
    /// When it got its place.
    #[schema(format = DateTime)]
    pub granted_at: Option<String>,
    /// When it ends unless its app asks again.
    #[schema(format = DateTime)]
    pub expires_at: Option<String>,
    /// 1 for the next waiter to get a place.
    pub position: Option<usize>,
    /// Why it waits, or why its place does not count.
    pub reason: Option<String>,
}

/// One lease group with everyone in it.
#[derive(utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct LeaseGroupDoc {
    /// Name.
    pub name: String,
    /// Whether the Org still has it. If not, it limits nothing.
    pub configured: bool,
    /// Places anyone matching this group may take.
    pub capacity: u32,
    /// The projects that may use it.
    pub projects: Vec<String>,
    /// Turn agents matched by this group. Empty matches any agent in `projects`.
    pub agents: Vec<String>,
    /// Turn operations matched by this group. Empty matches any operation.
    pub operations: Vec<String>,
    /// Turn operations served first within the shared capacity, after overdue work.
    pub preferred_operations: Vec<String>,
    /// `turn`: every matching agent turn takes one. Absent: an app asks.
    pub lifetime: Option<String>,
    /// Who has waited this long goes next; a day when absent.
    pub overdue_after: Option<String>,
    /// Places in use.
    pub in_use: usize,
    /// Who holds a place, then the line in its order, then the places that
    /// rest: `state` tells them apart.
    pub places: Vec<PlaceDoc>,
}

/// The org's lease groups.
#[derive(Serialize, utoipa::ToSchema)]
pub struct LeaseGroupsDoc {
    /// Empty when the Org has none for the caller's projects.
    #[schema(value_type = Vec<LeaseGroupDoc>)]
    pub groups: Vec<daimyo_store::lease_groups::GroupView>,
}

/// The ask a call is about. An outdated number is refused.
#[derive(utoipa::ToSchema)]
#[allow(dead_code)]
pub struct PlaceNumberDoc {
    /// The place's `number`, as the last answer had it.
    pub number: i64,
}

fn answer<T: Serialize>(result: Result<T, daimyo_types::problem::Problem>) -> Response {
    match result {
        Ok(body) => Json(body).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/orgs/{org}/lease-groups` — who holds and who waits, and why.
#[utoipa::path(
    get,
    path = "/v1/orgs/{org}/lease-groups",
    tag = "places",
    params(("org" = String, Path, description = "Organization name")),
    responses(
        (status = 200, description = "The groups of the projects the caller may start swarms in.", body = LeaseGroupsDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 404, description = "The token is for another org.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn lease_groups(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(org): Path<OrgName>,
) -> Response {
    let groups = state.places().groups(&principal, &org).await;
    answer(groups.map(|groups| LeaseGroupsDoc { groups }))
}

/// `GET …/places/{key}`.
#[utoipa::path(
    get,
    path = "/v1/orgs/{org}/projects/{project}/places/{key}",
    tag = "places",
    params(PlacePath),
    responses(
        (status = 200, description = "The key's place, with its position while it waits.", body = PlaceDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 404, description = "The key has no place and waits for none.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_place(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(path): Path<PlacePath>,
) -> Response {
    let places = state.places();
    answer(
        places
            .get(&principal, &path.org, &path.project, &path.key)
            .await,
    )
}

/// `PUT …/places/{key}` — asks for a place, changes the ask, hands it over to
/// another group, or goes on with work whose place rests. Asking again for the
/// same changes nothing.
#[utoipa::path(
    put,
    path = "/v1/orgs/{org}/projects/{project}/places/{key}",
    tag = "places",
    params(PlacePath),
    request_body = PutPlaceDoc,
    responses(
        (status = 200, description = "The place as it is now: `waiting`, `held` or `resting`.", body = PlaceDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such group for the project, or a number for a key without a place.", body = crate::dto::ProblemDoc),
        (status = 409, description = "`code` says why: `place_number`, `place_not_resting` or `place_owner_ended`.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid input.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn put_place(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(path): Path<PlacePath>,
    Json(body): Json<PutPlace>,
) -> Response {
    let places = state.places();
    answer(
        places
            .put(&principal, &path.org, &path.project, &path.key, &body)
            .await,
    )
}

/// `POST …/places/{key}/rest` — gives a held place back for a while. The key
/// may resume later with `continuing`, keeping its `since` when re-entering
/// the queue.
#[utoipa::path(
    post,
    path = "/v1/orgs/{org}/projects/{project}/places/{key}/rest",
    tag = "places",
    params(PlacePath),
    request_body = PlaceNumberDoc,
    responses(
        (status = 200, description = "The place, which rests.", body = PlaceDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 404, description = "The key has no place.", body = crate::dto::ProblemDoc),
        (status = 409, description = "`place_number` or `place_not_held`.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn rest_place(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(path): Path<PlacePath>,
    Json(body): Json<Numbered>,
) -> Response {
    let places = state.places();
    answer(
        places
            .rest(&principal, &path.org, &path.project, &path.key, body.number)
            .await,
    )
}

/// `DELETE …/places/{key}` — cancels an ask or gives a place back for good. A
/// key without a place is answered the same way.
#[utoipa::path(
    delete,
    path = "/v1/orgs/{org}/projects/{project}/places/{key}",
    tag = "places",
    params(PlacePath, PlaceNumber),
    responses(
        (status = 204, description = "The key has no place."),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 409, description = "`place_number`: the key asked again since.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn delete_place(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(path): Path<PlacePath>,
    Query(query): Query<PlaceNumber>,
) -> Response {
    let places = state.places();
    let number = query.number;
    done(
        places
            .remove(&principal, &path.org, &path.project, &path.key, number)
            .await,
    )
}

/// Body of `PUT /v1/swarms/{id}/rank` and `PUT /v1/tasks/{id}/rank`. What is
/// absent is inherited.
#[derive(utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
#[allow(dead_code)]
pub struct RankDoc {
    /// 1 goes first, 5 last.
    pub priority: Option<i16>,
    /// Shares the places of one priority evenly between keys.
    pub fairness_key: Option<String>,
    /// Ascending byte order within a priority. Actual wait time still counts toward promotion.
    pub order_key: Option<String>,
}

fn done(result: Result<(), daimyo_types::problem::Problem>) -> Response {
    match result {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `PUT /v1/swarms/{id}/rank` — how the swarm's turns stand in their lease
/// group, at once also for those that wait.
#[utoipa::path(
    put,
    path = "/v1/swarms/{id}/rank",
    tag = "places",
    params(("id" = String, Path, description = "Swarm id")),
    request_body = RankDoc,
    responses(
        (status = 204, description = "Set."),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Not permitted, or an agent.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid input.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn put_swarm_rank(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(id): Path<daimyo_types::ids::SwarmId>,
    Json(body): Json<Rank>,
) -> Response {
    done(state.swarms().rank(&principal, &id, &body).await)
}

/// `PUT /v1/tasks/{id}/rank` — the same for one task and the agents it calls.
#[utoipa::path(
    put,
    path = "/v1/tasks/{id}/rank",
    tag = "places",
    params(("id" = String, Path, description = "Task id")),
    request_body = RankDoc,
    responses(
        (status = 204, description = "Set."),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Not permitted, or an agent.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such task.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid input.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn put_task_rank(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(id): Path<daimyo_types::ids::TaskId>,
    Json(body): Json<Rank>,
) -> Response {
    done(state.admission().rank(&principal, &id, &body).await)
}
