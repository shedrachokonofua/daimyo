//! Data store routes (roadmap P1b #21–#26): StateStore records with
//! projections and counters, DocStore documents with stale-read refusal,
//! fork / diff / merge and an observe feed, attachments and machine
//! subscriptions. Every call is decided by Cedar (`DataStore`, `state::*`,
//! `doc::*`) and, when pg_cedar is installed, again by the database.

use std::sync::Arc;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use daimyo_engine::stores::doc::{DocPatch, ForkDoc, MergeDoc};
use daimyo_engine::stores::{AttachDataStore, CreateDataStore, StateQuery, StateWrite, Subscribe};
use daimyo_types::ids::{OrgName, ProjectName};
use daimyo_types::principal::Principal;
use serde::Deserialize;

use crate::extract::{Json, Path, Query};
use crate::state::ApiState;

fn respond<T: serde::Serialize>(result: Result<T, daimyo_types::problem::Problem>) -> Response {
    match result {
        Ok(body) => Json(body).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/data-stores` query.
#[derive(Debug, Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct ListDataStores {
    /// Org.
    pub org: String,
    /// Project.
    pub project: String,
}

/// `POST /v1/data-stores`: creates a StateStore or DocStore.
///
/// `{org, project, name, kind: state|doc, scope?: org|project|swarm|session,
/// scopeId?, spec?: {limits, projections}}`. A swarm- or session-scoped
/// store closes with its host. A DocStore uses pg_loro CRDT documents when
/// the database has it, per-key versions otherwise.
#[utoipa::path(
    post,
    path = "/v1/data-stores",
    tag = "data-stores",
    request_body = Object,
    responses(
        (status = 200, description = "The store.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The name is taken.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid store.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn create_data_store(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Json(req): Json<CreateDataStore>,
) -> Response {
    respond(state.data_stores().create(&principal, &req).await)
}

/// `GET /v1/data-stores`: the project's stores the caller can read.
#[utoipa::path(
    get,
    path = "/v1/data-stores",
    tag = "data-stores",
    params(ListDataStores),
    responses(
        (status = 200, description = "The stores.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_data_stores(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Query(q): Query<ListDataStores>,
) -> Response {
    let (Ok(org), Ok(project)) = (OrgName::new(&q.org), ProjectName::new(&q.project)) else {
        return Json(serde_json::json!({ "items": [] })).into_response();
    };
    respond(
        state
            .data_stores()
            .list(&principal, &org, &project)
            .await
            .map(|items| serde_json::json!({ "items": items })),
    )
}

/// `GET /v1/data-stores/{name}`.
#[utoipa::path(
    get,
    path = "/v1/data-stores/{name}",
    tag = "data-stores",
    params(("name" = String, Path, description = "Store name")),
    responses(
        (status = 200, description = "The store.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such store.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_data_store(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(name): Path<String>,
) -> Response {
    respond(state.data_stores().get(&principal, &name).await)
}

/// `DELETE /v1/data-stores/{name}`: closes the store and revokes every grant.
#[utoipa::path(
    delete,
    path = "/v1/data-stores/{name}",
    tag = "data-stores",
    params(("name" = String, Path, description = "Store name")),
    responses(
        (status = 204, description = "Closed."),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such store.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn close_data_store(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(name): Path<String>,
) -> Response {
    match state.data_stores().close(&principal, &name).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `PUT /v1/data-stores/{name}/attachments`: grants the store to a task,
/// session, swarm or workflow (`{workloadKind, workloadId, access?, fields?,
/// upkeep?}`). Nothing is inherited; a task can pass on only what it holds.
#[utoipa::path(
    put,
    path = "/v1/data-stores/{name}/attachments",
    tag = "data-stores",
    params(("name" = String, Path, description = "Store name")),
    request_body = Object,
    responses(
        (status = 200, description = "The attachment.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such store or workload.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn attach_data_store(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(name): Path<String>,
    Json(req): Json<AttachDataStore>,
) -> Response {
    respond(state.data_stores().attach(&principal, &name, &req).await)
}

/// `DELETE /v1/data-stores/{name}/attachments/{kind}/{id}`: revokes.
#[utoipa::path(
    delete,
    path = "/v1/data-stores/{name}/attachments/{kind}/{id}",
    tag = "data-stores",
    params(
        ("name" = String, Path, description = "Store name"),
        ("kind" = String, Path, description = "task, session, swarm or workflow"),
        ("id" = String, Path, description = "Workload id"),
    ),
    responses(
        (status = 204, description = "Revoked."),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such attachment.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn detach_data_store(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path((name, kind, id)): Path<(String, String, String)>,
) -> Response {
    match state
        .data_stores()
        .detach(&principal, &name, &kind, &id)
        .await
    {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `PUT /v1/data-stores/{name}/subscriptions`: a session's or swarm's
/// machine hears `store` events for changes, delivered in the writing
/// transaction (`{session | swarm, collection?}`).
#[utoipa::path(
    put,
    path = "/v1/data-stores/{name}/subscriptions",
    tag = "data-stores",
    params(("name" = String, Path, description = "Store name")),
    request_body = Object,
    responses(
        (status = 200, description = "The subscription.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such store or machine.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn subscribe_data_store(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(name): Path<String>,
    Json(req): Json<Subscribe>,
) -> Response {
    respond(state.data_stores().subscribe(&principal, &name, &req).await)
}

/// `GET /v1/data-stores/{name}/records/{collection}/{id}`.
#[utoipa::path(
    get,
    path = "/v1/data-stores/{name}/records/{collection}/{id}",
    tag = "data-stores",
    params(
        ("name" = String, Path, description = "Store name"),
        ("collection" = String, Path, description = "Collection"),
        ("id" = String, Path, description = "Record id"),
    ),
    responses(
        (status = 200, description = "The record, disclosed fields only.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such record.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_record(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path((name, collection, id)): Path<(String, String, String)>,
) -> Response {
    respond(
        state
            .data_stores()
            .read(&principal, &name, &collection, &id)
            .await,
    )
}

/// `PUT /v1/data-stores/{name}/records/{collection}/{id}`: `put` (with
/// `expectedVersion`, `0` creates), `patch` (RFC 7396), `delete`
/// (tombstone), `restore`, or a bounded `inc` / `dec` counter step.
/// `requestId` makes retries return the original receipt.
#[utoipa::path(
    put,
    path = "/v1/data-stores/{name}/records/{collection}/{id}",
    tag = "data-stores",
    params(
        ("name" = String, Path, description = "Store name"),
        ("collection" = String, Path, description = "Collection"),
        ("id" = String, Path, description = "Record id"),
    ),
    request_body = Object,
    responses(
        (status = 200, description = "The committed version.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such store or record.", body = crate::dto::ProblemDoc),
        (status = 409, description = "Version conflict or counter bound.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid write.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn put_record(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path((name, collection, id)): Path<(String, String, String)>,
    Json(req): Json<StateWrite>,
) -> Response {
    respond(
        state
            .data_stores()
            .write(&principal, &name, &collection, &id, &req)
            .await,
    )
}

/// `GET /v1/data-stores/{name}/records/{collection}/{id}/history`.
#[utoipa::path(
    get,
    path = "/v1/data-stores/{name}/records/{collection}/{id}/history",
    tag = "data-stores",
    params(
        ("name" = String, Path, description = "Store name"),
        ("collection" = String, Path, description = "Collection"),
        ("id" = String, Path, description = "Record id"),
    ),
    responses(
        (status = 200, description = "Versions, newest first.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such store.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn record_history(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path((name, collection, id)): Path<(String, String, String)>,
) -> Response {
    respond(
        state
            .data_stores()
            .history(&principal, &name, &collection, &id)
            .await
            .map(|items| serde_json::json!({ "items": items })),
    )
}

/// `POST /v1/data-stores/{name}/projections/{projection}/query`: declared
/// aliases only, at most 100 rows a page, keyset cursor.
#[utoipa::path(
    post,
    path = "/v1/data-stores/{name}/projections/{projection}/query",
    tag = "data-stores",
    params(
        ("name" = String, Path, description = "Store name"),
        ("projection" = String, Path, description = "Projection"),
    ),
    request_body = Object,
    responses(
        (status = 200, description = "A page.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such store or projection.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The projection changed.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid query.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn query_projection(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path((name, projection)): Path<(String, String)>,
    Json(req): Json<StateQuery>,
) -> Response {
    respond(
        state
            .data_stores()
            .query(&principal, &name, &projection, &req)
            .await,
    )
}

/// `GET /v1/data-stores/{name}/docs/{doc}`: the document and its version.
#[utoipa::path(
    get,
    path = "/v1/data-stores/{name}/docs/{doc}",
    tag = "data-stores",
    params(
        ("name" = String, Path, description = "Store name"),
        ("doc" = String, Path, description = "Document"),
    ),
    responses(
        (status = 200, description = "The document.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such store.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_doc(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path((name, doc)): Path<(String, String)>,
) -> Response {
    respond(state.data_stores().doc_get(&principal, &name, &doc).await)
}

/// `POST /v1/data-stores/{name}/docs/{doc}/patch`: one change of ops.
/// With `readVersion`, edits to anything changed since are refused (`409`,
/// `code: stale_read`, SQLSTATE 40001) unless `onStale: merge`.
#[utoipa::path(
    post,
    path = "/v1/data-stores/{name}/docs/{doc}/patch",
    tag = "data-stores",
    params(
        ("name" = String, Path, description = "Store name"),
        ("doc" = String, Path, description = "Document"),
    ),
    request_body = Object,
    responses(
        (status = 200, description = "The new version.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such store.", body = crate::dto::ProblemDoc),
        (status = 409, description = "Stale read or counter bound.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid ops.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn patch_doc(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path((name, doc)): Path<(String, String)>,
    Json(req): Json<DocPatch>,
) -> Response {
    respond(
        state
            .data_stores()
            .doc_patch(&principal, &name, &doc, &req)
            .await,
    )
}

/// `GET /v1/data-stores/{name}/docs/{doc}/changes` query.
#[derive(Debug, Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct ChangesQuery {
    /// The previous page's `next`.
    pub after: Option<String>,
}

/// `GET /v1/data-stores/{name}/docs/{doc}/changes?after=`: committed changes.
#[utoipa::path(
    get,
    path = "/v1/data-stores/{name}/docs/{doc}/changes",
    tag = "data-stores",
    params(
        ("name" = String, Path, description = "Store name"),
        ("doc" = String, Path, description = "Document"),
        ChangesQuery,
    ),
    responses(
        (status = 200, description = "Changes and the next cursor.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such store.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn doc_changes(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path((name, doc)): Path<(String, String)>,
    Query(q): Query<ChangesQuery>,
) -> Response {
    respond(
        state
            .data_stores()
            .doc_observe(&principal, &name, &doc, q.after.as_deref())
            .await,
    )
}

/// `POST /v1/data-stores/{name}/fork`: a branch of every document.
#[utoipa::path(
    post,
    path = "/v1/data-stores/{name}/fork",
    tag = "data-stores",
    params(("name" = String, Path, description = "Store name")),
    request_body = Object,
    responses(
        (status = 200, description = "The fork.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such store.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The name is taken.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn fork_doc_store(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(name): Path<String>,
    Json(req): Json<ForkDoc>,
) -> Response {
    respond(state.data_stores().doc_fork(&principal, &name, &req).await)
}

/// `GET /v1/data-stores/{fork}/diff`: the fork's changes and conflicts.
#[utoipa::path(
    get,
    path = "/v1/data-stores/{name}/diff",
    tag = "data-stores",
    params(("name" = String, Path, description = "Fork name")),
    responses(
        (status = 200, description = "The changes.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such store.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn diff_doc_store(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(name): Path<String>,
) -> Response {
    respond(state.data_stores().doc_diff(&principal, &name).await)
}

/// `POST /v1/data-stores/{fork}/merge`: `{dryRun}` proposes; otherwise
/// applies, refusing the whole merge on any conflict (`stale_read`).
#[utoipa::path(
    post,
    path = "/v1/data-stores/{name}/merge",
    tag = "data-stores",
    params(("name" = String, Path, description = "Fork name")),
    request_body = Object,
    responses(
        (status = 200, description = "The proposal or the merge.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such store.", body = crate::dto::ProblemDoc),
        (status = 409, description = "Conflicts.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn merge_doc_store(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path(name): Path<String>,
    Json(req): Json<MergeDoc>,
) -> Response {
    respond(state.data_stores().doc_merge(&principal, &name, &req).await)
}

/// Body of `PUT /v1/swarms/{id}/memory-upkeep/{store}`.
#[derive(Debug, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SwarmUpkeepRequest {
    /// Whether member turns feed the store's dreaming.
    pub upkeep: bool,
}

/// `PUT /v1/swarms/{id}/memory-upkeep/{store}`: opts the swarm's member
/// turns into a memory store's dreaming, over verified outcomes only.
#[utoipa::path(
    put,
    path = "/v1/swarms/{id}/memory-upkeep/{store}",
    tag = "swarms",
    params(
        ("id" = String, Path, description = "Swarm id"),
        ("store" = String, Path, description = "Memory store"),
    ),
    request_body = SwarmUpkeepRequest,
    responses(
        (status = 200, description = "The setting.", body = Object),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such swarm or store.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn put_swarm_memory_upkeep(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<Principal>,
    Path((id, store)): Path<(String, String)>,
    Json(req): Json<SwarmUpkeepRequest>,
) -> Response {
    let Ok(id) = id.parse::<daimyo_types::ids::SwarmId>() else {
        return crate::problem_response(crate::state::not_found("swarm", id));
    };
    respond(
        state
            .data_stores()
            .set_swarm_memory_upkeep(&principal, &id, &store, req.upkeep)
            .await,
    )
}
