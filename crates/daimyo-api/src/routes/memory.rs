//! Memory store routes: stores, documents, versions, restore, sync, search
//! and dreams (§11c.3).
//!
//! `{store}` is the store's *name*, unique inside the org, and a document path
//! is a wildcard capture (`{*path}` keeps a leading slash, which no document
//! path has). `:sync`, `:search` and `:dream` are `:verb` suffixes of the
//! `{store}` segment, so one POST handler receives them and strips them, the
//! way `POST /v1/tasks/{id}:cancel` arrives inside the id.
//!
//! A user token names no org of its own, so the routes that carry no
//! `{org}` segment take the org from `?org=`, exactly as `/v1/tasks` does;
//! a task token carries its own org and needs no parameter.
use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Utc};
use daimyo_engine::memory::{
    CreateStore, ListMemories, ListVersions, Matched, MemoryView, SearchHit, SearchQuery, StoreView,
};
use daimyo_types::ids::{OrgName, ProjectName};
use daimyo_types::memory::{BaselineDoc, DreamKind, SyncChange, SyncRequest};
use daimyo_types::problem::{Problem, ProblemKind};
use serde::{Deserialize, Serialize};
use std::sync::Arc;

use crate::dto::Page;
use crate::extract::{Bytes, Json, Path, Query};

/// The default page size.
fn default_limit() -> i64 {
    100
}

/// The default number of search hits.
fn default_hits() -> i64 {
    10
}

/// Path parameters of the org's store collection.
#[derive(Deserialize, utoipa::IntoParams)]
pub struct OrgStoresPath {
    /// The organization.
    #[param(value_type = String)]
    pub org: OrgName,
}

/// Path parameters of one memory store.
#[derive(Deserialize, utoipa::IntoParams)]
pub struct StorePath {
    /// The store's name.
    pub store: String,
}

/// Path parameters of one memory document.
#[derive(Deserialize, utoipa::IntoParams)]
pub struct MemoryPath {
    /// The store's name.
    pub store: String,
    /// The document's path inside the store.
    pub path: String,
}

impl MemoryPath {
    /// The document path the wildcard capture names.
    ///
    /// `{*path}` keeps a leading slash, which no document path has (§11c.3).
    fn doc(&self) -> &str {
        self.path.strip_prefix('/').unwrap_or(&self.path)
    }
}

/// The document path a request names, as the wire spelled it (§11c.3).
///
/// axum percent-decodes a wildcard capture, so `a%2fb.md` would reach the
/// engine as `a/b.md`, and `a%2e%2e/x.md` as `a../x.md`. A document path is
/// never percent-encoded: the request target is refused first, so an encoded
/// byte is refused as the invalid path it spells rather than decoded.
fn document<'a>(uri: &axum::http::Uri, path: &'a MemoryPath) -> Result<&'a str, Problem> {
    if uri.path().contains('%') {
        return Err(percent_encoded());
    }
    Ok(path.doc())
}

/// The refusal a percent-encoded memory name or path gets (§11c.3).
fn percent_encoded() -> Problem {
    Problem::new(ProblemKind::InvalidInput).with_detail("a document path is not percent-encoded")
}

/// Refuses a percent-encoded document path in a query parameter, and a
/// percent-encoded store name in the path, before axum decodes either (§11c.3).
///
/// axum percent-decodes query values, so `?path=a%2e%2e/x.md` would reach
/// the engine decoded into `a../x.md`. The wire spelling is refused first,
/// exactly as the wildcard capture is, so a document path is taken
/// literally wherever the request carries it.
fn literal_query(uri: &axum::http::Uri, names: &[&str]) -> Result<(), Problem> {
    if uri.path().contains('%') {
        return Err(percent_encoded());
    }
    let Some(query) = uri.query() else {
        return Ok(());
    };
    for pair in query.split('&') {
        let Some((key, value)) = pair.split_once('=') else {
            continue;
        };
        if names.contains(&key) && value.contains('%') {
            return Err(percent_encoded());
        }
    }
    Ok(())
}

/// Query parameters of the store listing.
#[derive(Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct StoreListQuery {
    /// Only stores of this project.
    pub project: Option<String>,
    /// Opaque cursor from the previous page.
    pub cursor: Option<String>,
    /// Page size.
    #[serde(default = "default_limit")]
    pub limit: i64,
}

/// Query parameters of the document listing.
#[derive(Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct MemoriesQuery {
    /// Only paths under this prefix.
    pub path_prefix: Option<String>,
    /// Fold deeper paths into their directory at this many segments.
    pub depth: Option<u32>,
    /// Opaque cursor from the previous page.
    pub cursor: Option<String>,
    /// Page size.
    #[serde(default = "default_limit")]
    pub limit: i64,
    /// The per-user namespace to address, as the caller's `sub`.
    pub user: Option<String>,
}

/// Query parameters of a document read.
#[derive(Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct ReadQuery {
    /// The version to read; the current one when absent.
    pub version: Option<i64>,
    /// The per-user namespace to address, as the caller's `sub`.
    pub user: Option<String>,
}

/// The `user` parameter of a document mutation.
#[derive(Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct UserQuery {
    /// The per-user namespace to address, as the caller's `sub`.
    pub user: Option<String>,
}

/// Query parameters of a document write.
#[derive(Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
#[serde(rename_all = "camelCase")]
pub struct WriteQuery {
    /// The per-user namespace to address, as the caller's `sub`.
    pub user: Option<String>,
    /// Optional optimistic-concurrency guard: require the current live version
    /// to equal this value (`0` for a new or deleted document), returning 409
    /// Conflict with `currentVersion` and `contents` on mismatch.
    pub expected_version: Option<i64>,
}

/// Query parameters of the version listing.
#[derive(Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct VersionsQuery {
    /// Only this document's versions.
    pub path: Option<String>,
    /// Opaque cursor from the previous page.
    pub cursor: Option<String>,
    /// Page size.
    #[serde(default = "default_limit")]
    pub limit: i64,
    /// The per-user namespace to address, as the caller's `sub`.
    pub user: Option<String>,
}

/// A store's own upkeep settings (§11c.3): what the engine does to keep the
/// store with nobody asking. A field left out takes the server's.
#[derive(Clone, Default, Deserialize, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UpkeepDoc {
    /// Whether each namespace with new conversations is dreamed once a day.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dream: Option<bool>,
    /// The time of day the daily dream is due, `HH:MM` in `timezone`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dream_at: Option<String>,
    /// The IANA time zone `dreamAt` is read in.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timezone: Option<String>,
    /// Whether quiet conversations are observed: what they add is appended
    /// to the namespace's journal the same day. Left out, it follows `dream`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observe: Option<bool>,
    /// How many minutes a conversation has to be quiet before it is observed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub observe_after_minutes: Option<u32>,
    /// Store-specific upkeep instructions passed to the observer, dreamer,
    /// and checker (at most 4096 bytes).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub instructions: Option<String>,
}

impl From<UpkeepDoc> for daimyo_types::memory::Upkeep {
    fn from(doc: UpkeepDoc) -> Self {
        Self {
            dream: doc.dream,
            dream_at: doc.dream_at,
            timezone: doc.timezone,
            observe: doc.observe,
            observe_after_minutes: doc.observe_after_minutes,
            instructions: doc.instructions,
        }
    }
}

impl From<daimyo_types::memory::Upkeep> for UpkeepDoc {
    fn from(upkeep: daimyo_types::memory::Upkeep) -> Self {
        Self {
            dream: upkeep.dream,
            dream_at: upkeep.dream_at,
            timezone: upkeep.timezone,
            observe: upkeep.observe,
            observe_after_minutes: upkeep.observe_after_minutes,
            instructions: upkeep.instructions,
        }
    }
}

/// A store to create (§11c.3).
#[derive(Deserialize, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreateStoreDoc {
    /// The store's name, unique inside the org.
    pub name: String,
    /// The project the store belongs to.
    #[schema(value_type = String)]
    pub project: ProjectName,
    /// What the store is for.
    pub description: Option<String>,
    /// Whether changed documents are indexed for search.
    #[serde(default)]
    pub search: bool,
    /// The store's own upkeep settings.
    #[serde(default)]
    pub upkeep: UpkeepDoc,
    /// The person the store belongs to, as their `sub` or bare name
    /// (SPEC-0004). Only that person, and whoever org policy adds, may use
    /// the store. Absent, the store is shared.
    #[serde(default)]
    pub owner: Option<String>,
}

/// What to change on a store (§11c.3).
#[derive(Deserialize, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UpdateStoreDoc {
    /// The store's own upkeep settings, replacing the ones it had.
    pub upkeep: UpkeepDoc,
}

/// One memory store as the API shows it.
#[derive(Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct StoreDoc {
    /// The store's name.
    pub name: String,
    /// The org it belongs to.
    #[schema(value_type = String)]
    pub org: OrgName,
    /// The project the store belongs to.
    #[schema(value_type = String)]
    pub project: ProjectName,
    /// What the store is for.
    pub description: Option<String>,
    /// Whether the store is searchable.
    pub search: bool,
    /// How many live documents it holds.
    pub documents: i64,
    /// The store's own upkeep settings; a field left out takes the server's.
    pub upkeep: UpkeepDoc,
    /// The person the store belongs to; empty for a shared store.
    pub owner: String,
    /// The principal that created it.
    pub created_by: String,
    /// When it was created.
    #[schema(value_type = String, format = DateTime)]
    pub created_at: DateTime<Utc>,
}

/// One document, one folded directory, or one version of a document.
#[derive(Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct MemoryDoc {
    /// The document's path inside the store.
    pub path: String,
    /// The namespace it lives in.
    pub namespace: String,
    /// Whether this entry is a directory a `depth` listing folded.
    pub dir: bool,
    /// The newest version's number; `0` on a folded directory.
    pub version: i64,
    /// The newest version's content hash; absent on a tombstone or directory.
    pub sha256: Option<String>,
    /// The size in bytes: the document's, or a directory's total.
    pub size_bytes: i64,
    /// Whether the document is deleted.
    pub deleted: bool,
    /// The principal that wrote the newest version.
    pub author: Option<String>,
    /// The task that wrote it, when a task did.
    pub task_id: Option<String>,
    /// The session turn that wrote it, when a session did.
    pub session_id: Option<String>,
    /// When the newest version was written.
    #[schema(value_type = String, format = DateTime)]
    pub updated_at: DateTime<Utc>,
    /// When the document first appeared.
    #[schema(value_type = String, format = DateTime)]
    pub created_at: DateTime<Utc>,
}

/// A document to restore (§11c.3).
#[derive(Deserialize, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RestoreDoc {
    /// The document's path inside the store.
    pub path: String,
    /// The version to restore.
    pub version: i64,
}

/// One reported change of a sync report (§11c.3).
///
/// The sidecar omits `deleted` when false and `sizeBytes` when 0, so both
/// carry a default; the report's hash is a hint, and the engine reads the
/// uploaded object back rather than trusting it.
#[derive(Deserialize, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SyncChangeDoc {
    /// The document's path inside the store.
    pub path: String,
    /// The sha256 the sidecar computed, absent for a deletion.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sha256: Option<String>,
    /// The size the sidecar measured, in bytes.
    #[serde(default)]
    pub size_bytes: i64,
    /// Whether the document was removed from the mount.
    #[serde(default)]
    pub deleted: bool,
    /// The sha256 of the stored version the mount's copy started from,
    /// absent for a document the mount created.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_sha256: Option<String>,
}

/// One document a mount believes the store holds.
#[derive(Deserialize, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct KnownDocDoc {
    /// The document's path inside the store.
    pub path: String,
    /// The sha256 of the version the mount holds.
    pub sha256: String,
    /// Its size, in bytes.
    #[serde(default)]
    pub size_bytes: i64,
}

/// A sync report: what one mount's sync changed (§11c.3).
#[derive(Deserialize, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SyncReportDoc {
    /// The changed documents, at most 256 of them.
    pub changes: Vec<SyncChangeDoc>,
    /// What the mount believes the store holds. Present, the answer carries
    /// the store's current documents and a change whose copy started from an
    /// older version than the store's is merged rather than replacing it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub known: Option<Vec<KnownDocDoc>>,
}

/// One live document of the mounted namespace after a sync.
#[derive(Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CurrentDocDoc {
    /// The document's path inside the store.
    pub path: String,
    /// The current version's sha256.
    pub sha256: String,
    /// The current version's size, in bytes.
    pub size_bytes: i64,
    /// When the current version was written, in Unix seconds.
    pub modified: i64,
    /// A presigned GET of the current body, when the mount's copy differs.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

/// What a sync recorded (§11c.3).
#[derive(Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SyncSummaryDoc {
    /// New versions the sync recorded.
    pub versions: u64,
    /// Reported documents whose content had not changed.
    pub unchanged: u64,
    /// Reported documents the engine refused: too large, unreadable, or a
    /// path the mount may not write.
    pub refused: u64,
    /// Reported documents the store had changed since the mount's copy
    /// started: merged, or, for a deletion, kept.
    pub merged: u64,
    /// The namespace's live documents, when the report carried `known`.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub current: Option<Vec<CurrentDocDoc>>,
}

/// A search request (§11c.3).
#[derive(Deserialize, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SearchDoc {
    /// The text to search for.
    pub query: String,
    /// How many hits to return, at most 50.
    pub limit: Option<i64>,
    /// Only paths under this prefix.
    #[serde(default, alias = "path_prefix")]
    pub path_prefix: Option<String>,
    /// The per-user namespace to address, as the caller's `sub`.
    pub user: Option<String>,
}

/// Which pass of a hybrid search found a hit.
#[derive(Serialize, utoipa::ToSchema)]
#[serde(rename_all = "lowercase")]
pub enum MatchedDoc {
    /// Full text only.
    Text,
    /// The embedding only.
    Vector,
    /// Both passes.
    Both,
}

/// One search hit.
#[derive(Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SearchHitDoc {
    /// The document's path.
    pub path: String,
    /// The fused score: reciprocal rank fusion over both passes.
    pub score: f64,
    /// A snippet of the matching chunk.
    pub snippet: String,
    /// The document version the hit came from.
    pub version: i64,
    /// Which pass found it.
    pub matched: MatchedDoc,
}

/// The answer to a search: the hits, best first (§11c.3).
#[derive(Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SearchAnswerDoc {
    /// The hits, best first.
    pub items: Vec<SearchHitDoc>,
}

/// A dream to start (§11c.3).
#[derive(Deserialize, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct DreamDoc {
    /// How far back the transcript window reaches, e.g. `7d`; absent means
    /// the dreamer picks its own window.
    pub since: Option<String>,
    /// What the dreamer should look for.
    pub instructions: Option<String>,
    /// Whether the candidate set is applied as the requester as soon as the
    /// dreamer records it, instead of waiting for an approval.
    pub auto_apply: Option<bool>,
    /// The dreamer to run, as `<project>/<agent>.<operation>`. Absent, the
    /// built-in `dreamer` runs on the server's `[memory] dreamerModel` (§11c.3).
    pub agent: Option<String>,
    /// The person whose namespace of the store the dream consolidates, as
    /// their `sub` or bare name, the way the other memory requests name it.
    /// Absent, the dream consolidates the shared namespace.
    pub user: Option<String>,
    /// `dream`, the default, or `observation`: the built-in observer notes
    /// what the conversations since `since` add, in the namespace's journal
    /// (§11c.3). An observation takes no `agent` and no `instructions`.
    pub kind: Option<String>,
}

/// `POST /v1/orgs/{org}/memory-stores` — create a store (§11c.3).
#[utoipa::path(
    post,
    path = "/v1/orgs/{org}/memory-stores",
    tag = "memory",
    params(OrgStoresPath),
    request_body = CreateStoreDoc,
    responses(
        (status = 200, description = "The store as created.", body = StoreDoc),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 409, description = "That name is already taken.", body = crate::dto::ProblemDoc),
        (status = 422, description = "The name or project is invalid.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn create_store(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<OrgStoresPath>,
    headers: HeaderMap,
    Json(body): Json<CreateStoreDoc>,
) -> Response {
    let request_id = crate::request_id(&headers);
    match daimyo_engine::memory::create_store(
        &state.engine,
        &principal,
        &path.org,
        CreateStore {
            name: body.name,
            project: body.project,
            description: body.description,
            search: body.search,
            upkeep: body.upkeep.into(),
            owner: body.owner,
        },
        Some(&request_id),
    )
    .await
    {
        Ok(view) => Json(store_doc(view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// What to do with the org's per-user namespaces (SPEC-0004 §4).
#[derive(Deserialize, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SplitUsersDoc {
    /// Move them. Absent or false, nothing changes and the answer says what
    /// would.
    #[serde(default)]
    pub apply: bool,
}

/// One per-user namespace and what became, or would become, of it.
#[derive(Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SplitReportDoc {
    /// The store the namespace was in.
    pub store: String,
    /// The person it belonged to.
    pub person: String,
    /// The store it becomes, owned by that person.
    pub new_store: String,
    /// How many live documents it holds.
    pub documents: i64,
    /// How many objects were, or would be, copied.
    pub objects: usize,
    /// How many past sessions and tasks were recorded as having held it.
    pub workloads: u64,
    /// Whether it was moved.
    pub moved: bool,
    /// Why it was not, when it was asked to be.
    pub error: Option<String>,
}

/// `POST /v1/orgs/{org}/memory-stores:split-users` — move every per-user
/// namespace of the org's stores into a store of its own (SPEC-0004 §4). A
/// one-time step of the release that made a person's memory a store; a dry
/// run unless the body says `apply`.
#[utoipa::path(
    post,
    path = "/v1/orgs/{org}/memory-stores:split-users",
    tag = "memory",
    params(OrgStoresPath),
    request_body = SplitUsersDoc,
    responses(
        (status = 200, description = "One entry per per-user namespace found.", body = Vec<SplitReportDoc>),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn split_users(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<OrgStoresPath>,
    headers: HeaderMap,
    Json(body): Json<SplitUsersDoc>,
) -> Response {
    let request_id = crate::request_id(&headers);
    match daimyo_engine::memory::split_users(
        &state.engine,
        &principal,
        &path.org,
        body.apply,
        Some(&request_id),
    )
    .await
    {
        Ok(reports) => Json(
            reports
                .into_iter()
                .map(|report| SplitReportDoc {
                    store: report.store,
                    person: report.person,
                    new_store: report.new_store,
                    documents: report.documents,
                    objects: report.objects,
                    workloads: report.workloads,
                    moved: report.moved,
                    error: report.error,
                })
                .collect::<Vec<_>>(),
        )
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/orgs/{org}/memory-stores` — the stores the caller may read (§11c.3).
#[utoipa::path(
    get,
    path = "/v1/orgs/{org}/memory-stores",
    tag = "memory",
    params(OrgStoresPath, StoreListQuery),
    responses(
        (status = 200, description = "One page of stores.", body = Page<StoreDoc>),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 422, description = "The cursor is not one a page returned.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_stores(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<OrgStoresPath>,
    Query(query): Query<StoreListQuery>,
) -> Response {
    let cursor = match crate::dto::decode_cursor(query.cursor) {
        Ok(cursor) => cursor,
        Err(problem) => return crate::problem_response(problem),
    };
    match daimyo_engine::memory::list_stores(
        &state.engine,
        &principal,
        &path.org,
        query.project.as_deref(),
        cursor.as_deref(),
        query.limit,
    )
    .await
    {
        Ok((stores, next)) => Json(Page {
            items: stores.into_iter().map(store_doc).collect(),
            next_cursor: crate::dto::encode_cursor(next),
        })
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/memory-stores/{store}` — one store (§11c.3).
#[utoipa::path(
    get,
    path = "/v1/memory-stores/{store}",
    tag = "memory",
    params(
        StorePath,
        ("org" = Option<String>, Query, description = "The org to act in; a user token names none of its own."),
    ),
    responses(
        (status = 200, description = "The store.", body = StoreDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such store.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_store(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<StorePath>,
) -> Response {
    match daimyo_engine::memory::get_store(&state.engine, &principal, &path.store).await {
        Ok(view) => Json(store_doc(view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `PATCH /v1/memory-stores/{store}` — set the store's own upkeep settings (§11c.3).
#[utoipa::path(
    patch,
    path = "/v1/memory-stores/{store}",
    tag = "memory",
    params(
        StorePath,
        ("org" = Option<String>, Query, description = "The org to act in; a user token names none of its own."),
    ),
    request_body = UpdateStoreDoc,
    responses(
        (status = 200, description = "The store as changed.", body = StoreDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such store.", body = crate::dto::ProblemDoc),
        (status = 422, description = "A setting is invalid.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn update_store(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<StorePath>,
    headers: HeaderMap,
    Json(body): Json<UpdateStoreDoc>,
) -> Response {
    let request_id = crate::request_id(&headers);
    match daimyo_engine::memory::set_upkeep(
        &state.engine,
        &principal,
        &path.store,
        &body.upkeep.into(),
        Some(&request_id),
    )
    .await
    {
        Ok(view) => Json(store_doc(view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `DELETE /v1/memory-stores/{store}` — delete the store and all it holds (§11c.3).
#[utoipa::path(
    delete,
    path = "/v1/memory-stores/{store}",
    tag = "memory",
    params(
        StorePath,
        ("org" = Option<String>, Query, description = "The org to act in; a user token names none of its own."),
    ),
    responses(
        (status = 204, description = "The store is gone."),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such store.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn delete_store(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<StorePath>,
    headers: HeaderMap,
) -> Response {
    let request_id = crate::request_id(&headers);
    match daimyo_engine::memory::delete_store(
        &state.engine,
        &principal,
        &path.store,
        Some(&request_id),
    )
    .await
    {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/memory-stores/{store}/memories` — the documents of a store (§11c.3).
#[utoipa::path(
    get,
    path = "/v1/memory-stores/{store}/memories",
    tag = "memory",
    params(
        MemoriesQuery,
        ("org" = Option<String>, Query, description = "The org to act in; a user token names none of its own."),
    ),
    responses(
        (status = 200, description = "One page of documents.", body = Page<MemoryDoc>),
        (status = 404, description = "No such store.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_memories(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<StorePath>,
    Query(query): Query<MemoriesQuery>,
    axum::extract::OriginalUri(uri): axum::extract::OriginalUri,
) -> Response {
    if let Err(problem) = literal_query(&uri, &["path_prefix"]) {
        return crate::problem_response(problem);
    }
    let cursor = match crate::dto::decode_cursor(query.cursor) {
        Ok(cursor) => cursor,
        Err(problem) => return crate::problem_response(problem),
    };
    let query = ListMemories {
        path_prefix: query.path_prefix,
        depth: query.depth,
        user: query.user,
        cursor,
        limit: query.limit,
    };
    match daimyo_engine::memory::list_memories(&state.engine, &principal, &path.store, &query).await
    {
        Ok((entries, next)) => Json(Page {
            items: entries.into_iter().map(memory_doc).collect(),
            next_cursor: crate::dto::encode_cursor(next),
        })
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/memory-stores/{store}/memories/{path}` — one document body (§11c.3).
///
/// The body is the document's text, `text/plain`; the version it came from is
/// `?version=`, and the current one when the parameter is absent.
#[utoipa::path(
    get,
    path = "/v1/memory-stores/{store}/memories/{path}",
    tag = "memory",
    params(
        MemoryPath,
        ReadQuery,
        ("org" = Option<String>, Query, description = "The org to act in; a user token names none of its own."),
    ),
    responses(
        (status = 200, description = "The document's text.", body = String),
        (status = 404, description = "No such document or version.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn read_memory(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<MemoryPath>,
    axum::extract::OriginalUri(uri): axum::extract::OriginalUri,
    Query(query): Query<ReadQuery>,
) -> Response {
    let doc = match document(&uri, &path) {
        Ok(doc) => doc,
        Err(problem) => return crate::problem_response(problem),
    };
    match daimyo_engine::memory::read_memory(
        &state.engine,
        &principal,
        &path.store,
        doc,
        query.version,
        query.user.as_deref(),
    )
    .await
    {
        Ok(body) => Response::builder()
            .status(StatusCode::OK)
            .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
            .body(Body::from(body.content))
            .expect("the response builds"),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `PUT /v1/memory-stores/{store}/memories/{path}` — write a document (§11c.3).
///
/// The request body is the document's text. Every write records a new
/// version; writing the content that is already current records nothing and
/// returns the current version.
#[utoipa::path(
    put,
    path = "/v1/memory-stores/{store}/memories/{path}",
    tag = "memory",
    params(
        MemoryPath,
        WriteQuery,
        ("org" = Option<String>, Query, description = "The org to act in; a user token names none of its own."),
    ),
    request_body(content = String, description = "The document's text, sent as `text/plain`."),
    responses(
        (status = 200, description = "The document as written.", body = MemoryDoc),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 422, description = "The path is invalid or the document too large.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn write_memory(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<MemoryPath>,
    axum::extract::OriginalUri(uri): axum::extract::OriginalUri,
    Query(query): Query<WriteQuery>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    let request_id = crate::request_id(&headers);
    let doc = match document(&uri, &path) {
        Ok(doc) => doc,
        Err(problem) => return crate::problem_response(problem),
    };
    match daimyo_engine::memory::write_memory_checked(
        &state.engine,
        &principal,
        &path.store,
        doc,
        &body.0,
        query.user.as_deref(),
        query.expected_version,
        Some(&request_id),
    )
    .await
    {
        Ok(view) => Json(memory_doc(view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `DELETE /v1/memory-stores/{store}/memories/{path}` — delete a document (§11c.3).
///
/// The deletion is itself a version: the history keeps every write.
#[utoipa::path(
    delete,
    path = "/v1/memory-stores/{store}/memories/{path}",
    tag = "memory",
    params(
        MemoryPath,
        UserQuery,
        ("org" = Option<String>, Query, description = "The org to act in; a user token names none of its own."),
    ),
    responses(
        (status = 204, description = "The document is deleted."),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such document.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn delete_memory(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<MemoryPath>,
    axum::extract::OriginalUri(uri): axum::extract::OriginalUri,
    Query(query): Query<UserQuery>,
    headers: HeaderMap,
) -> Response {
    let request_id = crate::request_id(&headers);
    let doc = match document(&uri, &path) {
        Ok(doc) => doc,
        Err(problem) => return crate::problem_response(problem),
    };
    match daimyo_engine::memory::delete_memory(
        &state.engine,
        &principal,
        &path.store,
        doc,
        query.user.as_deref(),
        Some(&request_id),
    )
    .await
    {
        Ok(_) => StatusCode::NO_CONTENT.into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/memory-stores/{store}/versions` — a store's version history (§11c.3).
#[utoipa::path(
    get,
    path = "/v1/memory-stores/{store}/versions",
    tag = "memory",
    params(
        VersionsQuery,
        ("org" = Option<String>, Query, description = "The org to act in; a user token names none of its own."),
    ),
    responses(
        (status = 200, description = "One page of versions, newest first.", body = Page<MemoryDoc>),
        (status = 404, description = "No such store.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_versions(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<StorePath>,
    Query(query): Query<VersionsQuery>,
    axum::extract::OriginalUri(uri): axum::extract::OriginalUri,
) -> Response {
    if let Err(problem) = literal_query(&uri, &["path"]) {
        return crate::problem_response(problem);
    }
    let cursor = match crate::dto::decode_cursor(query.cursor) {
        Ok(cursor) => cursor,
        Err(problem) => return crate::problem_response(problem),
    };
    let query = ListVersions {
        path: query.path,
        path_prefix: None,
        user: query.user,
        cursor,
        limit: query.limit,
    };
    match daimyo_engine::memory::list_versions(&state.engine, &principal, &path.store, &query).await
    {
        Ok((versions, next)) => Json(Page {
            items: versions.into_iter().map(memory_doc).collect(),
            next_cursor: crate::dto::encode_cursor(next),
        })
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/memory-stores/{store}/restore` — restore a document version (§11c.3).
///
/// The restore records a *new* version holding the restored body, so the
/// history is never rewritten. The route carries no wildcard: a `:verb`
/// cannot follow a `{*path}` segment in the router, so restore lives at its
/// own path and names the document in its body.
#[utoipa::path(
    post,
    path = "/v1/memory-stores/{store}/restore",
    tag = "memory",
    params(
        StorePath,
        UserQuery,
        ("org" = Option<String>, Query, description = "The org to act in; a user token names none of its own."),
    ),
    request_body = RestoreDoc,
    responses(
        (status = 200, description = "The new version that holds the restored body.", body = MemoryDoc),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such document or version.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn restore_memory(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<StorePath>,
    Query(query): Query<UserQuery>,
    headers: HeaderMap,
    Json(body): Json<RestoreDoc>,
) -> Response {
    let request_id = crate::request_id(&headers);
    match daimyo_engine::memory::restore_memory(
        &state.engine,
        &principal,
        &path.store,
        &body.path,
        body.version,
        query.user.as_deref(),
        Some(&request_id),
    )
    .await
    {
        Ok(view) => Json(memory_doc(view)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/memory-stores/{store}` with an action suffix.
///
/// `:sync`, `:search` and `:dream` arrive inside the `{store}` segment and are
/// dispatched here, the same way `/v1/tasks/{id}` dispatches `:cancel`. A POST
/// without one of those suffixes names no action.
pub async fn store_action(
    state: State<Arc<crate::state::ApiState>>,
    principal: axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<StorePath>,
    headers: HeaderMap,
    body: Bytes,
) -> Response {
    if path.store.ends_with(":sync") {
        return sync_memory(state, principal, Path(path), headers, body).await;
    }
    if path.store.ends_with(":search") {
        return search_memory(state, principal, Path(path), headers, body).await;
    }
    if path.store.ends_with(":dream") {
        return dream_memory(state, principal, Path(path), headers, body).await;
    }
    crate::problem_response(
        Problem::new(ProblemKind::NotFound)
            .with_detail("POST on a memory store takes the :sync, :search or :dream suffix"),
    )
}

/// `POST /v1/memory-stores/{store}:sync` — a mount's sync report (§11c.3).
///
/// The sidecar diffs its mounted directory against the baseline the launch
/// gave it and reports what changed; the engine reads each uploaded object
/// back and records what the bucket holds. Only a task holding a `write`
/// mount may report.
#[utoipa::path(
    post,
    path = "/v1/memory-stores/{store}:sync",
    tag = "memory",
    params(StorePath),
    request_body = SyncReportDoc,
    responses(
        (status = 200, description = "What the sync recorded.", body = SyncSummaryDoc),
        (status = 403, description = "The task holds no writable mount of that store.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such store.", body = crate::dto::ProblemDoc),
        (status = 422, description = "The report is invalid.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn sync_memory(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<StorePath>,
    _headers: HeaderMap,
    body: Bytes,
) -> Response {
    let store = match store_target(&path.store, ":sync") {
        Ok(store) => store,
        Err(problem) => return crate::problem_response(problem),
    };
    let report: SyncReportDoc = match parse_body(&body) {
        Ok(report) => report,
        Err(problem) => return crate::problem_response(problem),
    };
    let request = SyncRequest {
        changes: report
            .changes
            .into_iter()
            .map(|change| SyncChange {
                path: change.path,
                sha256: change.sha256,
                size_bytes: change.size_bytes,
                deleted: change.deleted,
                base_sha256: change.base_sha256,
            })
            .collect(),
        known: report.known.map(|known| {
            known
                .into_iter()
                .map(|doc| BaselineDoc {
                    path: doc.path,
                    sha256: doc.sha256,
                    size_bytes: doc.size_bytes,
                })
                .collect()
        }),
    };
    match daimyo_engine::memory::sync(&state.engine, &principal, &store, request).await {
        Ok(summary) => Json(SyncSummaryDoc {
            versions: summary.versions,
            unchanged: summary.unchanged,
            refused: summary.refused,
            merged: summary.merged,
            current: summary.current.map(|docs| {
                docs.into_iter()
                    .map(|doc| CurrentDocDoc {
                        path: doc.path,
                        sha256: doc.sha256,
                        size_bytes: doc.size_bytes,
                        modified: doc.modified,
                        url: doc.url,
                    })
                    .collect()
            }),
        })
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/memory-stores/{store}:search` — search a store (§11c.3).
///
/// Hybrid search: PostgreSQL full text and the stored embeddings, fused by
/// reciprocal rank fusion. A store whose embedder was unavailable is searched
/// by text alone. The sidecar's built-in `memory_search` tool posts here and
/// renders `items` straight through, so the answer is that list and nothing
/// else.
#[utoipa::path(
    post,
    path = "/v1/memory-stores/{store}:search",
    tag = "memory",
    params(StorePath),
    request_body = SearchDoc,
    responses(
        (status = 200, description = "The hits, best first.", body = SearchAnswerDoc),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such store.", body = crate::dto::ProblemDoc),
        (status = 422, description = "The search is invalid or the store has no index.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn search_memory(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<StorePath>,
    _headers: HeaderMap,
    body: Bytes,
) -> Response {
    let store = match store_target(&path.store, ":search") {
        Ok(store) => store,
        Err(problem) => return crate::problem_response(problem),
    };
    let request: SearchDoc = match parse_body(&body) {
        Ok(request) => request,
        Err(problem) => return crate::problem_response(problem),
    };
    let query = SearchQuery {
        query: request.query,
        limit: request.limit.unwrap_or_else(default_hits),
        path_prefix: request.path_prefix,
        user: request.user,
    };
    match daimyo_engine::memory::search(&state.engine, &principal, &store, &query).await {
        Ok(hits) => Json(SearchAnswerDoc {
            items: hits.into_iter().map(search_hit_doc).collect(),
        })
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// A recall search (§11c.3).
#[derive(Deserialize, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RecallDoc {
    /// What to look for in the caller's past conversations, as a question
    /// or as words.
    pub query: String,
    /// How many passages to return, at most 20. Default 8.
    pub limit: Option<i64>,
    /// Only what was said on or after this: a date (`2026-11-01`) or an RFC
    /// 3339 time.
    pub since: Option<String>,
    /// Only what was said before this, written the same way.
    pub until: Option<String>,
    /// Restrict hits to one agent within the caller's authorized recall circle.
    pub agent: Option<String>,
    /// Restrict hits to one conversation id (session id or standalone task id).
    pub conversation: Option<String>,
    /// Restrict hits to turns that invoked this tool name.
    pub tool: Option<String>,
}

/// `POST /v1/recall:search` — search the caller's own past conversations
/// (§11c.3).
///
/// The passages are whole chunks of finished turns, what the person said,
/// compact scrubbed tool summaries, and what the agent answered, each with
/// when it was said, which agent, turn number, and `conv:<id>#t<n>` ref.
#[utoipa::path(
    post,
    path = "/v1/recall:search",
    tag = "memory",
    request_body = RecallDoc,
    responses(
        (status = 200, description = "The passages, best first, under `items`.", body = crate::dto::JsonDoc),
        (status = 422, description = "The search is invalid, or the caller's agent mounts no memory store.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy lets the task or session read none of the memory stores its agent mounts.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn search_recall(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    body: Bytes,
) -> Response {
    let request: RecallDoc = match parse_body(&body) {
        Ok(request) => request,
        Err(problem) => return crate::problem_response(problem),
    };
    let (since, until) = match (
        parse_when("since", request.since.as_deref()),
        parse_when("until", request.until.as_deref()),
    ) {
        (Ok(since), Ok(until)) => (since, until),
        (Err(problem), _) | (_, Err(problem)) => return crate::problem_response(problem),
    };
    let query = daimyo_engine::recall::RecallQuery {
        query: request.query,
        limit: request.limit.unwrap_or(8),
        since,
        until,
        agent: request.agent,
        conversation: request.conversation,
        tool: request.tool,
    };
    match daimyo_engine::recall::search(&state.engine, &principal, &query).await {
        Ok(hits) => Json(serde_json::json!({ "items": hits })).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// Request body for `POST /v1/recall:list`.
#[derive(Default, Deserialize, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RecallListDoc {
    /// Only conversations whose last turn ended on or after this date or RFC 3339 time.
    pub since: Option<String>,
    /// Only conversations whose last turn ended before this date or RFC 3339 time.
    pub until: Option<String>,
    /// Restrict to one agent within the caller's authorized recall circle.
    pub agent: Option<String>,
    /// Restrict to conversations that invoked this tool name.
    pub tool: Option<String>,
    /// Restrict by status: `ok` or `error`.
    pub status: Option<String>,
    /// Maximum conversations or groups to return (default 20, max 100).
    pub limit: Option<i64>,
    /// Optional rollup grouping: `agent`, `day`, or `tool`.
    pub group_by: Option<String>,
}

/// `POST /v1/recall:list` — list authorized past conversations or rollup counts.
#[utoipa::path(
    post,
    path = "/v1/recall:list",
    tag = "memory",
    request_body = RecallListDoc,
    responses(
        (status = 200, description = "Conversations under `items`, or grouped counts under `groups`.", body = crate::dto::JsonDoc),
        (status = 422, description = "Invalid filter, window, status, groupBy, or the caller mounts no memory store.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy lets the workload read none of the memory stores it mounts.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_recall(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    body: Bytes,
) -> Response {
    let request: RecallListDoc = if body.0.is_empty() {
        RecallListDoc::default()
    } else {
        match parse_body(&body) {
            Ok(request) => request,
            Err(problem) => return crate::problem_response(problem),
        }
    };
    let (since, until) = match (
        parse_when("since", request.since.as_deref()),
        parse_when("until", request.until.as_deref()),
    ) {
        (Ok(since), Ok(until)) => (since, until),
        (Err(problem), _) | (_, Err(problem)) => return crate::problem_response(problem),
    };
    let query = daimyo_engine::recall::RecallListQuery {
        since,
        until,
        agent: request.agent,
        tool: request.tool,
        status: request.status,
        limit: request.limit,
        group_by: request.group_by,
    };
    match daimyo_engine::recall::list(&state.engine, &principal, &query).await {
        Ok(result) => Json(result).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// Request body for `POST /v1/recall:read`.
#[derive(Deserialize, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RecallReadDoc {
    /// Conversation id (session id, standalone task id, or `conv:<id>`).
    pub conversation: String,
    /// 1-based starting turn number (inclusive). Defaults to 1.
    pub from_turn: Option<usize>,
    /// 1-based ending turn number (inclusive).
    pub to_turn: Option<usize>,
    /// Whether to include scrubbed & fenced tool calls/results. Defaults to `true`.
    pub include_tools: Option<bool>,
}

/// `POST /v1/recall:read` — read verbatim turns of one authorized conversation.
#[utoipa::path(
    post,
    path = "/v1/recall:read",
    tag = "memory",
    request_body = RecallReadDoc,
    responses(
        (status = 200, description = "Verbatim turns and scrubbed/fenced tool outputs.", body = crate::dto::JsonDoc),
        (status = 404, description = "Conversation not found in caller recall scope.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid turn range or conversation id.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy lets the workload read none of the memory stores it mounts.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn read_recall(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    body: Bytes,
) -> Response {
    let request: RecallReadDoc = match parse_body(&body) {
        Ok(request) => request,
        Err(problem) => return crate::problem_response(problem),
    };
    let query = daimyo_engine::recall::RecallReadQuery {
        conversation: request.conversation,
        from_turn: request.from_turn,
        to_turn: request.to_turn,
        include_tools: request.include_tools.unwrap_or(true),
    };
    match daimyo_engine::recall::read(&state.engine, &principal, &query).await {
        Ok(result) => Json(result).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// Request body for `POST /v1/recall:query`.
#[derive(Deserialize, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct RecallQueryDoc {
    /// Read-only Postgres `SELECT` statement over `conversations`, `turns`,
    /// and `tool_calls` (supports `fts()`, `fts_rank()`, `snippet()`, `fuzzy()`,
    /// `semantic_score()`, window functions, CTEs, and `ILIKE`).
    pub sql: String,
    /// Optional start of time window (date `YYYY-MM-DD` or RFC 3339).
    pub since: Option<String>,
    /// Optional end of time window (date `YYYY-MM-DD` or RFC 3339).
    pub until: Option<String>,
}

/// `POST /v1/recall:query` — compile and run a safe read-only Postgres query
/// directly over the caller's full authorized conversations, turns, and tool calls.
#[utoipa::path(
    post,
    path = "/v1/recall:query",
    tag = "memory",
    request_body = RecallQueryDoc,
    responses(
        (status = 200, description = "Columns, rows, rowCount, and truncated.", body = crate::dto::JsonDoc),
        (status = 422, description = "Invalid SQL, disallowed statement, timeout, or invalid window.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy lets the workload read none of the memory stores it mounts.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn query_recall(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    body: Bytes,
) -> Response {
    let request: RecallQueryDoc = match parse_body(&body) {
        Ok(request) => request,
        Err(problem) => return crate::problem_response(problem),
    };
    let (since, until) = match (
        parse_when("since", request.since.as_deref()),
        parse_when("until", request.until.as_deref()),
    ) {
        (Ok(since), Ok(until)) => (since, until),
        (Err(problem), _) | (_, Err(problem)) => return crate::problem_response(problem),
    };
    let query = daimyo_engine::recall::RecallSqlQuery {
        sql: request.sql,
        since,
        until,
    };
    match daimyo_engine::recall::query(&state.engine, &principal, &query).await {
        Ok(result) => Json(result).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// A forget: which passages of the caller's past conversations recall is to
/// drop (§11c.3). A conversation, a text or both are named, or `everything`
/// alone.
#[derive(Deserialize, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ForgetDoc {
    /// The conversation to drop: a session id, or a task id outside a
    /// session, as a recall hit names it.
    pub conversation: Option<String>,
    /// Text, at least three characters: every passage that holds it is
    /// dropped, whatever its case.
    pub containing: Option<String>,
    /// `true` to drop every passage of the caller's conversations.
    pub everything: Option<bool>,
}

/// `POST /v1/recall:forget` — take passages of the caller's own past
/// conversations out of recall (§11c.3).
///
/// A person or service forgets its own; a task or session may not. The
/// passages leave the recall index and are not read in again, and a
/// finished turn the index has not read yet is kept out whole when it
/// matches. The conversation itself stays where it is kept.
#[utoipa::path(
    post,
    path = "/v1/recall:forget",
    tag = "memory",
    request_body = ForgetDoc,
    responses(
        (status = 200, description = "`removed`: how many passages went; `keptOut`: how many finished turns not yet read will not be.", body = crate::dto::JsonDoc),
        (status = 403, description = "A task or session may not forget.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Nothing is named, `everything` comes with something named, or `containing` is too short.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn forget_recall(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    body: Bytes,
) -> Response {
    let request: ForgetDoc = match parse_body(&body) {
        Ok(request) => request,
        Err(problem) => return crate::problem_response(problem),
    };
    match daimyo_engine::recall::forget(
        &state.engine,
        &principal,
        request.conversation.as_deref(),
        request.containing.as_deref(),
        request.everything.unwrap_or(false),
    )
    .await
    {
        Ok(forgotten) => Json(serde_json::json!({
            "removed": forgotten.passages,
            "keptOut": forgotten.turns,
        }))
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// Parses an optional point in time: an RFC 3339 time, or a date, which is
/// the start of that day in UTC.
/// Parses an optional `since` / `until` date (`YYYY-MM-DD`) or RFC 3339 timestamp.
pub(crate) fn parse_when(
    name: &str,
    value: Option<&str>,
) -> Result<Option<DateTime<Utc>>, Problem> {
    let Some(value) = value.map(str::trim).filter(|value| !value.is_empty()) else {
        return Ok(None);
    };
    if let Ok(time) = DateTime::parse_from_rfc3339(value) {
        return Ok(Some(time.with_timezone(&Utc)));
    }
    chrono::NaiveDate::parse_from_str(value, "%Y-%m-%d")
        .ok()
        .and_then(|date| date.and_hms_opt(0, 0, 0))
        .map(|start| Some(start.and_utc()))
        .ok_or_else(|| {
            Problem::new(ProblemKind::InvalidInput).with_detail(format!(
                "{name} must be a date such as 2026-11-01 or an RFC 3339 time, not {value:?}"
            ))
        })
}

/// `POST /v1/memory-stores/{store}:dream` — start a dream (§11c.3).
///
/// A dream is the store's consolidation run: a built-in `dreamer` agent reads
/// the store plus recent task transcripts and proposes a version set, which the
/// engine records once the dreamer task ends. This route starts one and answers
/// with the dream it recorded. `autoApply` applies that set as the requester
/// once it is recorded, instead of waiting for an approval.
#[utoipa::path(
    post,
    path = "/v1/memory-stores/{store}:dream",
    tag = "memory",
    params(StorePath),
    request_body = DreamDoc,
    responses(
        (status = 202, description = "The dream it started.", body = crate::dto::JsonDoc),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such store.", body = crate::dto::ProblemDoc),
        (status = 422, description = "The request is invalid.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn dream_memory(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<StorePath>,
    _headers: HeaderMap,
    body: Bytes,
) -> Response {
    let store = match store_target(&path.store, ":dream") {
        Ok(store) => store,
        Err(problem) => return crate::problem_response(problem),
    };
    let request: DreamDoc = if body.0.is_empty() {
        DreamDoc {
            since: None,
            instructions: None,
            auto_apply: None,
            agent: None,
            user: None,
            kind: None,
        }
    } else {
        match parse_body(&body) {
            Ok(request) => request,
            Err(problem) => return crate::problem_response(problem),
        }
    };
    let since = match parse_since(request.since.as_deref()) {
        Ok(since) => since,
        Err(problem) => return crate::problem_response(problem),
    };
    let kind = match dream_kind(request.kind.as_deref()) {
        Ok(kind) => kind,
        Err(problem) => return crate::problem_response(problem),
    };
    let started = match kind {
        DreamKind::Dream => {
            daimyo_engine::memory_dream::start(
                &state.engine,
                &principal,
                &store,
                request.user.as_deref(),
                since,
                request.instructions.as_deref(),
                request.auto_apply.unwrap_or(false),
                request.agent.as_deref(),
            )
            .await
        }
        DreamKind::Observation if request.agent.is_some() || request.instructions.is_some() => {
            Err(Problem::new(ProblemKind::InvalidInput)
                .with_detail("an observation takes no agent and no instructions"))
        }
        DreamKind::Observation => {
            daimyo_engine::memory_dream::observe(
                &state.engine,
                &principal,
                &store,
                request.user.as_deref(),
                since,
                request.auto_apply.unwrap_or(false),
            )
            .await
        }
    };
    match started {
        Ok(dream) => dream_response(StatusCode::ACCEPTED, &dream),
        Err(problem) => crate::problem_response(problem),
    }
}

/// The kind a request names: `dream` when it names none.
fn dream_kind(kind: Option<&str>) -> Result<DreamKind, Problem> {
    match kind {
        None | Some("dream") => Ok(DreamKind::Dream),
        Some("observation") => Ok(DreamKind::Observation),
        Some(other) => Err(Problem::new(ProblemKind::InvalidInput)
            .with_detail(format!("kind {other:?} is neither dream nor observation"))),
    }
}

/// Query of a store's dream listing.
#[derive(Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct DreamsQuery {
    /// The per-user namespace to address, as the person's `sub` or bare
    /// name; absent, the shared namespace.
    pub user: Option<String>,
    /// How many dreams, newest first, at most 50.
    #[serde(default = "default_limit")]
    pub limit: i64,
    /// `dream`, the default, or `observation`: which runs to list.
    pub kind: Option<String>,
}

/// `GET /v1/memory-stores/{store}/dreams` — the newest dreams of one
/// namespace of a store, without their candidate sets (§11c.3).
#[utoipa::path(
    get,
    path = "/v1/memory-stores/{store}/dreams",
    tag = "memory",
    params(
        DreamsQuery,
        ("org" = Option<String>, Query, description = "The org to act in; a user token names none of its own."),
    ),
    responses(
        (status = 200, description = "The namespace's dreams, newest first, under `items`.", body = crate::dto::JsonDoc),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such store.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_dreams(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<StorePath>,
    Query(query): Query<DreamsQuery>,
) -> Response {
    let limit = usize::try_from(query.limit.max(1)).unwrap_or(1);
    let kind = match dream_kind(query.kind.as_deref()) {
        Ok(kind) => kind,
        Err(problem) => return crate::problem_response(problem),
    };
    match daimyo_engine::memory_dream::list(
        &state.engine,
        &principal,
        &path.store,
        query.user.as_deref(),
        kind,
        limit,
    )
    .await
    {
        Ok(dreams) => Json(serde_json::json!({ "items": dreams })).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// Path parameters of one memory dream.
#[derive(Deserialize, utoipa::IntoParams)]
pub struct DreamPath {
    /// The dream's id.
    pub dream: String,
}

/// `GET /v1/memory-dreams/{dream}` — one dream with its candidate set, to
/// review before it is approved (§11c.3).
#[utoipa::path(
    get,
    path = "/v1/memory-dreams/{dream}",
    tag = "memory",
    params(DreamPath),
    responses(
        (status = 200, description = "The dream, its candidate set included.", body = crate::dto::JsonDoc),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such dream.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn read_dream(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<DreamPath>,
) -> Response {
    match daimyo_engine::memory_dream::read(&state.engine, &principal, &path.dream).await {
        Ok(dream) => dream_response(StatusCode::OK, &dream),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/memory-dreams/{dream}` with an action suffix. `:approve` applies
/// the candidate set, `:deny` discards it and `:revert` undoes an apply; the
/// suffix arrives inside the `{dream}` segment, as `:dream` does on a store.
pub async fn dream_action(
    state: State<Arc<crate::state::ApiState>>,
    principal: axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<DreamPath>,
) -> Response {
    if let Some(dream) = path.dream.strip_suffix(":approve") {
        return approve_dream(state, principal, dream).await;
    }
    if let Some(dream) = path.dream.strip_suffix(":deny") {
        return deny_dream(state, principal, dream).await;
    }
    if let Some(dream) = path.dream.strip_suffix(":revert") {
        return revert_dream(state, principal, dream).await;
    }
    crate::problem_response(
        Problem::new(ProblemKind::NotFound)
            .with_detail("POST on a memory dream takes the :approve, :deny or :revert suffix"),
    )
}

/// `POST /v1/memory-dreams/{dream}:approve` — apply a dream's candidate set as
/// new memory versions (§11c.3). Only the first approval of a candidate set
/// applies it; a second one answers `conflict`.
#[utoipa::path(
    post,
    path = "/v1/memory-dreams/{dream}:approve",
    tag = "memory",
    params(DreamPath),
    responses(
        (status = 200, description = "The dream, applied.", body = crate::dto::JsonDoc),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such dream.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The dream is not a candidate, or another approval claimed it.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn approve_dream(
    state: State<Arc<crate::state::ApiState>>,
    principal: axum::Extension<daimyo_types::principal::Principal>,
    dream: &str,
) -> Response {
    match daimyo_engine::memory_dream::approve(&state.engine, &principal.0, dream).await {
        Ok(view) => dream_response(StatusCode::OK, &view),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/memory-dreams/{dream}:deny` — discard a dream's candidate set; it
/// is never applied (§11c.3).
#[utoipa::path(
    post,
    path = "/v1/memory-dreams/{dream}:deny",
    tag = "memory",
    params(DreamPath),
    responses(
        (status = 200, description = "The dream, denied.", body = crate::dto::JsonDoc),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such dream.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The dream is not a candidate.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn deny_dream(
    state: State<Arc<crate::state::ApiState>>,
    principal: axum::Extension<daimyo_types::principal::Principal>,
    dream: &str,
) -> Response {
    match daimyo_engine::memory_dream::deny(&state.engine, &principal.0, dream).await {
        Ok(view) => dream_response(StatusCode::OK, &view),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/memory-dreams/{dream}:revert` — undo what applying a dream wrote
/// (§11c.3). Each document goes back to the version it had before the apply;
/// one that changed again since is left, and the dream's `error` names it.
#[utoipa::path(
    post,
    path = "/v1/memory-dreams/{dream}:revert",
    tag = "memory",
    params(DreamPath),
    responses(
        (status = 200, description = "The dream, reverted.", body = crate::dto::JsonDoc),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such dream.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The dream was not applied, or another revert claimed it.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn revert_dream(
    state: State<Arc<crate::state::ApiState>>,
    principal: axum::Extension<daimyo_types::principal::Principal>,
    dream: &str,
) -> Response {
    match daimyo_engine::memory_dream::revert(&state.engine, &principal.0, dream).await {
        Ok(view) => dream_response(StatusCode::OK, &view),
        Err(problem) => crate::problem_response(problem),
    }
}

/// Renders a dream as the API returns it.
fn dream_response(status: StatusCode, dream: &daimyo_engine::memory_dream::DreamView) -> Response {
    match serde_json::to_value(dream) {
        Ok(value) => (status, Json(value)).into_response(),
        Err(error) => crate::problem_response(
            Problem::new(ProblemKind::Internal)
                .with_detail(format!("the dream could not be rendered: {error}")),
        ),
    }
}

/// The `{store}` segment with its action suffix (`:sync`) stripped.
fn store_target(segment: &str, suffix: &str) -> Result<String, Problem> {
    segment
        .strip_suffix(suffix)
        .filter(|store| !store.is_empty())
        .map(str::to_owned)
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound).with_detail(format!(
                "POST on memory store {segment:?} takes the {suffix} suffix"
            ))
        })
}

/// Parses a JSON request body, or says why it could not be read.
fn parse_body<T: serde::de::DeserializeOwned>(body: &Bytes) -> Result<T, Problem> {
    serde_json::from_slice(&body.0).map_err(|error| {
        Problem::new(ProblemKind::InvalidInput)
            .with_detail(format!("the body is not a valid request: {error}"))
    })
}

/// Parses an optional duration like `7d`, or the problem saying why not.
fn parse_since(value: Option<&str>) -> Result<Option<chrono::Duration>, Problem> {
    match value {
        None => Ok(None),
        Some(value) => daimyo_types::crd::Duration::parse(value)
            .map(|duration| Some(duration.to_time_delta()))
            .map_err(|error| {
                Problem::new(ProblemKind::InvalidInput).with_detail(format!(
                    "since must be a duration such as 10m, 24h or 7d: {error}"
                ))
            }),
    }
}

/// Maps an engine store view to the API document.
fn store_doc(view: StoreView) -> StoreDoc {
    StoreDoc {
        name: view.name,
        org: view.org,
        project: view.project,
        description: view.description,
        search: view.search,
        documents: view.documents,
        upkeep: view.upkeep.into(),
        owner: view.owner,
        created_by: view.created_by,
        created_at: view.created_at,
    }
}

/// Maps an engine memory view to the API document.
fn memory_doc(view: MemoryView) -> MemoryDoc {
    MemoryDoc {
        path: view.path,
        namespace: view.namespace,
        dir: view.dir,
        version: view.version,
        sha256: view.sha256,
        size_bytes: view.size_bytes,
        deleted: view.deleted,
        author: view.author,
        task_id: view.task_id,
        session_id: view.session_id,
        updated_at: view.updated_at,
        created_at: view.created_at,
    }
}

/// Maps an engine search hit to the API document.
fn search_hit_doc(hit: SearchHit) -> SearchHitDoc {
    SearchHitDoc {
        path: hit.path,
        score: hit.score,
        snippet: hit.snippet,
        version: hit.version,
        matched: match hit.matched {
            Matched::Text => MatchedDoc::Text,
            Matched::Vector => MatchedDoc::Vector,
            Matched::Both => MatchedDoc::Both,
        },
    }
}
