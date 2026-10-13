//! Session workspace file routes (§11a): read one file, tar a directory,
//! list a directory, and write one file — the reads authorized as
//! `session::read`, the write as `session::use`.
//!
//! The handlers are thin: the engine's [`Sessions`] workspace methods
//! authorize, wait for a hot session whose pod is still launching
//! (bounded, §11a.5), and pick the source (live pod or journal); these
//! handlers shape the bytes and the provenance headers.
//! `X-Daimyo-Workspace-Source` is `live` or `journal`; a journal answer
//! also carries `X-Daimyo-Workspace-Synced-At`, the journal manifest's
//! last committed time (the workspace syncs at least every 5 s, §8.7).
use std::sync::Arc;

use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode, header};
use axum::response::{IntoResponse, Response};
use daimyo_engine::session::workspace::{
    WorkspaceEntry, WorkspaceEntryKind, WorkspaceListing, WorkspaceSource,
};
use daimyo_sandbox::SandboxError;
use daimyo_types::ids::SessionId;
use futures::TryStreamExt;
use serde_json::json;

use crate::extract::{Json, Path, Query};
use crate::state::ApiState;

/// Path parameters of the single-file route; the remainder after `/files/`
/// may contain slashes.
#[derive(serde::Deserialize)]
pub struct SessionFilePath {
    /// Session id.
    pub id: String,
    /// Workspace-relative path, possibly containing slashes.
    pub path: String,
}

/// Path parameters of the routes addressing one session by id.
#[derive(serde::Deserialize, utoipa::IntoParams)]
pub struct SessionPath {
    /// Session id.
    pub id: String,
}

/// Query parameters of the listing route.
#[derive(Clone, Debug, Default, serde::Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct ListFilesQuery {
    /// Workspace-relative directory; absent means the workspace root.
    #[serde(default)]
    pub path: Option<String>,
    /// List the whole subtree instead of direct children only.
    #[serde(default)]
    pub recursive: bool,
}

/// Query parameters of the archive route (mirrors the sandbox one, §10.1).
#[derive(Clone, Debug, Default, serde::Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct ArchiveQuery {
    /// Workspace-relative directory; absent means the workspace root.
    #[serde(default)]
    pub path: Option<String>,
}

/// One entry of the listing the API returns.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct FileEntryDoc {
    /// Workspace-relative path.
    pub path: String,
    /// `file` or `dir`.
    #[serde(rename = "type")]
    #[schema(value_type = String)]
    pub kind: WorkspaceEntryKind,
    /// Size in bytes; 0 for a directory.
    pub size: u64,
    /// Last modification time, when the source records one.
    #[serde(skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub modified: Option<chrono::DateTime<chrono::Utc>>,
    /// The link target, for a `symlink` entry whose source carried one.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub target: Option<String>,
}

/// The listing the API returns.
#[derive(Clone, Debug, PartialEq, serde::Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct FileListingDoc {
    /// The directory's entries, sorted by path.
    pub entries: Vec<FileEntryDoc>,
}

/// `GET /v1/sessions/{id}/files/{path}` — one file's bytes.
#[utoipa::path(
    get,
    path = "/v1/sessions/{id}/files/{path}",
    tag = "sessions",
    params(("id" = String, Path, description = "Session id"), ("path" = String, Path, description = "Workspace-relative file path")),
    responses(
        (status = 200, description = "The file bytes.", body = Vec<u8>),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session or file.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid input.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn read_file(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<SessionFilePath>,
) -> Response {
    let Some(id) = parse_session(&path.id) else {
        return crate::problem_response(crate::state::not_found("session", &path.id));
    };
    match state
        .sessions()
        .read_workspace_file(&principal, &id, &path.path)
        .await
    {
        Ok(file) => {
            let mut response = Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/octet-stream")
                .body(axum::body::Body::from(file.bytes))
                .expect("static response builds");
            provenance(response.headers_mut(), file.source, file.synced_at);
            response
        }
        Err(problem) => crate::problem_response(problem),
    }
}

/// `PUT /v1/sessions/{id}/files/{path}` — streams the request body into one
/// file of a hot session's live pod workspace.
///
/// Authorized as `session::use` (the same as sending a message), never the
/// journal: the write lands in the pod and the next sync persists it. A
/// cold session answers a conflict naming `:warm`; a closed one the same
/// conflict as a message. A session whose pod is still launching is waited
/// for, bounded (§11a.5); a write that outlives the wait answers 503
/// naming `retry_after`. The body streams straight through as it lands,
/// capped by the shared file-body limit (`crate::routes::file_body_limit`,
/// §17's one-object cap, the same limit as the sandbox write).
#[utoipa::path(
    put,
    path = "/v1/sessions/{id}/files/{path}",
    tag = "sessions",
    params(("id" = String, Path, description = "Session id"), ("path" = String, Path, description = "Workspace-relative file path")),
    responses(
        (status = 200, description = "The file was written.", body = crate::dto::JsonDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The session is cold or closed.", body = crate::dto::ProblemDoc),
        (status = 503, description = "The session's pod is still starting; the problem names the wait in `retry_after`.", body = crate::dto::ProblemDoc),
        (status = 413, description = "The body is too large.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid input.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn write_file(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<SessionFilePath>,
    body: Body,
) -> Response {
    let Some(id) = parse_session(&path.id) else {
        return crate::problem_response(crate::state::not_found("session", &path.id));
    };
    match state
        .sessions()
        .write_workspace_file(&principal, &id, &path.path, request_stream(body))
        .await
    {
        Ok(()) => (StatusCode::OK, Json(json!({}))).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// The request body as the workspace write's byte-stream shape.
fn request_stream(body: Body) -> daimyo_sandbox::BoxStream<Result<bytes::Bytes, SandboxError>> {
    let stream = body
        .into_data_stream()
        .map_err(|err| SandboxError::Exec(format!("request body failed: {err}")));
    Box::pin(stream)
}

/// `GET /v1/sessions/{id}/files?path=&recursive=` — a directory listing.
#[utoipa::path(
    get,
    path = "/v1/sessions/{id}/files",
    tag = "sessions",
    params(("id" = String, Path, description = "Session id"), ListFilesQuery),
    responses(
        (status = 200, description = "The directory's entries.", body = FileListingDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session or directory.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid input.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_files(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<SessionPath>,
    Query(query): Query<ListFilesQuery>,
) -> Response {
    let Some(id) = parse_session(&path.id) else {
        return crate::problem_response(crate::state::not_found("session", &path.id));
    };
    match state
        .sessions()
        .list_workspace(&principal, &id, query.path.as_deref(), query.recursive)
        .await
    {
        Ok(listing) => {
            let mut response = crate::extract::Json(listing_doc(&listing)).into_response();
            provenance(response.headers_mut(), listing.source, listing.synced_at);
            response
        }
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/sessions/{id}/archive?path=` — a tar of a directory.
#[utoipa::path(
    get,
    path = "/v1/sessions/{id}/archive",
    tag = "sessions",
    params(("id" = String, Path, description = "Session id"), ArchiveQuery),
    responses(
        (status = 200, description = "The tar archive bytes.", body = Vec<u8>),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such session or directory.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid input.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_archive(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<SessionPath>,
    Query(query): Query<ArchiveQuery>,
) -> Response {
    let Some(id) = parse_session(&path.id) else {
        return crate::problem_response(crate::state::not_found("session", &path.id));
    };
    match state
        .sessions()
        .workspace_archive(&principal, &id, query.path.as_deref())
        .await
    {
        Ok(archive) => {
            let mut response = Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/x-tar")
                .body(axum::body::Body::from(archive.bytes))
                .expect("static response builds");
            provenance(response.headers_mut(), archive.source, archive.synced_at);
            response
        }
        Err(problem) => crate::problem_response(problem),
    }
}

fn parse_session(id: &str) -> Option<SessionId> {
    id.parse().ok()
}

/// Stamps the workspace provenance headers on a successful answer.
fn provenance(
    headers: &mut HeaderMap,
    source: WorkspaceSource,
    synced_at: Option<chrono::DateTime<chrono::Utc>>,
) {
    headers.insert(
        "x-daimyo-workspace-source",
        HeaderValue::from_static(source.as_str()),
    );
    if source == WorkspaceSource::Journal
        && let Some(synced_at) = synced_at
        && let Ok(value) =
            HeaderValue::from_str(&synced_at.to_rfc3339_opts(chrono::SecondsFormat::Secs, true))
    {
        headers.insert("x-daimyo-workspace-synced-at", value);
    }
}

fn listing_doc(listing: &WorkspaceListing) -> FileListingDoc {
    FileListingDoc {
        entries: listing
            .entries
            .iter()
            .map(|entry: &WorkspaceEntry| FileEntryDoc {
                path: entry.path.clone(),
                kind: entry.kind,
                size: entry.size,
                modified: entry.modified,
                target: entry.target.clone(),
            })
            .collect(),
    }
}

/// The sandbox service as a session's live-pod workspace reader (§11a).
///
/// Resolves the session row's launcher handle to its pod and runs the
/// sandbox file operations against the pod's `agent` container.
pub struct SessionPodReader {
    service: std::sync::Arc<daimyo_sandbox::SandboxService>,
}

impl SessionPodReader {
    /// Wraps the sandbox service that owns the cluster client.
    pub fn new(service: std::sync::Arc<daimyo_sandbox::SandboxService>) -> Self {
        Self { service }
    }
}

#[async_trait::async_trait]
impl daimyo_engine::session::workspace::LiveWorkspace for SessionPodReader {
    async fn read_file(
        &self,
        _org: &daimyo_types::ids::OrgName,
        handle: &serde_json::Value,
        session: &str,
        relative: &str,
    ) -> Result<Vec<u8>, daimyo_types::problem::Problem> {
        self.service
            .read_session_file(handle, session, relative)
            .await
    }

    async fn archive(
        &self,
        _org: &daimyo_types::ids::OrgName,
        handle: &serde_json::Value,
        session: &str,
        relative: Option<&str>,
    ) -> Result<Vec<u8>, daimyo_types::problem::Problem> {
        self.service
            .session_archive(handle, session, relative)
            .await
    }

    async fn list(
        &self,
        _org: &daimyo_types::ids::OrgName,
        handle: &serde_json::Value,
        session: &str,
        relative: Option<&str>,
        recursive: bool,
    ) -> Result<Vec<WorkspaceEntry>, daimyo_types::problem::Problem> {
        let entries = self
            .service
            .list_session_files(handle, session, relative, recursive)
            .await?;
        Ok(entries
            .into_iter()
            .map(|entry| WorkspaceEntry {
                path: entry.path,
                kind: match entry.kind {
                    daimyo_sandbox::PodEntryKind::File => WorkspaceEntryKind::File,
                    daimyo_sandbox::PodEntryKind::Dir => WorkspaceEntryKind::Dir,
                    daimyo_sandbox::PodEntryKind::Symlink => WorkspaceEntryKind::Symlink,
                },
                size: entry.size,
                modified: entry.modified,
                target: entry.target,
            })
            .collect())
    }

    async fn write_file(
        &self,
        _org: &daimyo_types::ids::OrgName,
        handle: &serde_json::Value,
        session: &str,
        relative: &str,
        contents: daimyo_engine::session::workspace::ByteStream,
    ) -> Result<(), daimyo_types::problem::Problem> {
        self.service
            .write_session_file(handle, session, relative, contents)
            .await
    }
}
