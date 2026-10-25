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
/// sandbox file operations against the pod's `agent` container. A handle
/// whose `runtime` is `molecule` is served by the runner the handle names
/// instead (SPEC-0003 §4.3), answering the same problems as the pod path.
pub struct SessionPodReader {
    service: std::sync::Arc<daimyo_sandbox::SandboxService>,
    molecule: Option<daimyo_launcher::MoleculeRunners>,
}

impl SessionPodReader {
    /// Wraps the sandbox service that owns the cluster client; `molecule`
    /// is the runner-pool client, when this server has one configured.
    pub fn new(
        service: std::sync::Arc<daimyo_sandbox::SandboxService>,
        molecule: Option<daimyo_launcher::MoleculeRunners>,
    ) -> Self {
        Self { service, molecule }
    }
}

/// The pool client and parsed handle when `handle` is a molecule run's;
/// `None` leaves the call on the pod path. A molecule handle on a server
/// with no pool, or a malformed one, is `unavailable`, the same as a pod
/// the cluster cannot reach.
fn molecule_target(
    molecule: &Option<daimyo_launcher::MoleculeRunners>,
    handle: &serde_json::Value,
) -> Result<
    Option<(
        daimyo_launcher::MoleculeRunners,
        daimyo_launcher::MoleculeHandle,
    )>,
    daimyo_types::problem::Problem,
> {
    if handle.get("runtime").and_then(|runtime| runtime.as_str())
        != Some(daimyo_launcher::MOLECULE_RUNTIME)
    {
        return Ok(None);
    }
    let runners = molecule.clone().ok_or_else(|| {
        molecule_unavailable_detail("this server has no molecule runner pool configured".to_owned())
    })?;
    let run = daimyo_launcher::MoleculeHandle::from_json(handle)
        .map_err(|error| molecule_unavailable_detail(error.to_string()))?;
    Ok(Some((runners, run)))
}

/// The pod path's not-found for a workspace path (§11a).
fn molecule_not_found(relative: &str) -> daimyo_types::problem::Problem {
    daimyo_types::problem::Problem::new(daimyo_types::problem::ProblemKind::NotFound)
        .with_detail(format!("path {relative} not found in the sandbox"))
}

/// The pod path's `unavailable` for a workspace call that failed without a
/// definitive answer (§11a): a live read falls back to the journal, a write
/// is a retryable 503.
fn molecule_unavailable(error: daimyo_launcher::RunnerError) -> daimyo_types::problem::Problem {
    molecule_unavailable_detail(format!(
        "the molecule runner could not serve the workspace: {error}"
    ))
}

/// `unavailable` with the shared retry hint.
fn molecule_unavailable_detail(detail: String) -> daimyo_types::problem::Problem {
    daimyo_types::problem::Problem::new(daimyo_types::problem::ProblemKind::Unavailable)
        .with_detail(detail)
        .with_extra("retry_after", json!(crate::DEFAULT_RETRY_AFTER_SECS))
}

/// Maps a runner failure to the problem the pod path gives (§11a): 404 is
/// its not-found, 422 the dir/file mismatch of what the route expected,
/// and anything else — including a 410 run-gone, which says nothing about
/// the path — the `unavailable` a failed pod exec answers, so a live read
/// falls back to the journal and a write is a retryable 503.
fn molecule_problem(
    error: daimyo_launcher::RunnerError,
    relative: &str,
    directory: bool,
) -> daimyo_types::problem::Problem {
    match error {
        daimyo_launcher::RunnerError::NotFound(_) => molecule_not_found(relative),
        daimyo_launcher::RunnerError::WrongKind(_) => {
            daimyo_types::problem::Problem::new(daimyo_types::problem::ProblemKind::InvalidInput)
                .with_detail(if directory {
                    format!("{relative} is not a directory")
                } else {
                    format!("{relative} is a directory, not a file")
                })
        }
        error => molecule_unavailable(error),
    }
}

/// The runner base URL of a parsed molecule handle.
fn runner_base(
    run: &daimyo_launcher::MoleculeHandle,
) -> Result<url::Url, daimyo_types::problem::Problem> {
    run.runner_url()
        .map_err(|error| molecule_unavailable_detail(error.to_string()))
}

/// The molecule path of `read_file` (SPEC-0003 §4.3).
async fn molecule_read_file(
    runners: &daimyo_launcher::MoleculeRunners,
    run: &daimyo_launcher::MoleculeHandle,
    relative: &str,
) -> Result<Vec<u8>, daimyo_types::problem::Problem> {
    runners
        .read_file(&runner_base(run)?, &run.task, relative)
        .await
        .map_err(|error| molecule_problem(error, relative, false))
}

/// The molecule path of `archive` (SPEC-0003 §4.3).
async fn molecule_archive(
    runners: &daimyo_launcher::MoleculeRunners,
    run: &daimyo_launcher::MoleculeHandle,
    relative: Option<&str>,
) -> Result<Vec<u8>, daimyo_types::problem::Problem> {
    runners
        .archive(&runner_base(run)?, &run.task, relative)
        .await
        .map_err(|error| molecule_problem(error, relative.unwrap_or("/"), true))
}

/// The molecule path of `list` (SPEC-0003 §4.3): the runner's entries map
/// one to one onto workspace entries.
async fn molecule_list(
    runners: &daimyo_launcher::MoleculeRunners,
    run: &daimyo_launcher::MoleculeHandle,
    relative: Option<&str>,
    recursive: bool,
) -> Result<Vec<WorkspaceEntry>, daimyo_types::problem::Problem> {
    let entries = runners
        .list(&runner_base(run)?, &run.task, relative, recursive)
        .await
        .map_err(|error| molecule_problem(error, relative.unwrap_or("/"), true))?;
    Ok(entries.into_iter().map(workspace_entry).collect())
}

/// One runner listing entry as a workspace entry.
fn workspace_entry(entry: daimyo_launcher::RunnerEntry) -> WorkspaceEntry {
    WorkspaceEntry {
        path: entry.path,
        kind: match entry.kind {
            daimyo_launcher::RunnerEntryKind::File => WorkspaceEntryKind::File,
            daimyo_launcher::RunnerEntryKind::Dir => WorkspaceEntryKind::Dir,
            daimyo_launcher::RunnerEntryKind::Symlink => WorkspaceEntryKind::Symlink,
        },
        size: entry.size,
        modified: entry.modified,
        target: entry.target,
    }
}

/// The molecule path of `write_file` (SPEC-0003 §4.3): the body streams
/// straight through to the runner, as the pod path streams it to the pod.
async fn molecule_write_file(
    runners: &daimyo_launcher::MoleculeRunners,
    run: &daimyo_launcher::MoleculeHandle,
    relative: &str,
    contents: daimyo_engine::session::workspace::ByteStream,
) -> Result<(), daimyo_types::problem::Problem> {
    runners
        .write_file(
            &runner_base(run)?,
            &run.task,
            relative,
            reqwest::Body::wrap_stream(contents),
        )
        .await
        .map_err(|error| molecule_problem(error, relative, false))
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
        if let Some((runners, run)) = molecule_target(&self.molecule, handle)? {
            return molecule_read_file(&runners, &run, relative).await;
        }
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
        if let Some((runners, run)) = molecule_target(&self.molecule, handle)? {
            return molecule_archive(&runners, &run, relative).await;
        }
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
        if let Some((runners, run)) = molecule_target(&self.molecule, handle)? {
            return molecule_list(&runners, &run, relative, recursive).await;
        }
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
        if let Some((runners, run)) = molecule_target(&self.molecule, handle)? {
            return molecule_write_file(&runners, &run, relative, contents).await;
        }
        self.service
            .write_session_file(handle, session, relative, contents)
            .await
    }
}

#[cfg(test)]
mod tests {
    //! The molecule workspace path against an in-process fake runner.

    use std::collections::HashMap;
    use std::sync::Mutex;

    use axum::extract::{Path as AxumPath, RawQuery};
    use axum::routing::get;
    use daimyo_launcher::{MOLECULE_RUNTIME, MoleculeHandle, MoleculeRunners};
    use daimyo_types::problem::ProblemKind;

    use super::*;

    const TOKEN: &str = "runner-token";
    const WORKLOAD: &str = "01J9Z8GYB2M3N4P5Q6R7S8T9V0";

    /// What the fake runner serves and records.
    #[derive(Clone, Default)]
    struct FakeRunner {
        /// Bearer headers seen on `/v1/*`, in order.
        auth: Arc<Mutex<Vec<String>>>,
        /// Files it serves: path → bytes; the path `dir` answers 422.
        files: Arc<HashMap<String, Vec<u8>>>,
        /// Written bodies, by path.
        writes: Arc<Mutex<HashMap<String, Vec<u8>>>>,
        /// Listing queries seen (`path=...&recursive=...`).
        queries: Arc<Mutex<Vec<String>>>,
        /// When true, file routes answer 410: the run is gone.
        gone: bool,
    }

    impl FakeRunner {
        fn authorized(&self, headers: &HeaderMap) -> bool {
            let value = headers
                .get(header::AUTHORIZATION)
                .and_then(|value| value.to_str().ok())
                .unwrap_or("")
                .to_owned();
            self.auth.lock().unwrap().push(value.clone());
            value == format!("Bearer {TOKEN}")
        }

        async fn spawn(self) -> (std::net::SocketAddr, tokio::task::JoinHandle<()>) {
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let addr = listener.local_addr().unwrap();
            let app = axum::Router::new()
                .route(
                    "/v1/runs/{workload}/files/{*path}",
                    get(read_file).put(write_file),
                )
                .route("/v1/runs/{workload}/list", get(list))
                .route("/v1/runs/{workload}/archive", get(archive))
                .with_state(self);
            let serve = tokio::spawn(async move {
                axum::serve(listener, app).await.ok();
            });
            (addr, serve)
        }
    }

    async fn read_file(
        State(fake): State<FakeRunner>,
        headers: HeaderMap,
        AxumPath((_workload, path)): AxumPath<(String, String)>,
    ) -> Response {
        if !fake.authorized(&headers) {
            return StatusCode::UNAUTHORIZED.into_response();
        }
        if fake.gone {
            return gone_response();
        }
        if path == "dir" {
            return (
                StatusCode::UNPROCESSABLE_ENTITY,
                Json(json!({"error": "not a regular file"})),
            )
                .into_response();
        }
        match fake.files.get(&path) {
            Some(bytes) => bytes.clone().into_response(),
            None => (StatusCode::NOT_FOUND, Json(json!({"error": "gone"}))).into_response(),
        }
    }

    fn gone_response() -> Response {
        (StatusCode::GONE, Json(json!({"error": "no such run"}))).into_response()
    }

    async fn write_file(
        State(fake): State<FakeRunner>,
        headers: HeaderMap,
        AxumPath((_workload, path)): AxumPath<(String, String)>,
        body: axum::body::Bytes,
    ) -> Response {
        if !fake.authorized(&headers) {
            return StatusCode::UNAUTHORIZED.into_response();
        }
        if fake.gone {
            return gone_response();
        }
        fake.writes.lock().unwrap().insert(path, body.to_vec());
        StatusCode::NO_CONTENT.into_response()
    }

    async fn list(
        State(fake): State<FakeRunner>,
        headers: HeaderMap,
        RawQuery(query): RawQuery,
    ) -> Response {
        if !fake.authorized(&headers) {
            return StatusCode::UNAUTHORIZED.into_response();
        }
        fake.queries.lock().unwrap().push(query.unwrap_or_default());
        Json(json!([
            {"path": "a.txt", "type": "file", "size": 3, "modified": "2026-10-25T10:00:00Z"},
            {"path": "sub", "type": "dir", "size": 0},
            {"path": "link", "type": "symlink", "size": 0, "target": "a.txt"},
        ]))
        .into_response()
    }

    async fn archive(State(fake): State<FakeRunner>, headers: HeaderMap) -> Response {
        if !fake.authorized(&headers) {
            return StatusCode::UNAUTHORIZED.into_response();
        }
        b"tar-bytes".to_vec().into_response()
    }

    fn runners(addr: std::net::SocketAddr) -> MoleculeRunners {
        MoleculeRunners::new("127.0.0.1".to_owned(), addr.port(), TOKEN.to_owned())
    }

    fn handle(addr: std::net::SocketAddr) -> serde_json::Value {
        json!({
            "runtime": MOLECULE_RUNTIME,
            "task": WORKLOAD,
            "runner": format!("http://{addr}"),
            "bootId": "01JTESTBOOT000000000000000",
            "url": format!("http://{addr}/a2a/{WORKLOAD}/s3cr3t"),
        })
    }

    #[tokio::test]
    async fn molecule_reads_and_writes_serve_the_runner_the_handle_names() {
        let mut files = HashMap::new();
        files.insert("a.txt".to_owned(), b"hello".to_vec());
        let fake = FakeRunner {
            files: Arc::new(files),
            ..FakeRunner::default()
        };
        let (addr, _serve) = fake.clone().spawn().await;
        let runners = runners(addr);
        let run = MoleculeHandle::from_json(&handle(addr)).unwrap();

        // A file read comes back with its bytes; the write streams through.
        let bytes = molecule_read_file(&runners, &run, "a.txt").await.unwrap();
        assert_eq!(bytes, b"hello");
        let body = futures::stream::iter([Ok::<_, SandboxError>(bytes::Bytes::from("written"))]);
        molecule_write_file(&runners, &run, "sub/new.txt", Box::pin(body))
            .await
            .unwrap();
        assert_eq!(
            fake.writes.lock().unwrap().get("sub/new.txt"),
            Some(&b"written".to_vec())
        );
        let archive = molecule_archive(&runners, &run, None).await.unwrap();
        assert_eq!(archive, b"tar-bytes");
        // Every call carried the bearer token.
        assert!(
            fake.auth
                .lock()
                .unwrap()
                .iter()
                .all(|value| value == &format!("Bearer {TOKEN}"))
        );
    }

    #[tokio::test]
    async fn a_run_gone_answer_is_unavailable_not_not_found() {
        // 410 on a file route means the run itself is gone; it must not
        // become the definitive not-found, so a live read falls back to the
        // journal and a write is a retryable 503 (§11a).
        let fake = FakeRunner {
            gone: true,
            ..FakeRunner::default()
        };
        let (addr, _serve) = fake.spawn().await;
        let runners = runners(addr);
        let run = MoleculeHandle::from_json(&handle(addr)).unwrap();

        let problem = molecule_read_file(&runners, &run, "a.txt")
            .await
            .err()
            .unwrap();
        assert_eq!(problem.kind, ProblemKind::Unavailable);
        assert_eq!(problem.extra.get("retry_after"), Some(&json!(30)));

        let body = futures::stream::iter([Ok::<_, SandboxError>(bytes::Bytes::from("x"))]);
        let problem = molecule_write_file(&runners, &run, "a.txt", Box::pin(body))
            .await
            .err()
            .unwrap();
        assert_eq!(problem.kind, ProblemKind::Unavailable);
    }

    #[tokio::test]
    async fn molecule_errors_are_the_pod_paths_problems() {
        let fake = FakeRunner::default();
        let (addr, _serve) = fake.clone().spawn().await;
        let runners = runners(addr);
        let run = MoleculeHandle::from_json(&handle(addr)).unwrap();

        // 404 is the pod path's not-found.
        let problem = molecule_read_file(&runners, &run, "missing.txt")
            .await
            .err()
            .unwrap();
        assert_eq!(problem.kind, ProblemKind::NotFound);
        assert_eq!(
            problem.detail.as_deref(),
            Some("path missing.txt not found in the sandbox")
        );
        // 422 is the pod path's dir/file mismatch.
        let problem = molecule_read_file(&runners, &run, "dir")
            .await
            .err()
            .unwrap();
        assert_eq!(problem.kind, ProblemKind::InvalidInput);
        assert_eq!(
            problem.detail.as_deref(),
            Some("dir is a directory, not a file")
        );
        // A listed directory path answers the directory wording.
        let problem = molecule_problem(
            daimyo_launcher::RunnerError::WrongKind("not a directory".to_owned()),
            "a.txt",
            true,
        );
        assert_eq!(problem.kind, ProblemKind::InvalidInput);
        assert_eq!(problem.detail.as_deref(), Some("a.txt is not a directory"));
        // Anything else is the pod path's unavailable, with a retry hint.
        let problem = molecule_problem(daimyo_launcher::RunnerError::Unauthorized, "a.txt", false);
        assert_eq!(problem.kind, ProblemKind::Unavailable);
        assert_eq!(problem.extra.get("retry_after"), Some(&json!(30)));
    }

    #[tokio::test]
    async fn molecule_list_maps_the_runners_entries() {
        let fake = FakeRunner::default();
        let (addr, _serve) = fake.clone().spawn().await;
        let runners = runners(addr);
        let run = MoleculeHandle::from_json(&handle(addr)).unwrap();

        let entries = molecule_list(&runners, &run, None, true).await.unwrap();
        assert_eq!(entries.len(), 3);
        assert_eq!(entries[0].kind, WorkspaceEntryKind::File);
        assert_eq!(entries[0].path, "a.txt");
        assert_eq!(entries[0].size, 3);
        assert!(entries[0].modified.is_some());
        assert_eq!(entries[1].kind, WorkspaceEntryKind::Dir);
        assert_eq!(entries[2].kind, WorkspaceEntryKind::Symlink);
        assert_eq!(entries[2].target.as_deref(), Some("a.txt"));
        // The query forwards path and recursive.
        let queries = fake.queries.lock().unwrap();
        assert_eq!(queries.len(), 1);
        assert!(queries[0].contains("recursive=true"), "{}", queries[0]);
    }

    #[test]
    fn the_molecule_path_is_chosen_by_the_handles_runtime() {
        let pool = Some(MoleculeRunners::new(
            "127.0.0.1".to_owned(),
            8090,
            TOKEN.to_owned(),
        ));
        // A pod handle carries no runtime: the pod path.
        let pod = json!({"namespace": "seven30-tasks", "pod": "pod-1"});
        assert!(molecule_target(&pool, &pod).unwrap().is_none());
        // A molecule handle takes the runner path.
        let molecule = json!({
            "runtime": "molecule",
            "task": WORKLOAD,
            "runner": "http://127.0.0.1:8090",
            "bootId": "b",
            "url": "http://127.0.0.1:8090/a2a/x/y",
        });
        assert!(molecule_target(&pool, &molecule).unwrap().is_some());
        // No pool configured: unavailable, not a silent fallthrough.
        let problem = molecule_target(&None, &molecule).err().unwrap();
        assert_eq!(problem.kind, ProblemKind::Unavailable);
        // A malformed molecule handle is unavailable, as a broken pod handle is.
        let broken = json!({"runtime": "molecule", "task": WORKLOAD});
        let problem = molecule_target(&pool, &broken).err().unwrap();
        assert_eq!(problem.kind, ProblemKind::Unavailable);
    }
}
