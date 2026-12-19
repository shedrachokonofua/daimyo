//! Sandbox routes: create, read, execute, transfer and delete (§10.1).
//!
//! Every handler authorizes through the [`daimyo_sandbox::SandboxService`]
//! itself (Cedar `sandbox::create/use/delete`, §7.4 rule 2); the route layer
//! only checks that an org-scoped create names the principal's own org, so a
//! cross-org request is `policy-denied` rather than silently re-scoped
//! (mirroring the engine's admission pattern). Failures map through
//! [`crate::problem_response`]; the service's [`daimyo_types::problem::Problem`]
//! values already carry the §16 slugs, including 429 `quota-exceeded` with
//! `limit` and `retry_after`.

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use crate::extract::{Json, Path, Query};
use axum::body::Body;
use axum::extract::{RawQuery, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use daimyo_sandbox::{CreateSandbox, ExecEvent, ExecRequest, SandboxError, SandboxView};
use daimyo_types::ids::OrgName;
use daimyo_types::problem::{Problem, ProblemKind};
use futures::TryStreamExt;
use serde_json::json;

/// Path parameters of the org-scoped sandbox creation route.
#[derive(serde::Deserialize, utoipa::IntoParams)]
pub struct SandboxOrgPath {
    /// Organization the sandbox belongs to.
    #[param(value_type = String)]
    pub org: OrgName,
}

/// Path parameters of the routes addressing one sandbox by id.
#[derive(serde::Deserialize, utoipa::IntoParams)]
pub struct SandboxPath {
    /// Sandbox id.
    pub id: String,
}

/// Path parameters of the single-file routes; the remainder after `/files/`
/// may contain slashes.
#[derive(serde::Deserialize)]
pub struct SandboxFilePath {
    /// Sandbox id.
    pub id: String,
    /// Workspace-relative path, possibly containing slashes.
    pub path: String,
}

/// The body of `POST /v1/orgs/{org}/sandboxes` (§10.1).
#[derive(Clone, Debug, Default, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreateSandboxRequest {
    /// The sandbox class to create from.
    pub class: String,
    /// The image to run, `<repository>@sha256:<64 hex>`. Required for a class
    /// with `imageRepository` (its repository must equal the class's, or lie
    /// under it when that is a prefix ending in `/`); refused with
    /// `image-not-allowed` for a class with a fixed `image`.
    #[serde(default)]
    pub image: Option<String>,
    /// Requested TTL as a Kubernetes-style duration (e.g. `30m`, `2h`, `300s`).
    #[serde(default)]
    pub ttl: Option<String>,
    /// Caller-supplied labels, stored and returned as-is.
    #[serde(default)]
    pub labels: Option<serde_json::Value>,
}

/// The exec body the API accepts (§10.1, SDK wire shape).
///
/// `env` arrives as a JSON object (a map), which is what both SDKs send; the
/// handler converts it to the service's pair list. `stdin` only attaches
/// stdin (EOF when nothing is sent): stdin bytes have no transport in §10.1,
/// so file bytes travel via the files/archive routes and octet-stream exec
/// (query params + raw body) instead.
#[derive(Clone, Debug, Default, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ExecBody {
    /// The command and its arguments, run without a shell.
    pub command: Vec<String>,
    /// Working directory relative to `/workspace`.
    #[serde(default)]
    pub cwd: Option<String>,
    /// Environment variables added for the command.
    #[serde(default)]
    pub env: BTreeMap<String, String>,
    /// How long the command may run, in seconds.
    #[serde(default)]
    pub timeout_seconds: Option<u64>,
    /// Whether to attach stdin (immediately EOF when the request carries no
    /// body bytes).
    #[serde(default)]
    pub stdin: bool,
    /// A lease fence to bind into the exec's git proxy token (§10.3):
    /// pushes through `/v1/git/` are refused once the lease is no longer
    /// held with this fencing token. Task and session callers only.
    #[serde(default)]
    #[schema(value_type = Option<Object>)]
    pub git_fence: Option<daimyo_sandbox::ExecFence>,
}

/// Query parameters of the archive routes.
#[derive(Clone, Debug, Default, serde::Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct ArchiveQuery {
    /// Workspace-relative directory; absent means the workspace root.
    #[serde(default)]
    pub path: Option<String>,
}

/// Query parameters of octet-stream exec: the argv is the `command` parameter
/// repeated once per argument, in order (`?command=wc&command=-l`); `cwd` and
/// `timeoutSeconds` behave as in the JSON body.
///
/// Parsed by [`OctetExecQuery::parse`], not axum's `Query`: `serde_urlencoded`
/// cannot collect a repeated key into a `Vec`.
#[derive(Clone, Debug, Default, PartialEq, Eq, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct OctetExecQuery {
    /// Command argv, one `command` parameter per argument, in order
    /// (`?command=wc&command=-l`). Octet-stream requests only.
    #[param(style = Form, explode, value_type = Option<Vec<String>>)]
    pub command: Vec<String>,
    /// Working directory relative to `/workspace`. Octet-stream requests only.
    pub cwd: Option<String>,
    /// How long the command may run, in seconds. Octet-stream requests only.
    #[param(rename = "timeoutSeconds", value_type = Option<u64>)]
    pub timeout_seconds: Option<u64>,
}

impl OctetExecQuery {
    /// Parses the raw query string; every `command` occurrence appends one
    /// argument, unknown parameters are ignored.
    fn parse(raw: Option<&str>) -> Result<Self, Problem> {
        let mut query = Self::default();
        for (key, value) in url::form_urlencoded::parse(raw.unwrap_or("").as_bytes()) {
            match key.as_ref() {
                "command" => query.command.push(value.into_owned()),
                "cwd" => query.cwd = Some(value.into_owned()),
                "timeoutSeconds" => {
                    let seconds = value.parse().map_err(|_| {
                        Problem::new(ProblemKind::InvalidInput)
                            .with_detail("timeoutSeconds must be a non-negative integer")
                            .with_extra(
                                "errors",
                                json!([{
                                    "field": "timeoutSeconds",
                                    "message": "expected a non-negative integer",
                                }]),
                            )
                    })?;
                    query.timeout_seconds = Some(seconds);
                }
                _ => {}
            }
        }
        Ok(query)
    }
}

/// The sandbox document the API returns (§10.1): the service view as-is.
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct SandboxDoc {
    /// Sandbox id.
    pub id: String,
    /// Current state.
    pub state: String,
    /// The class the sandbox was created from.
    pub class: String,
    /// The image the sandbox's pod runs.
    pub image: String,
    /// The owner: the task id for a task-owned sandbox, else the principal `sub`.
    pub owner: String,
    /// When the sandbox expires.
    #[schema(value_type = String, format = DateTime)]
    pub expires_at: chrono::DateTime<chrono::Utc>,
    /// Caller-supplied labels.
    #[schema(value_type = Object)]
    pub labels: serde_json::Value,
    /// Why the sandbox failed, when its pod was lost.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
}

/// The exec request shape the OpenAPI document describes.
///
/// Mirrors [`ExecBody`]: the service's [`ExecRequest`] cannot carry the utoipa
/// derive without an orphan-rule violation, and its `env` is a pair list
/// while the wire shape is a map.
#[derive(Clone, Debug, Default, serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ExecRequestDoc {
    /// The command and its arguments, run without a shell.
    pub command: Vec<String>,
    /// Working directory relative to `/workspace`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// Environment variables added for the command.
    #[serde(default)]
    #[schema(value_type = Object)]
    pub env: BTreeMap<String, String>,
    /// How long the command may run, in seconds.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_seconds: Option<u64>,
    /// Whether to attach stdin (immediately EOF when no body bytes).
    #[serde(default)]
    pub stdin: bool,
    /// A lease fence (`{resource, fencingToken}`) bound into the exec's git
    /// proxy token: pushes through `/v1/git/` are refused once the lease is
    /// no longer held with that token (§10.3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<Object>)]
    pub git_fence: Option<serde_json::Value>,
}

/// One exec event the SSE stream carries (S3).
///
/// Mirrors the service's [`ExecEvent`] for the OpenAPI document (see
/// [`ExecRequestDoc`] for why the service type is wrapped rather than
/// annotated).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize, utoipa::ToSchema)]
#[serde(tag = "type", rename_all = "camelCase")]
pub enum ExecEventDoc {
    /// Bytes from stdout; `encoding` is `base64` when `data` is not UTF-8.
    Stdout {
        /// The chunk, text or base64.
        data: String,
        /// `base64` when `data` is encoded, otherwise absent.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        encoding: Option<String>,
    },
    /// Bytes from stderr; `encoding` is `base64` when `data` is not UTF-8.
    Stderr {
        /// The chunk, text or base64.
        data: String,
        /// `base64` when `data` is encoded, otherwise absent.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        encoding: Option<String>,
    },
    /// The command finished.
    Exit {
        /// The process exit code, absent when the command was killed.
        #[serde(rename = "exitCode")]
        exit_code: Option<i32>,
        /// Whether the command was killed for exceeding its timeout.
        #[serde(rename = "timedOut")]
        timed_out: bool,
    },
}

/// `POST /v1/orgs/{org}/sandboxes`.
///
/// The idempotency key is optional: when the caller sends `Idempotency-Key`
/// the service resolves a repeat to the sandbox the first call created
/// (§10.1); when absent the create is not idempotent.
#[utoipa::path(
    post,
    path = "/v1/orgs/{org}/sandboxes",
    tag = "sandboxes",
    params(SandboxOrgPath),
    request_body = CreateSandboxRequest,
    responses(
        (status = 200, description = "The sandbox, new or already created.", body = SandboxDoc),
        (status = 400, description = "The named image is not allowed for the class.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such sandbox class.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid input.", body = crate::dto::ProblemDoc),
        (status = 429, description = "The sandbox quota is exhausted.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn create_sandbox(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<SandboxOrgPath>,
    headers: HeaderMap,
    Json(body): Json<CreateSandboxRequest>,
) -> Response {
    if path.org != *principal.org() {
        // The service creates in the caller's own org, so another org is
        // refused here, through the audited org boundary.
        return crate::problem_response(
            state
                .refuse_cross_org(
                    &principal,
                    daimyo_authz::Action::SandboxCreate,
                    daimyo_authz::Resource::SandboxClass {
                        org: path.org.clone(),
                        class: body.class.clone(),
                    },
                )
                .await,
        );
    }
    let ttl = match parse_ttl(body.ttl.as_deref()) {
        Some(ttl) => ttl,
        None => {
            return crate::problem_response(
                Problem::new(ProblemKind::InvalidInput)
                    .with_detail("ttl must be a duration such as 30m, 2h or 300s")
                    .with_extra(
                        "errors",
                        json!([{ "field": "ttl", "message": "expected a duration such as 30m" }]),
                    ),
            );
        }
    };
    if body.class.trim().is_empty() {
        return crate::problem_response(
            Problem::new(ProblemKind::InvalidInput)
                .with_detail("class must not be empty")
                .with_extra(
                    "errors",
                    json!([{ "field": "class", "message": "must not be empty" }]),
                ),
        );
    }
    let request = CreateSandbox {
        class: body.class,
        image: body.image,
        ttl,
        labels: body.labels.unwrap_or_else(|| json!({})),
        idempotency_key: idempotency_key(&headers),
    };
    match state.sandbox().create(&principal, request).await {
        Ok(view) => (StatusCode::OK, Json(sandbox_doc(&view))).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/sandboxes/{id}`.
#[utoipa::path(
    get,
    path = "/v1/sandboxes/{id}",
    tag = "sandboxes",
    params(("id" = String, Path, description = "Sandbox id")),
    responses(
        (status = 200, description = "The sandbox.", body = SandboxDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such sandbox.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_sandbox(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<SandboxPath>,
) -> Response {
    match state.sandbox().get(&principal, &path.id).await {
        Ok(view) => (StatusCode::OK, Json(sandbox_doc(&view))).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/sandboxes/{id}/exec`.
///
/// Two modes: `Content-Type: application/octet-stream` streams the request
/// body as the command's stdin, and the command comes from the query: the
/// `command` parameter repeated once per argument, in order
/// (`?command=wc&command=-l`), with `cwd` and `timeoutSeconds` likewise
/// optional query parameters. Any other content type is JSON [`ExecBody`],
/// whose `stdin` flag only attaches an immediately-EOF stdin (stdin bytes
/// travel via the files/archive routes). The answer is an SSE stream of
/// `stdout`, `stderr` and `exit` events; a refusal is problem JSON, not SSE.
#[utoipa::path(
    post,
    path = "/v1/sandboxes/{id}/exec",
    tag = "sandboxes",
    params(("id" = String, Path, description = "Sandbox id"), OctetExecQuery),
    request_body = ExecRequestDoc,
    responses(
        (status = 200, description = "The exec output as server-sent events.", body = String, content_type = "text/event-stream"),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such sandbox.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid input.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn exec_sandbox(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<SandboxPath>,
    headers: HeaderMap,
    RawQuery(query): RawQuery,
    body: Body,
) -> Response {
    let content_type = headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .split(';')
        .next()
        .unwrap_or("")
        .trim()
        .to_ascii_lowercase();
    if content_type == "application/octet-stream" {
        let query = match OctetExecQuery::parse(query.as_deref()) {
            Ok(query) => query,
            Err(problem) => return crate::problem_response(problem),
        };
        return exec_octet_stream(state, principal, path.id, query, body).await;
    }
    let bytes = match axum::body::to_bytes(body, 1024 * 1024).await {
        Ok(bytes) => bytes,
        Err(err) => {
            return crate::problem_response(
                Problem::new(ProblemKind::InvalidInput)
                    .with_detail(format!("the exec body could not be read: {err}")),
            );
        }
    };
    if bytes.is_empty() {
        return crate::problem_response(invalid_command());
    }
    let parsed: Result<ExecBody, _> = serde_json::from_slice(&bytes);
    let exec = match parsed {
        Ok(exec) => exec,
        Err(err) => {
            return crate::problem_response(
                Problem::new(ProblemKind::InvalidInput)
                    .with_detail(format!("the exec body is not a valid exec request: {err}")),
            );
        }
    };
    if exec.command.iter().any(|arg| arg.is_empty()) || exec.command.is_empty() {
        return crate::problem_response(invalid_command());
    }
    let stdin = stdin_stream(exec.stdin, None);
    let request = ExecRequest {
        command: exec.command,
        cwd: exec.cwd,
        env: exec.env.into_iter().collect(),
        timeout_seconds: exec.timeout_seconds,
        git_fence: exec.git_fence,
    };
    match state
        .sandbox()
        .exec(&principal, &path.id, request, stdin)
        .await
    {
        Ok(stream) => exec_response(stream),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/sandboxes/{id}/files/{path}` — streams one file's bytes.
#[utoipa::path(
    get,
    path = "/v1/sandboxes/{id}/files/{path}",
    tag = "sandboxes",
    params(("id" = String, Path, description = "Sandbox id"), ("path" = String, Path, description = "Workspace-relative file path")),
    responses(
        (status = 200, description = "The file bytes.", body = Vec<u8>),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such sandbox or file.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid input.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn read_file(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<SandboxFilePath>,
) -> Response {
    match state
        .sandbox()
        .read_file(&principal, &path.id, &path.path)
        .await
    {
        Ok(stream) => {
            let stream =
                stream.map_err(|err| std::io::Error::other(format!("file read failed: {err}")));
            let body = Body::from_stream(stream);
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/octet-stream")
                .body(body)
                .expect("static response builds")
        }
        Err(problem) => crate::problem_response(problem),
    }
}

/// `PUT /v1/sandboxes/{id}/files/{path}` — streams the request body into one file.
#[utoipa::path(
    put,
    path = "/v1/sandboxes/{id}/files/{path}",
    tag = "sandboxes",
    params(("id" = String, Path, description = "Sandbox id"), ("path" = String, Path, description = "Workspace-relative file path")),
    responses(
        (status = 200, description = "The file was written.", body = crate::dto::JsonDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such sandbox.", body = crate::dto::ProblemDoc),
        (status = 413, description = "The body is too large.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid input.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn write_file(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<SandboxFilePath>,
    body: Body,
) -> Response {
    let contents = request_stream(body);
    match state
        .sandbox()
        .write_file(&principal, &path.id, &path.path, contents)
        .await
    {
        Ok(()) => (StatusCode::OK, Json(json!({}))).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/sandboxes/{id}/archive?path=` — streams a tar of a directory.
#[utoipa::path(
    get,
    path = "/v1/sandboxes/{id}/archive",
    tag = "sandboxes",
    params(("id" = String, Path, description = "Sandbox id"), ArchiveQuery),
    responses(
        (status = 200, description = "The tar archive bytes.", body = Vec<u8>),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such sandbox.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid input.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_archive(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<SandboxPath>,
    Query(query): Query<ArchiveQuery>,
) -> Response {
    match state
        .sandbox()
        .get_archive(&principal, &path.id, query.path.as_deref())
        .await
    {
        Ok(stream) => {
            let stream =
                stream.map_err(|err| std::io::Error::other(format!("archive read failed: {err}")));
            let body = Body::from_stream(stream);
            Response::builder()
                .status(StatusCode::OK)
                .header(header::CONTENT_TYPE, "application/x-tar")
                .body(body)
                .expect("static response builds")
        }
        Err(problem) => crate::problem_response(problem),
    }
}

/// `PUT /v1/sandboxes/{id}/archive?path=` — extracts a tar stream into a directory.
#[utoipa::path(
    put,
    path = "/v1/sandboxes/{id}/archive",
    tag = "sandboxes",
    params(("id" = String, Path, description = "Sandbox id"), ArchiveQuery),
    responses(
        (status = 200, description = "The archive was extracted.", body = crate::dto::JsonDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such sandbox.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid input.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn put_archive(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<SandboxPath>,
    Query(query): Query<ArchiveQuery>,
    body: Body,
) -> Response {
    let archive = request_stream(body);
    match state
        .sandbox()
        .put_archive(&principal, &path.id, query.path.as_deref(), archive)
        .await
    {
        Ok(()) => (StatusCode::OK, Json(json!({}))).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `DELETE /v1/sandboxes/{id}`.
#[utoipa::path(
    delete,
    path = "/v1/sandboxes/{id}",
    tag = "sandboxes",
    params(("id" = String, Path, description = "Sandbox id")),
    responses(
        (status = 204, description = "The sandbox was deleted."),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such sandbox.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn delete_sandbox(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<SandboxPath>,
) -> Response {
    match state.sandbox().delete(&principal, &path.id).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// The optional idempotency key, or `None` when the header is absent or empty.
fn idempotency_key(headers: &HeaderMap) -> Option<String> {
    headers
        .get("idempotency-key")
        .and_then(|value| value.to_str().ok())
        .map(str::trim)
        .filter(|value| !value.is_empty())
        .map(str::to_owned)
}

/// Parses an optional Kubernetes-style duration (e.g. `30m`, `2h`, `300s`).
///
/// `None` is a valid absence; `Some` of an unparsable value is the failure the
/// caller reports as `invalid-input` (mirroring `tasks::parse_deadline`).
fn parse_ttl(value: Option<&str>) -> Option<Option<chrono::TimeDelta>> {
    match value {
        None => Some(None),
        Some(value) => daimyo_types::crd::Duration::parse(value)
            .ok()
            .map(|duration| {
                chrono::TimeDelta::from_std(Duration::from_secs(duration.as_secs()))
                    .expect("a parsed duration fits a chrono TimeDelta")
            })
            .map(Some),
    }
}

/// The service view, re-shaped as the API's document.
fn sandbox_doc(view: &SandboxView) -> SandboxDoc {
    SandboxDoc {
        id: view.id.clone(),
        state: view.state.clone(),
        class: view.class.clone(),
        image: view.image.clone(),
        owner: view.owner.clone(),
        expires_at: view.expires_at,
        labels: view.labels.clone(),
        message: view.message.clone(),
    }
}

/// An `invalid-input` problem for an empty or missing exec command.
fn invalid_command() -> Problem {
    Problem::new(ProblemKind::InvalidInput)
        .with_detail("command must not be empty")
        .with_extra(
            "errors",
            json!([{ "field": "command", "message": "must not be empty" }]),
        )
}

/// Octet-stream exec: the command from repeated `command` query parameters,
/// stdin from the body bytes.
async fn exec_octet_stream(
    state: Arc<crate::state::ApiState>,
    principal: daimyo_types::principal::Principal,
    id: String,
    query: OctetExecQuery,
    body: Body,
) -> Response {
    let command = query.command;
    if command.iter().any(|arg| arg.is_empty()) || command.is_empty() {
        return crate::problem_response(invalid_command());
    }
    let stdin = stdin_stream(true, Some(request_stream(body)));
    let request = ExecRequest {
        command,
        cwd: query.cwd,
        env: Vec::new(),
        timeout_seconds: query.timeout_seconds,
        git_fence: None,
    };
    match state.sandbox().exec(&principal, &id, request, stdin).await {
        Ok(stream) => exec_response(stream),
        Err(problem) => crate::problem_response(problem),
    }
}

/// The stdin stream for an exec: attached when `attach` holds, EOF when the
/// request carries no body bytes.
fn stdin_stream(
    attach: bool,
    body: Option<daimyo_sandbox::BoxStream<Result<bytes::Bytes, SandboxError>>>,
) -> Option<daimyo_sandbox::BoxStream<Result<bytes::Bytes, SandboxError>>> {
    if !attach {
        return None;
    }
    match body {
        Some(stream) => Some(stream),
        None => {
            let stream = futures::stream::empty::<Result<bytes::Bytes, SandboxError>>();
            Some(Box::pin(stream))
        }
    }
}

/// The request body as the service's byte-stream shape.
fn request_stream(body: Body) -> daimyo_sandbox::BoxStream<Result<bytes::Bytes, SandboxError>> {
    let stream = body
        .into_data_stream()
        .map_err(|err| SandboxError::Exec(format!("request body failed: {err}")));
    Box::pin(stream)
}

/// An SSE stream of [`ExecEvent`] frames.
///
/// Framing mirrors the tasks routes: `event: <type>\ndata: <json>\n\n`, with
/// `stdout`, `stderr` and `exit` event types. A `ping` comment goes out
/// every [`EXEC_PING`] while the command is silent: the gateway resets a
/// stream idle for 300 s, and a quiet link step or test ran past it.
fn exec_response(stream: daimyo_sandbox::BoxStream<Result<ExecEvent, SandboxError>>) -> Response {
    crate::sse_response(Body::from_stream(exec_frames(stream, EXEC_PING)))
}

/// How often a silent exec stream carries a `ping` comment.
const EXEC_PING: std::time::Duration = std::time::Duration::from_secs(15);

fn exec_frames(
    mut stream: daimyo_sandbox::BoxStream<Result<ExecEvent, SandboxError>>,
    ping_period: std::time::Duration,
) -> impl futures::Stream<Item = Result<String, std::convert::Infallible>> {
    async_stream::stream! {
        use futures::StreamExt;
        let mut ping = tokio::time::interval_at(tokio::time::Instant::now() + ping_period, ping_period);
        ping.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        loop {
            tokio::select! {
                item = stream.next() => match item {
                    Some(Ok(event)) => yield Ok(sse_frame(&event)),
                    Some(Err(err)) => {
                        tracing::warn!(error = %err, "sandbox exec stream failed");
                        yield Ok(sse_comment("stream error"));
                    }
                    None => break,
                },
                _ = ping.tick() => yield Ok(sse_comment("ping")),
            }
        }
    }
}

/// One SSE frame for an exec event.
///
/// The SSE event name and the payload's `type` both name the kind: the SDKs
/// read only `data:` lines, so the payload is the event's own serialization
/// (`{"type": "stdout", "data": …}`, `{"type": "exit", "exitCode": …}`).
fn sse_frame(event: &ExecEvent) -> String {
    let kind = match event {
        ExecEvent::Stdout { .. } => "stdout",
        ExecEvent::Stderr { .. } => "stderr",
        ExecEvent::Exit { .. } => "exit",
    };
    format!(
        "event: {kind}\ndata: {}\n\n",
        serde_json::to_string(event).unwrap_or_else(|_| "{}".to_owned())
    )
}

use crate::sse_comment;

#[cfg(test)]
mod tests {
    use super::*;

    /// A command silent for longer than the gateway's 300 s idle cut keeps
    /// its stream alive with `ping` comments, then delivers its events.
    #[tokio::test(start_paused = true)]
    async fn a_silent_exec_stream_carries_pings_until_its_events() {
        use futures::StreamExt;
        let events = futures::stream::once(async {
            tokio::time::sleep(std::time::Duration::from_secs(40)).await;
            Ok(ExecEvent::Exit {
                exit_code: Some(0),
                timed_out: false,
            })
        });
        let frames: Vec<String> = exec_frames(Box::pin(events), std::time::Duration::from_secs(15))
            .map(|f| f.expect("infallible"))
            .collect()
            .await;
        assert_eq!(frames[..2], [": ping\n\n", ": ping\n\n"]);
        assert!(frames[2].starts_with("event: exit\n"), "{frames:?}");
        assert_eq!(frames.len(), 3, "the stream ends with the command");
    }

    #[test]
    fn ttl_parsing_accepts_k8s_durations() {
        for (input, secs) in [
            ("30m", 30 * 60),
            ("2h", 2 * 3600),
            ("300s", 300),
            ("1d", 86_400),
        ] {
            let parsed = parse_ttl(Some(input))
                .expect("a valid duration parses")
                .expect("a valid duration yields a ttl");
            assert_eq!(parsed.num_seconds(), secs, "ttl {input}");
        }
        assert_eq!(parse_ttl(None), Some(None));
        assert_eq!(parse_ttl(Some("soon")), None);
        assert_eq!(parse_ttl(Some("10")), None);
    }

    /// The SDKs parse `data:` lines only and dispatch on the payload's `type`
    /// (the Python client yields the payloads, the TypeScript client reads
    /// `type`), so every frame's payload must name its kind.
    #[test]
    fn sse_frames_carry_their_type_in_the_payload() {
        let stdout = sse_frame(&ExecEvent::Stdout {
            data: "out\n".to_owned(),
            encoding: None,
        });
        assert_eq!(
            stdout,
            "event: stdout\ndata: {\"type\":\"stdout\",\"data\":\"out\\n\"}\n\n"
        );
        let stderr = sse_frame(&ExecEvent::Stderr {
            data: "err\n".to_owned(),
            encoding: None,
        });
        assert_eq!(
            stderr,
            "event: stderr\ndata: {\"type\":\"stderr\",\"data\":\"err\\n\"}\n\n"
        );
        let exit = sse_frame(&ExecEvent::Exit {
            exit_code: Some(3),
            timed_out: false,
        });
        assert_eq!(
            exit,
            "event: exit\ndata: {\"type\":\"exit\",\"exitCode\":3,\"timedOut\":false}\n\n"
        );
        let binary = sse_frame(&ExecEvent::Stdout {
            data: "aGk=".to_owned(),
            encoding: Some("base64".to_owned()),
        });
        assert_eq!(
            binary,
            "event: stdout\ndata: {\"type\":\"stdout\",\"data\":\"aGk=\",\"encoding\":\"base64\"}\n\n"
        );
    }

    #[test]
    fn exec_body_accepts_an_env_map() {
        let parsed: ExecBody = serde_json::from_value(json!({
            "command": ["sh", "-c", "echo hi"],
            "env": { "GREETING": "hello" },
            "timeoutSeconds": 30,
        }))
        .expect("the SDK wire shape parses");
        assert_eq!(
            parsed.env,
            BTreeMap::from([("GREETING".to_owned(), "hello".to_owned())])
        );
        assert!(!parsed.stdin);
    }

    /// Octet-stream exec takes its argv from the `command` parameter repeated
    /// once per argument; `serde_urlencoded` refused this with "invalid type:
    /// string, expected a sequence".
    #[test]
    fn octet_exec_query_collects_repeated_command_params() {
        let query = OctetExecQuery::parse(Some(
            "command=wc&command=-l&cwd=sub%2Fdir&timeoutSeconds=30&command=a+b",
        ))
        .expect("the query parses");
        assert_eq!(
            query,
            OctetExecQuery {
                command: vec!["wc".to_owned(), "-l".to_owned(), "a b".to_owned()],
                cwd: Some("sub/dir".to_owned()),
                timeout_seconds: Some(30),
            }
        );
        let single = OctetExecQuery::parse(Some("command=cat")).expect("one argument parses");
        assert_eq!(single.command, vec!["cat".to_owned()]);
        assert_eq!(
            OctetExecQuery::parse(None).expect("empty"),
            OctetExecQuery::default()
        );
        let problem = OctetExecQuery::parse(Some("command=ls&timeoutSeconds=soon"))
            .expect_err("a bad timeout is refused");
        assert_eq!(problem.kind, ProblemKind::InvalidInput);
    }
}
