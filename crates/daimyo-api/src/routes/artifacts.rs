//! Task artifact routes: store and fetch (`PUT`/`GET`) (§14.1, §13.4).
//!
//! `PUT /v1/tasks/{id}/artifacts/{name}` streams the request body into the
//! org bucket through the engine (which authorizes, emits the
//! `daimyo.task.artifact.v1` event and audits the write);
//! `GET /v1/tasks/{id}/artifacts/{name}` streams it back.

use std::sync::Arc;

use crate::extract::Path;
use axum::Json;
use axum::body::Body;
use axum::extract::State;
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use daimyo_types::ids::TaskId;
use futures::{StreamExt, TryStreamExt};
use serde::Serialize;

/// Path parameters of the artifact routes.
#[derive(serde::Deserialize, utoipa::IntoParams)]
pub struct ArtifactPath {
    /// The task the artifact belongs to.
    #[param(value_type = String)]
    pub id: TaskId,
    /// Artifact name (`^[A-Za-z0-9._-]{1,128}$`).
    pub name: String,
}

/// What a `PUT` returns: verified handle, SHA-256, size, and object key (§8.6).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct ArtifactDoc {
    /// Immutable verified upload handle bound to org, producer, task, assignment, and version.
    pub handle: String,
    /// Lowercase 64-char hex SHA-256 computed on the stored bytes.
    pub sha256: String,
    /// Bytes stored.
    pub size: u64,
    /// Object key in the org bucket.
    pub key: String,
}

/// `PUT /v1/tasks/{id}/artifacts/{name}`.
///
/// The task itself (through the sidecar) or users with `task::read`/owner rule
/// per §7.4 may write; the engine emits the `daimyo.task.artifact.v1` event
/// and audits the write. A task that has ended takes no artifacts (`409`):
/// its archive was written on the terminal state (§15.1).
#[utoipa::path(
    put,
    path = "/v1/tasks/{id}/artifacts/{name}",
    tag = "tasks",
    params(("id" = String, Path, description = "Task id"), ("name" = String, Path, description = "Artifact name")),
    responses(
        (status = 200, description = "The stored artifact.", body = ArtifactDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such task.", body = crate::dto::ProblemDoc),
        (status = 409, description = "The task has ended.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn put_artifact(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<ArtifactPath>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let stream = body.into_data_stream().map(|result| {
        result.map_err(|err| std::io::Error::other(format!("request body failed: {err}")))
    });
    let request_id = crate::request_id(&headers);
    match daimyo_engine::write_artifact(
        &state.engine,
        &principal,
        &path.id,
        &path.name,
        stream,
        Some(&request_id),
    )
    .await
    {
        Ok(written) => (
            StatusCode::OK,
            Json(ArtifactDoc {
                handle: written.handle,
                sha256: written.sha256,
                size: written.size,
                key: written.key,
            }),
        )
            .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/tasks/{id}/artifacts/{name}`.
///
/// Requires `artifact::read` on the artifact (or the task's own token).
#[utoipa::path(
    get,
    path = "/v1/tasks/{id}/artifacts/{name}",
    tag = "tasks",
    params(("id" = String, Path, description = "Task id"), ("name" = String, Path, description = "Artifact name")),
    responses(
        (status = 200, description = "The artifact bytes.", body = Vec<u8>),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such task or artifact.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_artifact(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<ArtifactPath>,
) -> Response {
    match daimyo_engine::read_artifact(&state.engine, &principal, &path.id, &path.name).await {
        Ok(stream) => {
            let stream =
                stream.map_err(|err| std::io::Error::other(format!("artifact read failed: {err}")));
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
