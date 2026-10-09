//! Org dataset routes: upload and read (`PUT`/`GET`) (§15.3).
//!
//! `PUT /v1/orgs/{org}/datasets/{name}` streams the request body into the
//! org bucket's `datasets/` prefix through the engine (which authorizes and
//! audits the write); `GET /v1/orgs/{org}/datasets/{name}` streams it back.
//! A dataset is a JSON Lines file in the org bucket.

use std::sync::Arc;

use axum::Json;
use axum::body::Body;
use axum::extract::{Path, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::response::{IntoResponse, Response};
use daimyo_types::ids::OrgName;
use futures::{StreamExt, TryStreamExt};

use crate::dto::DatasetDoc;

/// Path parameters of the dataset routes.
#[derive(serde::Deserialize, utoipa::IntoParams)]
pub struct DatasetPath {
    /// The organization the dataset belongs to.
    #[param(value_type = String)]
    pub org: OrgName,
    /// Dataset name (`^[A-Za-z0-9._-]{1,128}$`).
    pub name: String,
}

/// `PUT /v1/orgs/{org}/datasets/{name}`.
///
/// Requires `dataset::write` on the dataset; tasks may never write org
/// datasets. The engine audits the write.
#[utoipa::path(
    put,
    path = "/v1/orgs/{org}/datasets/{name}",
    tag = "datasets",
    params(("org" = String, Path, description = "Organization"), ("name" = String, Path, description = "Dataset name")),
    responses(
        (status = 200, description = "The stored dataset.", body = DatasetDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such organization.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn put_dataset(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<DatasetPath>,
    headers: HeaderMap,
    body: Body,
) -> Response {
    let stream = body.into_data_stream().map(|result| {
        result.map_err(|err| std::io::Error::other(format!("request body failed: {err}")))
    });
    let request_id = crate::request_id(&headers);
    match daimyo_engine::write_dataset(
        &state.engine,
        &principal,
        &path.org,
        &path.name,
        stream,
        Some(&request_id),
    )
    .await
    {
        Ok(written) => (
            StatusCode::OK,
            Json(DatasetDoc {
                name: written.name,
                size: written.size,
            }),
        )
            .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/orgs/{org}/datasets/{name}`.
///
/// Requires `dataset::read` on the dataset (users, services and tasks of the
/// org may read).
#[utoipa::path(
    get,
    path = "/v1/orgs/{org}/datasets/{name}",
    tag = "datasets",
    params(("org" = String, Path, description = "Organization"), ("name" = String, Path, description = "Dataset name")),
    responses(
        (status = 200, description = "The dataset bytes.", body = Vec<u8>),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such organization or dataset.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_dataset(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<DatasetPath>,
) -> Response {
    match daimyo_engine::read_dataset(&state.engine, &principal, &path.org, &path.name).await {
        Ok(stream) => {
            let stream =
                stream.map_err(|err| std::io::Error::other(format!("dataset read failed: {err}")));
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
