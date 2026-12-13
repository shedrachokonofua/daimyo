//! Org file routes: presigned upload, list, download, completion, deletion (§11c.2).
//!
//! The API never proxies file bytes. `POST /v1/orgs/{org}/files` returns a
//! presigned PUT; `GET …/files/{key}` returns a presigned GET; completion
//! records the size and deletion removes the object.

use std::sync::Arc;

use axum::extract::State;
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Utc};
use daimyo_engine::files::{FileEntry, UploadRequest};
use daimyo_types::ids::OrgName;
use serde::{Deserialize, Serialize};

use crate::dto::Page;
use crate::extract::{Json, Path, Query};

/// Path parameters of the file list route.
#[derive(Deserialize, utoipa::IntoParams)]
pub struct FilesPath {
    /// The organization.
    #[param(value_type = String)]
    pub org: OrgName,
}

/// Query parameters of the file list.
#[derive(Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct FileListQuery {
    /// List only keys under this prefix.
    #[serde(default)]
    pub prefix: String,
    /// Page size.
    #[serde(default = "default_limit")]
    pub limit: i64,
    /// Opaque cursor from the previous page.
    pub cursor: Option<String>,
}

/// The default page size.
fn default_limit() -> i64 {
    100
}

/// A request to register an upload.
#[derive(Deserialize, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct UploadDoc {
    /// The object key. Absent means `users/<person>/<ulid>`, where `<person>`
    /// is the caller's name without its `user:` prefix.
    pub key: Option<String>,
    /// The project the file belongs to.
    pub project: Option<String>,
    /// The declared content type.
    pub content_type: Option<String>,
    /// When the file expires, at most 30 days out.
    pub expires_at: Option<DateTime<Utc>>,
    /// The exact size in bytes. Required for a presigned upload: the URL
    /// accepts exactly that many bytes, and the completion must match.
    pub size_bytes: Option<i64>,
}

/// The presigned upload the API returns.
#[derive(Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct PresignedDoc {
    /// The object key.
    pub key: String,
    /// The presigned URL.
    pub url: String,
    /// When the URL stops working.
    pub expires_at: DateTime<Utc>,
}

/// One file in a listing.
#[derive(Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct FileDoc {
    /// The object key.
    pub key: String,
    /// The owning principal.
    pub owner: String,
    /// The project, when the file has one.
    pub project: Option<String>,
    /// The declared content type.
    pub content_type: Option<String>,
    /// The size, once the upload completed.
    pub size_bytes: Option<i64>,
    /// When the file expires.
    pub expires_at: Option<DateTime<Utc>>,
    /// When the row was created.
    pub created_at: DateTime<Utc>,
}

/// A completed upload's size.
#[derive(Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CompleteDoc {
    /// The uploaded size in bytes.
    pub size_bytes: i64,
}

/// Verified upload metadata returned by `POST /v1/orgs/{org}/files/{key}:complete` (§8.6).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct FileCompletedDoc {
    /// Immutable verified upload handle bound to org, producer, and version.
    pub handle: String,
    /// Lowercase 64-char hex SHA-256 computed on the stored bytes.
    pub sha256: String,
    /// Bytes stored.
    pub size: u64,
}

/// `POST /v1/orgs/{org}/files` — a presigned upload (§11c.2).
#[utoipa::path(
    post,
    path = "/v1/orgs/{org}/files",
    tag = "files",
    params(("org" = String, Path, description = "Organization")),
    request_body = UploadDoc,
    responses(
        (status = 200, description = "A presigned PUT.", body = PresignedDoc),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 422, description = "The key or expiry is invalid.", body = crate::dto::ProblemDoc),
        (status = 429, description = "The org file quota is exhausted.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn create_upload(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<FilesPath>,
    Json(body): Json<UploadDoc>,
) -> Response {
    let request = UploadRequest {
        key: body.key,
        project: body.project,
        content_type: body.content_type,
        expires_at: body.expires_at,
        size_bytes: body.size_bytes,
    };
    match daimyo_engine::files::presign_upload(&state.engine, &principal, &path.org, request, None)
        .await
    {
        Ok(upload) => Json(PresignedDoc {
            key: upload.key,
            url: upload.url.to_string(),
            expires_at: upload.expires_at,
        })
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/orgs/{org}/files` — the files the caller may read (§11c.2).
#[utoipa::path(
    get,
    path = "/v1/orgs/{org}/files",
    tag = "files",
    params(("org" = String, Path, description = "Organization"), FileListQuery),
    responses(
        (status = 200, description = "One page of files.", body = Page<FileDoc>),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 422, description = "The cursor is not one a page returned.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_files(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<FilesPath>,
    Query(query): Query<FileListQuery>,
) -> Response {
    let cursor = match crate::dto::decode_cursor(query.cursor) {
        Ok(cursor) => cursor,
        Err(problem) => return crate::problem_response(problem),
    };
    match daimyo_engine::files::list_files(
        &state.engine,
        &principal,
        &path.org,
        &query.prefix,
        cursor.as_deref(),
        query.limit,
    )
    .await
    {
        Ok((entries, next)) => Json(Page {
            items: entries.into_iter().map(file_doc).collect(),
            next_cursor: crate::dto::encode_cursor(next),
        })
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// Path parameters of one file.
#[derive(Deserialize, utoipa::IntoParams)]
pub struct FilePath {
    /// The organization.
    #[param(value_type = String)]
    pub org: OrgName,
    /// The object key.
    pub key: String,
}

impl FilePath {
    /// The object key the wildcard capture names.
    ///
    /// `{*key}` keeps a leading slash, which no object key has (§11c.2).
    fn key(&self) -> &str {
        self.key.strip_prefix("/").unwrap_or(&self.key)
    }
}

/// `GET /v1/orgs/{org}/files/{key}` — a presigned download (§11c.2).
#[utoipa::path(
    get,
    path = "/v1/orgs/{org}/files/{key}",
    tag = "files",
    params(FilePath),
    responses(
        (status = 200, description = "A presigned GET.", body = PresignedDoc),
        (status = 404, description = "No such file.", body = crate::dto::ProblemDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Policy denied.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_file(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<FilePath>,
) -> Response {
    let key = path.key().to_owned();
    match daimyo_engine::files::presign_download(&state.engine, &principal, &path.org, &key).await {
        Ok(download) => Json(PresignedDoc {
            key,
            url: download.url.to_string(),
            expires_at: download.expires_at,
        })
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `POST /v1/orgs/{org}/files/{key}:complete` — verify the uploaded bytes and
/// record the completed version (§11c.2, §8.6).
#[utoipa::path(
    post,
    path = "/v1/orgs/{org}/files/{key}:complete",
    tag = "files",
    params(FilePath),
    request_body = CompleteDoc,
    responses(
        (status = 200, description = "Verified handle, SHA-256, and size of the stored object.", body = FileCompletedDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such file.", body = crate::dto::ProblemDoc),
        (status = 409, description = "Upload bytes have not reached storage.", body = crate::dto::ProblemDoc),
        (status = 410, description = "The file has already expired.", body = crate::dto::ProblemDoc),
        (status = 422, description = "The size is invalid.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn complete_file(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<FilePath>,
    Json(body): Json<CompleteDoc>,
) -> Response {
    // The wildcard swallows the `:complete` suffix the spec names, so it is
    // required here and stripped: a POST without it names no completion.
    let Some(key) = path.key().strip_suffix(":complete") else {
        return crate::problem_response(
            daimyo_types::problem::Problem::new(daimyo_types::problem::ProblemKind::NotFound)
                .with_detail("POST on a file takes the :complete suffix"),
        );
    };
    match daimyo_engine::files::complete_upload(
        &state.engine,
        &principal,
        &path.org,
        key,
        body.size_bytes,
        None,
    )
    .await
    {
        Ok(completed) => (
            axum::http::StatusCode::OK,
            axum::Json(FileCompletedDoc {
                handle: completed.handle,
                sha256: completed.sha256,
                size: completed.size,
            }),
        )
            .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `DELETE /v1/orgs/{org}/files/{key}` — remove the file (§11c.2).
#[utoipa::path(
    delete,
    path = "/v1/orgs/{org}/files/{key}",
    tag = "files",
    params(FilePath),
    responses(
        (status = 204, description = "The file is gone."),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such file.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn delete_file(
    State(state): State<Arc<crate::state::ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<FilePath>,
) -> Response {
    match daimyo_engine::files::delete_file(&state.engine, &principal, &path.org, path.key(), None)
        .await
    {
        Ok(()) => axum::http::StatusCode::NO_CONTENT.into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// Maps an engine entry to the API document.
fn file_doc(entry: FileEntry) -> FileDoc {
    FileDoc {
        key: entry.key,
        owner: entry.owner,
        project: entry.project,
        content_type: entry.content_type,
        size_bytes: entry.size_bytes,
        expires_at: entry.expires_at,
        created_at: entry.created_at,
    }
}
