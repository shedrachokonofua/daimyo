//! Immutable file-set routes: create, read, list by assignment, pinned entry
//! download, and idempotent owner release (§8.6, §13, §18.1, decision 150).

use std::sync::Arc;

use axum::extract::State;
use axum::http::{HeaderMap, HeaderValue, StatusCode};
use axum::response::{IntoResponse, Response};
use chrono::{DateTime, Utc};
use daimyo_engine::file_sets::{
    CreateFileSetRequest as EngineCreateFileSet, DEFAULT_PAGE_LIMIT, FileSetDetail, FileSetSummary,
};
use daimyo_types::file_sets::{FileSetImportScope, FileSetSource};
use daimyo_types::ids::{OrgName, TaskId};
use daimyo_types::problem::{Problem, ProblemKind};
use serde::{Deserialize, Serialize};

use crate::dto::Page;
use crate::extract::{Json, Path, Query};
use crate::state::ApiState;

/// Path parameters for `/v1/orgs/{org}/file-sets`.
#[derive(Deserialize, utoipa::IntoParams)]
pub struct FileSetsPath {
    /// Owning organization.
    #[param(value_type = String)]
    pub org: OrgName,
}

/// Path parameters for `/v1/orgs/{org}/file-sets/{id}`.
#[derive(Deserialize, utoipa::IntoParams)]
pub struct FileSetPath {
    /// Owning organization.
    #[param(value_type = String)]
    pub org: OrgName,
    /// Immutable file set id.
    pub id: String,
}

/// Path parameters for `/v1/orgs/{org}/file-sets/{id}/files/{*path}`.
#[derive(Deserialize, utoipa::IntoParams)]
pub struct FileSetEntryPath {
    /// Owning organization.
    #[param(value_type = String)]
    pub org: OrgName,
    /// Immutable file set id.
    pub id: String,
    /// Relative path inside the file set.
    pub path: String,
}

impl FileSetEntryPath {
    fn entry_path(&self) -> &str {
        self.path.strip_prefix('/').unwrap_or(&self.path)
    }
}

/// Query parameters for `GET /v1/orgs/{org}/file-sets`.
#[derive(Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct ListFileSetsQuery {
    /// Optional dispatch assignment UUID filter for recovery.
    #[serde(default)]
    pub assignment: Option<String>,
    /// Optional `after` cursor (opaque or raw file-set id).
    #[serde(default)]
    pub after: Option<String>,
    /// Optional opaque cursor alias matching Daimyo's standard `Page` convention.
    #[serde(default)]
    pub cursor: Option<String>,
    /// Page size (`1..=500`, default 100).
    #[serde(default = "default_limit")]
    pub limit: i64,
}

/// Query parameters for `GET /v1/orgs/{org}/file-sets/{id}`.
#[derive(Deserialize, utoipa::IntoParams)]
#[into_params(parameter_in = Query)]
pub struct GetFileSetQuery {
    /// Return entries strictly after this relative path (UTF-8 byte order).
    #[serde(default)]
    pub after: Option<String>,
    /// Page size (`1..=500`, default 100).
    #[serde(default = "default_limit")]
    pub limit: i64,
}

fn default_limit() -> i64 {
    DEFAULT_PAGE_LIMIT
}

/// Request body of `POST /v1/orgs/{org}/file-sets` (§8.6, §6.2).
#[derive(Clone, Debug, Deserialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateFileSetDoc {
    /// Dispatch assignment UUID (required for task seals, optional for imports).
    #[serde(default)]
    pub assignment: Option<String>,
    /// Producing task id (present for task seals, omitted for controller imports).
    #[serde(default)]
    #[schema(value_type = Option<String>)]
    pub source_task: Option<TaskId>,
    /// Optional org-file scope constraints for controller imports.
    #[serde(default)]
    #[schema(value_type = Option<Object>)]
    pub source_scope: Option<FileSetImportScope>,
    /// Inline file list or uploaded JSON index handle (§6.2).
    #[schema(value_type = Object)]
    pub source: FileSetSource,
    /// Caller's seal digest (required for task seals, optional for imports).
    #[serde(default)]
    pub seal_digest: Option<String>,
    /// Optional expected uploader principal `sub` for provenance verification.
    #[serde(default)]
    pub expected_producer: Option<String>,
}

/// Response body of `POST /v1/orgs/{org}/file-sets` (§8.6).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct CreatedFileSetDoc {
    /// Immutable file set id.
    pub id: String,
    /// §4.2 canonical SHA-256 hex digest of the sorted verified index.
    pub index_digest: String,
    /// Number of entries in the file set.
    pub count: u32,
    /// Sum of verified byte sizes in the file set.
    pub bytes: u64,
}

/// One verified entry in a file set's sorted index (§8.6).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct FileSetEntryDoc {
    /// Normalized relative path inside the file set.
    pub path: String,
    /// MIME media type.
    pub media: String,
    /// Exact verified byte size.
    pub size: u64,
    /// Verified lowercase hex SHA-256.
    pub sha256: String,
}

/// Response body of `GET /v1/orgs/{org}/file-sets/{id}` (§8.6).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct FileSetDetailDoc {
    /// Immutable file set id.
    pub id: String,
    /// Owning organization.
    pub org: String,
    /// Retention owner principal `sub`.
    pub owner: String,
    /// SHA-256 hex digest of the creation `Idempotency-Key`.
    pub key_digest: String,
    /// Optional dispatch assignment UUID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignment: Option<String>,
    /// `"task"` or `"import"`.
    pub source_kind: String,
    /// Producing task id, when created from a task seal.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_task: Option<String>,
    /// Verified producer principal `sub`.
    pub producer: String,
    /// Caller's `sealDigest`, when supplied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seal_digest: Option<String>,
    /// §4.2 canonical SHA-256 hex digest covering the entire sorted index.
    pub index_digest: String,
    /// Total file count.
    pub count: u32,
    /// Total verified bytes.
    pub bytes: u64,
    /// `"active"` or `"released"`.
    pub state: String,
    /// Creation timestamp.
    #[schema(value_type = String, format = DateTime)]
    pub created_at: DateTime<Utc>,
    /// Release timestamp, when released.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub released_at: Option<DateTime<Utc>>,
    /// One page of sorted verified index entries.
    pub files: Vec<FileSetEntryDoc>,
    /// Next `after` path cursor when more entries remain.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_after: Option<String>,
}

/// One summary row returned by `GET /v1/orgs/{org}/file-sets?assignment=…`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct FileSetSummaryDoc {
    /// Immutable file set id.
    pub id: String,
    /// SHA-256 hex digest of the creation `Idempotency-Key`.
    pub key_digest: String,
    /// Optional dispatch assignment UUID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignment: Option<String>,
    /// `"task"` or `"import"`.
    pub source_kind: String,
    /// Producing task id, when created from a task seal.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_task: Option<String>,
    /// Verified producer principal `sub`.
    pub producer: String,
    /// Caller's `sealDigest`, when supplied.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub seal_digest: Option<String>,
    /// §4.2 canonical SHA-256 hex digest of the sorted index.
    pub index_digest: String,
    /// Total file count.
    pub count: u32,
    /// Total verified bytes.
    pub bytes: u64,
    /// `"active"` or `"released"`.
    pub state: String,
    /// Creation timestamp.
    #[schema(value_type = String, format = DateTime)]
    pub created_at: DateTime<Utc>,
    /// Release timestamp, when released.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    #[schema(value_type = Option<String>, format = DateTime)]
    pub released_at: Option<DateTime<Utc>>,
}

/// Response body of `GET /v1/orgs/{org}/file-sets/{id}/files/{*path}` (§8.6).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, utoipa::ToSchema)]
#[serde(rename_all = "camelCase")]
pub struct FileSetDownloadDoc {
    /// Entry relative path (also exposed as `key` to mirror `PresignedDoc`).
    pub key: String,
    /// Entry relative path inside the file set.
    pub path: String,
    /// Presigned GET URL pinned to this file set's retained bytes.
    pub url: String,
    /// When the presigned URL expires.
    #[schema(value_type = String, format = DateTime)]
    pub expires_at: DateTime<Utc>,
    /// Verified lowercase hex SHA-256 of the entry.
    pub sha256: String,
    /// Verified byte size of the entry.
    pub size: u64,
}

/// `POST /v1/orgs/{org}/file-sets` — create or idempotently replay a retained
/// immutable file set (§8.6).
#[utoipa::path(
    post,
    path = "/v1/orgs/{org}/file-sets",
    tag = "files",
    params(("org" = String, Path, description = "Organization")),
    request_body = CreateFileSetDoc,
    responses(
        (status = 201, description = "The retained file set was created.", body = CreatedFileSetDoc),
        (status = 200, description = "Idempotent replay of an active file set.", body = CreatedFileSetDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Only the authenticated controller service principal may create file sets.", body = crate::dto::ProblemDoc),
        (status = 404, description = "Source task or handle not found.", body = crate::dto::ProblemDoc),
        (status = 409, description = "Idempotency key reused with a different request or source digest mismatch.", body = crate::dto::ProblemDoc),
        (status = 410, description = "The idempotency key belongs to a released file set or a source expired before retention.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid input, bounds exceeded, or provenance mismatch.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn create_file_set(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<FileSetsPath>,
    headers: HeaderMap,
    Json(body): Json<CreateFileSetDoc>,
) -> Response {
    let Some(raw_key) = headers.get("Idempotency-Key").and_then(|v| v.to_str().ok()) else {
        return crate::problem_response(
            Problem::new(ProblemKind::InvalidInput)
                .with_detail("Idempotency-Key header is required"),
        );
    };
    let request_id = crate::request_id(&headers);
    let req = EngineCreateFileSet {
        idempotency_key: raw_key.to_owned(),
        assignment: body.assignment,
        source_task: body.source_task,
        source_scope: body.source_scope,
        source: body.source,
        seal_digest: body.seal_digest,
        expected_producer: body.expected_producer,
    };
    match daimyo_engine::file_sets::create_file_set(
        &state.engine,
        &principal,
        &path.org,
        &req,
        Some(&request_id),
    )
    .await
    {
        Ok(created) => {
            let status = if created.replayed {
                StatusCode::OK
            } else {
                StatusCode::CREATED
            };
            let mut resp = (
                status,
                axum::Json(CreatedFileSetDoc {
                    id: created.id,
                    index_digest: created.index_digest,
                    count: created.count,
                    bytes: created.bytes,
                }),
            )
                .into_response();
            if created.replayed {
                resp.headers_mut()
                    .insert("Idempotency-Replayed", HeaderValue::from_static("true"));
            }
            resp
        }
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/orgs/{org}/file-sets` — page the caller's own file sets for
/// recovery, optionally filtered by `assignment` (§8.6).
#[utoipa::path(
    get,
    path = "/v1/orgs/{org}/file-sets",
    tag = "files",
    params(("org" = String, Path, description = "Organization"), ListFileSetsQuery),
    responses(
        (status = 200, description = "One page of the caller's file sets.", body = Page<FileSetSummaryDoc>),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid query parameter.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn list_file_sets(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<FileSetsPath>,
    Query(query): Query<ListFileSetsQuery>,
) -> Response {
    let after = if let Some(cursor) = query.cursor {
        match crate::dto::decode_cursor(Some(cursor)) {
            Ok(decoded) => decoded,
            Err(problem) => return crate::problem_response(problem),
        }
    } else {
        query.after
    };
    match daimyo_engine::file_sets::list_file_sets(
        &state.engine,
        &principal,
        &path.org,
        query.assignment.as_deref(),
        after.as_deref(),
        query.limit,
    )
    .await
    {
        Ok((items, next)) => axum::Json(Page {
            items: items.into_iter().map(summary_doc).collect(),
            next_cursor: crate::dto::encode_cursor(next),
        })
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/orgs/{org}/file-sets/{id}` — authorized descriptor, producer, and
/// paged verified index (§8.6).
#[utoipa::path(
    get,
    path = "/v1/orgs/{org}/file-sets/{id}",
    tag = "files",
    params(("org" = String, Path, description = "Organization"), ("id" = String, Path, description = "File set id"), GetFileSetQuery),
    responses(
        (status = 200, description = "File set descriptor and paged verified index.", body = FileSetDetailDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such file set.", body = crate::dto::ProblemDoc),
        (status = 422, description = "Invalid query parameter.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_file_set(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<FileSetPath>,
    Query(query): Query<GetFileSetQuery>,
) -> Response {
    match daimyo_engine::file_sets::get_file_set(
        &state.engine,
        &principal,
        &path.org,
        &path.id,
        query.after.as_deref(),
        query.limit,
    )
    .await
    {
        Ok(detail) => axum::Json(detail_doc(detail)).into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `GET /v1/orgs/{org}/file-sets/{id}/files/{path}` — presigned download of one
/// pinned entry in the file set (§8.6).
#[utoipa::path(
    get,
    path = "/v1/orgs/{org}/file-sets/{id}/files/{path}",
    tag = "files",
    params(FileSetEntryPath),
    responses(
        (status = 200, description = "Presigned GET for the pinned entry bytes.", body = FileSetDownloadDoc),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Not permitted.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such file set or entry.", body = crate::dto::ProblemDoc),
        (status = 410, description = "File set has been released.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn get_file_set_entry(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<FileSetEntryPath>,
) -> Response {
    match daimyo_engine::file_sets::presign_file_set_entry(
        &state.engine,
        &principal,
        &path.org,
        &path.id,
        path.entry_path(),
    )
    .await
    {
        Ok(dl) => axum::Json(FileSetDownloadDoc {
            key: dl.path.clone(),
            path: dl.path,
            url: dl.url.to_string(),
            expires_at: dl.expires_at,
            sha256: dl.sha256,
            size: dl.size,
        })
        .into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

/// `DELETE /v1/orgs/{org}/file-sets/{id}` — idempotent owner release (§8.6).
#[utoipa::path(
    delete,
    path = "/v1/orgs/{org}/file-sets/{id}",
    tag = "files",
    params(("org" = String, Path, description = "Organization"), ("id" = String, Path, description = "File set id")),
    responses(
        (status = 204, description = "The file set is released."),
        (status = 401, description = "No valid bearer token.", body = crate::dto::ProblemDoc),
        (status = 403, description = "Only the retention owner may release the file set.", body = crate::dto::ProblemDoc),
        (status = 404, description = "No such file set.", body = crate::dto::ProblemDoc),
    ),
    security(("bearer" = [])),
)]
pub async fn release_file_set(
    State(state): State<Arc<ApiState>>,
    axum::Extension(principal): axum::Extension<daimyo_types::principal::Principal>,
    Path(path): Path<FileSetPath>,
    headers: HeaderMap,
) -> Response {
    let request_id = crate::request_id(&headers);
    match daimyo_engine::file_sets::release_file_set(
        &state.engine,
        &principal,
        &path.org,
        &path.id,
        Some(&request_id),
    )
    .await
    {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(problem) => crate::problem_response(problem),
    }
}

fn detail_doc(d: FileSetDetail) -> FileSetDetailDoc {
    FileSetDetailDoc {
        id: d.id,
        org: d.org,
        owner: d.owner,
        key_digest: d.key_digest,
        assignment: d.assignment,
        source_kind: d.source_kind,
        source_task: d.source_task,
        producer: d.producer,
        seal_digest: d.seal_digest,
        index_digest: d.index_digest,
        count: d.count,
        bytes: d.bytes,
        state: d.state.as_str().to_owned(),
        created_at: d.created_at,
        released_at: d.released_at,
        files: d
            .files
            .into_iter()
            .map(|f| FileSetEntryDoc {
                path: f.path,
                media: f.media,
                size: f.size,
                sha256: f.sha256,
            })
            .collect(),
        next_after: d.next_after,
    }
}

fn summary_doc(s: FileSetSummary) -> FileSetSummaryDoc {
    FileSetSummaryDoc {
        id: s.id,
        key_digest: s.key_digest,
        assignment: s.assignment,
        source_kind: s.source_kind,
        source_task: s.source_task,
        producer: s.producer,
        seal_digest: s.seal_digest,
        index_digest: s.index_digest,
        count: s.count,
        bytes: s.bytes,
        state: s.state.as_str().to_owned(),
        created_at: s.created_at,
        released_at: s.released_at,
    }
}
