//! Immutable retained file sets: creation, provenance verification, idempotency,
//! paged reads, pinned file delivery, and idempotent owner release (§8.6, §6.2,
//! §4.2, §13, decision 150).

#![allow(clippy::result_large_err)]

use std::collections::{BTreeMap, HashSet};

use chrono::{DateTime, Duration, Utc};
use daimyo_authz::{Action, AuthzContext, AuthzRequest, Resource};
use daimyo_store::file_sets as store;
use daimyo_types::command_task::validate_assignment_uuid;
use daimyo_types::file_sets::{
    FileSetImportScope, FileSetSource, FileSetState, MAX_FILE_SET_INDEX_BYTES,
    MAX_SEAL_DIGEST_BYTES, VerifiedFileSetEntry, canonical_json_sha256, file_set_index_digest,
    parse_uploaded_index, validate_entry_inputs, validate_entry_path, validate_handle_id,
    validate_idempotency_key,
};
use daimyo_types::files as file_types;
use daimyo_types::ids::{OrgName, TaskId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use serde_json::json;
use url::Url;

use crate::deps::EngineDeps;
use crate::files::MAX_OBJECT_BYTES;

/// Default page size for listing file sets or paging a file set's index.
pub const DEFAULT_PAGE_LIMIT: i64 = 100;

/// Maximum page size for listing file sets or paging a file set's index.
pub const MAX_PAGE_LIMIT: i64 = 500;

/// TTL of a presigned GET issued for a single pinned file-set entry.
const PRESIGN_TTL: std::time::Duration = std::time::Duration::from_secs(10 * 60);

/// Request to create an immutable file set (`POST /v1/orgs/{org}/file-sets`).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreateFileSetRequest {
    /// Required caller idempotency key (from `Idempotency-Key` header).
    pub idempotency_key: String,
    /// Dispatch assignment UUID (required for task seals, optional for imports).
    pub assignment: Option<String>,
    /// Producing task id (present for task seals, absent for controller imports).
    pub source_task: Option<TaskId>,
    /// Optional org-file scope constraints for controller imports.
    pub source_scope: Option<FileSetImportScope>,
    /// Inline entry list or uploaded JSON index handle (§6.2).
    pub source: FileSetSource,
    /// Caller's seal digest (required for task seals, optional for imports).
    pub seal_digest: Option<String>,
    /// Optional expected actual uploader principal `sub` for provenance pinning.
    pub expected_producer: Option<String>,
}

/// Summary returned by `POST /v1/orgs/{org}/file-sets`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreatedFileSet {
    /// Immutable file set id (`fs_<ulid>`).
    pub id: String,
    /// §4.2 canonical SHA-256 hex digest of the complete sorted verified index.
    pub index_digest: String,
    /// Number of entries in the set.
    pub count: u32,
    /// Sum of verified byte sizes across all entries.
    pub bytes: u64,
    /// `true` when answered by idempotent replay of an existing active set.
    pub replayed: bool,
}

/// Full descriptor and one page of verified entries returned by `GET /v1/orgs/{org}/file-sets/{id}`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileSetDetail {
    /// Immutable file set id.
    pub id: String,
    /// Owning organization.
    pub org: String,
    /// Retention owner principal `sub`.
    pub owner: String,
    /// SHA-256 hex digest of the creation idempotency key.
    pub key_digest: String,
    /// Optional dispatch assignment UUID.
    pub assignment: Option<String>,
    /// `"task"` or `"import"`.
    pub source_kind: String,
    /// Producing task id (for task seals).
    pub source_task: Option<String>,
    /// Verified producer principal `sub`.
    pub producer: String,
    /// Caller's `sealDigest`, when supplied.
    pub seal_digest: Option<String>,
    /// §4.2 canonical SHA-256 hex digest of the ENTIRE sorted verified index.
    pub index_digest: String,
    /// Total file count in the set.
    pub count: u32,
    /// Total verified bytes in the set.
    pub bytes: u64,
    /// `"active"` or `"released"`.
    pub state: FileSetState,
    /// Creation timestamp.
    pub created_at: DateTime<Utc>,
    /// Release timestamp, when released.
    pub released_at: Option<DateTime<Utc>>,
    /// One page of sorted verified index entries.
    pub files: Vec<VerifiedFileSetEntry>,
    /// Next `after` path cursor when more entries remain.
    pub next_after: Option<String>,
}

/// One summary item returned by `GET /v1/orgs/{org}/file-sets?assignment=…`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileSetSummary {
    /// Immutable file set id.
    pub id: String,
    /// SHA-256 hex digest of the creation idempotency key.
    pub key_digest: String,
    /// Optional dispatch assignment UUID.
    pub assignment: Option<String>,
    /// `"task"` or `"import"`.
    pub source_kind: String,
    /// Producing task id (for task seals).
    pub source_task: Option<String>,
    /// Verified producer principal `sub`.
    pub producer: String,
    /// Caller's `sealDigest`, when supplied.
    pub seal_digest: Option<String>,
    /// §4.2 canonical SHA-256 hex digest of the sorted verified index.
    pub index_digest: String,
    /// Total file count.
    pub count: u32,
    /// Total verified bytes.
    pub bytes: u64,
    /// `"active"` or `"released"`.
    pub state: FileSetState,
    /// Creation timestamp.
    pub created_at: DateTime<Utc>,
    /// Release timestamp, when released.
    pub released_at: Option<DateTime<Utc>>,
}

/// Presigned read of one pinned entry inside a file set.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PinnedEntryDownload {
    /// Entry relative path inside the file set.
    pub path: String,
    /// Presigned GET URL for the retained immutable object.
    pub url: Url,
    /// When the presigned URL expires.
    pub expires_at: DateTime<Utc>,
    /// Verified SHA-256 of the entry.
    pub sha256: String,
    /// Verified byte size of the entry.
    pub size: u64,
}

/// Creates (or idempotently replays) an immutable retained file set (§8.6).
pub async fn create_file_set(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    req: &CreateFileSetRequest,
    request_id: Option<&str>,
) -> Result<CreatedFileSet, Problem> {
    require_controller_service(deps, principal, org)?;
    validate_idempotency_key(&req.idempotency_key).map_err(invalid)?;
    validate_create_shape(req)?;

    let owner = principal.sub();
    let key_digest = daimyo_store::idempotency::key_digest(&req.idempotency_key);
    let request_hash = compute_create_request_hash(org, req)?;

    // Check idempotency BEFORE checking source existence/expiry so a replay
    // after source expiry still returns the original active id (§8.6 step 2).
    {
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        if let Some(existing) = store::get_by_key_digest(&mut tx, org.as_str(), &owner, &key_digest)
            .await
            .map_err(unavailable)?
        {
            tx.commit().await.map_err(unavailable)?;
            return resolve_existing_idempotency(&existing, &request_hash);
        }
    }

    let archive = deps.archive.as_ref().ok_or_else(no_storage)?;
    let bucket = org_bucket(deps, org).await?;

    // Resolve and validate all source handles and provenance before copying bytes.
    let resolved = resolve_and_validate_sources(deps, principal, org, &bucket, req).await?;

    // Sort verified entries by UTF-8 path order and copy every unique blob to
    // owned retained keys BEFORE committing the file set row (§8.6 step 1).
    let file_set_id = format!("fs_{}", ulid::Ulid::generate());
    let mut sorted_items = resolved.items;
    sorted_items.sort_by(|a, b| a.path.as_bytes().cmp(b.path.as_bytes()));

    let mut copied_keys: Vec<String> = Vec::new();
    let mut copied_shas: HashSet<String> = HashSet::new();
    let mut entries_for_db: Vec<store::FileSetEntryRow> = Vec::with_capacity(sorted_items.len());
    let mut verified_for_digest: Vec<VerifiedFileSetEntry> = Vec::with_capacity(sorted_items.len());
    let mut total_bytes: u64 = 0;

    for item in &sorted_items {
        let dst_key = format!("file-sets/sets/{file_set_id}/blobs/{}", item.handle.sha256);
        if copied_shas.insert(item.handle.sha256.clone()) {
            let copied = match daimyo_archive::hash_and_copy_object(
                archive.stores(),
                &bucket,
                &item.handle.version_key,
                &dst_key,
                MAX_OBJECT_BYTES as u64,
            )
            .await
            {
                Ok(Some(verified)) => verified,
                Ok(None) => {
                    cleanup_blobs(archive, &bucket, &copied_keys).await;
                    return Err(Problem::new(ProblemKind::Gone)
                        .with_detail(format!(
                            "source object for handle {} is missing or expired",
                            item.handle.handle
                        ))
                        .with_extra("code", json!("source_expired")));
                }
                Err(err) => {
                    cleanup_blobs(archive, &bucket, &copied_keys).await;
                    return Err(unavailable(err));
                }
            };
            copied_keys.push(dst_key.clone());
            let (actual_size, actual_sha) = copied;
            if actual_size != item.handle.size_bytes as u64 || actual_sha != item.handle.sha256 {
                cleanup_blobs(archive, &bucket, &copied_keys).await;
                return Err(Problem::new(ProblemKind::Conflict)
                    .with_detail(format!(
                        "stored bytes for handle {} failed digest or size recheck",
                        item.handle.handle
                    ))
                    .with_extra("code", json!("source_digest_mismatch")));
            }
        }
        let size_u64 = item.handle.size_bytes as u64;
        total_bytes = total_bytes.saturating_add(size_u64);
        verified_for_digest.push(VerifiedFileSetEntry {
            path: item.path.clone(),
            media: item.media.clone(),
            size: size_u64,
            sha256: item.handle.sha256.clone(),
        });
        entries_for_db.push(store::FileSetEntryRow {
            org_id: org.as_str().to_owned(),
            file_set_id: file_set_id.clone(),
            path: item.path.clone(),
            media: item.media.clone(),
            size_bytes: item.handle.size_bytes,
            sha256: item.handle.sha256.clone(),
            source_handle: item.handle.handle.clone(),
            storage_key: dst_key,
        });
    }

    let index_digest = file_set_index_digest(&verified_for_digest);
    let file_count = entries_for_db.len() as i32;
    let total_bytes_i64 = i64::try_from(total_bytes)
        .map_err(|_| invalid("total file-set byte count overflow".to_owned()))?;
    let source_kind = if req.source_task.is_some() {
        "task"
    } else {
        "import"
    };
    let source_task_str = req.source_task.as_ref().map(ToString::to_string);

    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let inserted = store::insert_file_set(
        &mut tx,
        &store::NewFileSet {
            id: &file_set_id,
            org_id: org.as_str(),
            owner: &owner,
            key_digest: &key_digest,
            request_hash: &request_hash,
            assignment_id: req.assignment.as_deref(),
            source_kind,
            source_task_id: source_task_str.as_deref(),
            producer: &resolved.producer,
            seal_digest: req.seal_digest.as_deref(),
            index_digest: &index_digest,
            file_count,
            total_bytes: total_bytes_i64,
        },
    )
    .await
    .map_err(unavailable)?;

    if !inserted {
        // A concurrent caller won `(org, owner, key_digest)`; discard our candidate
        // blobs and answer from the winning row.
        let winning = store::get_by_key_digest(&mut tx, org.as_str(), &owner, &key_digest)
            .await
            .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;
        cleanup_blobs(archive, &bucket, &copied_keys).await;
        let existing = winning.ok_or_else(|| unavailable("lost concurrent file-set lookup"))?;
        return resolve_existing_idempotency(&existing, &request_hash);
    }

    if let Err(err) = store::insert_entries(&mut tx, &entries_for_db).await {
        drop(tx);
        cleanup_blobs(archive, &bucket, &copied_keys).await;
        return Err(unavailable(err));
    }
    if let Err(err) = crate::audit::append_in(
        tx.as_mut(),
        &crate::audit::AuditRecord {
            org: org.clone(),
            principal: owner,
            act: daimyo_authz::act_chain(principal),
            action: "file_set::create".to_owned(),
            resource: format!("orgs/{org}/file-sets/{file_set_id}"),
            decision: crate::audit::Decision::Allow,
            policy_ids: Vec::new(),
            request_id: request_id.map(str::to_owned),
            detail: json!({
                "id": file_set_id,
                "sourceKind": source_kind,
                "sourceTask": source_task_str,
                "assignment": req.assignment,
                "indexDigest": index_digest,
                "count": file_count,
                "bytes": total_bytes,
            }),
        },
    )
    .await
    {
        drop(tx);
        cleanup_blobs(archive, &bucket, &copied_keys).await;
        return Err(unavailable(err));
    }
    if let Err(err) = tx.commit().await {
        cleanup_blobs(archive, &bucket, &copied_keys).await;
        return Err(unavailable(err));
    }

    Ok(CreatedFileSet {
        id: file_set_id,
        index_digest,
        count: file_count as u32,
        bytes: total_bytes,
        replayed: false,
    })
}

/// Reads an authorized file set descriptor and one page of its sorted verified index (§8.6).
pub async fn get_file_set(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    id: &str,
    after: Option<&str>,
    limit: i64,
) -> Result<FileSetDetail, Problem> {
    require_controller_service(deps, principal, org)?;
    validate_handle_id(id, "file set id").map_err(invalid)?;
    let limit = validate_page_limit(limit)?;
    if let Some(after) = after {
        validate_entry_path(after).map_err(invalid)?;
    }

    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let row = store::get_file_set(&mut tx, org.as_str(), id)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound).with_detail(format!("file set {id} not found"))
        })?;
    if row.owner != principal.sub() {
        return Err(denied("only the file set's retention owner may read it"));
    }
    let mut entries = store::list_entries_page(&mut tx, org.as_str(), id, after, limit + 1)
        .await
        .map_err(unavailable)?;
    tx.commit().await.map_err(unavailable)?;

    let has_more = (entries.len() as i64) > limit;
    if has_more {
        entries.truncate(limit as usize);
    }
    let next_after = if has_more {
        entries.last().map(|e| e.path.clone())
    } else {
        None
    };
    let files = entries
        .into_iter()
        .map(|e| VerifiedFileSetEntry {
            path: e.path,
            media: e.media,
            size: e.size_bytes as u64,
            sha256: e.sha256,
        })
        .collect();

    Ok(FileSetDetail {
        id: row.id,
        org: row.org_id,
        owner: row.owner,
        key_digest: row.key_digest,
        assignment: row.assignment_id,
        source_kind: row.source_kind,
        source_task: row.source_task_id,
        producer: row.producer,
        seal_digest: row.seal_digest,
        index_digest: row.index_digest,
        count: row.file_count as u32,
        bytes: row.total_bytes as u64,
        state: parse_state(&row.state),
        created_at: row.created_at,
        released_at: row.released_at,
        files,
        next_after,
    })
}

/// Resolves an individual file read inside a file set through the existing
/// presigned GET delivery path, pinned to this exact retained version (§8.6).
pub async fn presign_file_set_entry(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    id: &str,
    path: &str,
) -> Result<PinnedEntryDownload, Problem> {
    require_controller_service(deps, principal, org)?;
    validate_handle_id(id, "file set id").map_err(invalid)?;
    validate_entry_path(path).map_err(invalid)?;

    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let row = store::get_file_set(&mut tx, org.as_str(), id)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound).with_detail(format!("file set {id} not found"))
        })?;
    if row.owner != principal.sub() {
        return Err(denied("only the file set's retention owner may read it"));
    }
    if row.state != "active" {
        return Err(Problem::new(ProblemKind::Gone)
            .with_detail(format!("file set {id} has been released"))
            .with_extra("code", json!("file_set_released"))
            .with_extra("id", json!(row.id)));
    }
    let entry = store::get_entry(&mut tx, org.as_str(), id, path)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound)
                .with_detail(format!("path {path:?} not found in file set {id}"))
        })?;
    tx.commit().await.map_err(unavailable)?;

    let bucket = org_bucket(deps, org).await?;
    let archive = deps.archive.as_ref().ok_or_else(no_storage)?;
    let expires_at = Utc::now() + Duration::seconds(PRESIGN_TTL.as_secs() as i64);
    let url = daimyo_archive::SessionWorkspace::new(archive.stores().clone())
        .presign_key(
            &bucket,
            &entry.storage_key,
            PRESIGN_TTL,
            "GET".parse().expect("method"),
        )
        .await
        .map_err(unavailable)?;

    Ok(PinnedEntryDownload {
        path: entry.path,
        url,
        expires_at,
        sha256: entry.sha256,
        size: entry.size_bytes as u64,
    })
}

/// Lists one page of the caller's own file sets for recovery, optionally
/// filtered by `assignment` (§8.6).
pub async fn list_file_sets(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    assignment: Option<&str>,
    after: Option<&str>,
    limit: i64,
) -> Result<(Vec<FileSetSummary>, Option<String>), Problem> {
    require_controller_service(deps, principal, org)?;
    if let Some(assign) = assignment {
        validate_assignment_uuid(assign).map_err(invalid)?;
    }
    if let Some(after) = after {
        validate_handle_id(after, "cursor").map_err(invalid)?;
    }
    let limit = validate_page_limit(limit)?;
    let owner = principal.sub();

    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let mut rows =
        store::list_for_owner(&mut tx, org.as_str(), &owner, assignment, after, limit + 1)
            .await
            .map_err(unavailable)?;
    tx.commit().await.map_err(unavailable)?;

    let has_more = (rows.len() as i64) > limit;
    if has_more {
        rows.truncate(limit as usize);
    }
    let next = if has_more {
        rows.last().map(|r| r.id.clone())
    } else {
        None
    };
    let items = rows
        .into_iter()
        .map(|row| FileSetSummary {
            id: row.id,
            key_digest: row.key_digest,
            assignment: row.assignment_id,
            source_kind: row.source_kind,
            source_task: row.source_task_id,
            producer: row.producer,
            seal_digest: row.seal_digest,
            index_digest: row.index_digest,
            count: row.file_count as u32,
            bytes: row.total_bytes as u64,
            state: parse_state(&row.state),
            created_at: row.created_at,
            released_at: row.released_at,
        })
        .collect();
    Ok((items, next))
}

/// Idempotent owner release of a file set (`DELETE /v1/orgs/{org}/file-sets/{id}`, §8.6).
///
/// Preserves the operation tombstone (`410` on future replays) and leaves
/// retained bytes intact so already-admitted consumers remain pinned through
/// termination.
pub async fn release_file_set(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    id: &str,
    request_id: Option<&str>,
) -> Result<(), Problem> {
    require_controller_service(deps, principal, org)?;
    validate_handle_id(id, "file set id").map_err(invalid)?;
    let owner = principal.sub();

    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let row = store::get_file_set_for_update(&mut tx, org.as_str(), id)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound).with_detail(format!("file set {id} not found"))
        })?;
    if row.owner != owner {
        return Err(denied("only the file set's retention owner may release it"));
    }
    let transitioned = store::mark_released(&mut tx, org.as_str(), id)
        .await
        .map_err(unavailable)?;
    if transitioned {
        crate::audit::append_in(
            tx.as_mut(),
            &crate::audit::AuditRecord {
                org: org.clone(),
                principal: owner,
                act: daimyo_authz::act_chain(principal),
                action: "file_set::release".to_owned(),
                resource: format!("orgs/{org}/file-sets/{id}"),
                decision: crate::audit::Decision::Allow,
                policy_ids: Vec::new(),
                request_id: request_id.map(str::to_owned),
                detail: json!({"id": id}),
            },
        )
        .await
        .map_err(unavailable)?;
    }
    tx.commit().await.map_err(unavailable)?;
    Ok(())
}

// ---------------------------------------------------------------------------
// Internal validation, provenance, and authorization helpers
// ---------------------------------------------------------------------------

struct ResolvedItem {
    path: String,
    media: String,
    handle: store::UploadHandleRow,
}

struct ResolvedSources {
    producer: String,
    items: Vec<ResolvedItem>,
}

/// Only the authenticated Cicada controller service principal in the same org
/// may create, list, inspect, or release file sets; workloads/agents and users
/// are always denied (§8.6, §18.1, decision 150).
pub(crate) fn require_controller_service(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
) -> Result<(), Problem> {
    if principal.org() != org {
        return Err(denied(&format!(
            "cannot access file sets in organization {org}"
        )));
    }
    match principal {
        Principal::Service { .. } => {
            if !deps.cfg.file_set_owners.is_empty()
                && !deps
                    .cfg
                    .file_set_owners
                    .iter()
                    .any(|s| s == &principal.sub())
            {
                return Err(denied(
                    "principal is not an authorized file-set controller service",
                ));
            }
            Ok(())
        }
        Principal::Workload { .. } => Err(denied(
            "agent workloads may never create, read, or release file sets",
        )),
        Principal::User { .. } => Err(denied(
            "only an authenticated controller service principal may manage file sets",
        )),
    }
}

fn validate_create_shape(req: &CreateFileSetRequest) -> Result<(), Problem> {
    if req.source_task.is_some() {
        if req.source_scope.is_some() {
            return Err(invalid(
                "sourceScope is only valid for controller imports without sourceTask".to_owned(),
            ));
        }
        let Some(assign) = req.assignment.as_deref() else {
            return Err(invalid("assignment is required for a task seal".to_owned()));
        };
        validate_assignment_uuid(assign).map_err(invalid)?;
        let Some(seal) = req.seal_digest.as_deref() else {
            return Err(invalid("sealDigest is required for a task seal".to_owned()));
        };
        validate_seal_digest(seal)?;
    } else {
        if let Some(assign) = req.assignment.as_deref() {
            validate_assignment_uuid(assign).map_err(invalid)?;
        }
        if let Some(seal) = req.seal_digest.as_deref() {
            validate_seal_digest(seal)?;
        }
        if let Some(scope) = &req.source_scope
            && let Some(prefix) = &scope.prefix
        {
            file_types::normalize(prefix).map_err(|e| invalid(e.to_string()))?;
        }
    }
    match &req.source {
        FileSetSource::Files { files } => validate_entry_inputs(files).map_err(invalid)?,
        FileSetSource::Index { index_handle } => {
            validate_handle_id(index_handle, "indexHandle").map_err(invalid)?;
        }
    }
    Ok(())
}

fn validate_seal_digest(seal: &str) -> Result<(), Problem> {
    if seal.is_empty()
        || seal.len() > MAX_SEAL_DIGEST_BYTES
        || !seal.bytes().all(|b| (0x21..=0x7e).contains(&b))
    {
        return Err(invalid(format!(
            "sealDigest must be 1..={MAX_SEAL_DIGEST_BYTES} visible ASCII bytes"
        )));
    }
    Ok(())
}

fn compute_create_request_hash(
    org: &OrgName,
    req: &CreateFileSetRequest,
) -> Result<String, Problem> {
    let source_json = match &req.source {
        FileSetSource::Files { files } => {
            let items: Vec<serde_json::Value> = files
                .iter()
                .map(|f| {
                    json!({
                        "path": f.path,
                        "media": f.media,
                        "handle": f.handle,
                    })
                })
                .collect();
            json!({ "kind": "files", "files": items })
        }
        FileSetSource::Index { index_handle } => {
            json!({ "kind": "index", "indexHandle": index_handle })
        }
    };
    let scope_json = req.source_scope.as_ref().map(|s| {
        json!({
            "project": s.project,
            "prefix": s.prefix,
            "producer": s.producer,
        })
    });
    let payload = json!({
        "org": org.as_str(),
        "assignment": req.assignment,
        "sourceTask": req.source_task.as_ref().map(ToString::to_string),
        "sourceScope": scope_json,
        "sealDigest": req.seal_digest,
        "expectedProducer": req.expected_producer,
        "source": source_json,
    });
    canonical_json_sha256(&payload).map_err(invalid)
}

fn resolve_existing_idempotency(
    existing: &store::FileSetRow,
    request_hash: &str,
) -> Result<CreatedFileSet, Problem> {
    if existing.request_hash != request_hash {
        return Err(Problem::new(ProblemKind::Conflict)
            .with_detail("Idempotency-Key was already used with a different file-set request")
            .with_extra("code", json!("idempotency_conflict")));
    }
    if existing.state == "released" {
        return Err(Problem::new(ProblemKind::Gone)
            .with_detail(format!(
                "file set {} has already been released",
                existing.id
            ))
            .with_extra("code", json!("file_set_released"))
            .with_extra("id", json!(existing.id)));
    }
    Ok(CreatedFileSet {
        id: existing.id.clone(),
        index_digest: existing.index_digest.clone(),
        count: existing.file_count as u32,
        bytes: existing.total_bytes as u64,
        replayed: true,
    })
}

async fn resolve_and_validate_sources(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    bucket: &str,
    req: &CreateFileSetRequest,
) -> Result<ResolvedSources, Problem> {
    if let Some(source_task) = &req.source_task {
        resolve_task_seal_sources(deps, principal, org, bucket, source_task, req).await
    } else {
        resolve_import_sources(deps, principal, org, bucket, req).await
    }
}

async fn resolve_task_seal_sources(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    bucket: &str,
    source_task: &TaskId,
    req: &CreateFileSetRequest,
) -> Result<ResolvedSources, Problem> {
    let declared_assignment = req
        .assignment
        .as_deref()
        .ok_or_else(|| invalid("assignment is required for a task seal".to_owned()))?;
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let task_row = daimyo_store::tasks::get(&mut tx, source_task)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound)
                .with_detail(format!("sourceTask {source_task} not found"))
        })?;
    if task_row.org_id != org.as_str() {
        return Err(Problem::new(ProblemKind::NotFound)
            .with_detail(format!("sourceTask {source_task} not found")));
    }
    let view = crate::TaskView::from_row(&task_row).map_err(unavailable)?;
    let task_acct = daimyo_store::budgets::get_task_accounting(&mut tx, source_task)
        .await
        .map_err(unavailable)?;
    tx.commit().await.map_err(unavailable)?;

    // Check caller's read access to the source task.
    let authorizer = deps.authz.authorizer(principal.org()).await?;
    let decision = authorizer
        .authorize(
            &deps.store,
            &AuthzRequest {
                principal: principal.clone(),
                action: Action::TaskRead,
                resource: Resource::Task {
                    org: view.org.clone(),
                    project: view.project.clone(),
                    agent: view.agent.clone(),
                    task: view.id.clone(),
                    owner: task_row.principal.clone(),
                },
                context: AuthzContext::default(),
            },
            None,
        )
        .await
        .map_err(unavailable)?;
    if !decision.allowed {
        return Err(denied("caller does not have read access to sourceTask"));
    }

    // Verify the task's bound assignment matches the declared assignment.
    let bound_assignment = task_acct.and_then(|a| a.assignment_id);
    if bound_assignment.as_deref() != Some(declared_assignment) {
        return Err(Problem::new(ProblemKind::InvalidInput)
            .with_detail(format!(
                "sourceTask {source_task} assignment does not match declared assignment {declared_assignment}"
            ))
            .with_extra("code", json!("provenance_mismatch")));
    }

    // Allowed actual uploaders for a task artifact: the task workload itself,
    // its session workload (when this task is a session turn), or the task's
    // owning principal.
    let task_sub =
        daimyo_types::principal::task_sub(&view.org, &view.project, &view.agent, source_task);
    let session_sub = task_row.session_id.as_deref().map(|sid| {
        daimyo_types::principal::session_sub(&view.org, &view.project, &view.agent, sid)
    });
    let valid_uploader = |uploader: &str| -> bool {
        uploader == task_sub
            || session_sub.as_deref() == Some(uploader)
            || uploader == task_row.principal
    };

    let check_task_handle = |h: &store::UploadHandleRow, label: &str| -> Result<(), Problem> {
        if h.org_id != org.as_str()
            || h.source_kind != "task_artifact"
            || h.task_id.as_deref() != Some(source_task.as_str())
            || h.assignment_id.as_deref() != Some(declared_assignment)
        {
            return Err(Problem::new(ProblemKind::InvalidInput)
                .with_detail(format!(
                    "{label} {} provenance does not match org/task/assignment",
                    h.handle
                ))
                .with_extra("code", json!("provenance_mismatch")));
        }
        if !valid_uploader(&h.producer) {
            return Err(Problem::new(ProblemKind::PolicyDenied)
                .with_detail(format!(
                    "{label} {} uploader {:?} is not an authorized producer for task {source_task}",
                    h.handle, h.producer
                ))
                .with_extra("code", json!("provenance_mismatch")));
        }
        if let Some(expected) = req.expected_producer.as_deref()
            && h.producer != expected
        {
            return Err(Problem::new(ProblemKind::InvalidInput)
                .with_detail(format!(
                    "{label} {} producer {:?} does not match expectedProducer {:?}",
                    h.handle, h.producer, expected
                ))
                .with_extra("code", json!("provenance_mismatch")));
        }
        Ok(())
    };

    let (entries, index_handle_id, index_producer) = match &req.source {
        FileSetSource::Files { files } => (files.clone(), None, None),
        FileSetSource::Index { index_handle } => {
            let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
            let idx_row = store::get_upload_handle(&mut tx, org.as_str(), index_handle)
                .await
                .map_err(unavailable)?
                .ok_or_else(|| {
                    Problem::new(ProblemKind::NotFound)
                        .with_detail(format!("index handle {index_handle} not found"))
                })?;
            tx.commit().await.map_err(unavailable)?;
            check_task_handle(&idx_row, "index handle")?;
            let parsed = load_and_parse_index(deps, bucket, &idx_row).await?;
            validate_entry_inputs(&parsed.files).map_err(invalid)?;
            (
                parsed.files,
                Some(index_handle.clone()),
                Some(idx_row.producer),
            )
        }
    };

    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let mut handle_cache: BTreeMap<String, store::UploadHandleRow> = BTreeMap::new();
    let mut resolved_items = Vec::with_capacity(entries.len());
    let mut producer: Option<String> = index_producer;

    for entry in entries {
        if index_handle_id.as_deref() == Some(entry.handle.as_str()) {
            return Err(invalid(
                "file-set index handle is transport metadata and cannot appear as a deliverable entry"
                    .to_owned(),
            ));
        }
        let h = if let Some(cached) = handle_cache.get(&entry.handle) {
            cached.clone()
        } else {
            let row = store::get_upload_handle(&mut tx, org.as_str(), &entry.handle)
                .await
                .map_err(unavailable)?
                .ok_or_else(|| {
                    Problem::new(ProblemKind::NotFound)
                        .with_detail(format!("handle {} not found", entry.handle))
                })?;
            check_task_handle(&row, "handle")?;
            handle_cache.insert(entry.handle.clone(), row.clone());
            row
        };
        if let Some(prev) = &producer {
            if prev != &h.producer {
                return Err(Problem::new(ProblemKind::InvalidInput)
                    .with_detail(format!(
                        "all handles in a task seal must share one producer (got {:?} and {:?})",
                        prev, h.producer
                    ))
                    .with_extra("code", json!("provenance_mismatch")));
            }
        } else {
            producer = Some(h.producer.clone());
        }
        resolved_items.push(ResolvedItem {
            path: entry.path,
            media: entry.media,
            handle: h,
        });
    }
    tx.commit().await.map_err(unavailable)?;

    let final_producer = producer.unwrap_or(task_sub);
    Ok(ResolvedSources {
        producer: final_producer,
        items: resolved_items,
    })
}

async fn resolve_import_sources(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    bucket: &str,
    req: &CreateFileSetRequest,
) -> Result<ResolvedSources, Problem> {
    let scope = req.source_scope.as_ref();

    let validate_org_handle = |h: &store::UploadHandleRow, label: &str| -> Result<(), Problem> {
        if h.org_id != org.as_str() || h.source_kind != "org_file" {
            return Err(Problem::new(ProblemKind::InvalidInput)
                .with_detail(format!(
                    "{label} {} is not an organization file handle in org {org}",
                    h.handle
                ))
                .with_extra("code", json!("provenance_mismatch")));
        }
        if let Some(scope) = scope {
            if let Some(proj) = scope.project.as_deref() {
                let actual_proj = h
                    .project
                    .as_deref()
                    .filter(|p| !p.is_empty())
                    .unwrap_or_else(|| file_types::key_project(&h.source_key));
                if actual_proj != proj {
                    return Err(Problem::new(ProblemKind::PolicyDenied)
                        .with_detail(format!(
                            "{label} {} is outside declared project scope {proj:?}",
                            h.handle
                        ))
                        .with_extra("code", json!("provenance_mismatch")));
                }
            }
            if let Some(prefix) = scope.prefix.as_deref()
                && !file_types::key_within(&h.source_key, prefix)
            {
                return Err(Problem::new(ProblemKind::PolicyDenied)
                    .with_detail(format!(
                        "{label} {} key {:?} is outside declared prefix scope {prefix:?}",
                        h.handle, h.source_key
                    ))
                    .with_extra("code", json!("provenance_mismatch")));
            }
            if let Some(expected_prod) = scope.producer.as_deref()
                && h.producer != expected_prod
            {
                return Err(Problem::new(ProblemKind::PolicyDenied)
                    .with_detail(format!(
                        "{label} {} producer {:?} does not match declared scope producer {expected_prod:?}",
                        h.handle, h.producer
                    ))
                    .with_extra("code", json!("provenance_mismatch")));
            }
        }
        if let Some(expected) = req.expected_producer.as_deref()
            && h.producer != expected
        {
            return Err(Problem::new(ProblemKind::InvalidInput)
                .with_detail(format!(
                    "{label} {} producer {:?} does not match expectedProducer {expected:?}",
                    h.handle, h.producer
                ))
                .with_extra("code", json!("provenance_mismatch")));
        }
        Ok(())
    };

    let (entries, index_handle_id, index_producer) = match &req.source {
        FileSetSource::Files { files } => (files.clone(), None, None),
        FileSetSource::Index { index_handle } => {
            let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
            let idx_row = store::get_upload_handle(&mut tx, org.as_str(), index_handle)
                .await
                .map_err(unavailable)?
                .ok_or_else(|| {
                    Problem::new(ProblemKind::NotFound)
                        .with_detail(format!("index handle {index_handle} not found"))
                })?;
            validate_org_handle(&idx_row, "index handle")?;
            check_org_file_live_and_readable(deps, &mut tx, principal, org, &idx_row).await?;
            tx.commit().await.map_err(unavailable)?;
            let parsed = load_and_parse_index(deps, bucket, &idx_row).await?;
            validate_entry_inputs(&parsed.files).map_err(invalid)?;
            (
                parsed.files,
                Some(index_handle.clone()),
                Some(idx_row.producer),
            )
        }
    };

    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let mut handle_cache: BTreeMap<String, store::UploadHandleRow> = BTreeMap::new();
    let mut resolved_items = Vec::with_capacity(entries.len());
    let mut producer: Option<String> = index_producer;

    for entry in entries {
        if index_handle_id.as_deref() == Some(entry.handle.as_str()) {
            return Err(invalid(
                "file-set index handle is transport metadata and cannot appear as a deliverable entry"
                    .to_owned(),
            ));
        }
        let h = if let Some(cached) = handle_cache.get(&entry.handle) {
            cached.clone()
        } else {
            let row = store::get_upload_handle(&mut tx, org.as_str(), &entry.handle)
                .await
                .map_err(unavailable)?
                .ok_or_else(|| {
                    Problem::new(ProblemKind::NotFound)
                        .with_detail(format!("handle {} not found", entry.handle))
                })?;
            validate_org_handle(&row, "handle")?;
            check_org_file_live_and_readable(deps, &mut tx, principal, org, &row).await?;
            handle_cache.insert(entry.handle.clone(), row.clone());
            row
        };
        if producer.is_none() {
            producer = Some(h.producer.clone());
        }
        resolved_items.push(ResolvedItem {
            path: entry.path,
            media: entry.media,
            handle: h,
        });
    }
    tx.commit().await.map_err(unavailable)?;

    Ok(ResolvedSources {
        producer: producer.unwrap_or_else(|| principal.sub()),
        items: resolved_items,
    })
}

async fn check_org_file_live_and_readable(
    deps: &EngineDeps,
    conn: &mut sqlx::PgConnection,
    principal: &Principal,
    org: &OrgName,
    handle: &store::UploadHandleRow,
) -> Result<(), Problem> {
    // Verify caller has Cedar `file::read` on the org file key.
    let authorizer = deps.authz.authorizer(principal.org()).await?;
    let decision = authorizer
        .authorize(
            &deps.store,
            &AuthzRequest {
                principal: principal.clone(),
                action: Action::FileRead,
                resource: Resource::File {
                    org: org.clone(),
                    key: handle.source_key.clone(),
                    owner: file_types::key_owner(&handle.source_key).to_owned(),
                    project: file_types::key_project(&handle.source_key).to_owned(),
                    prefix: file_types::PREFIXES
                        .iter()
                        .find(|p| handle.source_key.starts_with(*p))
                        .unwrap_or(&"")
                        .to_string(),
                },
                context: AuthzContext::default(),
            },
            None,
        )
        .await
        .map_err(unavailable)?;
    if !decision.allowed {
        return Err(denied(&format!(
            "caller does not have read access to source file {}",
            handle.source_key
        )));
    }
    // Reject deleted or expired org files before retention (§8.6 step 1).
    let file_row = daimyo_store::files::get(conn, org.as_str(), &handle.source_key)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| {
            Problem::new(ProblemKind::Gone)
                .with_detail(format!(
                    "source file {} was deleted or expired before retention",
                    handle.source_key
                ))
                .with_extra("code", json!("source_expired"))
        })?;
    if file_row.expires_at.is_some_and(|exp| exp <= Utc::now()) {
        return Err(Problem::new(ProblemKind::Gone)
            .with_detail(format!(
                "source file {} expired before retention",
                handle.source_key
            ))
            .with_extra("code", json!("source_expired")));
    }
    Ok(())
}

async fn load_and_parse_index(
    deps: &EngineDeps,
    bucket: &str,
    idx_row: &store::UploadHandleRow,
) -> Result<daimyo_types::file_sets::UploadedFileSetIndex, Problem> {
    if idx_row.size_bytes as usize > MAX_FILE_SET_INDEX_BYTES {
        return Err(invalid(format!(
            "file-set index exceeds the {MAX_FILE_SET_INDEX_BYTES} byte limit"
        )));
    }
    let archive = deps.archive.as_ref().ok_or_else(no_storage)?;
    let loaded = daimyo_archive::read_object_capped(
        archive.stores(),
        bucket,
        &idx_row.version_key,
        MAX_FILE_SET_INDEX_BYTES as u64,
    )
    .await
    .map_err(|err| match err {
        daimyo_archive::ArchiveError::TooLarge => invalid(format!(
            "file-set index exceeds the {MAX_FILE_SET_INDEX_BYTES} byte limit"
        )),
        other => unavailable(other),
    })?;
    let Some((bytes, actual_sha)) = loaded else {
        return Err(Problem::new(ProblemKind::Gone)
            .with_detail(format!(
                "index handle {} object is missing or expired",
                idx_row.handle
            ))
            .with_extra("code", json!("source_expired")));
    };
    if bytes.len() as i64 != idx_row.size_bytes || actual_sha != idx_row.sha256 {
        return Err(Problem::new(ProblemKind::Conflict)
            .with_detail(format!(
                "index handle {} failed digest or size verification",
                idx_row.handle
            ))
            .with_extra("code", json!("source_digest_mismatch")));
    }
    parse_uploaded_index(&bytes).map_err(invalid)
}

async fn cleanup_blobs(archive: &daimyo_archive::TaskArchive, bucket: &str, keys: &[String]) {
    for key in keys {
        let _ = archive.delete_key(bucket, key).await;
    }
}

async fn org_bucket(deps: &EngineDeps, org: &OrgName) -> Result<String, Problem> {
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let row = daimyo_store::orgs::get(&mut tx, org.as_str())
        .await
        .map_err(unavailable)?
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound).with_detail(format!("organization {org} not found"))
        })?;
    row.spec
        .get("storage")
        .and_then(|s| s.get("bucket"))
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| {
            Problem::new(ProblemKind::Unavailable)
                .with_detail(format!("organization {org} has no storage bucket"))
        })
}

fn validate_page_limit(limit: i64) -> Result<i64, Problem> {
    if !(1..=MAX_PAGE_LIMIT).contains(&limit) {
        return Err(invalid(format!("limit must be 1..={MAX_PAGE_LIMIT}")));
    }
    Ok(limit)
}

fn parse_state(state: &str) -> FileSetState {
    match state {
        "released" => FileSetState::Released,
        _ => FileSetState::Active,
    }
}

fn no_storage() -> Problem {
    Problem::new(ProblemKind::Unavailable).with_detail("file storage is not configured")
}

fn invalid(detail: String) -> Problem {
    Problem::new(ProblemKind::InvalidInput).with_detail(detail)
}

fn denied(detail: &str) -> Problem {
    Problem::new(ProblemKind::PolicyDenied).with_detail(detail)
}

fn unavailable(err: impl std::fmt::Display) -> Problem {
    tracing::warn!(error = %err, "file-set request failed");
    Problem::new(ProblemKind::Unavailable).with_detail("the request could not be completed")
}
