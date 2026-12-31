//! Org files: presigned uploads and downloads, listing, deletion (§11c.2).
//!
//! The API never proxies file bytes. A caller asks for a presigned URL, the
//! engine checks the key and the caller's Cedar grant, records the row, and
//! returns the URL. Completion records the size the bucket reports; deletion
//! removes the object and the row. Every mutation appends an audit row.
//!
//! Authorization reads the owner, project and prefix from the key alone, so
//! a registration can never be authorized as someone else's file: a
//! `users/<person>/` key is owned by `<person>` whoever registers it.

use std::sync::Arc;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD;
use chrono::{DateTime, Duration, Utc};
use daimyo_authz::{Action, AuthzRequest, Resource};
use daimyo_types::files::{self, ObjectKey};
use daimyo_types::ids::OrgName;
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use futures::StreamExt;
use serde_json::json;
use sqlx::PgConnection;
use url::Url;

use object_store::{ObjectStore, ObjectStoreExt};

use crate::deps::EngineDeps;

/// One object is at most 1 GiB (§17).
pub const MAX_OBJECT_BYTES: i64 = 1024 * 1024 * 1024;

/// An org holds at most 100 GiB of files (§17).
pub const MAX_ORG_BYTES: i64 = 100 * MAX_OBJECT_BYTES;

/// An org holds at most 100,000 files (§17).
pub const MAX_ORG_FILES: i64 = 100_000;

/// `expiresAt` is at most 30 days out (§17).
const MAX_EXPIRY: Duration = Duration::days(30);

/// How long a presigned URL stays valid.
const PRESIGN_TTL: std::time::Duration = std::time::Duration::from_secs(10 * 60);

/// Rows read per batch while a listing page is being filled.
const LIST_BATCH: i64 = 200;

/// A request to register an upload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UploadRequest {
    /// The object key. Absent means `users/<person>/<ulid>`.
    pub key: Option<String>,
    /// The project the file belongs to. A `projects/<project>/` key must
    /// name the same project when this is given.
    pub project: Option<String>,
    /// The declared content type.
    pub content_type: Option<String>,
    /// When the file expires.
    pub expires_at: Option<DateTime<Utc>>,
    /// The exact size of the upload. A presigned upload requires it: the URL
    /// accepts exactly these bytes. An inline body must have this length when
    /// it is given.
    pub size_bytes: Option<i64>,
}

/// The presigned URL and the key it writes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PresignedUpload {
    /// The object key.
    pub key: String,
    /// A presigned PUT that accepts exactly the declared size.
    pub url: Url,
    /// When the URL stops working.
    pub expires_at: DateTime<Utc>,
}

/// A presigned GET and when it stops working.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PresignedDownload {
    /// A presigned GET.
    pub url: Url,
    /// When the URL stops working.
    pub expires_at: DateTime<Utc>,
}

/// One file as the API lists it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct FileEntry {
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

/// Registers an upload and returns a presigned PUT (§11c.2).
pub async fn presign_upload(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    request: UploadRequest,
    request_id: Option<&str>,
) -> Result<PresignedUpload, Problem> {
    let Some(size) = request.size_bytes else {
        return Err(invalid(
            "sizeBytes is required: the upload URL accepts exactly that many bytes".to_owned(),
        ));
    };
    let key = register(
        deps,
        principal,
        org,
        &request,
        size,
        request_id,
        json!({"op": "upload"}),
    )
    .await?;
    let url = match sign_put(deps, org, key.as_str(), size).await {
        Ok(url) => url,
        Err(problem) => {
            discard(deps, org, key.as_str()).await;
            return Err(problem);
        }
    };
    Ok(PresignedUpload {
        key: key.as_str().to_owned(),
        url,
        expires_at: Utc::now() + Duration::seconds(PRESIGN_TTL.as_secs() as i64),
    })
}

/// Verified upload metadata returned by `POST /v1/orgs/{org}/files/{key}:complete` (§8.6).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CompletedUpload {
    /// Immutable verified upload handle bound to org, producer, and version.
    pub handle: String,
    /// Lowercase 64-char hex SHA-256 computed on the stored bytes.
    pub sha256: String,
    /// Exact stored byte size.
    pub size: u64,
}

/// Records the size and verified SHA-256 of a completed upload (§11c.2, §8.6).
///
/// The size and SHA-256 recorded are computed directly on the stored bytes in
/// the org bucket, not trusted from the caller: a completion for an object
/// that never arrived is a conflict, and one whose length differs from the
/// claim is refused. An immutable version copy is bound to the returned handle.
pub async fn complete_upload(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    key: &str,
    size_bytes: i64,
    request_id: Option<&str>,
) -> Result<CompletedUpload, Problem> {
    check_size(size_bytes).map_err(|err| *err)?;
    let key = files::validate_key(key).map_err(|err| invalid(err.to_string()))?;
    let row = load(deps, org, key.as_str()).await?;
    if principal.person() != Some(row.owner.as_str()) {
        return Err(denied("only the file's owner completes its upload"));
    }
    authorize(
        deps,
        principal,
        org,
        key.as_str(),
        Action::FileWrite,
        request_id,
    )
    .await?;
    if row.expires_at.is_some_and(|exp| exp <= Utc::now()) {
        return Err(
            Problem::new(ProblemKind::Gone).with_detail(format!("file {key} has already expired"))
        );
    }
    let bucket = org_bucket(deps, org).await?;
    let archive = deps.archive.as_ref().ok_or_else(no_storage)?;
    let handle = format!("fh_{}", ulid::Ulid::generate());
    let version_key = format!("file-sets/uploads/{handle}");
    let verified = daimyo_archive::hash_and_copy_object(
        archive.stores(),
        &bucket,
        key.as_str(),
        &version_key,
        MAX_OBJECT_BYTES as u64,
    )
    .await
    .map_err(|err| match err {
        daimyo_archive::ArchiveError::TooLarge => invalid(format!(
            "the uploaded object exceeds {MAX_OBJECT_BYTES} bytes"
        )),
        other => *unavailable(other),
    })?;
    let Some((stored_u64, sha256)) = verified else {
        return Err(Problem::new(ProblemKind::Conflict)
            .with_detail(format!("the upload of {key} has not reached the bucket")));
    };
    let stored = stored_u64 as i64;
    if stored != size_bytes {
        let _ = archive.delete_key(&bucket, &version_key).await;
        return Err(invalid(format!(
            "the uploaded object is {stored} bytes, not {size_bytes}"
        )));
    }
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    daimyo_store::files::set_size(&mut tx, org.as_str(), key.as_str(), stored)
        .await
        .map_err(|err| *unavailable(err))?;
    let producer_sub = principal.sub();
    daimyo_store::file_sets::insert_upload_handle(
        &mut tx,
        &daimyo_store::file_sets::NewUploadHandle {
            handle: &handle,
            org_id: org.as_str(),
            source_kind: "org_file",
            producer: &producer_sub,
            task_id: None,
            assignment_id: None,
            source_key: key.as_str(),
            artifact_name: None,
            project: row.project.as_deref(),
            content_type: row.content_type.as_deref(),
            version_key: &version_key,
            size_bytes: stored,
            sha256: &sha256,
        },
    )
    .await
    .map_err(|err| *unavailable(err))?;
    audit(
        &mut tx,
        principal,
        org,
        "file::write",
        key.as_str(),
        request_id,
        json!({"op": "complete", "size": stored, "sha256": sha256, "handle": handle}),
    )
    .await?;
    tx.commit().await.map_err(|err| *unavailable(err))?;
    Ok(CompletedUpload {
        handle,
        sha256,
        size: stored_u64,
    })
}

/// A presigned GET for one file (§11c.2).
pub async fn presign_download(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    key: &str,
) -> Result<PresignedDownload, Problem> {
    let key = files::validate_key(key).map_err(|err| invalid(err.to_string()))?;
    load(deps, org, key.as_str()).await?;
    authorize(deps, principal, org, key.as_str(), Action::FileRead, None).await?;
    // Taken before signing: the URL's signed date is at or after this moment,
    // so the URL never stops working before the reported expiry.
    let expires_at = Utc::now() + Duration::seconds(PRESIGN_TTL.as_secs() as i64);
    let url = sign(deps, org, key.as_str(), "GET").await?;
    Ok(PresignedDownload { url, expires_at })
}

/// Lists the files under `prefix` the caller may read (§11c.2).
///
/// An empty prefix lists the whole org the caller may read. Rows the caller
/// may not read are skipped, and the scan continues until the page is full or
/// the rows are exhausted, so a page is never short while more readable rows
/// remain.
pub async fn list_files(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    prefix: &str,
    cursor: Option<&str>,
    limit: i64,
) -> Result<(Vec<FileEntry>, Option<String>), Problem> {
    let prefix = if prefix.is_empty() {
        String::new()
    } else {
        files::normalize(prefix).map_err(|err| invalid(err.to_string()))?
    };
    // A principal of another org is refused before any row is read (§7.4 rule 1).
    let authorizer = deps.authz.authorizer(principal.org()).await?;
    daimyo_authz::admit_list(&authorizer, &deps.store, principal, Action::FileRead, org).await?;
    let mut page = Vec::new();
    let mut withheld = 0;
    let mut after = cursor.map(str::to_owned);
    let mut more = false;
    'scan: loop {
        let mut tx = deps
            .store
            .engine_tx()
            .await
            .map_err(|err| *unavailable(err))?;
        let rows = daimyo_store::files::list_prefix(
            &mut tx,
            org.as_str(),
            &prefix,
            after.as_deref(),
            LIST_BATCH,
        )
        .await
        .map_err(|err| *unavailable(err))?;
        drop(tx);
        let exhausted = (rows.len() as i64) < LIST_BATCH;
        for row in rows {
            let key = files::validate_key(&row.key).map_err(|err| invalid(err.to_string()))?;
            after = Some(row.key.clone());
            if authorize(deps, principal, org, key.as_str(), Action::FileRead, None)
                .await
                .is_err()
            {
                withheld += 1;
                continue;
            }
            page.push(FileEntry {
                key: row.key,
                owner: row.owner,
                project: row.project,
                content_type: row.content_type,
                size_bytes: row.size_bytes,
                expires_at: row.expires_at,
                created_at: row.created_at,
            });
            // One entry past the limit proves another page exists.
            if page.len() as i64 > limit {
                more = true;
                break 'scan;
            }
        }
        if exhausted {
            break;
        }
    }
    let next = if more {
        page.truncate(limit as usize);
        page.last().map(|entry| entry.key.clone())
    } else {
        None
    };
    daimyo_authz::audit_list(
        &deps.store,
        principal,
        &daimyo_authz::ListDecision {
            action: Action::FileRead,
            collection: &format!("orgs/{org}/files"),
            shown: page.len(),
            withheld,
        },
        None,
    )
    .await
    .map_err(|err| *unavailable(err))?;
    Ok((page, next))
}

/// Deletes a file the caller may delete (§11c.2).
pub async fn delete_file(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    key: &str,
    request_id: Option<&str>,
) -> Result<(), Problem> {
    let key = files::validate_key(key).map_err(|err| invalid(err.to_string()))?;
    load(deps, org, key.as_str()).await?;
    authorize(
        deps,
        principal,
        org,
        key.as_str(),
        Action::FileDelete,
        request_id,
    )
    .await?;
    let bucket = org_bucket(deps, org).await?;
    let archive = deps.archive.as_ref().ok_or_else(no_storage)?;
    archive
        .delete_key(&bucket, key.as_str())
        .await
        .map_err(|err| *unavailable(err))?;
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    daimyo_store::files::delete(&mut tx, org.as_str(), key.as_str())
        .await
        .map_err(|err| *unavailable(err))?;
    audit(
        &mut tx,
        principal,
        org,
        "file::delete",
        key.as_str(),
        request_id,
        json!({"op": "delete"}),
    )
    .await?;
    tx.commit().await.map_err(|err| *unavailable(err))?;
    Ok(())
}

/// Deletes expired files and their objects (§11c.2). Returns how many.
pub async fn sweep_expired(deps: &EngineDeps, limit: i64) -> Result<u64, Problem> {
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    let expired = daimyo_store::files::list_expired(&mut tx, limit)
        .await
        .map_err(|err| *unavailable(err))?;
    drop(tx);
    let mut removed = 0;
    for (org_id, key) in expired {
        let Ok(org) = OrgName::new(org_id.clone()) else {
            continue;
        };
        let bucket = org_bucket(deps, &org).await?;
        if let Some(archive) = &deps.archive {
            archive.delete_key(&bucket, &key).await.ok();
        }
        let mut tx = deps
            .store
            .engine_tx()
            .await
            .map_err(|err| *unavailable(err))?;
        if daimyo_store::files::delete(&mut tx, &org_id, &key)
            .await
            .map_err(|err| *unavailable(err))?
        {
            crate::audit::append_in(
                tx.as_mut(),
                &crate::audit::AuditRecord {
                    org: org.clone(),
                    principal: "daimyo:sweeper".to_owned(),
                    act: None,
                    action: "file::delete".to_owned(),
                    resource: format!("orgs/{org}/files/{key}"),
                    decision: crate::audit::Decision::Allow,
                    policy_ids: Vec::new(),
                    request_id: None,
                    detail: json!({"op": "expiry"}),
                },
            )
            .await
            .map_err(|err| *unavailable(err))?;
            removed += 1;
        }
        tx.commit().await.map_err(|err| *unavailable(err))?;
    }
    Ok(removed)
}

/// Authorizes, checks and records one upload: the row and its audit row
/// (§11c.2). The presigned and the inline paths share it, so both leave the
/// same record behind. Returns the normalized key.
async fn register(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    request: &UploadRequest,
    size: i64,
    request_id: Option<&str>,
    detail: serde_json::Value,
) -> Result<ObjectKey, Problem> {
    let key = match &request.key {
        Some(key) => files::validate_key(key).map_err(|err| invalid(err.to_string()))?,
        None => {
            let person = principal.person().ok_or_else(|| {
                invalid("a key is required: this principal has no person prefix".to_owned())
            })?;
            files::validate_key(&format!("users/{person}/{}", ulid()))
                .map_err(|err| invalid(err.to_string()))?
        }
    };
    if !files::api_writable(&key) {
        return Err(invalid(format!(
            "key {key} is not written through the files API: only users/<person>/ and projects/<project>/ keys are"
        )));
    }
    check_size(size).map_err(|err| *err)?;
    let expires = check_expiry(request.expires_at).map_err(|err| *err)?;
    let owner_name = files::key_owner(key.as_str());
    let project_name = files::key_project(key.as_str());
    if owner_name.is_empty() && project_name.is_empty() {
        return Err(invalid(format!(
            "key {key} names no person or project: use users/<person>/… or projects/<project>/…"
        )));
    }
    let (owner, project) = if owner_name.is_empty() {
        // A project key: the registrant is recorded as the owner, and the
        // project names the file's sharing scope.
        if let Some(declared) = request.project.as_deref().filter(|p| *p != project_name) {
            return Err(invalid(format!(
                "key {key} is in project {project_name} but the request names {declared}"
            )));
        }
        (
            principal.person().unwrap_or("").to_owned(),
            Some(project_name.to_owned()),
        )
    } else {
        // A person's key: the owner is the person it names. The project is
        // metadata only; authorization never reads it for these keys.
        (owner_name.to_owned(), request.project.clone())
    };
    authorize(
        deps,
        principal,
        org,
        key.as_str(),
        Action::FileWrite,
        request_id,
    )
    .await?;
    enforce_quota(deps, org, size).await?;
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    if !project_name.is_empty() {
        daimyo_store::projects::get(&mut tx, org.as_str(), project_name)
            .await
            .map_err(|err| *unavailable(err))?
            .ok_or_else(|| invalid(format!("project {project_name} does not exist in this org")))?;
    }
    let inserted = daimyo_store::files::insert(
        &mut tx,
        org.as_str(),
        &daimyo_store::files::NewFile {
            key: key.as_str().to_owned(),
            owner,
            project,
            content_type: request.content_type.clone(),
            expires_at: expires,
        },
    )
    .await
    .map_err(|err| *unavailable(err))?;
    if !inserted {
        return Err(
            Problem::new(ProblemKind::Conflict).with_detail(format!("file {key} already exists"))
        );
    }
    audit(
        &mut tx,
        principal,
        org,
        "file::write",
        key.as_str(),
        request_id,
        detail,
    )
    .await?;
    tx.commit().await.map_err(|err| *unavailable(err))?;
    Ok(key)
}

/// Removes a row whose upload could not be finished, and the object it may
/// have left, so no orphan row claims bytes that never arrived (§11c.2).
///
/// Best effort: the failure that caused the cleanup is what the caller
/// reports.
async fn discard(deps: &EngineDeps, org: &OrgName, key: &str) {
    if let (Some(archive), Ok(bucket)) = (&deps.archive, org_bucket(deps, org).await) {
        archive.delete_key(&bucket, key).await.ok();
    }
    let Ok(mut tx) = deps.store.engine_tx().await else {
        return;
    };
    if daimyo_store::files::delete(&mut tx, org.as_str(), key)
        .await
        .is_ok()
    {
        tx.commit().await.ok();
    }
}

/// Refuses an upload that would exceed the org's file quota (§17).
///
/// The declared size counts against the bytes, so a run of large presigns
/// cannot pass the cap before any of them completes.
async fn enforce_quota(deps: &EngineDeps, org: &OrgName, size: i64) -> Result<(), Problem> {
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    let (bytes, count) = daimyo_store::files::usage(&mut tx, org.as_str())
        .await
        .map_err(|err| *unavailable(err))?;
    if count >= MAX_ORG_FILES || bytes.saturating_add(size) > MAX_ORG_BYTES {
        return Err(Problem::new(ProblemKind::QuotaExceeded)
            .with_detail("the org's file quota is exhausted")
            .with_extra(
                "limit",
                json!({"bytes": MAX_ORG_BYTES, "files": MAX_ORG_FILES}),
            ));
    }
    Ok(())
}

/// Checks `expiresAt` is in the future and within 30 days.
fn check_expiry(expires: Option<DateTime<Utc>>) -> Result<Option<DateTime<Utc>>, Box<Problem>> {
    let Some(expires) = expires else {
        return Ok(None);
    };
    let now = Utc::now();
    if expires <= now || expires > now + MAX_EXPIRY {
        return Err(Box::new(invalid(
            "expiresAt must be within the next 30 days".to_owned(),
        )));
    }
    Ok(Some(expires))
}

/// Checks a size is within one object's 1 GiB (§17).
fn check_size(size: i64) -> Result<(), Box<Problem>> {
    if (0..=MAX_OBJECT_BYTES).contains(&size) {
        Ok(())
    } else {
        Err(Box::new(invalid(format!(
            "size {size} is outside 0..={MAX_OBJECT_BYTES}"
        ))))
    }
}

/// Authorizes one file action through Cedar (§11c.2).
///
/// The owner, project and prefix Cedar reads come from `key` alone, never from
/// the row, so the same key gets the same answer whoever registered it. `key`
/// may also be a directory prefix ending in `/`.
async fn authorize(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    key: &str,
    action: Action,
    request_id: Option<&str>,
) -> Result<(), Problem> {
    let authorizer = deps.authz.authorizer(principal.org()).await?;
    let decision = authorizer
        .authorize(
            &deps.store,
            &AuthzRequest {
                principal: principal.clone(),
                action,
                resource: Resource::File {
                    org: org.clone(),
                    key: key.to_owned(),
                    owner: files::key_owner(key).to_owned(),
                    project: files::key_project(key).to_owned(),
                    prefix: files::PREFIXES
                        .iter()
                        .find(|prefix| key.starts_with(*prefix))
                        .unwrap_or(&"")
                        .to_string(),
                },
                context: daimyo_authz::AuthzContext::default(),
            },
            request_id,
        )
        .await
        .map_err(|err| *unavailable(err))?;
    if decision.allowed {
        Ok(())
    } else {
        Err(denied(&format!("the request is not permitted for {key}")))
    }
}

/// Reads one file row or answers `not-found`.
async fn load(
    deps: &EngineDeps,
    org: &OrgName,
    key: &str,
) -> Result<daimyo_store::files::FileRow, Problem> {
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    daimyo_store::files::get(&mut tx, org.as_str(), key)
        .await
        .map_err(|err| *unavailable(err))?
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound).with_detail(format!("file {key:?} does not exist"))
        })
}

/// The object store of the org's bucket.
async fn object_store(
    deps: &EngineDeps,
    org: &OrgName,
) -> Result<Arc<object_store::aws::AmazonS3>, Problem> {
    let bucket = org_bucket(deps, org).await?;
    bucket_store(deps, &bucket).map_err(|err| *err)
}

/// The object store of `bucket`.
fn bucket_store(
    deps: &EngineDeps,
    bucket: &str,
) -> Result<Arc<object_store::aws::AmazonS3>, Box<Problem>> {
    let archive = deps
        .archive
        .as_ref()
        .ok_or_else(|| Box::new(no_storage()))?;
    archive.stores().for_bucket(bucket).map_err(unavailable)
}

/// Signs a GET for `key` in the org bucket.
async fn sign(deps: &EngineDeps, org: &OrgName, key: &str, method: &str) -> Result<Url, Problem> {
    let bucket = org_bucket(deps, org).await?;
    let archive = deps.archive.as_ref().ok_or_else(no_storage)?;
    daimyo_archive::SessionWorkspace::new(archive.stores().clone())
        .presign_key(&bucket, key, PRESIGN_TTL, method.parse().expect("method"))
        .await
        .map_err(|err| *unavailable(err))
}

/// A presigned PUT that accepts exactly `size` bytes (§11c.2).
async fn sign_put(deps: &EngineDeps, org: &OrgName, key: &str, size: i64) -> Result<Url, Problem> {
    let bucket = org_bucket(deps, org).await?;
    let archive = deps.archive.as_ref().ok_or_else(no_storage)?;
    archive
        .stores()
        .presign_put_exact(&bucket, key, PRESIGN_TTL, size)
        .await
        .map_err(|err| *unavailable(err))
}

/// The org's bucket from its mirrored spec.
async fn org_bucket(deps: &EngineDeps, org: &OrgName) -> Result<String, Problem> {
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    org_bucket_on(&mut tx, org).await
}

/// [`org_bucket`] on a connection the caller already holds.
async fn org_bucket_on(conn: &mut PgConnection, org: &OrgName) -> Result<String, Problem> {
    let row = daimyo_store::orgs::get(conn, org.as_str())
        .await
        .map_err(|err| *unavailable(err))?
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound).with_detail(format!("organization {org} not found"))
        })?;
    row.spec
        .get("storage")
        .and_then(|storage| storage.get("bucket"))
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| {
            Problem::new(ProblemKind::Unavailable)
                .with_detail(format!("organization {org} has no storage bucket"))
        })
}

/// Appends one file audit row.
async fn audit(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    principal: &Principal,
    org: &OrgName,
    action: &str,
    key: &str,
    request_id: Option<&str>,
    detail: serde_json::Value,
) -> Result<(), Problem> {
    crate::audit::append_in(
        tx.as_mut(),
        &crate::audit::AuditRecord {
            org: org.clone(),
            principal: principal.sub(),
            act: daimyo_authz::act_chain(principal),
            action: action.to_owned(),
            resource: format!("orgs/{org}/files/{key}"),
            decision: crate::audit::Decision::Allow,
            policy_ids: Vec::new(),
            request_id: request_id.map(str::to_owned),
            detail,
        },
    )
    .await
    .map(|_| ())
    .map_err(|err| *unavailable(err))
}

/// A fresh ULID for a default key.
fn ulid() -> String {
    ulid::Ulid::generate().to_string()
}

/// Storage is not configured.
fn no_storage() -> Problem {
    Problem::new(ProblemKind::Unavailable).with_detail("file storage is not configured")
}

/// An invalid key or expiry.
fn invalid(detail: String) -> Problem {
    Problem::new(ProblemKind::InvalidInput).with_detail(detail)
}

/// A refused action.
fn denied(detail: &str) -> Problem {
    Problem::new(ProblemKind::PolicyDenied).with_detail(detail)
}

/// A store or storage failure, logged and answered as unavailable.
fn unavailable(err: impl std::fmt::Display) -> Box<Problem> {
    tracing::warn!(error = %err, "file request failed");
    Box::new(
        Problem::new(ProblemKind::Unavailable).with_detail("the request could not be completed"),
    )
}

/// The directory a prefix input names, with exactly one trailing `/`. A
/// listing of `users/ada` must not reach `users/ada2/…`, so the list and the
/// authorization both use the directory (§11c.2). A directory outside the
/// §11c.1 prefixes is `invalid`. An engine-owned one (`agents/`, `datasets/`,
/// …) passes to authorization, which denies it as it denies its keys (N3-03).
fn input_dir(prefix: &str) -> Result<String, Box<Problem>> {
    let normalized = files::normalize(prefix).map_err(|err| Box::new(invalid(err.to_string())))?;
    let dir = format!("{}/", normalized.trim_end_matches('/'));
    if !files::PREFIXES.iter().any(|known| dir.starts_with(known)) {
        return Err(Box::new(invalid(format!(
            "prefix {prefix} is outside the org's storage prefixes (§11c.1)"
        ))));
    }
    Ok(dir)
}

/// Refuses a prefix input under a project the org does not have, as the upload
/// path does (N3-02). Called after authorization, as the upload path orders it.
async fn ensure_project(conn: &mut PgConnection, org: &OrgName, dir: &str) -> Result<(), Problem> {
    let project = files::key_project(dir);
    if project.is_empty() {
        return Ok(());
    }
    let found = daimyo_store::projects::get(conn, org.as_str(), project)
        .await
        .map_err(|err| *unavailable(err))?;
    found
        .map(|_| ())
        .ok_or_else(|| invalid(format!("project {project} does not exist in this org")))
}

/// One resolved file entry inside a pinned file-set selection (§8.6).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PinnedFileSetEntry {
    /// Entry relative path inside the file set.
    pub path: String,
    /// Relative destination path beneath `/workspace/inputs`.
    pub dest_path: String,
    /// MIME media type.
    pub media: String,
    /// Verified byte size.
    pub size: u64,
    /// Verified lowercase hex SHA-256.
    pub sha256: String,
    /// Retained owned S3 object key.
    pub storage_key: String,
}

/// One resolved `FileInput { fileSet, subset?, path }` pinned at admission (§8.6).
#[derive(Clone, Debug, PartialEq, Eq, serde::Serialize, serde::Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PinnedFileSetSelection {
    /// Immutable file set id.
    pub file_set_id: String,
    /// Destination slot directory under `/workspace/inputs` (e.g. `<assignment>/<slot>`).
    pub slot: String,
    /// Full §4.2 index digest of the file set.
    pub index_digest: String,
    /// §4.2 canonical digest of the exact selected entries (equals `index_digest`
    /// when no `subset` was requested).
    pub selection_digest: String,
    /// Exact sorted entries selected for this slot.
    pub entries: Vec<PinnedFileSetEntry>,
}

/// Result of validating and pinning a task/turn's file inputs at admission (§8.6).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct PinnedInputs {
    /// Distinct file set ids referenced by this admission (to pin in `file_set_pins`).
    pub file_set_ids: Vec<String>,
    /// Resolved pinned file-set selections.
    pub selections: Vec<PinnedFileSetSelection>,
    /// Canonical §4.2 SHA-256 digest binding the assignment and pinned selection.
    pub assignment_digest: Option<String>,
}

/// Checks a task's, turn's, or command task's file inputs before admission
/// (§11c.2, §8.6).
///
/// Shape first: at most [`files::MAX_FILE_INPUTS`] entries (one `fileSet`
/// counts as one input), each naming exactly one of `fileSet`, `key`, or
/// `prefix`, a safe destination `path`, and no overlapping destinations. Then
/// authorization, retention/existence, subset resolution, and the combined
/// 1 GiB cap. Returns the exact pinned selection and its canonical §4.2
/// `assignment_digest`.
///
/// Database reads run on `conn`, the caller's admission transaction: taking a
/// second engine connection while holding that one could deadlock the pool.
pub async fn check_inputs(
    conn: &mut PgConnection,
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    inputs: &[files::FileInput],
    assignment: Option<&str>,
) -> Result<PinnedInputs, Problem> {
    files::validate_inputs(inputs).map_err(|err| invalid(err.to_string()))?;
    if inputs.is_empty() {
        return Ok(PinnedInputs::default());
    }
    let needs_s3 = inputs.iter().any(|i| i.key.is_some() || i.prefix.is_some());
    let store = if needs_s3 {
        let bucket = org_bucket_on(conn, org).await?;
        Some(bucket_store(deps, &bucket).map_err(|err| *err)?)
    } else {
        None
    };

    let mut total: i64 = 0;
    let mut file_set_ids: Vec<String> = Vec::new();
    let mut selections: Vec<PinnedFileSetSelection> = Vec::new();
    let mut resolved_destinations: Vec<String> = Vec::new();
    let mut raw_digest_inputs: Vec<serde_json::Value> = Vec::new();

    for input in inputs {
        if let Some(key) = &input.key {
            let store = store.as_ref().expect("s3 store initialized");
            let key = files::validate_key(key).map_err(|err| invalid(err.to_string()))?;
            authorize(deps, principal, org, key.as_str(), Action::FileRead, None).await?;
            // One byte is enough to prove the object exists and to read
            // its size: a ranged GET needs only object-level access.
            let head = store
                .get_opts(
                    &object_store::path::Path::from(key.as_str()),
                    object_store::GetOptions {
                        range: Some(object_store::GetRange::Bounded(0..1)),
                        ..Default::default()
                    },
                )
                .await
                .map_err(|_| {
                    Problem::new(ProblemKind::NotFound)
                        .with_detail(format!("file {key} does not exist"))
                })?;
            total = total.saturating_add(head.meta.size as i64);
            resolved_destinations.push(input.path.clone());
            raw_digest_inputs.push(json!({
                "kind": "key",
                "key": key.as_str(),
                "path": input.path,
                "size": head.meta.size,
            }));
        } else if let Some(prefix) = &input.prefix {
            let store = store.as_ref().expect("s3 store initialized");
            let dir = input_dir(prefix).map_err(|err| *err)?;
            authorize(deps, principal, org, &dir, Action::FileRead, None).await?;
            ensure_project(conn, org, &dir).await?;
            let mut listed = store.list(Some(&object_store::path::Path::from(dir.as_str())));
            while let Some(item) = listed.next().await {
                let meta = item.map_err(|err| *unavailable(err))?;
                total = total.saturating_add(meta.size as i64);
                let obj_key = meta.location.as_ref();
                let remainder = obj_key.strip_prefix(dir.as_str()).unwrap_or(obj_key);
                if !remainder.is_empty() {
                    resolved_destinations.push(format!("{}/{}", input.path, remainder));
                }
            }
            raw_digest_inputs.push(json!({
                "kind": "prefix",
                "prefix": dir,
                "path": input.path,
            }));
        } else if let Some(set_id) = &input.file_set {
            // Take `FOR SHARE` on the file set row so a concurrent owner
            // release waits until our admission transaction commits its pin.
            let row = daimyo_store::file_sets::get_file_set_for_share(conn, org.as_str(), set_id)
                .await
                .map_err(|err| *unavailable(err))?
                .ok_or_else(|| {
                    Problem::new(ProblemKind::NotFound)
                        .with_detail(format!("file set {set_id} does not exist"))
                })?;
            if principal.org() != org || row.owner != principal.sub() {
                return Err(denied(&format!(
                    "caller is not authorized to stage file set {set_id}"
                )));
            }
            if row.state != "active" {
                return Err(Problem::new(ProblemKind::Gone)
                    .with_detail(format!("file set {set_id} has been released"))
                    .with_extra("code", json!("file_set_released"))
                    .with_extra("id", json!(row.id)));
            }
            let all_entries = daimyo_store::file_sets::list_all_entries(conn, org.as_str(), set_id)
                .await
                .map_err(|err| *unavailable(err))?;

            let selected_rows: Vec<daimyo_store::file_sets::FileSetEntryRow> =
                if let Some(subset) = &input.subset {
                    let by_path: std::collections::BTreeMap<&str, _> = all_entries
                        .iter()
                        .map(|e| (e.path.as_str(), e.clone()))
                        .collect();
                    let mut picked = Vec::with_capacity(subset.len());
                    for req_path in subset {
                        let entry = by_path.get(req_path.as_str()).ok_or_else(|| {
                            invalid(format!(
                                "subset path {req_path:?} does not exist in file set {set_id}"
                            ))
                        })?;
                        picked.push(entry.clone());
                    }
                    picked.sort_by(|a, b| a.path.as_bytes().cmp(b.path.as_bytes()));
                    picked
                } else {
                    all_entries
                };

            let mut pinned_entries = Vec::with_capacity(selected_rows.len());
            let mut verified_for_digest = Vec::with_capacity(selected_rows.len());
            for entry in selected_rows {
                total = total.saturating_add(entry.size_bytes);
                let dest_path = format!("{}/{}", input.path, entry.path);
                resolved_destinations.push(dest_path.clone());
                verified_for_digest.push(daimyo_types::file_sets::VerifiedFileSetEntry {
                    path: entry.path.clone(),
                    media: entry.media.clone(),
                    size: entry.size_bytes as u64,
                    sha256: entry.sha256.clone(),
                });
                pinned_entries.push(PinnedFileSetEntry {
                    path: entry.path,
                    dest_path,
                    media: entry.media,
                    size: entry.size_bytes as u64,
                    sha256: entry.sha256,
                    storage_key: entry.storage_key,
                });
            }
            let selection_digest =
                daimyo_types::file_sets::file_set_index_digest(&verified_for_digest);
            if !file_set_ids.iter().any(|existing| existing == set_id) {
                file_set_ids.push(set_id.clone());
            }
            selections.push(PinnedFileSetSelection {
                file_set_id: set_id.clone(),
                slot: input.path.clone(),
                index_digest: row.index_digest,
                selection_digest: selection_digest.clone(),
                entries: pinned_entries,
            });
            raw_digest_inputs.push(json!({
                "kind": "file_set",
                "fileSet": set_id,
                "path": input.path,
                "selectionDigest": selection_digest,
            }));
        } else {
            return Err(invalid(
                "a file input names exactly one of fileSet, key, or prefix".to_owned(),
            ));
        }

        if total > files::MAX_INPUT_BYTES {
            return Err(Problem::new(ProblemKind::QuotaExceeded)
                .with_detail("the task's file inputs exceed 1 GiB")
                .with_extra("limit", json!({"bytes": files::MAX_INPUT_BYTES})));
        }
    }

    // Reject overlapping resolved file destinations across all inputs (§8.6).
    files::check_no_overlapping_destinations(resolved_destinations.iter().map(String::as_str))
        .map_err(|err| invalid(err.to_string()))?;

    let assignment_digest = if !selections.is_empty() || assignment.is_some() {
        let digest_doc = json!({
            "assignment": assignment,
            "inputs": raw_digest_inputs,
            "selections": selections.iter().map(|s| json!({
                "fileSetId": s.file_set_id,
                "slot": s.slot,
                "indexDigest": s.index_digest,
                "selectionDigest": s.selection_digest,
            })).collect::<Vec<_>>(),
        });
        Some(daimyo_types::file_sets::canonical_json_sha256(&digest_doc).map_err(invalid)?)
    } else {
        None
    };

    Ok(PinnedInputs {
        file_set_ids,
        selections,
        assignment_digest,
    })
}

/// Persists admission consumer pins (`file_set_pins`) and pinned input
/// selection / assignment digest (`task_pinned_inputs`) inside the admission
/// transaction (§8.6).
pub async fn persist_pinned_inputs(
    conn: &mut PgConnection,
    org: &OrgName,
    task_id: &daimyo_types::ids::TaskId,
    pinned: &PinnedInputs,
) -> Result<(), Problem> {
    for set_id in &pinned.file_set_ids {
        daimyo_store::file_sets::pin_consumer(conn, org.as_str(), set_id, task_id.as_str())
            .await
            .map_err(|err| *unavailable(err))?;
    }
    if let Some(digest) = &pinned.assignment_digest {
        let selection_json =
            serde_json::to_value(&pinned.selections).map_err(|err| *unavailable(err))?;
        daimyo_store::file_sets::upsert_task_pinned_inputs(
            conn,
            task_id.as_str(),
            org.as_str(),
            digest,
            &selection_json,
        )
        .await
        .map_err(|err| *unavailable(err))?;
    }
    Ok(())
}

/// Failure while presigning or verifying pinned task inputs (§8.6, §11c.2).
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum PresignInputsError {
    /// The database rejected a pinned input.
    Data(daimyo_store::DataError),
    /// A required pinned input is missing, released without a consumer pin, or
    /// fails byte/index digest verification; launch MUST be refused with
    /// [`daimyo_types::task::FailureReason::AvailabilityHold`].
    AvailabilityHold(String),
    /// Any other transient or configuration failure.
    Other(String),
}

impl std::fmt::Display for PresignInputsError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Data(error) => f.write_str(&error.safe_message()),
            Self::AvailabilityHold(msg) => write!(f, "availability hold: {msg}"),
            Self::Other(msg) => f.write_str(msg),
        }
    }
}

impl std::error::Error for PresignInputsError {}

/// Returns whether a serialized `tasks.files` JSON array contains at least one
/// `fileSet` input.
pub fn has_file_set_inputs(task_files: &serde_json::Value) -> bool {
    task_files
        .as_array()
        .is_some_and(|arr| arr.iter().any(|item| item.get("fileSet").is_some()))
}

/// Returns the destination slot paths (`path`) of every `fileSet` input in a
/// serialized `tasks.files` JSON array.
pub fn file_set_slots(task_files: &serde_json::Value) -> Vec<String> {
    task_files
        .as_array()
        .into_iter()
        .flatten()
        .filter(|item| item.get("fileSet").is_some())
        .filter_map(|item| item.get("path").and_then(serde_json::Value::as_str))
        .map(str::to_owned)
        .collect()
}

/// Returns only the `fileSet` entries from a serialized `tasks.files` JSON array.
pub fn file_set_inputs_only(task_files: &serde_json::Value) -> Vec<serde_json::Value> {
    task_files
        .as_array()
        .into_iter()
        .flatten()
        .filter(|item| item.get("fileSet").is_some())
        .cloned()
        .collect()
}

/// Returns only the legacy (`key`/`prefix`) entries from a serialized
/// `tasks.files` JSON array.
pub fn legacy_inputs_only(task_files: &serde_json::Value) -> Vec<serde_json::Value> {
    task_files
        .as_array()
        .into_iter()
        .flatten()
        .filter(|item| item.get("fileSet").is_none())
        .cloned()
        .collect()
}

/// The presigned GETs one task's file inputs are fetched with (§11c.2).
///
/// Wrapper for callers that do not pass a task id or stale-slot prune list
/// (legacy `key`/`prefix` inputs only).
pub async fn presign_inputs(
    deps: &EngineDeps,
    org: &OrgName,
    task_files: &serde_json::Value,
) -> Result<Option<String>, String> {
    presign_inputs_for_task(deps, org, None, task_files, &[])
        .await
        .map_err(|err| err.to_string())
}

/// Presigns and verifies one task's or turn's file inputs before staging
/// (§8.6, §11c.2, §18.4).
///
/// Wrapper for callers that do not inherit an active session file set from an
/// earlier turn.
pub async fn presign_inputs_for_task(
    deps: &EngineDeps,
    org: &OrgName,
    task_id: Option<&daimyo_types::ids::TaskId>,
    task_files: &serde_json::Value,
    prune_slots: &[String],
) -> Result<Option<String>, PresignInputsError> {
    presign_inputs_for_task_with_inherited(deps, org, task_id, task_files, prune_slots, None).await
}

/// Signs a download from a previously authorized launch selection.
#[async_trait::async_trait]
pub trait LaunchSigner: Send + Sync {
    /// Return a fresh GET for this attempt or refuse the start.
    async fn get(&self, bucket: &str, key: &str, ttl: std::time::Duration) -> Result<Url, String>;
}

#[async_trait::async_trait]
impl LaunchSigner for EngineDeps {
    async fn get(&self, bucket: &str, key: &str, ttl: std::time::Duration) -> Result<Url, String> {
        let archive = self
            .archive
            .as_ref()
            .ok_or("file storage is not configured")?;
        daimyo_archive::journal::presign_get(archive.stores(), bucket, key, ttl)
            .await
            .map_err(|e| e.to_string())
    }
}

/// Object keys never enter the sidecar payload. Only their signed URLs do.
#[derive(Default, Debug, PartialEq, Clone)]
pub(crate) struct Downloads {
    pub(crate) bucket: String,
    pub(crate) entries: Vec<(String, serde_json::Value)>,
    prune_slots: Vec<String>,
    verified_slots: Vec<serde_json::Value>,
}

impl Downloads {
    pub(crate) fn new(bucket: String) -> Self {
        Self {
            bucket,
            ..Default::default()
        }
    }
    pub(crate) async fn sign(&self, signer: &dyn LaunchSigner) -> Result<Option<String>, String> {
        let mut files = Vec::with_capacity(self.entries.len());
        for (key, fields) in &self.entries {
            let mut entry = fields.clone();
            entry["url"] = json!(signer.get(&self.bucket, key, PRESIGN_TTL).await?.as_str());
            files.push(entry);
        }
        // Keep the legacy array for runners without verified slot support.
        if !self.prune_slots.is_empty() || !self.verified_slots.is_empty() {
            return Ok(Some(json!({"files": files, "pruneSlots": self.prune_slots, "verifiedSlots": self.verified_slots}).to_string()));
        }
        Ok((!files.is_empty()).then(|| serde_json::Value::Array(files).to_string()))
    }
}

/// Presigns and verifies one task's or turn's file inputs before staging
/// (§8.6, §11c.2, §18.4), optionally re-staging an inherited active session
/// `fileSet` selection (for example, on cold resume of a same-assignment
/// follow-up turn whose own `files` array has no `fileSet` entries).
///
/// For `fileSet` inputs:
/// - Loads the exact pinned selection from `task_pinned_inputs` (never relists
///   any S3 prefix to rebuild a file set).
/// - Verifies that every referenced file set is still active or pinned to
///   its pinning task id.
/// - Streams and verifies every retained blob's exact byte size and SHA-256
///   against the pinned selection, and recomputes the canonical §4.2 selection
///   index digest. Any missing or corrupt blob returns
///   [`PresignInputsError::AvailabilityHold`].
/// - Emits the verified envelope `{files, pruneSlots, verifiedSlots}` ONLY when
///   file sets or targeted `prune_slots` are involved; ordinary legacy
///   `key`/`prefix` deliveries always emit the legacy JSON array `[{url,path}]`
///   so pre-deploy sidecars and Molecule runners stay 100% compatible.
pub async fn presign_inputs_for_task_with_inherited(
    deps: &EngineDeps,
    org: &OrgName,
    task_id: Option<&daimyo_types::ids::TaskId>,
    task_files: &serde_json::Value,
    prune_slots: &[String],
    inherited_file_set: Option<(&daimyo_types::ids::TaskId, &serde_json::Value)>,
) -> Result<Option<String>, PresignInputsError> {
    resolve_inputs(
        deps,
        org,
        task_id,
        task_files,
        prune_slots,
        inherited_file_set,
    )
    .await?
    .sign(deps)
    .await
    .map_err(PresignInputsError::Other)
}

/// Freeze the prefix listing and verified selection before any capacity waits.
pub(crate) async fn resolve_inputs(
    deps: &EngineDeps,
    org: &OrgName,
    task_id: Option<&daimyo_types::ids::TaskId>,
    task_files: &serde_json::Value,
    prune_slots: &[String],
    inherited_file_set: Option<(&daimyo_types::ids::TaskId, &serde_json::Value)>,
) -> Result<Downloads, PresignInputsError> {
    let inputs: Vec<files::FileInput> = match serde_json::from_value(task_files.clone()) {
        Ok(inputs) => inputs,
        Err(err) => {
            return Err(PresignInputsError::Other(format!(
                "unreadable file inputs: {err}"
            )));
        }
    };
    let task_fs_inputs: Vec<files::FileInput> = inputs
        .iter()
        .filter(|i| i.file_set.is_some())
        .cloned()
        .collect();
    let (fs_task_id, fs_inputs): (Option<&daimyo_types::ids::TaskId>, Vec<files::FileInput>) =
        if !task_fs_inputs.is_empty() {
            (task_id, task_fs_inputs)
        } else if let Some((inherited_tid, inherited_files)) = inherited_file_set {
            let inherited: Vec<files::FileInput> = serde_json::from_value(inherited_files.clone())
                .map_err(|err| {
                    PresignInputsError::Other(format!("unreadable inherited file inputs: {err}"))
                })?;
            let inherited_fs: Vec<files::FileInput> = inherited
                .into_iter()
                .filter(|i| i.file_set.is_some())
                .collect();
            (Some(inherited_tid), inherited_fs)
        } else {
            (None, Vec::new())
        };

    let has_file_sets = !fs_inputs.is_empty();
    let has_raw_inputs = inputs.iter().any(|i| i.key.is_some() || i.prefix.is_some());

    let mut plan = Downloads {
        prune_slots: prune_slots.to_vec(),
        ..Default::default()
    };
    if !has_file_sets && !has_raw_inputs {
        return Ok(plan);
    }
    let classify = |error: crate::session::SupError| match error {
        crate::session::SupError::Data(err) => PresignInputsError::Data(err),
        crate::session::SupError::Other(msg) => PresignInputsError::Other(msg),
    };
    let bucket = crate::session::org_bucket(deps, org.as_str())
        .await
        .map_err(classify)?;
    if has_file_sets {
        let tid = fs_task_id.ok_or_else(|| {
            PresignInputsError::AvailabilityHold(
                "cannot stage fileSet inputs without a pinned task id".to_owned(),
            )
        })?;
        let archive = deps.archive.as_ref().ok_or_else(|| {
            PresignInputsError::Other("file storage is not configured".to_owned())
        })?;

        // Load pinned selections and verify active/pinned retention state
        // without holding a DB connection across S3 verification I/O.
        let selections: Vec<PinnedFileSetSelection> = {
            let mut tx = deps
                .store
                .engine_tx()
                .await
                .map_err(|err| classify(err.into()))?;
            let pinned_row = daimyo_store::file_sets::get_task_pinned_inputs(
                &mut tx,
                org.as_str(),
                tid.as_str(),
            )
            .await
            .map_err(|err| classify(err.into()))?
            .ok_or_else(|| {
                PresignInputsError::AvailabilityHold(format!(
                    "missing pinned file-set selection for task {tid}"
                ))
            })?;
            let selections: Vec<PinnedFileSetSelection> =
                serde_json::from_value(pinned_row.pinned_selection).map_err(|err| {
                    PresignInputsError::AvailabilityHold(format!(
                        "corrupt pinned file-set selection for task {tid}: {err}"
                    ))
                })?;

            // Confirm every requested fileSet input is represented in the pinned selection.
            for input in &fs_inputs {
                let set_id = input.file_set.as_deref().unwrap_or_default();
                if !selections
                    .iter()
                    .any(|s| s.file_set_id == set_id && s.slot == input.path)
                {
                    return Err(PresignInputsError::AvailabilityHold(format!(
                        "file set {set_id} at slot {} is missing from pinned selection for task {tid}",
                        input.path
                    )));
                }
            }

            for sel in &selections {
                let fs_row =
                    daimyo_store::file_sets::get_file_set(&mut tx, org.as_str(), &sel.file_set_id)
                        .await
                        .map_err(|err| classify(err.into()))?
                        .ok_or_else(|| {
                            PresignInputsError::AvailabilityHold(format!(
                                "pinned file set {} no longer exists",
                                sel.file_set_id
                            ))
                        })?;
                if fs_row.state != "active" {
                    let pinned = daimyo_store::file_sets::is_pinned_for_task(
                        &mut tx,
                        org.as_str(),
                        &sel.file_set_id,
                        tid.as_str(),
                    )
                    .await
                    .map_err(|err| classify(err.into()))?;
                    if !pinned {
                        return Err(PresignInputsError::AvailabilityHold(format!(
                            "file set {} was released and is not pinned for task {tid}",
                            sel.file_set_id
                        )));
                    }
                }
            }
            selections
        };

        // Verify every retained blob's exact byte size and SHA-256 in S3 and
        // recompute the canonical §4.2 selection digest before signing GETs.
        for sel in &selections {
            let mut verified_for_digest = Vec::with_capacity(sel.entries.len());
            for entry in &sel.entries {
                match daimyo_archive::verify_object_sha256(
                    archive.stores(),
                    &bucket,
                    &entry.storage_key,
                    MAX_OBJECT_BYTES as u64,
                )
                .await
                {
                    Ok(None) => {
                        return Err(PresignInputsError::AvailabilityHold(format!(
                            "missing retained file-set object {} in set {}",
                            entry.path, sel.file_set_id
                        )));
                    }
                    Ok(Some((actual_size, actual_sha256))) => {
                        if actual_size != entry.size || actual_sha256 != entry.sha256 {
                            return Err(PresignInputsError::AvailabilityHold(format!(
                                "corrupt retained file-set object {} in set {}: expected {} bytes sha256 {}, got {} bytes sha256 {}",
                                entry.path,
                                sel.file_set_id,
                                entry.size,
                                entry.sha256,
                                actual_size,
                                actual_sha256
                            )));
                        }
                    }
                    Err(err) => {
                        return Err(PresignInputsError::AvailabilityHold(format!(
                            "failed to verify retained file-set object {} in set {}: {err}",
                            entry.path, sel.file_set_id
                        )));
                    }
                }
                verified_for_digest.push(daimyo_types::file_sets::VerifiedFileSetEntry {
                    path: entry.path.clone(),
                    media: entry.media.clone(),
                    size: entry.size,
                    sha256: entry.sha256.clone(),
                });
                plan.entries.push((
                    entry.storage_key.clone(),
                    json!({
                        "path": entry.dest_path,
                        "sha256": entry.sha256,
                        "size": entry.size,
                        "slot": sel.slot,
                        "entryPath": entry.path,
                        "media": entry.media,
                    }),
                ));
            }
            let actual_digest =
                daimyo_types::file_sets::file_set_index_digest(&verified_for_digest);
            if actual_digest != sel.selection_digest {
                return Err(PresignInputsError::AvailabilityHold(format!(
                    "file-set selection digest mismatch for slot {} in set {}: expected {}, got {}",
                    sel.slot, sel.file_set_id, sel.selection_digest, actual_digest
                )));
            }
            plan.verified_slots.push(json!({
                "slot": sel.slot,
                "indexDigest": sel.selection_digest,
                "expectedCount": sel.entries.len(),
            }));
        }
    }

    if has_raw_inputs {
        let store = bucket_store(deps, &bucket)
            .map_err(|err| PresignInputsError::Other(format!("{err:?}")))?;
        for input in &inputs {
            if input.file_set.is_some() {
                continue;
            }
            match (&input.key, &input.prefix) {
                (Some(key), None) => {
                    plan.entries
                        .push((key.clone(), json!({"path": input.path})));
                }
                (None, Some(prefix)) => {
                    let dir = input_dir(prefix)
                        .map_err(|err| PresignInputsError::Other(format!("{err:?}")))?;
                    let mut listed =
                        store.list(Some(&object_store::path::Path::from(dir.as_str())));
                    while let Some(item) = listed.next().await {
                        let meta =
                            item.map_err(|err| PresignInputsError::Other(err.to_string()))?;
                        let key = meta.location.as_ref();
                        let remainder = key.strip_prefix(dir.as_str()).unwrap_or(key);
                        if remainder.is_empty() {
                            continue;
                        }
                        plan.entries.push((
                            key.to_owned(),
                            json!({
                                "path": format!("{}/{}", input.path, remainder),
                            }),
                        ));
                    }
                }
                _ => {
                    return Err(PresignInputsError::Other(
                        "a file input names exactly one of fileSet, key, or prefix".to_owned(),
                    ));
                }
            }
        }
    }

    plan.bucket = bucket;
    Ok(plan)
}

/// An inline `files_upload` body is at most 10 MiB (§17); larger ones take
/// the presigned flow.
pub const MAX_INLINE_BYTES: usize = 10 * 1024 * 1024;

/// Stores a body directly and records the row (§11c.2).
///
/// The MCP `files_upload` accepts inline bodies to [`MAX_INLINE_BYTES`];
/// larger ones are pointed at the presigned flow. The row, its size and the
/// audit trail are written exactly as a presigned upload and its completion
/// would write them, so both paths leave the same record behind.
pub async fn upload_inline(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    request: UploadRequest,
    body: &str,
    request_id: Option<&str>,
) -> Result<String, Problem> {
    let body = STANDARD
        .decode(body)
        .map_err(|_| invalid("the inline body is not valid base64".to_owned()))?;
    if body.len() > MAX_INLINE_BYTES {
        return Err(invalid(format!(
            "an inline body is at most {MAX_INLINE_BYTES} bytes; use the presigned upload"
        )));
    }
    let size = body.len() as i64;
    if let Some(declared) = request.size_bytes.filter(|declared| *declared != size) {
        return Err(invalid(format!(
            "the inline body is {size} bytes, not the declared {declared}"
        )));
    }
    let key = register(
        deps,
        principal,
        org,
        &request,
        size,
        request_id,
        json!({"op": "upload", "inline": true}),
    )
    .await?;
    if let Err(problem) = store_inline(deps, org, key.as_str(), body, size).await {
        discard(deps, org, key.as_str()).await;
        return Err(problem);
    }
    Ok(key.as_str().to_owned())
}

/// Writes an inline body to the bucket and records its size.
async fn store_inline(
    deps: &EngineDeps,
    org: &OrgName,
    key: &str,
    body: Vec<u8>,
    size: i64,
) -> Result<(), Problem> {
    let store = object_store(deps, org).await?;
    store
        .put(
            &object_store::path::Path::from(key),
            bytes::Bytes::from(body).into(),
        )
        .await
        .map_err(|err| *unavailable(err))?;
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    daimyo_store::files::set_size(&mut tx, org.as_str(), key, size)
        .await
        .map_err(|err| *unavailable(err))?;
    tx.commit().await.map_err(|err| *unavailable(err))?;
    Ok(())
}
