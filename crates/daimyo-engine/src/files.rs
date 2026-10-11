//! Org files: presigned uploads and downloads, listing, deletion (§11c.2).
//!
//! The API never proxies file bytes. A caller asks for a presigned URL, the
//! engine checks the key and the caller's Cedar grant, records the row, and
//! returns the URL. Completion records the size; deletion removes the object
//! and the row. Every mutation appends an audit row.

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
use url::Url;

use object_store::ObjectStore;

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

/// A request to register an upload.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct UploadRequest {
    /// The object key. Absent means `users/<caller sub>/<ulid>`.
    pub key: Option<String>,
    /// The project the file belongs to.
    pub project: Option<String>,
    /// The declared content type.
    pub content_type: Option<String>,
    /// When the file expires.
    pub expires_at: Option<DateTime<Utc>>,
}

/// The presigned URL and the key it writes.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PresignedUpload {
    /// The object key.
    pub key: String,
    /// A presigned PUT.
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
    let key = match &request.key {
        Some(key) => files::validate_key(key).map_err(|err| invalid(err.to_string()))?,
        None => files::validate_key(&format!("users/{}/{}", principal.sub(), ulid())).unwrap(),
    };
    if !files::api_writable(&key) {
        return Err(invalid(format!(
            "key {key} is written by the engine, not the files API"
        )));
    }
    let expires = check_expiry(request.expires_at).map_err(|err| *err)?;
    authorize(
        deps,
        principal,
        org,
        &key,
        FileAttrs {
            owner: principal.sub().as_str(),
            project: request.project.as_deref(),
        },
        Action::FileWrite,
        request_id,
    )
    .await?;
    enforce_quota(deps, org).await?;

    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    let inserted = daimyo_store::files::insert(
        &mut tx,
        org.as_str(),
        &daimyo_store::files::NewFile {
            key: key.as_str().to_owned(),
            owner: principal.sub(),
            project: request.project.clone(),
            content_type: request.content_type.clone(),
            expires_at: expires,
        },
    )
    .await
    .map_err(|err| *unavailable(err))?;
    if !inserted {
        return Err(Problem::new(ProblemKind::Conflict).with_detail(format!(
            "file {key} already exists and is owned by someone else"
        )));
    }
    audit(
        &mut tx,
        principal,
        org,
        "file::write",
        key.as_str(),
        request_id,
        json!({"op": "upload"}),
    )
    .await?;
    tx.commit().await.map_err(|err| *unavailable(err))?;

    let url = sign(deps, org, key.as_str(), "PUT").await?;
    Ok(PresignedUpload {
        key: key.as_str().to_owned(),
        url,
        expires_at: Utc::now() + Duration::seconds(PRESIGN_TTL.as_secs() as i64),
    })
}

/// Records the size of a completed upload (§11c.2).
pub async fn complete_upload(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    key: &str,
    size_bytes: i64,
    request_id: Option<&str>,
) -> Result<(), Problem> {
    if !(0..=MAX_OBJECT_BYTES).contains(&size_bytes) {
        return Err(invalid(format!(
            "size {size_bytes} is outside 0..={MAX_OBJECT_BYTES}"
        )));
    }
    let key = files::validate_key(key).map_err(|err| invalid(err.to_string()))?;
    let row = load(deps, org, key.as_str()).await?;
    if row.owner != principal.sub() {
        return Err(denied("only the file's owner completes its upload"));
    }
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    daimyo_store::files::set_size(&mut tx, org.as_str(), key.as_str(), size_bytes)
        .await
        .map_err(|err| *unavailable(err))?;
    audit(
        &mut tx,
        principal,
        org,
        "file::write",
        key.as_str(),
        request_id,
        json!({"op": "complete", "size": size_bytes}),
    )
    .await?;
    tx.commit().await.map_err(|err| *unavailable(err))?;
    Ok(())
}

/// A presigned GET for one file (§11c.2).
pub async fn presign_download(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    key: &str,
) -> Result<PresignedDownload, Problem> {
    let key = files::validate_key(key).map_err(|err| invalid(err.to_string()))?;
    let row = load(deps, org, key.as_str()).await?;
    authorize(
        deps,
        principal,
        org,
        &key,
        FileAttrs {
            owner: &row.owner,
            project: row.project.as_deref(),
        },
        Action::FileRead,
        None,
    )
    .await?;
    // Taken before signing: the URL's signed date is at or after this moment,
    // so the URL never stops working before the reported expiry.
    let expires_at = Utc::now() + Duration::seconds(PRESIGN_TTL.as_secs() as i64);
    let url = sign(deps, org, key.as_str(), "GET").await?;
    Ok(PresignedDownload { url, expires_at })
}

/// Lists the files under `prefix` the caller may read (§11c.2).
pub async fn list_files(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    prefix: &str,
    cursor: Option<&str>,
    limit: i64,
) -> Result<(Vec<FileEntry>, Option<String>), Problem> {
    let prefix = files::normalize(prefix).map_err(|err| invalid(err.to_string()))?;
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    let rows = daimyo_store::files::list_prefix(&mut tx, org.as_str(), &prefix, cursor, limit + 1)
        .await
        .map_err(|err| *unavailable(err))?;
    drop(tx);
    let mut page = Vec::new();
    let mut withheld = 0;
    for row in rows {
        let key = files::validate_key(&row.key).map_err(|err| invalid(err.to_string()))?;
        let allowed = async {
            let authorizer = deps.authz.authorizer(principal.org()).await?;
            Ok::<_, Problem>(
                authorizer
                    .evaluate(&AuthzRequest {
                        principal: principal.clone(),
                        action: Action::FileRead,
                        resource: Resource::File {
                            org: org.clone(),
                            key: key.as_str().to_owned(),
                            owner: row.owner.clone(),
                            project: row.project.as_deref().unwrap_or("").to_owned(),
                            prefix: files::PREFIXES
                                .iter()
                                .find(|prefix| key.as_str().starts_with(*prefix))
                                .unwrap_or(&"")
                                .to_string(),
                        },
                        context: daimyo_authz::AuthzContext::default(),
                    })
                    .allowed,
            )
        }
        .await
        .unwrap_or(false);
        if !allowed {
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
    }
    let next = if page.len() as i64 > limit {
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
    let row = load(deps, org, key.as_str()).await?;
    authorize(
        deps,
        principal,
        org,
        &key,
        FileAttrs {
            owner: &row.owner,
            project: row.project.as_deref(),
        },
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

/// Refuses an upload that would exceed the org's file quota (§17).
async fn enforce_quota(deps: &EngineDeps, org: &OrgName) -> Result<(), Problem> {
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    let (bytes, count) = daimyo_store::files::usage(&mut tx, org.as_str())
        .await
        .map_err(|err| *unavailable(err))?;
    if count >= MAX_ORG_FILES || bytes >= MAX_ORG_BYTES {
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

/// The file attributes one Cedar decision reads (§11c.2).
struct FileAttrs<'a> {
    /// The file's owner: its row's, or the caller registering an upload.
    owner: &'a str,
    /// The project the file belongs to, when it has one.
    project: Option<&'a str>,
}

/// Authorizes one file action through Cedar.
async fn authorize(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    key: &ObjectKey,
    attrs: FileAttrs<'_>,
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
                    key: key.as_str().to_owned(),
                    owner: attrs.owner.to_owned(),
                    project: attrs.project.unwrap_or("").to_owned(),
                    prefix: files::PREFIXES
                        .iter()
                        .find(|prefix| key.as_str().starts_with(*prefix))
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
        Err(denied("the request is not permitted"))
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

/// Signs a URL for `key` in the org bucket.
async fn sign(deps: &EngineDeps, org: &OrgName, key: &str, method: &str) -> Result<Url, Problem> {
    let bucket = org_bucket(deps, org).await?;
    let archive = deps.archive.as_ref().ok_or_else(no_storage)?;
    daimyo_archive::SessionWorkspace::new(archive.stores().clone())
        .presign_key(&bucket, key, PRESIGN_TTL, method.parse().expect("method"))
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
    let row = daimyo_store::orgs::get(&mut tx, org.as_str())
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

/// Checks a task's or turn's file inputs before admission (§11c.2).
///
/// Shape first: at most [`files::MAX_FILE_INPUTS`] entries, each naming one
/// key or prefix and a path that cannot escape `/workspace/inputs`. Then
/// authorization and existence: a key the caller may not read is
/// `policy-denied` and one that is not in the bucket is `not-found`, so
/// neither starts a pod. The 1 GiB total is the sum of the objects the
/// entries name; a prefix that lists nothing counts zero.
pub async fn check_inputs(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    inputs: &[files::FileInput],
) -> Result<(), Problem> {
    files::validate_inputs(inputs).map_err(|err| invalid(err.to_string()))?;
    if inputs.is_empty() {
        return Ok(());
    }
    let bucket = org_bucket(deps, org).await?;
    let archive = deps.archive.as_ref().ok_or_else(no_storage)?;
    let store = archive
        .stores()
        .for_bucket(&bucket)
        .map_err(|err| *unavailable(err))?;
    let mut total: i64 = 0;
    for input in inputs {
        match (&input.key, &input.prefix) {
            (Some(key), None) => {
                let key = files::validate_key(key).map_err(|err| invalid(err.to_string()))?;
                let mut tx = deps
                    .store
                    .engine_tx()
                    .await
                    .map_err(|err| *unavailable(err))?;
                let row = daimyo_store::files::get(&mut tx, org.as_str(), key.as_str())
                    .await
                    .map_err(|err| *unavailable(err))?;
                drop(tx);
                let (owner, project) = match &row {
                    Some(row) => (row.owner.as_str(), row.project.as_deref()),
                    // An engine-written object (a task artifact, a dataset) has
                    // no row: its owner is whoever asks, so only the prefix and
                    // project rules can allow it.
                    None => ("", None),
                };
                authorize(
                    deps,
                    principal,
                    org,
                    &key,
                    FileAttrs { owner, project },
                    Action::FileRead,
                    None,
                )
                .await?;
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
            }
            (None, Some(prefix)) => {
                let prefix = files::normalize(prefix).map_err(|err| invalid(err.to_string()))?;
                let key = files::validate_key(prefix.trim_end_matches('/'))
                    .map_err(|err| invalid(err.to_string()))?;
                authorize(
                    deps,
                    principal,
                    org,
                    &key,
                    FileAttrs {
                        owner: "",
                        project: None,
                    },
                    Action::FileRead,
                    None,
                )
                .await?;
                let mut listed = store.list(Some(&object_store::path::Path::from(prefix.as_str())));
                while let Some(item) = listed.next().await {
                    let meta = item.map_err(|err| *unavailable(err))?;
                    total = total.saturating_add(meta.size as i64);
                }
            }
            _ => {
                return Err(invalid(
                    "a file input names either a key or a prefix".to_owned(),
                ));
            }
        }
        if total > files::MAX_INPUT_BYTES {
            return Err(Problem::new(ProblemKind::QuotaExceeded)
                .with_detail("the task's file inputs exceed 1 GiB")
                .with_extra("limit", json!({"bytes": files::MAX_INPUT_BYTES})));
        }
    }
    Ok(())
}

/// The presigned GETs one task's file inputs are fetched with (§11c.2).
///
/// The supervisor calls this at launch, so the URLs are fresh even for a task
/// that queued a while, and a restarted or adopted replica presigns the same
/// objects again. A `prefix` entry expands to every object under it, each
/// landing at `<path>/<remainder>`; a `key` entry lands at `path`.
pub async fn presign_inputs(
    deps: &EngineDeps,
    org: &OrgName,
    task_files: &serde_json::Value,
) -> Result<Option<String>, String> {
    let inputs: Vec<files::FileInput> = match serde_json::from_value(task_files.clone()) {
        Ok(inputs) => inputs,
        Err(err) => return Err(format!("unreadable file inputs: {err}")),
    };
    if inputs.is_empty() {
        return Ok(None);
    }
    let bucket = org_bucket(deps, org)
        .await
        .map_err(|err| format!("{err:?}"))?;
    let archive = deps
        .archive
        .as_ref()
        .ok_or_else(|| "no object storage".to_owned())?;
    let store = archive
        .stores()
        .for_bucket(&bucket)
        .map_err(|err| err.to_string())?;
    let mut out: Vec<serde_json::Value> = Vec::new();
    for input in &inputs {
        match (&input.key, &input.prefix) {
            (Some(key), None) => {
                let url = sign(deps, org, key, "GET")
                    .await
                    .map_err(|err| format!("{err:?}"))?;
                out.push(json!({"url": url.as_str(), "path": input.path}));
            }
            (None, Some(prefix)) => {
                let mut listed = store.list(Some(&object_store::path::Path::from(prefix.as_str())));
                while let Some(item) = listed.next().await {
                    let meta = item.map_err(|err| err.to_string())?;
                    let key = meta.location.as_ref();
                    let remainder = key.strip_prefix(prefix.as_str()).unwrap_or(key);
                    if remainder.is_empty() {
                        continue;
                    }
                    let url = sign(deps, org, key, "GET")
                        .await
                        .map_err(|err| format!("{err:?}"))?;
                    out.push(json!({
                        "url": url.as_str(),
                        "path": format!("{}/{}", input.path, remainder),
                    }));
                }
            }
            _ => return Err("a file input names either a key or a prefix".to_owned()),
        }
    }
    if out.is_empty() {
        return Ok(None);
    }
    Ok(Some(
        serde_json::to_string(&out).map_err(|err| err.to_string())?,
    ))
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
    let key = match &request.key {
        Some(key) => files::validate_key(key).map_err(|err| invalid(err.to_string()))?,
        None => files::validate_key(&format!("users/{}/{}", principal.sub(), ulid())).unwrap(),
    };
    if !files::api_writable(&key) {
        return Err(invalid(format!(
            "key {key} is written by the engine, not the files API"
        )));
    }
    let expires = check_expiry(request.expires_at).map_err(|err| *err)?;
    authorize(
        deps,
        principal,
        org,
        &key,
        FileAttrs {
            owner: principal.sub().as_str(),
            project: request.project.as_deref(),
        },
        Action::FileWrite,
        request_id,
    )
    .await?;
    enforce_quota(deps, org).await?;

    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    let inserted = daimyo_store::files::insert(
        &mut tx,
        org.as_str(),
        &daimyo_store::files::NewFile {
            key: key.as_str().to_owned(),
            owner: principal.sub(),
            project: request.project.clone(),
            content_type: request.content_type.clone(),
            expires_at: expires,
        },
    )
    .await
    .map_err(|err| *unavailable(err))?;
    if !inserted {
        return Err(Problem::new(ProblemKind::Conflict).with_detail(format!(
            "file {key} already exists and is owned by someone else"
        )));
    }
    audit(
        &mut tx,
        principal,
        org,
        "file::write",
        key.as_str(),
        request_id,
        json!({"op": "upload", "inline": true}),
    )
    .await?;
    tx.commit().await.map_err(|err| *unavailable(err))?;

    // The bytes go straight to the bucket; the size is recorded as a
    // completion would record it.
    let bucket = org_bucket(deps, org).await?;
    let archive = deps.archive.as_ref().ok_or_else(no_storage)?;
    let store = archive
        .stores()
        .for_bucket(&bucket)
        .map_err(|err| *unavailable(err))?;
    let size = body.len() as i64;
    use object_store::ObjectStoreExt;
    store
        .put(
            &object_store::path::Path::from(key.as_str()),
            bytes::Bytes::from(body).into(),
        )
        .await
        .map_err(|err| *unavailable(err))?;

    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    daimyo_store::files::set_size(&mut tx, org.as_str(), key.as_str(), size)
        .await
        .map_err(|err| *unavailable(err))?;
    tx.commit().await.map_err(|err| *unavailable(err))?;
    Ok(key.as_str().to_owned())
}
