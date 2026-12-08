//! Memory stores: the store resource, its documents and versions, search, and
//! the mount and sync of §11c.3.
//!
//! A store is a named directory of text documents in the org bucket. Its
//! current content is `memory_documents`, its history `memory_versions`, and
//! every version body is one content-addressed object under
//! `memory/.versions/<store>/<sha256>` that only the engine writes.
//!
//! Two writers reach a store, and both go through [`put_version`]:
//!
//! * an API edit, restore or deletion ([`write_memory`], [`restore_memory`],
//!   [`delete_memory`]), which writes the body itself;
//! * a pod's sidecar, which uploads what changed in its mount to the store's
//!   live prefix through its own S3 endpoint under its internal sync
//!   credential and reports it here ([`sync`]).
//!   The engine reads the uploaded object back and hashes it, so the recorded
//!   version is what the bucket holds, not what the report claimed.
//!
//! A mount is fetched from version bodies rather than live keys: they are
//! immutable, so a pod always starts on exactly the version the database
//! names, whatever a previous pod left in the live prefix.
//!
//! [`put_version`]: daimyo_store::memory::put_version

// `Problem` is the shared request error type, as in admission and the session
// module: boxing it would churn every signature for no runtime gain.
#![allow(clippy::result_large_err)]

use std::collections::HashMap;
use std::sync::Arc;

use bytes::Bytes;
use chrono::{DateTime, Utc};
use daimyo_authz::{Action, AuthzContext, AuthzRequest, Resource};
use daimyo_config::CompiledRevision;
use daimyo_launcher::Handle;
use daimyo_store::memory as rows;
use daimyo_store::sessions;
use daimyo_types::grants::SecretString;
use daimyo_types::ids::{OrgName, ProjectName};
use daimyo_types::memory::{
    self, BaselineDoc, CurrentDoc, MemoryMount, PodMount, SyncChange, SyncMount, SyncRequest,
    SyncSummary,
};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::workload::Workload;
use object_store::ObjectStore;
use object_store::ObjectStoreExt;
use object_store::path::Path as ObjectPath;
use serde_json::json;
use sha2::{Digest, Sha256};
use url::Url;

use crate::deps::EngineDeps;

/// How long a presigned mount fetch stays valid.
const PRESIGN_TTL: std::time::Duration = std::time::Duration::from_secs(10 * 60);

/// How many documents a folded listing scans at most before it folds. A store
/// holds at most [`memory::MAX_STORE_DOCS`] (§17), so this bounds the scan of
/// a full store, not of a page.
const FOLD_SCAN: i64 = 1_000;

/// How many scan pages a folded listing reads at most.
const FOLD_PAGES: usize = 10;

/// A store to create (§11c.3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct CreateStore {
    /// The store's name.
    pub name: String,
    /// The project the store belongs to.
    pub project: ProjectName,
    /// What the store is for.
    pub description: Option<String>,
    /// Whether changed documents are indexed for search.
    pub search: bool,
    /// The store's own upkeep settings; unset fields take the server's.
    pub upkeep: memory::Upkeep,
    /// The person the store belongs to, by `sub` or bare name; `None` makes
    /// a shared store (SPEC-0004).
    pub owner: Option<String>,
}

/// One memory store as the API shows it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct StoreView {
    /// The store's name.
    pub name: String,
    /// The org it belongs to.
    pub org: OrgName,
    /// The project it belongs to.
    pub project: ProjectName,
    /// What the store is for.
    pub description: Option<String>,
    /// Whether the store is searchable.
    pub search: bool,
    /// How many live documents it holds.
    pub documents: i64,
    /// The store's own upkeep settings; unset fields take the server's.
    pub upkeep: memory::Upkeep,
    /// The person the store belongs to; empty for a shared store.
    pub owner: String,
    /// The principal that created it.
    pub created_by: String,
    /// When it was created.
    pub created_at: DateTime<Utc>,
}

/// The store's own upkeep settings as they were stored. Settings that no
/// longer read count as none set, so the store falls back to the server's.
fn own_upkeep(stored: &serde_json::Value) -> memory::Upkeep {
    serde_json::from_value(stored.clone()).unwrap_or_default()
}

/// One document, or one directory of a folded listing.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemoryView {
    /// The document's path inside the store.
    pub path: String,
    /// The namespace it lives in.
    pub namespace: String,
    /// Whether this entry is a directory a `depth` listing folded.
    pub dir: bool,
    /// The newest version's number; `0` on a folded directory.
    pub version: i64,
    /// The newest version's content hash; `None` on a tombstone or directory.
    pub sha256: Option<String>,
    /// The size in bytes: the document's, or a directory's total.
    pub size_bytes: i64,
    /// Whether the document is deleted.
    pub deleted: bool,
    /// The principal that wrote the newest version.
    pub author: Option<String>,
    /// The task that wrote it, when a task did.
    pub task_id: Option<String>,
    /// The session turn that wrote it, when a session did.
    pub session_id: Option<String>,
    /// When the newest version was written.
    pub updated_at: DateTime<Utc>,
    /// When the document first appeared.
    pub created_at: DateTime<Utc>,
}

/// One document's body with the version it came from.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct MemoryBody {
    /// The version the body belongs to.
    pub view: MemoryView,
    /// The body itself.
    pub content: Vec<u8>,
}

/// How to list a store's documents (§11c.3).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ListMemories {
    /// Only paths under this prefix.
    pub path_prefix: Option<String>,
    /// Fold deeper paths into their directory at this many segments.
    pub depth: Option<u32>,
    /// The per-user namespace to address: the caller's `sub`, or its bare person name.
    pub user: Option<String>,
    /// The page cursor: the last path returned.
    pub cursor: Option<String>,
    /// How many entries to return.
    pub limit: i64,
}

/// How to list a store's versions (§11c.3).
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ListVersions {
    /// Only this document's versions.
    pub path: Option<String>,
    /// Only paths under this prefix.
    pub path_prefix: Option<String>,
    /// The per-user namespace to address: the caller's `sub`, or its bare person name.
    pub user: Option<String>,
    /// The page cursor.
    pub cursor: Option<String>,
    /// How many versions to return.
    pub limit: i64,
}

/// A search request (§11c.3).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SearchQuery {
    /// The text to search for.
    pub query: String,
    /// How many hits to return, at most 50.
    pub limit: i64,
    /// Only paths under this prefix.
    pub path_prefix: Option<String>,
    /// The per-user namespace to address: the caller's `sub`, or its bare person name.
    pub user: Option<String>,
}

/// Which pass of a hybrid search found a hit.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Matched {
    /// Full text only.
    Text,
    /// The embedding only.
    Vector,
    /// Both passes.
    Both,
}

/// One search hit.
#[derive(Clone, Debug, PartialEq)]
pub struct SearchHit {
    /// The document's path.
    pub path: String,
    /// The score of the document's best chunk: the reranker's relevance when
    /// `[memory] rerankModel` is set, else reciprocal rank fusion over both
    /// passes.
    pub score: f64,
    /// A snippet of the document's best chunk.
    pub snippet: String,
    /// The document version the hit came from.
    pub version: i64,
    /// Which pass found a chunk of it.
    pub matched: Matched,
}

/// The reciprocal rank fusion constant: a rank's weight is `1 / (K + rank)`.
const RRF_K: f64 = 60.0;

/// How many chunks each pass hands the reranker when one is configured: as
/// recall does, for the same reason. On one person's 84 chunks, fifteen from
/// each pass put the right document first for 84% of 168 questions and in
/// the first two for 98%; thirty from each, 84% and 99%.
const RERANK_PER_PASS: i64 = 15;

/// One chunk a search found, before the hits are gathered by document.
#[derive(Clone, Debug, PartialEq)]
struct Candidate {
    path: String,
    chunk: i32,
    version: i64,
    score: f64,
    snippet: String,
    content: String,
    text: bool,
    vector: bool,
}

/// Creates a store (§11c.3).
pub async fn create_store(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    request: CreateStore,
    request_id: Option<&str>,
) -> Result<StoreView, Problem> {
    let name = memory::validate_store(&request.name).map_err(|err| invalid(err.to_string()))?;
    let owner = match request.owner.as_deref() {
        Some(owner) => owner_person(owner)?,
        None => String::new(),
    };
    // Policy decides whose store a caller may make: the baseline keeps a
    // store with an owner to that person, so nobody creates another's.
    authorize_store(
        deps,
        principal,
        org,
        &name,
        request.project.as_str(),
        &owner,
        Action::MemoryWrite,
        &AuthzContext::default(),
        request_id,
    )
    .await?;
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    if daimyo_store::projects::get(&mut tx, org.as_str(), request.project.as_str())
        .await
        .map_err(|err| *unavailable(err))?
        .is_none()
    {
        return Err(invalid(format!(
            "project {} does not exist",
            request.project
        )));
    }
    crate::memory_upkeep::settings(&request.upkeep).map_err(invalid)?;
    let created = rows::insert_store(
        &mut tx,
        org.as_str(),
        &rows::NewStore {
            name: name.clone(),
            project: request.project.as_str().to_owned(),
            description: request.description.clone(),
            search: request.search,
            upkeep: serde_json::to_value(&request.upkeep).expect("upkeep settings serialize"),
            owner: owner.clone(),
            created_by: principal.sub(),
        },
    )
    .await
    .map_err(|err| *unavailable(err))?;
    if !created {
        return Err(Problem::new(ProblemKind::Conflict)
            .with_detail(format!("memory store {name} already exists")));
    }
    audit(
        &mut tx,
        principal,
        org,
        "memory::write",
        &audit_resource(org, &name, "", None),
        request_id,
        json!({"op": "create-store", "project": request.project.as_str(), "search": request.search, "owner": owner}),
    )
    .await?;
    tx.commit().await.map_err(|err| *unavailable(err))?;
    view_store(deps, org, &name).await
}

/// Lists the stores of an org the caller may read (§11c.3).
///
/// A store the caller's project rules refuse is left out of the page rather
/// than answered with a denial, the way a task listing leaves out unreadable
/// sessions (§11a.5).
pub async fn list_stores(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    project: Option<&str>,
    cursor: Option<&str>,
    limit: i64,
) -> Result<(Vec<StoreView>, Option<String>), Problem> {
    let limit = limit.clamp(1, 100);
    // A principal of another org is refused before any row is read (§7.4 rule 1).
    let authorizer = deps.authz.authorizer(org).await?;
    daimyo_authz::admit_list(&authorizer, &deps.store, principal, Action::MemoryRead, org).await?;
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    let found = rows::list_stores(&mut tx, org.as_str(), project, cursor, limit + 1)
        .await
        .map_err(|err| *unavailable(err))?;
    drop(tx);
    let mut page = Vec::new();
    let mut withheld = 0;
    for row in found {
        let allowed = async {
            let authorizer = deps.authz.authorizer(org).await?;
            Ok::<_, Problem>(
                authorizer
                    .evaluate(&AuthzRequest {
                        principal: principal.clone(),
                        action: Action::MemoryRead,
                        resource: Resource::MemoryStore {
                            org: org.clone(),
                            project: parse_project(&row.project)?,
                            name: row.name.clone(),
                            owner: row.owner.clone(),
                        },
                        context: AuthzContext::default(),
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
        let documents = count_documents(deps, org, &row.name).await?;
        page.push(StoreView {
            name: row.name,
            org: org.clone(),
            project: parse_project(&row.project)?,
            description: row.description,
            search: row.search,
            documents,
            upkeep: own_upkeep(&row.upkeep),
            owner: row.owner,
            created_by: row.created_by,
            created_at: row.created_at,
        });
    }
    let next = if page.len() as i64 > limit {
        page.truncate(limit as usize);
        page.last().map(|store| store.name.clone())
    } else {
        None
    };
    daimyo_authz::audit_list(
        &deps.store,
        principal,
        &daimyo_authz::ListDecision {
            action: Action::MemoryRead,
            collection: &format!("orgs/{org}/memory-stores"),
            shown: page.len(),
            withheld,
        },
        None,
    )
    .await
    .map_err(|err| *unavailable(err))?;
    Ok((page, next))
}

/// Reads one store (§11c.3).
pub async fn get_store(
    deps: &EngineDeps,
    principal: &Principal,
    store: &str,
) -> Result<StoreView, Problem> {
    let org = principal.org().clone();
    let row = load_store(deps, &org, store).await?;
    let namespace = "";
    authorize(
        deps,
        principal,
        &row,
        namespace,
        Action::MemoryRead,
        &AuthzContext::default(),
        None,
    )
    .await?;
    Ok(StoreView {
        name: row.name,
        org,
        project: parse_project(&row.project)?,
        description: row.description,
        search: row.search,
        documents: count_documents(deps, &principal.org().clone(), store).await?,
        upkeep: own_upkeep(&row.upkeep),
        owner: row.owner,
        created_by: row.created_by,
        created_at: row.created_at,
    })
}

/// Sets a store's own upkeep settings, replacing the ones it had (§11c.3).
///
/// # Errors
///
/// `not-found` for a store the org does not have, `policy-denied` when the
/// caller may not write it, and `invalid-input` for a `dreamAt` that is not
/// `HH:MM` or a `timezone` that is not an IANA time zone.
pub async fn set_upkeep(
    deps: &EngineDeps,
    principal: &Principal,
    store: &str,
    upkeep: &memory::Upkeep,
    request_id: Option<&str>,
) -> Result<StoreView, Problem> {
    let org = principal.org().clone();
    let name = memory::validate_store(store).map_err(|err| invalid(err.to_string()))?;
    let row = load_store(deps, &org, &name).await?;
    authorize(
        deps,
        principal,
        &row,
        "",
        Action::MemoryWrite,
        &AuthzContext::default(),
        request_id,
    )
    .await?;
    crate::memory_upkeep::settings(upkeep).map_err(invalid)?;
    let stored = serde_json::to_value(upkeep).expect("upkeep settings serialize");
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    rows::set_store_upkeep(&mut tx, org.as_str(), &name, &stored)
        .await
        .map_err(|err| *unavailable(err))?;
    audit(
        &mut tx,
        principal,
        &org,
        "memory::write",
        &audit_resource(&org, &name, "", None),
        request_id,
        json!({"op": "set-upkeep", "upkeep": stored}),
    )
    .await?;
    tx.commit().await.map_err(|err| *unavailable(err))?;
    view_store(deps, &org, &name).await
}

/// Deletes a store, every document and version in it, and its objects (§11c.3).
pub async fn delete_store(
    deps: &EngineDeps,
    principal: &Principal,
    store: &str,
    request_id: Option<&str>,
) -> Result<(), Problem> {
    let org = principal.org().clone();
    let name = memory::validate_store(store).map_err(|err| invalid(err.to_string()))?;
    let row = load_store(deps, &org, &name).await?;
    authorize(
        deps,
        principal,
        &row,
        "",
        Action::MemoryDelete,
        &AuthzContext::default(),
        request_id,
    )
    .await?;
    let (bucket, objects) = object_store(deps, &org).await?;
    delete_prefix(&objects, &memory::version_prefix(&name)).await;
    delete_prefix(&objects, &format!("memory/{name}/")).await;
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    rows::delete_store(&mut tx, org.as_str(), &name)
        .await
        .map_err(|err| *unavailable(err))?;
    audit(
        &mut tx,
        principal,
        &org,
        "memory::delete",
        &audit_resource(&org, &name, "", None),
        request_id,
        json!({"op": "delete-store", "bucket": bucket}),
    )
    .await?;
    tx.commit().await.map_err(|err| *unavailable(err))?;
    Ok(())
}

/// Lists a store's documents, folded to `depth` when it is given (§11c.3).
pub async fn list_memories(
    deps: &EngineDeps,
    principal: &Principal,
    store: &str,
    query: &ListMemories,
) -> Result<(Vec<MemoryView>, Option<String>), Problem> {
    let org = principal.org().clone();
    let row = authorize_request(
        deps,
        principal,
        &org,
        store,
        query.user.as_deref(),
        Action::MemoryRead,
        None,
    )
    .await?;
    let namespace = requested_namespace(query.user.as_deref())?;
    let prefix = match &query.path_prefix {
        Some(prefix) => memory::validate_prefix(prefix).map_err(|err| invalid(err.to_string()))?,
        None => String::new(),
    };
    let limit = query.limit.clamp(1, 500);
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    let entries = match query.depth {
        None => {
            let found = rows::list_documents(
                &mut tx,
                org.as_str(),
                &row.name,
                &namespace,
                &prefix,
                query.cursor.as_deref(),
                limit + 1,
            )
            .await
            .map_err(|err| *unavailable(err))?;
            found
                .into_iter()
                .map(|document| view_of_document(&document))
                .collect::<Vec<_>>()
        }
        Some(depth) => {
            let scanned = scan_documents(&mut tx, &org, &row.name, &namespace, &prefix).await?;
            drop(tx);
            let folded = fold(scanned, depth.max(1));
            page_folded(folded, query.cursor.as_deref(), limit)
        }
    };
    if entries.len() as i64 > limit {
        let mut entries = entries;
        entries.truncate(limit as usize);
        let cursor = entries.last().map(|entry| entry.path.clone());
        return Ok((entries, cursor));
    }
    Ok((entries, None))
}

/// Reads one document, at its current version or at `version` (§11c.3).
pub async fn read_memory(
    deps: &EngineDeps,
    principal: &Principal,
    store: &str,
    path: &str,
    version: Option<i64>,
    user: Option<&str>,
) -> Result<MemoryBody, Problem> {
    let org = principal.org().clone();
    let row =
        authorize_request(deps, principal, &org, store, user, Action::MemoryRead, None).await?;
    let namespace = requested_namespace(user)?;
    let path = memory::validate_path(path).map_err(|err| invalid(err.to_string()))?;
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    let found = match version {
        Some(version) => {
            rows::get_version(&mut tx, org.as_str(), &row.name, &namespace, &path, version)
                .await
                .map_err(|err| *unavailable(err))?
        }
        None => {
            let document = rows::get_document(&mut tx, org.as_str(), &row.name, &namespace, &path)
                .await
                .map_err(|err| *unavailable(err))?
                .ok_or_else(|| not_found(&path))?;
            rows::get_version(
                &mut tx,
                org.as_str(),
                &row.name,
                &namespace,
                &path,
                document.current_version,
            )
            .await
            .map_err(|err| *unavailable(err))?
        }
    };
    drop(tx);
    let version = found.ok_or_else(|| not_found(&path))?;
    if version.deleted {
        return Err(Problem::new(ProblemKind::NotFound).with_detail(format!(
            "memory {path} is deleted at version {}",
            version.version
        )));
    }
    let sha = version.sha256.clone().ok_or_else(|| not_found(&path))?;
    let content = read_body(deps, &org, &row.name, &sha).await?;
    Ok(MemoryBody {
        view: view_of_version(&version),
        content: content.to_vec(),
    })
}

/// Writes a document as a new version (§11c.3).
///
/// Writing the content that is already current records nothing and returns the
/// current version: a mount syncs on a timer, and a timer must not fill the
/// history with copies.
pub async fn write_memory(
    deps: &EngineDeps,
    principal: &Principal,
    store: &str,
    path: &str,
    content: &[u8],
    user: Option<&str>,
    request_id: Option<&str>,
) -> Result<MemoryView, Problem> {
    write_memory_checked(
        deps, principal, store, path, content, user, None, request_id,
    )
    .await
}

/// Writes a document as a new version, optionally enforcing optimistic
/// concurrency via `expected_version` (`0` means the document must not exist
/// or must currently be deleted). On version mismatch returns `Conflict` with
/// `currentVersion` and current UTF-8 `contents` so callers can merge & retry.
#[allow(clippy::too_many_arguments)]
pub async fn write_memory_checked(
    deps: &EngineDeps,
    principal: &Principal,
    store: &str,
    path: &str,
    content: &[u8],
    user: Option<&str>,
    expected_version: Option<i64>,
    request_id: Option<&str>,
) -> Result<MemoryView, Problem> {
    let namespace = requested_namespace(user)?;
    write_in_namespace_checked(
        deps,
        principal,
        store,
        path,
        content,
        &namespace,
        expected_version,
        request_id,
    )
    .await
}

/// Applies one exact substring replacement (`old_str` -> `new_str`) to an
/// existing UTF-8 memory document, optionally verifying `expected_version`.
/// Fails with `InvalidInput` if `old_str` is empty or does not match exactly
/// once, and with `Conflict` if the document version changed concurrently.
#[allow(clippy::too_many_arguments)]
pub async fn patch_memory(
    deps: &EngineDeps,
    principal: &Principal,
    store: &str,
    path: &str,
    old_str: &str,
    new_str: &str,
    user: Option<&str>,
    expected_version: Option<i64>,
    request_id: Option<&str>,
) -> Result<MemoryView, Problem> {
    if old_str.is_empty() {
        return Err(invalid("oldStr must not be empty".to_owned()));
    }
    let body = read_memory(deps, principal, store, path, None, user).await?;
    let current_version = body.view.version;
    let current_text = String::from_utf8(body.content).map_err(|_| {
        Problem::new(ProblemKind::Unavailable).with_detail("the memory document is not UTF-8 text")
    })?;
    if let Some(expected) = expected_version
        && expected != current_version
    {
        return Err(Problem::new(ProblemKind::Conflict)
            .with_detail(format!(
                "version conflict on {path}: expected version {expected}, current version is {current_version}"
            ))
            .with_extra("currentVersion", json!(current_version))
            .with_extra("contents", json!(current_text)));
    }
    let matches = current_text.matches(old_str).count();
    if matches == 0 {
        return Err(invalid(format!(
            "oldStr not found in {path} (version {current_version})"
        )));
    }
    if matches > 1 {
        return Err(invalid(format!(
            "oldStr matched {matches} times in {path}; include more surrounding context so it matches once"
        )));
    }
    let updated = current_text.replacen(old_str, new_str, 1);
    write_memory_checked(
        deps,
        principal,
        store,
        path,
        updated.as_bytes(),
        user,
        Some(current_version),
        request_id,
    )
    .await
}

/// Writes a document into a resolved namespace for a dream candidate write:
/// marks newly created documents as `origin = 'derived'` (unless frontmatter
/// declares `origin: user`), while preserving sticky `origin = 'user'` on
/// existing user-owned documents.
pub(crate) async fn write_in_namespace_for_dream(
    deps: &EngineDeps,
    principal: &Principal,
    store: &str,
    path: &str,
    content: &[u8],
    namespace: &str,
    request_id: Option<&str>,
) -> Result<MemoryView, Problem> {
    write_in_namespace_inner(
        deps, principal, store, path, content, namespace, None, true, request_id,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn write_in_namespace_checked(
    deps: &EngineDeps,
    principal: &Principal,
    store: &str,
    path: &str,
    content: &[u8],
    namespace: &str,
    expected_version: Option<i64>,
    request_id: Option<&str>,
) -> Result<MemoryView, Problem> {
    write_in_namespace_inner(
        deps,
        principal,
        store,
        path,
        content,
        namespace,
        expected_version,
        false,
        request_id,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn write_in_namespace_inner(
    deps: &EngineDeps,
    principal: &Principal,
    store: &str,
    path: &str,
    content: &[u8],
    namespace: &str,
    expected_version: Option<i64>,
    is_dream: bool,
    request_id: Option<&str>,
) -> Result<MemoryView, Problem> {
    let org = principal.org().clone();
    let row = authorize_namespace(
        deps,
        principal,
        &org,
        store,
        namespace,
        Action::MemoryWrite,
        request_id,
    )
    .await?;
    let path = memory::validate_path(path).map_err(|err| invalid(err.to_string()))?;
    if content.len() > memory::MAX_DOC_BYTES {
        return Err(Problem::new(ProblemKind::QuotaExceeded)
            .with_detail(format!(
                "a memory document is at most {} bytes",
                memory::MAX_DOC_BYTES
            ))
            .with_extra("limit", json!({"bytes": memory::MAX_DOC_BYTES})));
    }
    let sha = sha256_hex(content);
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    let current = rows::get_document(&mut tx, org.as_str(), &row.name, namespace, &path)
        .await
        .map_err(|err| *unavailable(err))?;
    if let Some(expected) = expected_version {
        let live_version = match &current {
            Some(doc) if !doc.deleted => doc.current_version,
            _ => 0,
        };
        if expected != live_version {
            let current_sha = current
                .as_ref()
                .filter(|d| !d.deleted)
                .and_then(|d| d.sha256.clone());
            drop(tx);
            let mut problem = Problem::new(ProblemKind::Conflict)
                .with_detail(format!(
                    "version conflict on {path}: expected version {expected}, current version is {live_version}"
                ))
                .with_extra("currentVersion", json!(live_version));
            if let Some(sha_hex) = current_sha
                && let Ok(bytes) = read_body(deps, &org, &row.name, &sha_hex).await
                && let Ok(text) = String::from_utf8(bytes.to_vec())
            {
                problem = problem.with_extra("contents", json!(text));
            }
            return Err(problem);
        }
    }
    if let Some(current) = &current
        && !current.deleted
        && current.sha256.as_deref() == Some(sha.as_str())
    {
        drop(tx);
        return Ok(view_of_document(current));
    }
    if current.is_none() {
        let documents = rows::count_documents(&mut tx, org.as_str(), &row.name)
            .await
            .map_err(|err| *unavailable(err))?;
        if documents >= memory::MAX_STORE_DOCS {
            return Err(Problem::new(ProblemKind::QuotaExceeded)
                .with_detail(format!(
                    "memory store {} holds {} documents",
                    row.name,
                    memory::MAX_STORE_DOCS
                ))
                .with_extra("limit", json!({"documents": memory::MAX_STORE_DOCS})));
        }
    }
    drop(tx);
    write_body(
        deps,
        &org,
        &row.name,
        &sha,
        &Bytes::copy_from_slice(content),
    )
    .await?;
    let (task_id, session_id) = attribution(deps, principal).await?;
    let origin = effective_origin(principal, content, is_dream);
    record_version(
        deps,
        principal,
        &org,
        &row.name,
        rows::NewVersion {
            path: path.clone(),
            namespace: namespace.to_owned(),
            sha256: Some(sha.clone()),
            size_bytes: content.len() as i64,
            deleted: false,
            task_id,
            session_id,
            author: principal.sub(),
        },
        origin,
        false,
        request_id,
        json!({"op": "put", "sha256": sha, "origin": origin}),
    )
    .await
}

/// Deletes a document, recording a tombstone version (§11c.3).
pub async fn delete_memory(
    deps: &EngineDeps,
    principal: &Principal,
    store: &str,
    path: &str,
    user: Option<&str>,
    request_id: Option<&str>,
) -> Result<MemoryView, Problem> {
    let namespace = requested_namespace(user)?;
    delete_in_namespace(deps, principal, store, path, &namespace, request_id).await
}

/// [`delete_memory`] in a namespace already resolved by
/// [`requested_namespace`] (see [`write_in_namespace`]).
pub(crate) async fn delete_in_namespace(
    deps: &EngineDeps,
    principal: &Principal,
    store: &str,
    path: &str,
    namespace: &str,
    request_id: Option<&str>,
) -> Result<MemoryView, Problem> {
    let org = principal.org().clone();
    let row = authorize_namespace(
        deps,
        principal,
        &org,
        store,
        namespace,
        Action::MemoryDelete,
        request_id,
    )
    .await?;
    let path = memory::validate_path(path).map_err(|err| invalid(err.to_string()))?;
    let (task_id, session_id) = attribution(deps, principal).await?;
    record_version(
        deps,
        principal,
        &org,
        &row.name,
        rows::NewVersion {
            path: path.clone(),
            namespace: namespace.to_owned(),
            sha256: None,
            size_bytes: 0,
            deleted: true,
            task_id,
            session_id,
            author: principal.sub(),
        },
        rows::ORIGIN_DERIVED,
        matches!(principal, Principal::User { .. }),
        request_id,
        json!({"op": "delete"}),
    )
    .await
}

/// Lists a store's version history, newest first (§11c.3).
pub async fn list_versions(
    deps: &EngineDeps,
    principal: &Principal,
    store: &str,
    query: &ListVersions,
) -> Result<(Vec<MemoryView>, Option<String>), Problem> {
    let org = principal.org().clone();
    let row = authorize_request(
        deps,
        principal,
        &org,
        store,
        query.user.as_deref(),
        Action::MemoryRead,
        None,
    )
    .await?;
    let namespace = requested_namespace(query.user.as_deref())?;
    let path = match &query.path {
        Some(path) => Some(memory::validate_path(path).map_err(|err| invalid(err.to_string()))?),
        None => None,
    };
    let prefix = match &query.path_prefix {
        Some(prefix) => memory::validate_prefix(prefix).map_err(|err| invalid(err.to_string()))?,
        None => String::new(),
    };
    let limit = query.limit.clamp(1, 500);
    let cursor = decode_version_cursor(query.cursor.as_deref())?;
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    let found = rows::list_versions(
        &mut tx,
        org.as_str(),
        &row.name,
        &namespace,
        path.as_deref(),
        &prefix,
        cursor,
        limit + 1,
    )
    .await
    .map_err(|err| *unavailable(err))?;
    drop(tx);
    let mut page: Vec<MemoryView> = found.into_iter().map(|row| view_of_version(&row)).collect();
    let next = if page.len() as i64 > limit {
        page.truncate(limit as usize);
        page.last().map(encode_version_cursor)
    } else {
        None
    };
    Ok((page, next))
}

/// Restores one version as a new current version (§11c.3).
///
/// The body is already in the bucket under its hash, so a restore records a
/// version and writes no object.
pub async fn restore_memory(
    deps: &EngineDeps,
    principal: &Principal,
    store: &str,
    path: &str,
    version: i64,
    user: Option<&str>,
    request_id: Option<&str>,
) -> Result<MemoryView, Problem> {
    let namespace = requested_namespace(user)?;
    restore_in_namespace(
        deps, principal, store, path, version, &namespace, request_id,
    )
    .await
}

/// Restores one version of a document of `namespace` as its new current
/// version. [`restore_memory`] is this for the namespace a request names; a
/// dream's revert restores into the namespace its row carries.
pub(crate) async fn restore_in_namespace(
    deps: &EngineDeps,
    principal: &Principal,
    store: &str,
    path: &str,
    version: i64,
    namespace: &str,
    request_id: Option<&str>,
) -> Result<MemoryView, Problem> {
    let org = principal.org().clone();
    let row = authorize_namespace(
        deps,
        principal,
        &org,
        store,
        namespace,
        Action::MemoryWrite,
        request_id,
    )
    .await?;
    let path = memory::validate_path(path).map_err(|err| invalid(err.to_string()))?;
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    let restored = rows::get_version(&mut tx, org.as_str(), &row.name, namespace, &path, version)
        .await
        .map_err(|err| *unavailable(err))?
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound)
                .with_detail(format!("memory {path} has no version {version}"))
        })?;
    drop(tx);
    let (task_id, session_id) = attribution(deps, principal).await?;
    let restore_origin = if matches!(principal, Principal::User { .. }) {
        rows::ORIGIN_USER
    } else {
        rows::ORIGIN_DERIVED
    };
    record_version(
        deps,
        principal,
        &org,
        &row.name,
        rows::NewVersion {
            path: path.clone(),
            namespace: namespace.to_owned(),
            sha256: restored.sha256.clone(),
            size_bytes: restored.size_bytes,
            deleted: restored.deleted,
            task_id,
            session_id,
            author: principal.sub(),
        },
        restore_origin,
        matches!(principal, Principal::User { .. }),
        request_id,
        json!({"op": "restore", "from": version}),
    )
    .await
}

/// Searches a store (§11c.3).
///
/// Hybrid: PostgreSQL full text and the cosine of the stored embeddings rank
/// chunks, fused by reciprocal rank fusion; with `[memory] rerankModel` a
/// cross-encoder at the gateway then orders the chunks against the query.
/// A document is placed by its best chunk and shown with that chunk's
/// snippet. A store whose embedder was unavailable when it was indexed, or
/// whose embedding call fails now, is searched by text alone rather than not
/// at all.
///
/// A task or session that names no person searches the namespace its own
/// mount of the store maps to: the person it works for when the mount is
/// per user. The `memory_search` tool names nobody, so until 2026-11-24 it
/// searched the shared namespace of a per-user store and found nothing.
pub async fn search(
    deps: &EngineDeps,
    principal: &Principal,
    store: &str,
    query: &SearchQuery,
) -> Result<Vec<SearchHit>, Problem> {
    let org = principal.org().clone();
    let user = query.user.as_deref();
    let row =
        authorize_request(deps, principal, &org, store, user, Action::MemoryRead, None).await?;
    if !row.search {
        return Err(invalid(format!(
            "search is disabled for memory store {}: it was created with search off, \
             so memory_search cannot answer; list and read its documents instead",
            row.name
        )));
    }
    let text = query.query.trim();
    if text.is_empty() {
        return Err(invalid("a search needs a query".to_owned()));
    }
    let namespace = requested_namespace(user)?;
    let prefix = match &query.path_prefix {
        Some(prefix) => memory::validate_prefix(prefix).map_err(|err| invalid(err.to_string()))?,
        None => String::new(),
    };
    let limit = query.limit.clamp(1, 50);
    let rerank_model = deps.cfg.memory_rerank_model.as_deref();
    // Without a reranker each pass returns twice the asked-for hits, so
    // fusion has room to reorder without losing a document that only one
    // pass found. A reranker reads more than that: it is what orders them.
    let per_pass = match rerank_model {
        Some(_) => RERANK_PER_PASS.max(limit),
        None => limit.saturating_mul(2).max(10),
    };
    let started = std::time::Instant::now();
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    let lexical = rows::search_lexical(
        &mut tx,
        org.as_str(),
        &row.name,
        &namespace,
        &prefix,
        text,
        per_pass,
    )
    .await
    .map_err(|err| *unavailable(err))?;
    // An embedding model trained with an instruction on the question's side
    // is given it; the chunks were embedded bare.
    let asked = match &deps.cfg.memory_embedding_query_prefix {
        Some(instruction) => format!("{instruction}{text}"),
        None => text.to_owned(),
    };
    let embedding = embed(deps, &[asked])
        .await
        .into_iter()
        .next()
        .filter(|vector| !vector.is_empty());
    let vector = match embedding {
        Some(vector) => rows::search_vector(
            &mut tx,
            org.as_str(),
            &row.name,
            &namespace,
            &prefix,
            per_pass,
            vector,
        )
        .await
        .map_err(|err| *unavailable(err))?,
        None => Vec::new(),
    };
    drop(tx);
    let mut candidates = fuse(lexical, vector);
    if let Some(model) = rerank_model {
        rerank(deps, model, text, &mut candidates).await;
    }
    deps.metrics
        .observe_memory_search(org.as_str(), started.elapsed().as_secs_f64());
    Ok(documents(candidates, limit as usize))
}

/// Fuses the two passes' chunks by reciprocal rank fusion (§11c.3), best
/// first.
///
/// A chunk both passes found outranks one either found alone at the same
/// ranks, and keeps the snippet of the full-text pass, which is the one that
/// highlights the matched words.
fn fuse(lexical: Vec<rows::LexicalHit>, vector: Vec<rows::VectorHit>) -> Vec<Candidate> {
    let mut fused: Vec<Candidate> = Vec::with_capacity(lexical.len() + vector.len());
    for (rank, hit) in lexical.into_iter().enumerate() {
        fused.push(Candidate {
            path: hit.path,
            chunk: hit.chunk,
            version: hit.version,
            score: 1.0 / (RRF_K + rank as f64 + 1.0),
            snippet: hit.snippet,
            content: hit.content,
            text: true,
            vector: false,
        });
    }
    for (rank, hit) in vector.into_iter().enumerate() {
        let score = 1.0 / (RRF_K + rank as f64 + 1.0);
        match fused
            .iter_mut()
            .find(|found| found.path == hit.path && found.chunk == hit.chunk)
        {
            Some(found) => {
                found.score += score;
                found.version = found.version.max(hit.version);
                found.vector = true;
            }
            None => fused.push(Candidate {
                path: hit.path,
                chunk: hit.chunk,
                version: hit.version,
                score,
                snippet: hit.snippet,
                content: hit.content,
                text: false,
                vector: true,
            }),
        }
    }
    fused.sort_by(|a, b| {
        b.score
            .total_cmp(&a.score)
            .then_with(|| a.path.cmp(&b.path))
            .then(a.chunk.cmp(&b.chunk))
    });
    fused
}

/// Orders `candidates` by how well each chunk answers `query`, as the
/// cross-encoder `model` scores it at the gateway; a chunk's score becomes
/// that relevance. A reranker that cannot be reached, or that does not score
/// every chunk, leaves the fused order and its scores: the search still
/// answers.
async fn rerank(deps: &EngineDeps, model: &str, query: &str, candidates: &mut [Candidate]) {
    if candidates.len() < 2 {
        return;
    }
    let passages: Vec<String> = candidates
        .iter_mut()
        .map(|candidate| std::mem::take(&mut candidate.content))
        .collect();
    match deps.broker.rerank(model, query, &passages).await {
        Ok(scores) if scores.len() == candidates.len() => {
            for (candidate, score) in candidates.iter_mut().zip(scores) {
                candidate.score = score;
            }
            candidates.sort_by(|a, b| {
                b.score
                    .total_cmp(&a.score)
                    .then_with(|| a.path.cmp(&b.path))
                    .then(a.chunk.cmp(&b.chunk))
            });
        }
        Ok(scores) => {
            tracing::warn!(
                model,
                chunks = candidates.len(),
                scores = scores.len(),
                "the reranker answered the wrong number of scores; memory search keeps the fused order"
            );
        }
        Err(err) => {
            tracing::warn!(error = %err, model, "the reranker was not reached; memory search keeps the fused order");
        }
    }
}

/// Gathers ranked chunks into hits, one a document, at most `limit`.
///
/// A document stands where its best chunk stands, with that chunk's score
/// and snippet; `matched` says which passes found any chunk of it. Until
/// 2026-11-24 a document's score was the sum over its chunks, which put a
/// long document with many middling chunks ahead of a short one with the
/// chunk that answers: of 168 questions about one person's 11 documents the
/// right document came first for 61%, and for 77% placed by best chunk.
fn documents(candidates: Vec<Candidate>, limit: usize) -> Vec<SearchHit> {
    let mut hits: Vec<SearchHit> = Vec::new();
    for candidate in candidates {
        let found = match (candidate.text, candidate.vector) {
            (true, true) => Matched::Both,
            (false, true) => Matched::Vector,
            _ => Matched::Text,
        };
        match hits.iter_mut().find(|hit| hit.path == candidate.path) {
            Some(hit) => {
                hit.version = hit.version.max(candidate.version);
                if hit.matched != found {
                    hit.matched = Matched::Both;
                }
            }
            None => hits.push(SearchHit {
                path: candidate.path,
                score: candidate.score,
                snippet: candidate.snippet,
                version: candidate.version,
                matched: found,
            }),
        }
    }
    hits.truncate(limit);
    hits
}

/// Embeds `texts` through the model gateway (§11c.3).
///
/// An empty list is what a search falls back to when the gateway has no
/// embedding model or refuses the call: full text still ranks, and the indexer
/// records the chunk without a vector rather than dropping it.
async fn embed(deps: &EngineDeps, texts: &[String]) -> Vec<Vec<f32>> {
    if texts.is_empty() {
        return Vec::new();
    }
    match deps
        .broker
        .embed(&deps.cfg.memory_embedding_model, texts)
        .await
    {
        Ok(vectors) if vectors.len() == texts.len() => vectors,
        Ok(vectors) => {
            tracing::warn!(
                asked = texts.len(),
                got = vectors.len(),
                "the embedding gateway answered a different number of vectors"
            );
            Vec::new()
        }
        Err(err) => {
            tracing::warn!(error = %err, model = %deps.cfg.memory_embedding_model, "embedding failed; memory search stays lexical");
            Vec::new()
        }
    }
}

/// What a launch needs to mount a revision's stores (§11c.3).
#[derive(Clone, Debug, Default, PartialEq)]
pub struct ResolvedMounts {
    /// The presigned GETs of every mounted document, as the JSON list the
    /// `fetch-memory` init container takes: `[{"url","path"}]` with paths
    /// relative to `/memory`.
    pub fetch: Option<String>,
    /// The sidecar's sync configuration, written into the grants file.
    pub sync: Option<memory::MemorySync>,
    /// The mounts as the agent sees them, for `DAIMYO_MEMORY`.
    pub pod: Vec<PodMount>,
}

/// Resolves a workload's memory mounts for one launch (§11c.3, SPEC-0004).
///
/// `mounts` is what the workload holds ([`workload_mounts`]): the stores its
/// agent's spec lists and the ones its caller attached. Each mount's
/// documents are read from the database and presigned from their version
/// bodies, so a pod starts on exactly the versions recorded, and the sidecar
/// gets those same hashes as its baseline: the first sync reports only what
/// the agent actually changed.
///
/// A store that does not exist, or belongs to another project, fails the
/// launch: stores are created explicitly, never by mounting. A mount that
/// fetches more than `[launcher] memoryMaxMountBytes` fails it too, rather
/// than filling the node's disk.
pub async fn resolve_mounts(
    deps: &EngineDeps,
    org: &OrgName,
    project: &ProjectName,
    mounts: &[MemoryMount],
) -> Result<ResolvedMounts, String> {
    if mounts.is_empty() {
        return Ok(ResolvedMounts::default());
    }
    let bucket = org_bucket(deps, org)
        .await
        .map_err(|err| format!("{err:?}"))?;
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| err.to_string())?;
    let mut loaded = Vec::with_capacity(mounts.len());
    let mut total: i64 = 0;
    for mount in mounts {
        let row = rows::get_store(&mut tx, org.as_str(), &mount.store)
            .await
            .map_err(|err| err.to_string())?
            .ok_or_else(|| format!("memory store {} does not exist", mount.store))?;
        if row.project != project.as_str() {
            return Err(format!(
                "memory store {} belongs to project {}, not {project}",
                mount.store, row.project
            ));
        }
        let manifest = rows::manifest(&mut tx, org.as_str(), &mount.store, "")
            .await
            .map_err(|err| err.to_string())?;
        for entry in &manifest {
            total = total.saturating_add(entry.size_bytes);
            if total > deps.cfg.memory_max_mount_bytes {
                return Err(format!(
                    "the memory mounts of this task exceed {} bytes",
                    deps.cfg.memory_max_mount_bytes
                ));
            }
        }
        loaded.push((mount, row.description, manifest));
    }
    // Commit and release the Postgres connection BEFORE presigning URLs so we
    // never hold a transaction open during signing or trigger N+1 org queries.
    tx.commit().await.map_err(|err| err.to_string())?;

    let mut fetch: Vec<serde_json::Value> = Vec::new();
    let mut sync_mounts = Vec::new();
    let mut pod = Vec::new();
    for (mount, description, manifest) in loaded {
        let mut baseline = Vec::with_capacity(manifest.len());
        for entry in &manifest {
            let url = sign_in_bucket(
                deps,
                &bucket,
                &memory::version_key(&mount.store, &entry.sha256),
                "GET",
            )
            .await
            .map_err(|err| format!("{err:?}"))?;
            fetch.push(json!({
                "url": url.as_str(),
                "path": format!("{}/{}", mount.store, entry.path),
                // The file keeps the time its version was written, so the
                // agent can tell how old what it remembers is.
                "modified": entry.updated_at.timestamp(),
            }));
            baseline.push(BaselineDoc {
                path: entry.path.clone(),
                sha256: entry.sha256.clone(),
                size_bytes: entry.size_bytes,
            });
        }
        sync_mounts.push(SyncMount {
            store: mount.store.clone(),
            dir: memory::mount_dir(&mount.store),
            access: mount.access,
            prefix: memory::live_prefix(&mount.store),
            baseline,
        });
        pod.push(PodMount::new(mount, description));
    }
    Ok(ResolvedMounts {
        fetch: (!fetch.is_empty())
            .then(|| serde_json::to_string(&fetch).expect("the fetch list serializes")),
        sync: (!sync_mounts.is_empty()).then(|| memory::MemorySync {
            bucket,
            token: SecretString::new(hex::encode(rand::random::<[u8; 32]>())),
            interval_secs: deps.cfg.memory_sync_interval.as_secs().max(1),
            mounts: sync_mounts,
            storage: deps.broker.memory_storage(),
        }),
        pod,
    })
}

/// The stores a workload holds (SPEC-0004): those its agent's spec lists,
/// which every task and session of the agent gets, and those its caller
/// attached when it created it. A store named by both takes the attachment's
/// access and instructions. A per-caller mount of a revision compiled before
/// `scope` was removed is left out: it names no store of its own.
///
/// A session's turns run as the session, so the workload is the session for
/// them.
pub async fn workload_mounts(
    conn: &mut sqlx::PgConnection,
    org: &OrgName,
    spec: &[MemoryMount],
    workload: &Workload,
) -> Result<Vec<MemoryMount>, daimyo_store::StoreError> {
    let (kind, id) = workload_key(workload);
    let attached = rows::attachments(conn, org.as_str(), kind, id).await?;
    let mut mounts: Vec<MemoryMount> = spec
        .iter()
        .filter(|mount| !mount.is_legacy_per_user())
        .filter(|mount| attached.iter().all(|row| row.store != mount.store))
        .cloned()
        .collect();
    mounts.extend(attached.into_iter().map(|row| MemoryMount {
        access: if row.access == "read" {
            memory::MemoryAccess::Read
        } else {
            memory::MemoryAccess::Write
        },
        store: row.store,
        instructions: row.instructions,
        description: None,
        scope: None,
    }));
    mounts.sort_by(|a, b| a.store.cmp(&b.store));
    Ok(mounts)
}

/// Whether a workload holds any store, so a pod of it has mounts to sync.
/// A read that fails answers yes: a sync asked of a pod with no mounts is a
/// no-op, and one skipped for a pod with mounts loses its last writes.
pub async fn holds_memory(
    deps: &EngineDeps,
    org: &OrgName,
    spec: &[MemoryMount],
    workload: &Workload,
) -> bool {
    let Ok(mut tx) = deps.store.engine_tx().await else {
        return true;
    };
    workload_mounts(&mut tx, org, spec, workload)
        .await
        .map_or(true, |mounts| !mounts.is_empty())
}

/// The `memory_attachments` key of a workload.
pub(crate) fn workload_key(workload: &Workload) -> (&'static str, &str) {
    match workload {
        Workload::Task(task) => ("task", task.as_str()),
        Workload::Session(session) => ("session", session.as_str()),
    }
}

/// One store a caller may attach, as [`authorize_attachments`] resolved it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Attached {
    /// The store's name.
    pub store: String,
    /// The access the workload gets.
    pub access: memory::MemoryAccess,
    /// The caller's instructions for the store.
    pub instructions: Option<String>,
}

/// Refuses attaching any memory store to an external-trust agent revision
/// (SPEC-0005 Stage 0). External agents are already refused `spec.memory` at
/// compile time (`validate_external_agent_grants`); request-time and declared
/// attachments must enforce the same boundary.
pub fn check_external_memory(
    trust: daimyo_types::crd::AgentTrust,
    has_memory: bool,
) -> Result<(), Problem> {
    if trust == daimyo_types::crd::AgentTrust::External && has_memory {
        return Err(invalid(
            "external agent may not attach memory stores".to_owned(),
        ));
    }
    Ok(())
}

/// Decides what a caller may attach to a workload it is creating
/// (SPEC-0004), before the create's transaction.
///
/// Each store must exist and belong to `project`, and the caller must be
/// allowed `memory::attach` on it and the access it asks for: `memory::write`
/// for a `write` attachment, `memory::read` for a `read` one. With no access
/// named the caller gets `write` when it may write the store and `read`
/// otherwise. A store that does not exist is `not-found`: attaching creates
/// nothing. A workload hands on no more than it holds: a store it holds
/// read-only is refused `write` by policy, through its `memory_write` list.
pub async fn authorize_attachments(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    project: &ProjectName,
    attachments: &[memory::MemoryAttachment],
    request_id: Option<&str>,
) -> Result<Vec<Attached>, Problem> {
    if attachments.is_empty() {
        return Ok(Vec::new());
    }
    memory::validate_attachments(attachments).map_err(|err| invalid(err.to_string()))?;
    let context = match principal {
        Principal::Workload { .. } => task_context(deps, principal).await,
        _ => AuthzContext::default(),
    };
    let mut resolved = Vec::with_capacity(attachments.len());
    for attachment in attachments {
        let row = load_store(deps, org, attachment.store()).await?;
        if row.project != project.as_str() {
            return Err(invalid(format!(
                "memory store {} belongs to project {}, not {project}",
                row.name, row.project
            )));
        }
        let ask = |action| authorize(deps, principal, &row, "", action, &context, request_id);
        ask(Action::MemoryAttach).await?;
        let access = match attachment.access() {
            Some(access) if access.is_write() => {
                ask(Action::MemoryWrite).await?;
                access
            }
            Some(access) => {
                ask(Action::MemoryRead).await?;
                access
            }
            None if ask(Action::MemoryWrite).await.is_ok() => memory::MemoryAccess::Write,
            None => {
                ask(Action::MemoryRead).await?;
                memory::MemoryAccess::Read
            }
        };
        resolved.push(Attached {
            store: row.name.clone(),
            access,
            instructions: attachment.instructions().map(str::to_owned),
        });
    }
    Ok(resolved)
}

/// The stores a spec names for the tasks it starts (a schedule, a trigger, a
/// workflow's agent step), as what its task is recorded as holding
/// (SPEC-0004).
///
/// The spec is the grant, as the stores an agent's own spec lists are: no
/// principal asks to attach them, so policy is not asked. Each store must
/// still exist and belong to `project`; a missing one is `not-found` and
/// the task is not started. Whoever writes such a spec through the API is
/// checked then ([`authorize_attachments`]).
pub async fn resolve_declared(
    deps: &EngineDeps,
    org: &OrgName,
    project: &ProjectName,
    declared: &[MemoryMount],
) -> Result<Vec<Attached>, Problem> {
    if declared.is_empty() {
        return Ok(Vec::new());
    }
    memory::validate_declared(declared).map_err(|err| invalid(err.to_string()))?;
    let mut resolved = Vec::with_capacity(declared.len());
    for mount in declared {
        let row = load_store(deps, org, &mount.store).await?;
        if row.project != project.as_str() {
            return Err(invalid(format!(
                "memory store {} belongs to project {}, not {project}",
                row.name, row.project
            )));
        }
        resolved.push(Attached {
            store: row.name,
            access: mount.access,
            instructions: mount.guidance().map(str::to_owned),
        });
    }
    Ok(resolved)
}

/// Records what [`authorize_attachments`] allowed, in the transaction that
/// creates the workload: a supervisor that claims the workload the moment it
/// is committed then finds its stores.
pub async fn record_attachments(
    conn: &mut sqlx::PgConnection,
    org: &OrgName,
    workload: &Workload,
    attached: &[Attached],
) -> Result<(), daimyo_store::StoreError> {
    let (kind, id) = workload_key(workload);
    for one in attached {
        rows::attach(
            conn,
            org.as_str(),
            kind,
            id,
            &one.store,
            if one.access.is_write() {
                "write"
            } else {
                "read"
            },
            one.instructions.as_deref(),
        )
        .await?;
    }
    Ok(())
}

/// Records what a pod's sidecar synced back (§11c.3).
///
/// The caller is the task itself, presenting its task token through the
/// sidecar's API proxy. The mount the task was launched with decides the
/// namespace and whether writes are allowed at all: a task that syncs a store
/// it does not mount write is refused by Cedar, and a report naming a document
/// over [`memory::MAX_DOC_BYTES`] or one the bucket does not hold is counted
/// `refused` rather than recorded.
pub async fn sync(
    deps: &EngineDeps,
    principal: &Principal,
    store: &str,
    request: SyncRequest,
) -> Result<SyncSummary, Problem> {
    let org = principal.org().clone();
    let name = memory::validate_store(store).map_err(|err| invalid(err.to_string()))?;
    let mount = task_mount(deps, principal, &name)
        .await?
        .ok_or_else(|| denied("this task does not mount that memory store"))?;
    if !mount.access.is_write() {
        return Err(denied("that memory store is mounted read-only"));
    }
    let namespace = String::new();
    let row = load_store(deps, &org, &name).await?;
    let context = task_context(deps, principal).await;
    authorize(
        deps,
        principal,
        &row,
        &namespace,
        Action::MemoryWrite,
        &context,
        None,
    )
    .await?;
    if request.changes.len() > memory::MAX_SYNC_CHANGES {
        return Err(invalid(format!(
            "a sync reports at most {} changes",
            memory::MAX_SYNC_CHANGES
        )));
    }
    let (task_id, session_id) = attribution(deps, principal).await?;
    // Only a sidecar that reports what it knows of the store sends the
    // version each change started from; an older one replaces as before.
    let merge_aware = request.known.is_some();
    let mut summary = SyncSummary::default();
    let mut recorded: Vec<String> = Vec::new();
    for change in &request.changes {
        match sync_change(
            deps,
            &org,
            &name,
            &namespace,
            change,
            merge_aware,
            principal,
            task_id.clone(),
            session_id.clone(),
        )
        .await
        {
            Ok(Synced::Version(view)) => {
                summary.versions += 1;
                if recorded.len() < 32 {
                    recorded.push(format!("{}@{}", view.path, view.version));
                }
            }
            Ok(Synced::Merged(view)) => {
                summary.versions += 1;
                summary.merged += 1;
                if recorded.len() < 32 {
                    recorded.push(format!("{}@{} (merged)", view.path, view.version));
                }
            }
            Ok(Synced::Kept) => summary.merged += 1,
            Ok(Synced::Unchanged) => summary.unchanged += 1,
            Ok(Synced::Refused) => summary.refused += 1,
            Err(err) => {
                tracing::warn!(error = ?err, store = %name, path = %change.path, "a synced document was not recorded");
                summary.refused += 1;
            }
        }
    }
    if let Some(known) = &request.known {
        summary.current = Some(current_docs(deps, &org, &name, &namespace, known).await?);
    }
    if summary.versions > 0 {
        let mut tx = deps
            .store
            .engine_tx()
            .await
            .map_err(|err| *unavailable(err))?;
        audit(
            &mut tx,
            principal,
            &org,
            "memory::write",
            &audit_resource(&org, &name, &namespace, None),
            None,
            json!({
                "op": "sync",
                "versions": summary.versions,
                "unchanged": summary.unchanged,
                "refused": summary.refused,
                "documents": recorded,
            }),
        )
        .await?;
        tx.commit().await.map_err(|err| *unavailable(err))?;
    }
    Ok(summary)
}

/// How one reported document ended.
enum Synced {
    /// A version was recorded.
    Version(MemoryView),
    /// The store had a newer version than the mount's copy started from: the
    /// recorded version merges both.
    Merged(MemoryView),
    /// The mount deleted a document the store had written again since: the
    /// store's version stays.
    Kept,
    /// The document had not changed.
    Unchanged,
    /// The document was refused and nothing was recorded.
    Refused,
}

/// The namespace's live documents after a sync, each with a presigned GET
/// where the mount's `known` copy differs, so the sidecar can bring the
/// mount up to date with what other writers recorded (§11c.3).
async fn current_docs(
    deps: &EngineDeps,
    org: &OrgName,
    store: &str,
    namespace: &str,
    known: &[BaselineDoc],
) -> Result<Vec<CurrentDoc>, Problem> {
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    let manifest = rows::manifest(&mut tx, org.as_str(), store, namespace)
        .await
        .map_err(|err| *unavailable(err))?;
    drop(tx);
    let known: HashMap<&str, &str> = known
        .iter()
        .map(|doc| (doc.path.as_str(), doc.sha256.as_str()))
        .collect();
    let mut docs = Vec::with_capacity(manifest.len());
    for entry in manifest {
        let url = if known.get(entry.path.as_str()) == Some(&entry.sha256.as_str()) {
            None
        } else {
            Some(
                sign(deps, org, &memory::version_key(store, &entry.sha256), "GET")
                    .await?
                    .to_string(),
            )
        };
        docs.push(CurrentDoc {
            path: entry.path,
            sha256: entry.sha256,
            size_bytes: entry.size_bytes,
            modified: entry.updated_at.timestamp(),
            url,
        });
    }
    Ok(docs)
}

/// Records one reported change, reading the uploaded object back.
///
/// With `merge_aware`, a change whose copy started from an older version than
/// the store now holds is merged with that version ([`crate::memory_merge`])
/// rather than replacing it, and a deletion of a document written again
/// since is refused; the live key then holds what the store kept.
#[allow(clippy::too_many_arguments)]
async fn sync_change(
    deps: &EngineDeps,
    org: &OrgName,
    store: &str,
    namespace: &str,
    change: &SyncChange,
    merge_aware: bool,
    principal: &Principal,
    task_id: Option<String>,
    session_id: Option<String>,
) -> Result<Synced, Problem> {
    let path = match memory::validate_path(&change.path) {
        Ok(path) => path,
        Err(err) => {
            tracing::warn!(path = %change.path, error = %err, "a sync reported an unusable path");
            return Ok(Synced::Refused);
        }
    };
    if change.deleted && merge_aware {
        let mut tx = deps
            .store
            .engine_tx()
            .await
            .map_err(|err| *unavailable(err))?;
        let current = rows::get_document(&mut tx, org.as_str(), store, namespace, &path)
            .await
            .map_err(|err| *unavailable(err))?;
        drop(tx);
        if let Some(current) = current
            && !current.deleted
            && current.sha256 != change.base_sha256
            && let Some(sha) = current.sha256
        {
            let body = read_body(deps, org, store, &sha).await?;
            put_live(deps, org, store, namespace, &path, &body).await?;
            return Ok(Synced::Kept);
        }
    }
    if change.deleted {
        let version = record_version(
            deps,
            principal,
            org,
            store,
            rows::NewVersion {
                path,
                namespace: namespace.to_owned(),
                sha256: None,
                size_bytes: 0,
                deleted: true,
                task_id,
                session_id,
                author: principal.sub(),
            },
            rows::ORIGIN_DERIVED,
            false,
            None,
            json!({"op": "sync-delete"}),
        )
        .await?;
        return Ok(Synced::Version(version));
    }
    // The report's hash is a hint; the object is the truth. Reading it back
    // also bounds what one sync can record, since a body over the document cap
    // is refused rather than versioned.
    let key = memory::live_key(store, namespace, &path);
    let (bucket, objects) = object_store(deps, org).await?;
    let body = match objects.get(&ObjectPath::from(key.as_str())).await {
        Ok(result) => result.bytes().await.map_err(|err| *unavailable(err))?,
        Err(err) => {
            tracing::warn!(%key, error = %err, "a synced document is not in the bucket");
            return Ok(Synced::Refused);
        }
    };
    if body.len() > memory::MAX_DOC_BYTES {
        tracing::warn!(%key, bytes = body.len(), "a synced document is over the cap; it is not versioned");
        return Ok(Synced::Refused);
    }
    let sha = sha256_hex(&body);
    if let Some(reported) = &change.sha256
        && reported != &sha
    {
        tracing::warn!(%key, reported = %reported, actual = %sha, "a sync reported a hash the object does not have");
    }
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    let current = rows::get_document(&mut tx, org.as_str(), store, namespace, &path)
        .await
        .map_err(|err| *unavailable(err))?;
    drop(tx);
    if let Some(current) = &current
        && !current.deleted
        && current.sha256.as_deref() == Some(sha.as_str())
    {
        return Ok(Synced::Unchanged);
    }
    if merge_aware
        && let Some(current) = &current
        && !current.deleted
        && current.sha256 != change.base_sha256
        && let Some(theirs_sha) = &current.sha256
    {
        return merge_change(
            deps,
            org,
            store,
            namespace,
            path,
            change.base_sha256.as_deref(),
            theirs_sha,
            (&sha, &body),
            principal,
            (task_id, session_id),
        )
        .await;
    }
    if current.is_none() {
        let mut tx = deps
            .store
            .engine_tx()
            .await
            .map_err(|err| *unavailable(err))?;
        let documents = rows::count_documents(&mut tx, org.as_str(), store)
            .await
            .map_err(|err| *unavailable(err))?;
        drop(tx);
        if documents >= memory::MAX_STORE_DOCS {
            return Ok(Synced::Refused);
        }
    }
    write_body(deps, org, store, &sha, &body).await?;
    let _ = bucket;
    let origin = effective_origin(principal, &body, false);
    let version = record_version(
        deps,
        principal,
        org,
        store,
        rows::NewVersion {
            path,
            namespace: namespace.to_owned(),
            sha256: Some(sha),
            size_bytes: body.len() as i64,
            deleted: false,
            task_id,
            session_id,
            author: principal.sub(),
        },
        origin,
        false,
        None,
        json!({"op": "sync", "origin": origin}),
    )
    .await?;
    Ok(Synced::Version(version))
}

/// Records the merge of a mount's copy (`ours`) with the store's newer
/// version (`theirs`), both edits of `base` (§11c.3). The copy's own body is
/// kept too, so a later sync whose copy grew from it can merge from it. A
/// body that is not UTF-8 cannot be merged by line and replaces the store's,
/// as every sync did before merging; a merge over the document cap is
/// refused and the store's version stays.
#[allow(clippy::too_many_arguments)]
async fn merge_change(
    deps: &EngineDeps,
    org: &OrgName,
    store: &str,
    namespace: &str,
    path: String,
    base_sha: Option<&str>,
    theirs_sha: &str,
    ours: (&str, &Bytes),
    principal: &Principal,
    (task_id, session_id): (Option<String>, Option<String>),
) -> Result<Synced, Problem> {
    let (ours_sha, ours_body) = ours;
    let theirs = read_body(deps, org, store, theirs_sha).await?;
    let base = match base_sha {
        Some(sha) => read_body(deps, org, store, sha).await?,
        None => Bytes::new(),
    };
    let (merged, op) = match (
        std::str::from_utf8(&base),
        std::str::from_utf8(&theirs),
        std::str::from_utf8(ours_body),
    ) {
        (Ok(base), Ok(theirs), Ok(ours)) => (
            Bytes::from(crate::memory_merge::merge(base, theirs, ours)),
            "sync-merge",
        ),
        _ => (ours_body.clone(), "sync"),
    };
    if merged.len() > memory::MAX_DOC_BYTES {
        tracing::warn!(store, %path, bytes = merged.len(), "a merged document is over the cap; the store's version stays");
        put_live(deps, org, store, namespace, &path, &theirs).await?;
        return Ok(Synced::Refused);
    }
    write_body(deps, org, store, ours_sha, ours_body).await?;
    let merged_sha = sha256_hex(&merged);
    write_body(deps, org, store, &merged_sha, &merged).await?;
    put_live(deps, org, store, namespace, &path, &merged).await?;
    let origin = effective_origin(principal, &merged, false);
    let version = record_version(
        deps,
        principal,
        org,
        store,
        rows::NewVersion {
            path,
            namespace: namespace.to_owned(),
            sha256: Some(merged_sha),
            size_bytes: merged.len() as i64,
            deleted: false,
            task_id,
            session_id,
            author: principal.sub(),
        },
        origin,
        false,
        None,
        json!({"op": op, "base": base_sha, "theirs": theirs_sha, "ours": ours_sha}),
    )
    .await?;
    Ok(Synced::Merged(version))
}

/// Writes the body the store kept to a document's live key, which a sync
/// upload had overwritten with the mount's copy.
async fn put_live(
    deps: &EngineDeps,
    org: &OrgName,
    store: &str,
    namespace: &str,
    path: &str,
    body: &Bytes,
) -> Result<(), Problem> {
    let (_, objects) = object_store(deps, org).await?;
    objects
        .put(
            &ObjectPath::from(memory::live_key(store, namespace, path)),
            body.clone().into(),
        )
        .await
        .map_err(|err| *unavailable(err))?;
    Ok(())
}

/// Asks a running pod's sidecar to sync its memory mounts now (§11c.3).
///
/// The engine calls this before it revokes a terminal task's grants and before
/// a session snapshots, so a mount's last changes are recorded even though the
/// sidecar also syncs on a timer and on its own shutdown. A sync that fails is
/// logged and counted, never returned: it must not change how a task ends.
pub async fn sync_mount(deps: &EngineDeps, org: &OrgName, handle: &Handle) -> Option<u64> {
    let args = vec!["memory-sync".to_owned()];
    match deps
        .backend
        .exec_in_sidecar(handle, &args, deps.cfg.memory_sync_timeout)
        .await
    {
        Ok(output) => match sync_result(&output.stdout) {
            Some((versions, 0)) => {
                deps.metrics.observe_memory_sync(org.as_str(), "synced");
                Some(versions)
            }
            Some((versions, failed)) => {
                // The sidecar catches its own transport failures and still
                // exits 0, so the line's `failed` count is the only sign.
                tracing::warn!(
                    org = %org,
                    failed,
                    versions,
                    "the memory sync failed for at least one mount"
                );
                deps.metrics.observe_memory_sync(org.as_str(), "failed");
                Some(versions)
            }
            None => {
                tracing::warn!(
                    stdout = %String::from_utf8_lossy(&output.stdout),
                    "the memory sync exited 0 but printed no result"
                );
                deps.metrics.observe_memory_sync(org.as_str(), "failed");
                None
            }
        },
        Err(err) => {
            tracing::warn!(error = %err, org = %org, "the memory sync exec failed");
            deps.metrics.observe_memory_sync(org.as_str(), "failed");
            None
        }
    }
}

/// The version and failed-mount counts of a `memory-sync` result line.
fn sync_result(stdout: &[u8]) -> Option<(u64, u64)> {
    let text = String::from_utf8_lossy(stdout);
    text.lines().find_map(|line| {
        let value: serde_json::Value = serde_json::from_str(line.trim()).ok()?;
        let versions = value.get("versions")?.as_u64()?;
        let failed = value.get("failed").and_then(|v| v.as_u64()).unwrap_or(0);
        Some((versions, failed))
    })
}

/// The mount of `store` in the revision `principal` pins.
pub(crate) async fn task_mount(
    deps: &EngineDeps,
    principal: &Principal,
    store: &str,
) -> Result<Option<MemoryMount>, Problem> {
    Ok(principal_mounts(deps, principal)
        .await?
        .into_iter()
        .find(|mount| mount.store == store))
}

/// The stores a workload principal holds ([`workload_mounts`]); none for a
/// user or a service.
pub(crate) async fn principal_mounts(
    deps: &EngineDeps,
    principal: &Principal,
) -> Result<Vec<MemoryMount>, Problem> {
    let Principal::Workload { org, workload, .. } = principal else {
        return Ok(Vec::new());
    };
    let spec = task_revision(deps, principal)
        .await?
        .map(|compiled| compiled.memory)
        .unwrap_or_default();
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    workload_mounts(&mut tx, org, &spec, workload)
        .await
        .map_err(|err| *unavailable(err))
}

/// The compiled revision a `Task` principal pins, when it is a task.
async fn task_revision(
    deps: &EngineDeps,
    principal: &Principal,
) -> Result<Option<CompiledRevision>, Problem> {
    let Principal::Workload {
        org,
        agent,
        revision,
        ..
    } = principal
    else {
        return Ok(None);
    };
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    let row =
        daimyo_store::revisions::get(&mut tx, org.as_str(), agent.as_str(), revision.as_str())
            .await
            .map_err(|err| *unavailable(err))?;
    drop(tx);
    let Some(row) = row else {
        return Ok(None);
    };
    serde_json::from_value(row.compiled)
        .map(Some)
        .map_err(|err| invalid(format!("the pinned revision is unreadable: {err}")))
}

/// The Cedar context of `principal`: the stores its workload holds (§7.4).
pub(crate) async fn task_context(deps: &EngineDeps, principal: &Principal) -> AuthzContext {
    let Ok(Some(compiled)) = task_revision(deps, principal).await else {
        return AuthzContext::default();
    };
    let mut context = AuthzContext {
        calls: compiled.calls,
        sandboxes: compiled.sandboxes,
        ..AuthzContext::default()
    };
    for mount in principal_mounts(deps, principal).await.unwrap_or_default() {
        if mount.access.is_write() {
            context.memory_write.push(mount.store.clone());
        }
        context.memory.push(mount.store);
    }
    context
}

/// Authorizes one action on a store, reading the store's project first.
async fn authorize_request(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    store: &str,
    user: Option<&str>,
    action: Action,
    request_id: Option<&str>,
) -> Result<rows::StoreRow, Problem> {
    let namespace = requested_namespace(user)?;
    authorize_namespace(deps, principal, org, store, &namespace, action, request_id).await
}

/// Authorizes one action on a store's `namespace`, reading the store's project
/// first.
async fn authorize_namespace(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    store: &str,
    namespace: &str,
    action: Action,
    request_id: Option<&str>,
) -> Result<rows::StoreRow, Problem> {
    let name = memory::validate_store(store).map_err(|err| invalid(err.to_string()))?;
    let row = load_store(deps, org, &name).await?;
    let context = match principal {
        Principal::Workload { .. } => task_context(deps, principal).await,
        _ => AuthzContext::default(),
    };
    authorize(
        deps, principal, &row, namespace, action, &context, request_id,
    )
    .await?;
    Ok(row)
}

/// Asks policy whether `principal` may read `namespace` of `store` (§7.4),
/// audited as any memory read is. Recall asks it before it reads the
/// conversations of the agents that share the store.
pub(crate) async fn authorize_read(
    deps: &EngineDeps,
    principal: &Principal,
    store: &str,
    namespace: &str,
) -> Result<(), Problem> {
    let org = principal.org().clone();
    authorize_namespace(
        deps,
        principal,
        &org,
        store,
        namespace,
        Action::MemoryRead,
        None,
    )
    .await
    .map(|_| ())
}

/// Evaluates and audits one memory decision (§7.4, §15.2).
async fn authorize(
    deps: &EngineDeps,
    principal: &Principal,
    store: &rows::StoreRow,
    namespace: &str,
    action: Action,
    context: &AuthzContext,
    request_id: Option<&str>,
) -> Result<(), Problem> {
    let org = principal.org().clone();
    authorize_store(
        deps,
        principal,
        &org,
        &store.name,
        &store.project,
        // Policy sees whose store it is. Every document of a store is in its
        // one namespace (SPEC-0004), so the namespace names nobody.
        {
            let _ = namespace;
            &store.owner
        },
        action,
        context,
        request_id,
    )
    .await
}

/// Evaluates and audits one memory decision against a store by name.
#[allow(clippy::too_many_arguments)]
async fn authorize_store(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    name: &str,
    project: &str,
    owner: &str,
    action: Action,
    context: &AuthzContext,
    request_id: Option<&str>,
) -> Result<(), Problem> {
    // A task reaches only the stores of its own project, whatever its revision
    // mounts: a store is project-scoped (§11c.3).
    if let Principal::Workload {
        project: task_project,
        ..
    } = principal
        && task_project.as_str() != project
    {
        return Err(denied(&format!(
            "{action} on memory store {name} is not permitted"
        )));
    }
    let authorizer = deps.authz.authorizer(org).await?;
    let decision = authorizer
        .authorize(
            &deps.store,
            &AuthzRequest {
                principal: principal.clone(),
                action,
                resource: Resource::MemoryStore {
                    org: org.clone(),
                    project: parse_project(project)?,
                    name: name.to_owned(),
                    owner: owner.to_owned(),
                },
                context: context.clone(),
            },
            request_id,
        )
        .await
        .map_err(|err| *unavailable(err))?;
    if decision.allowed {
        Ok(())
    } else {
        Err(denied(&format!(
            "{action} on memory store {name} is not permitted"
        )))
    }
}

/// Reads one store row or answers `not-found`.
async fn load_store(
    deps: &EngineDeps,
    org: &OrgName,
    name: &str,
) -> Result<rows::StoreRow, Problem> {
    let name = memory::validate_store(name).map_err(|err| invalid(err.to_string()))?;
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    let row = rows::get_store(&mut tx, org.as_str(), &name)
        .await
        .map_err(|err| *unavailable(err))?;
    drop(tx);
    row.ok_or_else(|| {
        Problem::new(ProblemKind::NotFound)
            .with_detail(format!("memory store {name} does not exist"))
    })
}

/// One store as the API shows it, with its document count.
async fn view_store(deps: &EngineDeps, org: &OrgName, name: &str) -> Result<StoreView, Problem> {
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    let row = rows::get_store(&mut tx, org.as_str(), name)
        .await
        .map_err(|err| *unavailable(err))?
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound)
                .with_detail(format!("memory store {name} does not exist"))
        })?;
    let documents = rows::count_documents(&mut tx, org.as_str(), name)
        .await
        .map_err(|err| *unavailable(err))?;
    drop(tx);
    Ok(StoreView {
        name: row.name,
        org: org.clone(),
        project: parse_project(&row.project)?,
        description: row.description,
        search: row.search,
        documents,
        upkeep: own_upkeep(&row.upkeep),
        owner: row.owner,
        created_by: row.created_by,
        created_at: row.created_at,
    })
}

/// How many live documents a store holds.
async fn count_documents(deps: &EngineDeps, org: &OrgName, name: &str) -> Result<i64, Problem> {
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    let count = rows::count_documents(&mut tx, org.as_str(), name)
        .await
        .map_err(|err| *unavailable(err))?;
    drop(tx);
    Ok(count)
}

/// Parses an optional `origin: user` or `origin: derived` field from YAML
/// frontmatter at the start of a memory document.
pub(crate) fn frontmatter_origin(content: &[u8]) -> Option<&'static str> {
    let head_len = content.len().min(4096);
    let head = std::str::from_utf8(&content[..head_len]).ok()?;
    let rest = head
        .strip_prefix("---\n")
        .or_else(|| head.strip_prefix("---\r\n"))?;
    for raw_line in rest.lines() {
        let line = raw_line.trim_end_matches('\r');
        if line == "---" || line == "..." {
            return None;
        }
        if let Some(value) = line.strip_prefix("origin:") {
            let trimmed = value.trim();
            let unquoted = trimmed
                .strip_prefix('"')
                .and_then(|s| s.strip_suffix('"'))
                .or_else(|| {
                    trimmed
                        .strip_prefix('\'')
                        .and_then(|s| s.strip_suffix('\''))
                })
                .unwrap_or(trimmed)
                .trim();
            if unquoted.eq_ignore_ascii_case(rows::ORIGIN_USER) {
                return Some(rows::ORIGIN_USER);
            }
            if unquoted.eq_ignore_ascii_case(rows::ORIGIN_DERIVED) {
                return Some(rows::ORIGIN_DERIVED);
            }
        }
    }
    None
}

/// Computes the `origin` recorded for a memory document write.
///
/// Frontmatter `origin: user` always yields `"user"`; direct writes by
/// `Principal::User` yield `"user"` unless the write is a dream consolidation
/// pass (`is_dream = true`), which defaults to `"derived"` while leaving any
/// already-`"user"` live document sticky in Postgres.
pub(crate) fn effective_origin(
    principal: &Principal,
    content: &[u8],
    is_dream: bool,
) -> &'static str {
    if frontmatter_origin(content) == Some(rows::ORIGIN_USER) {
        return rows::ORIGIN_USER;
    }
    if !is_dream && matches!(principal, Principal::User { .. }) {
        return rows::ORIGIN_USER;
    }
    rows::ORIGIN_DERIVED
}

/// Records one version and its audit row in one transaction.
#[allow(clippy::too_many_arguments)]
async fn record_version(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    store: &str,
    version: rows::NewVersion,
    origin: &str,
    reset_origin_on_delete: bool,
    request_id: Option<&str>,
    detail: serde_json::Value,
) -> Result<MemoryView, Problem> {
    let path = version.path.clone();
    let namespace = version.namespace.clone();
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| *unavailable(err))?;
    let recorded = rows::put_version_with_origin(
        &mut tx,
        org.as_str(),
        store,
        &version,
        origin,
        reset_origin_on_delete,
    )
    .await
    .map_err(|err| *unavailable(err))?;
    let action = if version.deleted {
        "memory::delete"
    } else {
        "memory::write"
    };
    audit(
        &mut tx,
        principal,
        org,
        action,
        &audit_resource(org, store, &namespace, Some(&path)),
        request_id,
        detail,
    )
    .await?;
    tx.commit().await.map_err(|err| *unavailable(err))?;
    deps.metrics.observe_memory_version(
        org.as_str(),
        if version.deleted {
            "deleted"
        } else {
            "written"
        },
    );
    Ok(view_of_version(&recorded))
}

/// Writes one version body, unless the bucket already has that content.
async fn write_body(
    deps: &EngineDeps,
    org: &OrgName,
    store: &str,
    sha256: &str,
    body: &Bytes,
) -> Result<(), Problem> {
    let (_, objects) = object_store(deps, org).await?;
    let key = ObjectPath::from(memory::version_key(store, sha256));
    if objects.head(&key).await.is_ok() {
        return Ok(());
    }
    objects
        .put(&key, body.clone().into())
        .await
        .map_err(|err| *unavailable(err))?;
    Ok(())
}

/// Reads one version body.
async fn read_body(
    deps: &EngineDeps,
    org: &OrgName,
    store: &str,
    sha256: &str,
) -> Result<Bytes, Problem> {
    let (_, objects) = object_store(deps, org).await?;
    let key = memory::version_key(store, sha256);
    let result = objects
        .get(&ObjectPath::from(key.as_str()))
        .await
        .map_err(|_| {
            Problem::new(ProblemKind::Unavailable)
                .with_detail("the version body is not in the org bucket")
        })?;
    result.bytes().await.map_err(|err| *unavailable(err))
}

/// Deletes every object under a prefix, best effort.
async fn delete_prefix(objects: &Arc<object_store::aws::AmazonS3>, prefix: &str) {
    use futures::StreamExt;
    let mut listed = objects.list(Some(&ObjectPath::from(prefix)));
    while let Some(item) = listed.next().await {
        let Ok(meta) = item else { continue };
        if objects.delete(&meta.location).await.is_err() {
            tracing::warn!(key = %meta.location, "a memory object was not deleted");
        }
    }
}

/// The org's object store and bucket.
async fn object_store(
    deps: &EngineDeps,
    org: &OrgName,
) -> Result<(String, Arc<object_store::aws::AmazonS3>), Problem> {
    let bucket = org_bucket(deps, org).await?;
    let archive = deps.archive.as_ref().ok_or_else(no_storage)?;
    let store = archive
        .stores()
        .for_bucket(&bucket)
        .map_err(|err| *unavailable(err))?;
    Ok((bucket, store))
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
    drop(tx);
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

/// Signs a URL for one key inside an already-resolved org bucket (avoiding
/// per-document Postgres lookups).
async fn sign_in_bucket(
    deps: &EngineDeps,
    bucket: &str,
    key: &str,
    method: &str,
) -> Result<Url, Problem> {
    let archive = deps.archive.as_ref().ok_or_else(no_storage)?;
    daimyo_archive::SessionWorkspace::new(archive.stores().clone())
        .presign_key(bucket, key, PRESIGN_TTL, method.parse().expect("method"))
        .await
        .map_err(|err| *unavailable(err))
}

/// Signs a URL for one key of the org bucket.
async fn sign(deps: &EngineDeps, org: &OrgName, key: &str, method: &str) -> Result<Url, Problem> {
    let bucket = org_bucket(deps, org).await?;
    sign_in_bucket(deps, &bucket, key, method).await
}

/// Appends one memory audit row inside the caller's transaction.
async fn audit(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    principal: &Principal,
    org: &OrgName,
    action: &str,
    resource: &str,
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
            resource: resource.to_owned(),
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

/// The audit resource of a store or one of its documents, in the §15.2 form
/// `orgs/<org>/memory-stores/<store>[/<namespace>][/<path>]`.
fn audit_resource(org: &OrgName, store: &str, namespace: &str, path: Option<&str>) -> String {
    let mut resource = format!("orgs/{org}/memory-stores/{store}");
    if !namespace.is_empty() {
        resource.push('/');
        resource.push_str(namespace);
    }
    if let Some(path) = path {
        resource.push('/');
        resource.push_str(path);
    }
    resource
}

/// The namespace a request addresses (§11c.3). There is one per store
/// (SPEC-0004), so this is always the empty one.
///
/// Requests used to name a person with `user` to reach that person's
/// directory inside a store. A person's memory is a store of its own now, so
/// a request that still names one is refused and told where to look.
pub(crate) fn requested_namespace(user: Option<&str>) -> Result<String, Problem> {
    match user {
        None => Ok(String::new()),
        Some(_) => Err(invalid(
            "the user parameter was removed: a person's memory is a store of its own, \
             so name that store instead"
                .to_owned(),
        )),
    }
}

/// The owner a store is created with: the person a `sub` or a bare name
/// names, as `users/<person>/` files spell it (§11c.2).
fn owner_person(owner: &str) -> Result<String, Problem> {
    let person = owner.strip_prefix("user:").unwrap_or(owner);
    if person.is_empty() || person.len() > 256 || person.contains('/') || person.contains('%') {
        return Err(invalid(format!("{owner:?} is not a principal sub")));
    }
    Ok(person.to_owned())
}

/// The principal a workload acts for: the outermost link of its `act` chain,
/// or itself when it carries none (§7.3).
pub(crate) fn caller_sub(principal: &Principal) -> Option<String> {
    match principal {
        Principal::Workload { act, .. } => act
            .as_ref()
            .and_then(|actor| actor.chain().pop())
            .or_else(|| Some(principal.sub())),
        _ => Some(principal.sub()),
    }
}

/// The task and session a write is attributed to (§11c.3).
///
/// A task pod writes for its task. A session pod writes for its session and
/// for the turn that ran last, which is the turn that wrote them.
async fn attribution(
    deps: &EngineDeps,
    principal: &Principal,
) -> Result<(Option<String>, Option<String>), Problem> {
    let Some(workload) = principal.workload() else {
        return Ok((None, None));
    };
    match workload {
        daimyo_types::workload::Workload::Task(task) => Ok((Some(task.to_string()), None)),
        daimyo_types::workload::Workload::Session(session) => {
            let mut tx = deps
                .store
                .engine_tx()
                .await
                .map_err(|err| *unavailable(err))?;
            let turns = sessions::turns(&mut tx, session)
                .await
                .map_err(|err| *unavailable(err))?;
            let turn = turns.last().map(|row| row.id.clone());
            Ok((turn, Some(session.as_str().to_owned())))
        }
    }
}

/// The sha256 of a body, as the hex string the keys and rows carry.
pub(crate) fn sha256_hex(body: &[u8]) -> String {
    hex::encode(Sha256::digest(body))
}

/// Scans a namespace's documents for a folded listing.
async fn scan_documents(
    tx: &mut sqlx::Transaction<'_, sqlx::Postgres>,
    org: &OrgName,
    store: &str,
    namespace: &str,
    prefix: &str,
) -> Result<Vec<MemoryView>, Problem> {
    let mut out = Vec::new();
    let mut cursor: Option<String> = None;
    for _ in 0..FOLD_PAGES {
        let found = rows::list_documents(
            tx.as_mut(),
            org.as_str(),
            store,
            namespace,
            prefix,
            cursor.as_deref(),
            FOLD_SCAN,
        )
        .await
        .map_err(|err| *unavailable(err))?;
        let last = found.last().map(|row| row.path.clone());
        out.extend(found.into_iter().map(|row| view_of_document(&row)));
        match last {
            Some(last) if out.len() % FOLD_SCAN as usize == 0 => cursor = Some(last),
            _ => break,
        }
    }
    Ok(out)
}

/// Folds documents into the directories `depth` segments deep (§11c.3).
///
/// A folded entry is the directory's path with a trailing `/`, carries the
/// total size of the documents under it and the newest of their write times,
/// and has no hash: it is not a document.
fn fold(entries: Vec<MemoryView>, depth: u32) -> Vec<MemoryView> {
    let mut folded: Vec<MemoryView> = Vec::new();
    for entry in entries {
        let segments: Vec<&str> = entry.path.split('/').collect();
        if segments.len() as u32 <= depth {
            folded.push(entry);
            continue;
        }
        let path = format!("{}/", segments[..depth as usize].join("/"));
        match folded.iter_mut().find(|dir| dir.path == path) {
            Some(dir) => {
                dir.size_bytes = dir.size_bytes.saturating_add(entry.size_bytes);
                dir.updated_at = dir.updated_at.max(entry.updated_at);
                dir.created_at = dir.created_at.min(entry.created_at);
                dir.version = dir.version.max(entry.version);
            }
            None => folded.push(MemoryView {
                path,
                namespace: entry.namespace.clone(),
                dir: true,
                version: entry.version,
                sha256: None,
                size_bytes: entry.size_bytes,
                deleted: false,
                author: None,
                task_id: None,
                session_id: None,
                updated_at: entry.updated_at,
                created_at: entry.created_at,
            }),
        }
    }
    folded.sort_by(|a, b| a.path.cmp(&b.path));
    folded
}

/// Pages a folded listing by path.
fn page_folded(mut folded: Vec<MemoryView>, cursor: Option<&str>, limit: i64) -> Vec<MemoryView> {
    if let Some(cursor) = cursor {
        folded.retain(|entry| entry.path.as_str() > cursor);
    }
    folded.truncate(limit as usize + 1);
    folded
}

/// One document row as the API shows it.
fn view_of_document(row: &rows::DocumentRow) -> MemoryView {
    MemoryView {
        path: row.path.clone(),
        namespace: row.namespace.clone(),
        dir: false,
        version: row.current_version,
        sha256: row.sha256.clone(),
        size_bytes: row.size_bytes,
        deleted: row.deleted,
        author: Some(row.author.clone()),
        task_id: row.task_id.clone(),
        session_id: row.session_id.clone(),
        updated_at: row.updated_at,
        created_at: row.created_at,
    }
}

/// One version row as the API shows it.
fn view_of_version(row: &rows::VersionRow) -> MemoryView {
    MemoryView {
        path: row.path.clone(),
        namespace: row.namespace.clone(),
        dir: false,
        version: row.version,
        sha256: row.sha256.clone(),
        size_bytes: row.size_bytes,
        deleted: row.deleted,
        author: Some(row.author.clone()),
        task_id: row.task_id.clone(),
        session_id: row.session_id.clone(),
        updated_at: row.created_at,
        created_at: row.created_at,
    }
}

/// Encodes a version listing's cursor: the last row's time, path and version.
fn encode_version_cursor(row: &MemoryView) -> String {
    format!(
        "{}|{}|{}",
        row.updated_at.timestamp_micros(),
        row.path,
        row.version
    )
}

/// Decodes a version listing's cursor.
fn decode_version_cursor(cursor: Option<&str>) -> Result<Option<rows::VersionCursor>, Problem> {
    let Some(cursor) = cursor else {
        return Ok(None);
    };
    let mut parts = cursor.splitn(3, '|');
    let (micros, path, version) = (
        parts.next().and_then(|value| value.parse::<i64>().ok()),
        parts.next(),
        parts.next().and_then(|value| value.parse::<i64>().ok()),
    );
    match (micros, path, version) {
        (Some(micros), Some(path), Some(version)) => {
            let created_at = DateTime::from_timestamp_micros(micros)
                .ok_or_else(|| invalid(format!("cursor {cursor:?} does not name a time")))?;
            Ok(Some(rows::VersionCursor {
                created_at,
                path: path.to_owned(),
                version,
                namespace: String::new(),
            }))
        }
        _ => Err(invalid(format!(
            "cursor {cursor:?} is not a version cursor"
        ))),
    }
}

/// Parses a stored project name.
fn parse_project(project: &str) -> Result<ProjectName, Problem> {
    ProjectName::new(project.to_owned())
        .map_err(|err| *unavailable(format!("the store's project is unreadable: {err}")))
}

/// Storage is not configured.
fn no_storage() -> Problem {
    Problem::new(ProblemKind::Unavailable).with_detail("memory storage is not configured")
}

/// An invalid store name, path, version or body.
fn invalid(detail: String) -> Problem {
    Problem::new(ProblemKind::InvalidInput).with_detail(detail)
}

/// A refused action.
fn denied(detail: &str) -> Problem {
    Problem::new(ProblemKind::PolicyDenied).with_detail(detail.to_owned())
}

/// A missing document or version.
fn not_found(path: &str) -> Problem {
    Problem::new(ProblemKind::NotFound).with_detail(format!("memory {path:?} does not exist"))
}

/// A store or storage failure, logged and answered as unavailable.
fn unavailable(err: impl std::fmt::Display) -> Box<Problem> {
    tracing::warn!(error = %err, "memory request failed");
    Box::new(
        Problem::new(ProblemKind::Unavailable).with_detail("the request could not be completed"),
    )
}

/// What the split did, or would do, with one per-user namespace
/// (SPEC-0004 §4).
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SplitReport {
    /// The store the namespace was in.
    pub store: String,
    /// The person the namespace belonged to.
    pub person: String,
    /// The store it becomes: `<store>-<person>`, owned by the person.
    pub new_store: String,
    /// How many live documents it holds.
    pub documents: i64,
    /// How many objects were copied: live documents and version bodies.
    pub objects: usize,
    /// How many past sessions and tasks were recorded as having held it.
    pub workloads: u64,
    /// Whether the namespace was moved. False on a dry run and on an error.
    pub moved: bool,
    /// Why it was not moved, when it was asked to be.
    pub error: Option<String>,
}

/// Moves every per-user namespace of an org's stores into a store of its own
/// (SPEC-0004 §4): `users/<person>` of `<store>` becomes the store
/// `<store>-<person>`, owned by that person, with the same project, search
/// setting and upkeep. With `apply` false nothing is changed and the report
/// says what would be.
///
/// Per namespace: the objects are copied first (version bodies under the new
/// store's version prefix, and each live document from its current version's
/// body to the new store's live prefix); then, in
/// one transaction, the store row is written, the namespace's rows are moved,
/// and the past workloads of the agents that mounted the store per caller
/// are recorded as having held the new store. The old objects are left where
/// they are: nothing reads them, and they are the way back. A namespace whose
/// new name is not a valid store name, or is taken by a store that is not
/// this person's, is reported and left alone. Running it again moves only
/// what is left.
///
/// The caller must be allowed `project::delete` on the project of each store
/// it touches: by the baseline, an org admin.
pub async fn split_users(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    apply: bool,
    request_id: Option<&str>,
) -> Result<Vec<SplitReport>, Problem> {
    let found = {
        let mut tx = deps
            .store
            .engine_tx()
            .await
            .map_err(|err| *unavailable(err))?;
        rows::list_user_namespaces(&mut tx, org.as_str())
            .await
            .map_err(|err| *unavailable(err))?
    };
    let mut reports = Vec::with_capacity(found.len());
    for namespace in found {
        let person = namespace
            .namespace
            .strip_prefix("users/")
            .unwrap_or(&namespace.namespace)
            .to_owned();
        let new_store = format!("{}-{person}", namespace.store);
        let mut report = SplitReport {
            store: namespace.store.clone(),
            person: person.clone(),
            new_store: new_store.clone(),
            documents: namespace.documents,
            objects: 0,
            workloads: 0,
            moved: false,
            error: None,
        };
        let source = load_store(deps, org, &namespace.store).await?;
        let authorizer = deps.authz.authorizer(org).await?;
        let decision = authorizer
            .authorize(
                &deps.store,
                &AuthzRequest {
                    principal: principal.clone(),
                    action: Action::ProjectDelete,
                    resource: Resource::Project {
                        org: org.clone(),
                        project: parse_project(&source.project)?,
                    },
                    context: AuthzContext::default(),
                },
                request_id,
            )
            .await
            .map_err(|err| *unavailable(err))?;
        if !decision.allowed {
            return Err(denied(&format!(
                "splitting memory store {} is not permitted",
                source.name
            )));
        }
        match split_one(
            deps,
            principal,
            org,
            &source,
            &namespace.namespace,
            &person,
            &new_store,
            apply,
            request_id,
        )
        .await
        {
            Ok((objects, workloads)) => {
                report.objects = objects;
                report.workloads = workloads;
                report.moved = apply;
            }
            Err(error) => report.error = Some(error),
        }
        reports.push(report);
    }
    Ok(reports)
}

/// Splits one namespace ([`split_users`]): how many objects it copied and
/// how many past workloads it recorded, or why it was left alone.
#[allow(clippy::too_many_arguments)]
async fn split_one(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    source: &rows::StoreRow,
    namespace: &str,
    person: &str,
    new_store: &str,
    apply: bool,
    request_id: Option<&str>,
) -> Result<(usize, u64), String> {
    if person.is_empty() || person.contains('/') {
        return Err(format!("{namespace:?} names no one person"));
    }
    memory::validate_store(new_store)
        .map_err(|err| format!("{new_store:?} is not a store name: {err}"))?;
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| err.to_string())?;
    let existing = rows::get_store(&mut tx, org.as_str(), new_store)
        .await
        .map_err(|err| err.to_string())?;
    if let Some(existing) = &existing
        && (existing.owner != person || existing.project != source.project)
    {
        return Err(format!(
            "memory store {new_store} exists and is not {person}'s store of project {}",
            source.project
        ));
    }
    let (live, bodies) = rows::namespace_objects(&mut tx, org.as_str(), &source.name, namespace)
        .await
        .map_err(|err| err.to_string())?;
    drop(tx);
    let objects = live.len() + bodies.len();
    if !apply {
        return Ok((objects, 0));
    }
    // Objects first: a run that stops here has moved no row, and the next
    // run copies the same keys again.
    let (_, storage) = object_store(deps, org)
        .await
        .map_err(|err| format!("{err:?}"))?;
    for sha256 in &bodies {
        storage
            .copy(
                &ObjectPath::from(memory::version_key(&source.name, sha256)),
                &ObjectPath::from(memory::version_key(new_store, sha256)),
            )
            .await
            .map_err(|err| format!("copying version body {sha256} failed: {err}"))?;
    }
    // A live document is its current version's body: it is copied from
    // there, so the split does not depend on what the old live prefix holds.
    for (path, sha256) in &live {
        storage
            .copy(
                &ObjectPath::from(memory::version_key(&source.name, sha256)),
                &ObjectPath::from(memory::live_key(new_store, "", path)),
            )
            .await
            .map_err(|err| format!("copying document {path} failed: {err}"))?;
    }
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| err.to_string())?;
    if existing.is_none() {
        rows::insert_store(
            &mut tx,
            org.as_str(),
            &rows::NewStore {
                name: new_store.to_owned(),
                project: source.project.clone(),
                description: source.description.clone(),
                search: source.search,
                upkeep: source.upkeep.clone(),
                owner: person.to_owned(),
                created_by: principal.sub(),
            },
        )
        .await
        .map_err(|err| err.to_string())?;
    }
    rows::move_namespace(&mut tx, org.as_str(), &source.name, namespace, new_store)
        .await
        .map_err(|err| err.to_string())?;
    let owners = vec![format!("user:{person}"), person.to_owned()];
    let agents = rows::per_user_agents(&mut tx, org.as_str(), &source.name)
        .await
        .map_err(|err| err.to_string())?;
    let mut workloads = 0;
    for (agent, write) in agents {
        workloads += rows::backfill_attachments(
            &mut tx,
            org.as_str(),
            &agent,
            &owners,
            new_store,
            if write { "write" } else { "read" },
        )
        .await
        .map_err(|err| err.to_string())?;
    }
    audit(
        &mut tx,
        principal,
        org,
        "memory::write",
        &audit_resource(org, new_store, "", None),
        request_id,
        json!({"op": "split-users", "from": source.name, "namespace": namespace, "objects": objects, "workloads": workloads}),
    )
    .await
    .map_err(|err| format!("{err:?}"))?;
    tx.commit().await.map_err(|err| err.to_string())?;
    Ok((objects, workloads))
}

/// The memory mounts of a revision, for the supervisor and the sessions.
pub fn mounts_of(compiled: &CompiledRevision) -> &[MemoryMount] {
    &compiled.memory
}

/// The `DAIMYO_MEMORY` value of a launch, when it has mounts.
pub fn pod_mounts_json(mounts: &[PodMount]) -> Option<String> {
    memory::pod_mounts_json(mounts)
}

#[cfg(test)]
mod sync_result_tests {
    use super::sync_result;

    #[test]
    fn a_result_line_carries_versions_and_failed_mounts() {
        let line = br#"{"mounts":1,"uploaded":0,"deleted":0,"versions":0,"unchanged":0,"refused":0,"failed":1}"#;
        assert_eq!(sync_result(line), Some((0, 1)));
    }

    #[test]
    fn a_line_from_before_the_failed_count_reads_as_no_failure() {
        let line =
            br#"{"mounts":1,"uploaded":2,"deleted":0,"versions":2,"unchanged":0,"refused":0}"#;
        assert_eq!(sync_result(line), Some((2, 0)));
    }

    #[test]
    fn stdout_without_a_result_line_reads_as_none() {
        assert_eq!(sync_result(b"warning: nothing\n"), None);
    }
}

#[cfg(test)]
mod search_tests {
    use super::*;

    fn text_hit(path: &str, chunk: i32) -> rows::LexicalHit {
        rows::LexicalHit {
            path: path.to_owned(),
            chunk,
            version: 1,
            rank: 1.0,
            snippet: format!("<b>{path}</b> {chunk}"),
            content: format!("{path} {chunk}"),
        }
    }

    fn vector_hit(path: &str, chunk: i32, version: i64) -> rows::VectorHit {
        rows::VectorHit {
            path: path.to_owned(),
            chunk,
            version,
            score: 0.5,
            snippet: format!("{path} {chunk} from its start"),
            content: format!("{path} {chunk}"),
        }
    }

    /// A long document that fills a pass with middling chunks does not
    /// outrank the short one whose single chunk both passes put first.
    #[test]
    fn a_document_stands_where_its_best_chunk_stands() {
        let lexical = vec![
            text_hit("short.md", 0),
            text_hit("long.md", 1),
            text_hit("long.md", 2),
            text_hit("long.md", 3),
        ];
        let vector = vec![
            vector_hit("short.md", 0, 1),
            vector_hit("long.md", 4, 1),
            vector_hit("long.md", 5, 1),
            vector_hit("long.md", 6, 1),
        ];
        let hits = documents(fuse(lexical, vector), 10);
        let paths: Vec<&str> = hits.iter().map(|hit| hit.path.as_str()).collect();
        assert_eq!(paths, ["short.md", "long.md"]);
        assert_eq!(hits[0].matched, Matched::Both);
        // The snippet is the full-text pass's, which highlights the words.
        assert_eq!(hits[0].snippet, "<b>short.md</b> 0");
        // No chunk of the long document was found by both passes, but the
        // document was found by each.
        assert_eq!(hits[1].matched, Matched::Both);
        assert_eq!(hits[1].snippet, "<b>long.md</b> 1");
    }

    /// A document only the vector pass found says so, shows the start of its
    /// best chunk and carries the newest version any of its chunks covers.
    #[test]
    fn a_document_the_text_pass_missed_is_a_vector_hit() {
        let hits = documents(
            fuse(
                vec![text_hit("a.md", 0)],
                vec![vector_hit("b.md", 2, 3), vector_hit("b.md", 0, 4)],
            ),
            1,
        );
        assert_eq!(hits.len(), 1, "the limit counts documents");
        let hits = documents(
            fuse(
                Vec::new(),
                vec![vector_hit("b.md", 2, 3), vector_hit("b.md", 0, 4)],
            ),
            5,
        );
        assert_eq!(hits.len(), 1);
        assert_eq!(hits[0].matched, Matched::Vector);
        assert_eq!(hits[0].snippet, "b.md 2 from its start");
        assert_eq!(hits[0].version, 4);
    }

    #[test]
    fn frontmatter_and_effective_origin_protect_user_documents() {
        let org = OrgName::new("acme").unwrap();
        let user = Principal::User {
            org: org.clone(),
            id: "ada".to_owned(),
            groups: Vec::new(),
        };
        let service = Principal::Service {
            org,
            id: "service:memory-upkeep".to_owned(),
        };

        assert_eq!(
            frontmatter_origin(b"---\ndescription: Rules\norigin: user\n---\n# Body\n"),
            Some("user")
        );
        assert_eq!(
            frontmatter_origin(b"---\norigin: \"USER\"\n---\nBody"),
            Some("user")
        );
        assert_eq!(
            frontmatter_origin(b"---\norigin: derived\n---\nBody"),
            Some("derived")
        );
        assert_eq!(
            frontmatter_origin(b"# No frontmatter\norigin: user\n"),
            None
        );

        // Direct user write -> user; dream write -> derived unless frontmatter says user.
        assert_eq!(effective_origin(&user, b"# My notes\n", false), "user");
        assert_eq!(
            effective_origin(&user, b"# Derived index\n", true),
            "derived"
        );
        assert_eq!(
            effective_origin(&service, b"---\norigin: user\n---\n# Keep\n", true),
            "user"
        );
        assert_eq!(effective_origin(&service, b"# Derived\n", false), "derived");
    }
}
