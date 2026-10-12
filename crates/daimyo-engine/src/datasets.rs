//! Org datasets: authorized uploads, reads and audit (§15.3).
//!
//! A dataset is a JSON Lines file in the org bucket under `datasets/{name}`.
//! `PUT /v1/orgs/{org}/datasets/{name}` requires `dataset::write` on the
//! dataset (tasks may never write); `GET` requires `dataset::read` (users,
//! services and tasks of the org may read). Every write appends an audit row
//! in its own transaction after the bytes land. Datasets are not task-scoped,
//! so no events are emitted (§12.2 defines no subject for them).

use bytes::Bytes;
use daimyo_authz::{Action, AuthzRequest, Resource};
use daimyo_types::ids::OrgName;
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use futures::Stream;
use serde_json::json;

use crate::deps::EngineDeps;

/// What a successful dataset write stored.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DatasetWritten {
    /// Dataset name in the org bucket.
    pub name: String,
    /// Bytes stored.
    pub size: u64,
}

/// Authorizes and stores one dataset, auditing the write.
///
/// The body streams straight into the org bucket; the audit row commits in
/// its own transaction after the bytes land, so a failed commit leaves an
/// orphan object, never a missing audit row.
pub async fn write_dataset<S>(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    name: &str,
    body: S,
    request_id: Option<&str>,
) -> Result<DatasetWritten, Problem>
where
    S: Stream<Item = std::io::Result<Bytes>> + Send,
{
    authorize_dataset(deps, principal, org, name, Action::DatasetWrite, request_id).await?;
    let archive = deps.archive.as_ref().ok_or_else(|| {
        Problem::new(ProblemKind::Unavailable).with_detail("dataset storage is not configured")
    })?;
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let bucket = org_bucket(&mut tx, org.as_str()).await?;
    drop(tx);

    let size = archive
        .put_dataset(&bucket, name, body)
        .await
        .map_err(|err| match err {
            daimyo_archive::ArchiveError::InvalidName { .. } => {
                Problem::new(ProblemKind::InvalidInput)
                    .with_detail(format!("dataset name {name:?} is invalid"))
            }
            daimyo_archive::ArchiveError::TooLarge => Problem::new(ProblemKind::InvalidInput)
                .with_detail("dataset exceeds the 1 GiB limit"),
            daimyo_archive::ArchiveError::InvalidJsonLines { line, detail } => {
                Problem::new(ProblemKind::InvalidInput)
                    .with_detail(format!(
                        "dataset is not JSON Lines: line {line} is not valid JSON ({detail})"
                    ))
                    .with_extra("line", json!(line))
            }
            other => unavailable(other),
        })?;

    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    crate::audit::append_in(
        &mut tx,
        &crate::audit::AuditRecord {
            org: org.clone(),
            principal: principal.sub(),
            act: daimyo_authz::act_chain(principal),
            action: "dataset::write".to_owned(),
            resource: format!("datasets/{name}"),
            decision: crate::audit::Decision::Allow,
            policy_ids: Vec::new(),
            request_id: request_id.map(str::to_owned),
            detail: json!({"org": org.as_str(), "name": name, "size": size}),
        },
    )
    .await
    .map_err(unavailable)?;
    tx.commit().await.map_err(unavailable)?;
    Ok(DatasetWritten {
        name: name.to_owned(),
        size,
    })
}

/// Authorizes and streams one dataset back.
pub async fn read_dataset(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    name: &str,
) -> Result<futures::stream::BoxStream<'static, object_store::Result<Bytes>>, Problem> {
    daimyo_archive::validate_name(name).map_err(|_| invalid_name(name))?;
    authorize_dataset(deps, principal, org, name, Action::DatasetRead, None).await?;
    let archive = deps.archive.as_ref().ok_or_else(|| {
        Problem::new(ProblemKind::Unavailable).with_detail("dataset storage is not configured")
    })?;
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let bucket = org_bucket(&mut tx, org.as_str()).await?;
    archive
        .get_dataset(&bucket, name)
        .await
        .map_err(|err| match err {
            daimyo_archive::ArchiveError::Store(object_store::Error::NotFound { .. }) => {
                Problem::new(ProblemKind::NotFound)
                    .with_detail(format!("dataset {name:?} of org {org} does not exist"))
            }
            daimyo_archive::ArchiveError::InvalidName { .. } => invalid_name(name),
            other => unavailable(other),
        })
}

/// One dataset a list returns.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DatasetEntry {
    /// Dataset name.
    pub name: String,
    /// Bytes stored.
    pub size: u64,
    /// When the dataset was last written.
    pub updated: chrono::DateTime<chrono::Utc>,
}

/// Default page size of a dataset list.
const DEFAULT_LIST_LIMIT: usize = 100;
/// Largest page size of a dataset list.
const MAX_LIST_LIMIT: usize = 1000;

/// Lists the org's datasets the principal may read (`dataset::read` per
/// dataset, each decision audited), by name after `cursor`, at most `limit`
/// per page. Returns the page and the cursor of the next one.
pub async fn list_datasets(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    limit: Option<u32>,
    cursor: Option<&str>,
) -> Result<(Vec<DatasetEntry>, Option<String>), Problem> {
    let archive = deps.archive.as_ref().ok_or_else(|| {
        Problem::new(ProblemKind::Unavailable).with_detail("dataset storage is not configured")
    })?;
    let limit = limit
        .map_or(DEFAULT_LIST_LIMIT, |limit| limit as usize)
        .clamp(1, MAX_LIST_LIMIT);
    let authorizer = deps.authz.authorizer(principal.org()).await?;
    // A principal of another org is refused before any row is read (§7.4 rule 1).
    daimyo_authz::admit_list(
        &authorizer,
        &deps.store,
        principal,
        Action::DatasetRead,
        org,
    )
    .await?;
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let bucket = org_bucket(&mut tx, org.as_str()).await?;
    drop(tx);
    let listed = archive.list_datasets(&bucket).await.map_err(unavailable)?;
    let mut page: Vec<DatasetEntry> = Vec::new();
    let mut withheld = 0;
    for meta in listed
        .into_iter()
        .filter(|meta| cursor.is_none_or(|cursor| meta.name.as_str() > cursor))
    {
        if page.len() > limit {
            break;
        }
        let decision = authorizer.evaluate(&AuthzRequest {
            principal: principal.clone(),
            action: Action::DatasetRead,
            resource: Resource::Dataset {
                org: org.clone(),
                name: meta.name.clone(),
            },
            context: daimyo_authz::AuthzContext::default(),
        });
        if decision.allowed {
            page.push(DatasetEntry {
                name: meta.name,
                size: meta.size,
                updated: meta.updated,
            });
        } else {
            withheld += 1;
        }
    }
    let next = if page.len() > limit {
        page.truncate(limit);
        page.last().map(|entry| entry.name.clone())
    } else {
        None
    };
    daimyo_authz::audit_list(
        &deps.store,
        principal,
        &daimyo_authz::ListDecision {
            action: Action::DatasetRead,
            collection: &format!("orgs/{org}/datasets"),
            shown: page.len(),
            withheld,
        },
        None,
    )
    .await
    .map_err(unavailable)?;
    Ok((page, next))
}

/// The problem for a dataset name outside `^[A-Za-z0-9._-]{1,128}$`.
fn invalid_name(name: &str) -> Problem {
    Problem::new(ProblemKind::InvalidInput).with_detail(format!("dataset name {name:?} is invalid"))
}

/// Authorizes, and audits, a dataset read or write through Cedar on the dataset.
async fn authorize_dataset(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    name: &str,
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
                resource: Resource::Dataset {
                    org: org.clone(),
                    name: name.to_owned(),
                },
                context: daimyo_authz::AuthzContext::default(),
            },
            request_id,
        )
        .await
        .map_err(unavailable)?;
    if decision.allowed {
        Ok(())
    } else {
        Err(Problem::new(ProblemKind::PolicyDenied)
            .with_detail("the request is not permitted")
            .with_extra("policies", json!(decision.policy_ids)))
    }
}

/// The org's archive bucket from its mirrored spec.
async fn org_bucket(
    conn: &mut sqlx::postgres::PgConnection,
    org_id: &str,
) -> Result<String, Problem> {
    let row = daimyo_store::orgs::get(conn, org_id)
        .await
        .map_err(unavailable)?;
    let row = row.ok_or_else(|| {
        Problem::new(ProblemKind::NotFound).with_detail(format!("organization {org_id} not found"))
    })?;
    row.spec
        .get("storage")
        .and_then(|storage| storage.get("bucket"))
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned)
        .ok_or_else(|| {
            Problem::new(ProblemKind::Unavailable)
                .with_detail(format!("organization {org_id} has no storage bucket"))
        })
}

fn unavailable(err: impl std::fmt::Display) -> Problem {
    tracing::warn!(error = %err, "store error during dataset request");
    Problem::new(ProblemKind::Unavailable).with_detail("the request could not be completed")
}
