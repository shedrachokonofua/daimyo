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
    authorize_dataset(deps, principal, org, name, Action::DatasetWrite).await?;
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
            other => unavailable(other),
        })?;

    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    crate::audit::append_in(
        &mut tx,
        &crate::audit::AuditRecord {
            org: org.clone(),
            principal: principal.sub(),
            act: crate::admission::principal_act(principal),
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
    authorize_dataset(deps, principal, org, name, Action::DatasetRead).await?;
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
            other => unavailable(other),
        })
}

/// Authorizes a dataset read or write through Cedar on the dataset.
async fn authorize_dataset(
    deps: &EngineDeps,
    principal: &Principal,
    org: &OrgName,
    name: &str,
    action: Action,
) -> Result<(), Problem> {
    let authorizer = deps.authz.authorizer(principal.org()).await?;
    let decision = authorizer.authorize(&AuthzRequest {
        principal: principal.clone(),
        action,
        resource: Resource::Dataset {
            org: org.clone(),
            name: name.to_owned(),
        },
        context: daimyo_authz::AuthzContext::default(),
    });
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
