//! Run artifacts: authorized writes, reads and audit (§13.4, §15.1).
//!
//! A `PUT /v1/runs/{id}/artifacts/{name}` is allowed for the run itself or
//! for users with `run::read` on the run (or an owner rule per §7.4, which
//! the baseline encodes as `run::read`); every write appends a
//! `daimyo.run.artifact.v1` event and an audit row in the same transaction.
//! Reads require `artifact::read` on the artifact.

use bytes::Bytes;
use daimyo_authz::{Action, AuthzRequest, Resource};
use daimyo_types::ids::RunId;
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use futures::Stream;
use serde_json::json;

use crate::deps::EngineDeps;
use crate::events::RunEvents;

/// What a successful artifact write stored.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArtifactWritten {
    /// Object key in the org bucket.
    pub key: String,
    /// Bytes stored.
    pub size: u64,
}

/// Authorizes and stores one artifact, emitting its event and audit row.
///
/// The body streams straight into the org bucket; the run row, the
/// `daimyo.run.artifact.v1` event and the audit row commit in one database
/// transaction, so a failed write leaves no event behind.
pub async fn write_artifact<S>(
    deps: &EngineDeps,
    principal: &Principal,
    run: &RunId,
    name: &str,
    body: S,
    request_id: Option<&str>,
) -> Result<ArtifactWritten, Problem>
where
    S: Stream<Item = std::io::Result<Bytes>> + Send,
{
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let row = crate::admission::load_row(&mut tx, run).await?;
    let view = authorize_artifact_write(deps, principal, &row, name).await?;
    let archive = deps.archive.as_ref().ok_or_else(|| {
        Problem::new(ProblemKind::Unavailable).with_detail("artifact storage is not configured")
    })?;
    let bucket = org_bucket(&mut tx, &row.org_id).await?;
    let key = daimyo_archive::RunKey {
        project: view.project.clone(),
        agent: view.agent.clone(),
        run: run.clone(),
        created_at: view.created_at,
    };
    drop(tx);

    let stored = archive
        .put_artifact(
            &bucket,
            &key,
            name,
            body,
            daimyo_archive::MAX_ARTIFACT_BYTES,
        )
        .await
        .map_err(|err| match err {
            daimyo_archive::ArchiveError::InvalidName { .. } => {
                Problem::new(ProblemKind::InvalidInput)
                    .with_detail(format!("artifact name {name:?} is invalid"))
            }
            daimyo_archive::ArchiveError::TooLarge => Problem::new(ProblemKind::InvalidInput)
                .with_detail("artifact exceeds the 1 GiB limit"),
            other => unavailable(other),
        })?;

    // The event and the audit row join one transaction after the bytes land:
    // a failed commit leaves an orphan object, never a missing event.
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let events = RunEvents::new(&view.org, &view.project, &view.agent, run);
    daimyo_store::run_events::append_progress(
        &mut tx,
        run,
        events.artifact(name, stored.size),
        &events.event_subject(),
    )
    .await
    .map_err(unavailable)?;
    crate::audit::append_in(
        &mut tx,
        &crate::audit::AuditRecord {
            org: view.org.clone(),
            principal: principal.sub(),
            act: crate::admission::principal_act(principal),
            action: "artifact::write".to_owned(),
            resource: format!("agents/{}/runs/{run}/artifacts/{name}", view.agent.as_str()),
            decision: crate::audit::Decision::Allow,
            policy_ids: Vec::new(),
            request_id: request_id.map(str::to_owned),
            detail: json!({"run": run.to_string(), "name": name, "size": stored.size}),
        },
    )
    .await
    .map_err(unavailable)?;
    tx.commit().await.map_err(unavailable)?;
    Ok(ArtifactWritten {
        key: stored.key,
        size: stored.size,
    })
}

/// Authorizes and streams one artifact back.
pub async fn read_artifact(
    deps: &EngineDeps,
    principal: &Principal,
    run: &RunId,
    name: &str,
) -> Result<futures::stream::BoxStream<'static, object_store::Result<Bytes>>, Problem> {
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let row = crate::admission::load_row(&mut tx, run).await?;
    let view = authorize_artifact_read(deps, principal, &row, name).await?;
    let archive = deps.archive.as_ref().ok_or_else(|| {
        Problem::new(ProblemKind::Unavailable).with_detail("artifact storage is not configured")
    })?;
    let bucket = org_bucket(&mut tx, &row.org_id).await?;
    let key = daimyo_archive::RunKey {
        project: view.project.clone(),
        agent: view.agent.clone(),
        run: run.clone(),
        created_at: view.created_at,
    };
    archive
        .get_artifact(&bucket, &key, name)
        .await
        .map_err(|err| match err {
            daimyo_archive::ArchiveError::Store(object_store::Error::NotFound { .. }) => {
                Problem::new(ProblemKind::NotFound)
                    .with_detail(format!("artifact {name:?} of run {run} does not exist"))
            }
            other => unavailable(other),
        })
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

/// Authorizes an artifact write: the run itself, or `run::read` on the run.
async fn authorize_artifact_write(
    deps: &EngineDeps,
    principal: &Principal,
    row: &daimyo_store::runs::RunRow,
    name: &str,
) -> Result<crate::RunView, Problem> {
    let view = crate::RunView::from_row(row).map_err(|err| {
        Problem::new(ProblemKind::Unavailable)
            .with_detail(format!("stored run could not be read: {err}"))
    })?;
    // The run itself always writes its own artifacts (§7.4 rule 2).
    if principal.run_id().is_some_and(|id| id == &view.id) {
        return Ok(view);
    }
    // Users with `run::read`/owner rule per §7.4 write through the same check
    // the reads use; Cedar decides.
    let authorizer = deps.authz.authorizer(principal.org()).await?;
    let decision = authorizer.authorize(&AuthzRequest {
        principal: principal.clone(),
        action: Action::ArtifactWrite,
        resource: Resource::Artifact {
            org: view.org.clone(),
            id: name.to_owned(),
            run: view.id.clone(),
        },
        context: daimyo_authz::AuthzContext::default(),
    });
    if decision.allowed {
        return Ok(view);
    }
    // Fall back to `run::read`: owners read their runs, so they may attach
    // artifacts to them.
    let decision = authorizer.authorize(&AuthzRequest {
        principal: principal.clone(),
        action: Action::RunRead,
        resource: Resource::Run {
            org: view.org.clone(),
            project: view.project.clone(),
            agent: view.agent.clone(),
            run: view.id.clone(),
            owner: row.principal.clone(),
        },
        context: daimyo_authz::AuthzContext::default(),
    });
    if decision.allowed {
        Ok(view)
    } else {
        Err(Problem::new(ProblemKind::PolicyDenied)
            .with_detail("the request is not permitted")
            .with_extra("policies", json!(decision.policy_ids)))
    }
}

/// Authorizes an artifact read through `artifact::read` on the artifact.
async fn authorize_artifact_read(
    deps: &EngineDeps,
    principal: &Principal,
    row: &daimyo_store::runs::RunRow,
    name: &str,
) -> Result<crate::RunView, Problem> {
    let view = crate::RunView::from_row(row).map_err(|err| {
        Problem::new(ProblemKind::Unavailable)
            .with_detail(format!("stored run could not be read: {err}"))
    })?;
    if principal.run_id().is_some_and(|id| id == &view.id) {
        return Ok(view);
    }
    let authorizer = deps.authz.authorizer(principal.org()).await?;
    let decision = authorizer.authorize(&AuthzRequest {
        principal: principal.clone(),
        action: Action::ArtifactRead,
        resource: Resource::Artifact {
            org: view.org.clone(),
            id: name.to_owned(),
            run: view.id.clone(),
        },
        context: daimyo_authz::AuthzContext::default(),
    });
    if decision.allowed {
        Ok(view)
    } else {
        Err(Problem::new(ProblemKind::PolicyDenied)
            .with_detail("the request is not permitted")
            .with_extra("policies", json!(decision.policy_ids)))
    }
}

fn unavailable(err: impl std::fmt::Display) -> Problem {
    tracing::warn!(error = %err, "store error during artifact request");
    Problem::new(ProblemKind::Unavailable).with_detail("the request could not be completed")
}
