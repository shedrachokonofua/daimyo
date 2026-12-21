//! Task artifacts: authorized writes, reads and audit (§13.4, §15.1).
//!
//! A `PUT /v1/tasks/{id}/artifacts/{name}` is allowed for the task itself or
//! for users with `task::read` on the task (or an owner rule per §7.4, which
//! the baseline encodes as `task::read`); every write appends a
//! `daimyo.task.artifact.v1` event and an audit row in the same transaction.
//! Reads require `artifact::read` on the artifact.
//!
//! Artifacts are written while the task runs. The archive (§15.1) is written
//! once, on the terminal state, from the task's events, so a write to a task
//! that has ended is refused with `409 conflict`: accepting it would add an
//! event and an object the archive never records.

use bytes::Bytes;
use daimyo_authz::{Action, AuthzRequest, Resource};
use daimyo_types::ids::TaskId;
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use futures::Stream;
use serde_json::json;

use crate::deps::EngineDeps;
use crate::events::TaskEvents;

/// What a successful artifact write stored.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct ArtifactWritten {
    /// Immutable verified upload handle bound to org, producer, task, assignment, and version.
    pub handle: String,
    /// Lowercase 64-char hex SHA-256 computed on the stored bytes.
    pub sha256: String,
    /// Object key in the org bucket.
    pub key: String,
    /// Bytes stored.
    pub size: u64,
}

/// Authorizes and stores one artifact, emitting its event and audit row.
///
/// The body streams straight into the org bucket; the task row, the
/// `daimyo.task.artifact.v1` event and the audit row commit in one database
/// transaction, so a failed write leaves no event behind. A task in a
/// terminal state takes no artifacts: the request is refused before the
/// upload, and an upload that finishes after the task ended is deleted again.
pub async fn write_artifact<S>(
    deps: &EngineDeps,
    principal: &Principal,
    task: &TaskId,
    name: &str,
    body: S,
    request_id: Option<&str>,
) -> Result<ArtifactWritten, Problem>
where
    S: Stream<Item = std::io::Result<Bytes>> + Send,
{
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let row = crate::admission::load_row(&mut tx, task).await?;
    let (view, own_turn) =
        authorize_artifact_write(deps, &mut tx, principal, &row, name, request_id).await?;
    if !own_turn {
        authorize_turn_artifact(deps, &mut tx, principal, &row, &view, Action::SessionUse).await?;
    }
    if row.state.is_terminal() {
        return Err(ended(task, row.state));
    }
    let archive = deps.archive.as_ref().ok_or_else(|| {
        Problem::new(ProblemKind::Unavailable).with_detail("artifact storage is not configured")
    })?;
    let bucket = org_bucket(&mut tx, &row.org_id).await?;
    let key = daimyo_archive::TaskKey {
        project: view.project.clone(),
        agent: view.agent.clone(),
        task: task.clone(),
        created_at: view.created_at,
    };
    drop(tx);

    let handle = format!("fh_{}", ulid::Ulid::generate());
    let stored = archive
        .put_artifact_versioned(
            &bucket,
            &key,
            name,
            &handle,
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
    // a failed commit leaves an orphan object, never a missing event. The
    // task row stays locked until the commit, so the task cannot end between
    // this check and the event; one that ended during the upload loses the
    // object again.
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let current = daimyo_store::tasks::get_for_update(&mut tx, task)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound).with_detail(format!("task {task} not found"))
        })?;
    if current.state.is_terminal() {
        drop(tx);
        if let Err(err) = archive.delete_artifact(&bucket, &key, name).await {
            tracing::warn!(%task, name, error = %err, "deleting a late artifact failed");
        }
        if let Err(err) = archive.delete_key(&bucket, &stored.version_key).await {
            tracing::warn!(%task, name, error = %err, "deleting a late artifact version failed");
        }
        return Err(ended(task, current.state));
    }
    let assignment_id = daimyo_store::budgets::get_task_accounting(&mut tx, task)
        .await
        .map_err(unavailable)?
        .and_then(|acct| acct.assignment_id);
    let task_id_str = task.to_string();
    let producer_sub = principal.sub();
    daimyo_store::file_sets::insert_upload_handle(
        &mut tx,
        &daimyo_store::file_sets::NewUploadHandle {
            handle: &handle,
            org_id: view.org.as_str(),
            source_kind: "task_artifact",
            producer: &producer_sub,
            task_id: Some(&task_id_str),
            assignment_id: assignment_id.as_deref(),
            source_key: &stored.key,
            artifact_name: Some(name),
            project: Some(view.project.as_str()),
            content_type: None,
            version_key: &stored.version_key,
            size_bytes: stored.size as i64,
            sha256: &stored.sha256,
        },
    )
    .await
    .map_err(unavailable)?;
    let events = TaskEvents::new(&view.org, &view.project, &view.agent, task);
    daimyo_store::task_events::append_progress(
        &mut tx,
        task,
        events.artifact(name, stored.size),
        &events.event_subject(),
    )
    .await
    .map_err(unavailable)?;
    crate::audit::append_in(
        &mut tx,
        &crate::audit::AuditRecord {
            org: view.org.clone(),
            principal: producer_sub,
            act: daimyo_authz::act_chain(principal),
            action: "artifact::write".to_owned(),
            resource: format!(
                "agents/{}/tasks/{task}/artifacts/{name}",
                view.agent.as_str()
            ),
            decision: crate::audit::Decision::Allow,
            policy_ids: Vec::new(),
            request_id: request_id.map(str::to_owned),
            detail: json!({
                "task": task.to_string(),
                "name": name,
                "size": stored.size,
                "sha256": stored.sha256,
                "handle": handle,
            }),
        },
    )
    .await
    .map_err(unavailable)?;
    tx.commit().await.map_err(unavailable)?;
    Ok(ArtifactWritten {
        handle,
        sha256: stored.sha256,
        key: stored.key,
        size: stored.size,
    })
}

/// Best-effort archival of an inline JSON artifact emitted on the A2A stream
/// (for example `capabilities_snapshot`). Returns the API artifact URI when
/// stored in the org bucket, or `None` when artifact storage is unconfigured
/// or unavailable so the stream relay never fails.
pub(crate) async fn persist_inline_artifact(
    deps: &EngineDeps,
    row: &daimyo_store::tasks::TaskRow,
    task: &TaskId,
    name: &str,
    payload: &serde_json::Value,
) -> Option<String> {
    let archive = deps.archive.as_ref()?;
    let filename = if name.contains('.') {
        name.to_owned()
    } else {
        format!("{name}.json")
    };
    if daimyo_archive::validate_name(&filename).is_err() {
        return None;
    }
    let bucket = match crate::journal::org_bucket(deps, &row.org_id).await {
        Ok(Some(bucket)) => bucket,
        Ok(None) => return None,
        Err(err) => {
            tracing::warn!(%task, name = %filename, error = %err, "inline artifact org bucket lookup failed");
            return None;
        }
    };
    let bytes = match serde_json::to_vec(payload) {
        Ok(bytes) => bytes,
        Err(err) => {
            tracing::warn!(%task, name = %filename, error = %err, "inline artifact serialization failed");
            return None;
        }
    };
    let project = daimyo_types::ids::ProjectName::new(&row.project).ok()?;
    let agent = daimyo_types::ids::AgentName::new(&row.agent).ok()?;
    let key = daimyo_archive::TaskKey {
        project,
        agent,
        task: task.clone(),
        created_at: row.created_at,
    };
    let stream = futures::stream::once(async move { Ok(Bytes::from(bytes)) });
    match archive
        .put_artifact(
            &bucket,
            &key,
            &filename,
            stream,
            daimyo_archive::MAX_ARTIFACT_BYTES,
        )
        .await
    {
        Ok(_) => Some(format!("/v1/tasks/{task}/artifacts/{filename}")),
        Err(err) => {
            tracing::warn!(%task, name = %filename, error = %err, "persisting inline artifact failed");
            None
        }
    }
}

/// Authorizes and streams one artifact back.
pub async fn read_artifact(
    deps: &EngineDeps,
    principal: &Principal,
    task: &TaskId,
    name: &str,
) -> Result<futures::stream::BoxStream<'static, object_store::Result<Bytes>>, Problem> {
    daimyo_archive::validate_name(name).map_err(|_| {
        Problem::new(ProblemKind::InvalidInput)
            .with_detail(format!("artifact name {name:?} is invalid"))
    })?;
    let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
    let row = crate::admission::load_row(&mut tx, task).await?;
    let (view, own_turn) = authorize_artifact_read(deps, &mut tx, principal, &row, name).await?;
    if !own_turn {
        authorize_turn_artifact(deps, &mut tx, principal, &row, &view, Action::SessionRead).await?;
    }
    let archive = deps.archive.as_ref().ok_or_else(|| {
        Problem::new(ProblemKind::Unavailable).with_detail("artifact storage is not configured")
    })?;
    let bucket = org_bucket(&mut tx, &row.org_id).await?;
    drop(tx);
    let key = daimyo_archive::TaskKey {
        project: view.project.clone(),
        agent: view.agent.clone(),
        task: task.clone(),
        created_at: view.created_at,
    };
    archive
        .get_artifact(&bucket, &key, name)
        .await
        .map_err(|err| match err {
            daimyo_archive::ArchiveError::Store(object_store::Error::NotFound { .. }) => {
                Problem::new(ProblemKind::NotFound)
                    .with_detail(format!("artifact {name:?} of task {task} does not exist"))
            }
            daimyo_archive::ArchiveError::InvalidName { .. } => {
                Problem::new(ProblemKind::InvalidInput)
                    .with_detail(format!("artifact name {name:?} is invalid"))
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

/// Whether `principal` is the task the artifact belongs to.
///
/// Only a task workload compares directly with the artifact's task id. A
/// session workload must additionally match its server-resolved active running
/// turn via [`is_own_workload_turn`].
fn is_own_task(principal: &Principal, task: &daimyo_types::ids::TaskId) -> bool {
    principal.workload().and_then(|workload| workload.task()) == Some(task)
}

/// Whether `principal` is either the one-shot task itself or the session
/// currently executing `task` as its active running turn.
///
/// Never trusts client input: for a session workload, the active turn is
/// resolved server-side through [`crate::admission::workload_parent`], which
/// verifies org, project, agent, and non-terminal `running` state. Ended
/// turns, other sessions' turns, and unrelated tasks all return `false`.
async fn is_own_workload_turn(
    conn: &mut sqlx::postgres::PgConnection,
    principal: &Principal,
    row: &daimyo_store::tasks::TaskRow,
    task: &daimyo_types::ids::TaskId,
) -> bool {
    if is_own_task(principal, task) {
        return true;
    }
    let Some(session) = principal.workload().and_then(|workload| workload.session()) else {
        return false;
    };
    if row.session_id.as_deref() != Some(session.as_str()) {
        return false;
    }
    matches!(
        crate::admission::workload_parent(conn, principal).await,
        Ok(Some(active)) if active == *task
    )
}

/// A session turn's artifacts belong to the session's transcript (§11a.5):
/// anyone but the active turn itself also needs `action` on the turn's session.
async fn authorize_turn_artifact(
    deps: &EngineDeps,
    conn: &mut sqlx::postgres::PgConnection,
    principal: &Principal,
    row: &daimyo_store::tasks::TaskRow,
    view: &crate::TaskView,
    action: Action,
) -> Result<(), Problem> {
    let Some(session) = &row.session_id else {
        return Ok(());
    };
    if is_own_workload_turn(conn, principal, row, &view.id).await {
        return Ok(());
    }
    if principal.is_external() {
        let context = crate::admission::caller_context(conn, principal).await;
        if context.external_own_task.as_ref() == Some(&view.id) {
            return Ok(());
        }
    }
    crate::session::authorize_turn(
        deps,
        conn,
        principal,
        action,
        session,
        &daimyo_authz::AuthzContext::default(),
    )
    .await
}

/// Authorizes an artifact write: the task (or its session's active running
/// turn) itself, or `task::read` on the task. Returns `(view, own_turn)`.
async fn authorize_artifact_write(
    deps: &EngineDeps,
    conn: &mut sqlx::postgres::PgConnection,
    principal: &Principal,
    row: &daimyo_store::tasks::TaskRow,
    name: &str,
    request_id: Option<&str>,
) -> Result<(crate::TaskView, bool), Problem> {
    let view = crate::TaskView::from_row(row).map_err(|err| {
        Problem::new(ProblemKind::Unavailable)
            .with_detail(format!("stored task could not be read: {err}"))
    })?;
    // The task (or active session turn) itself always writes its own artifacts (§7.4 rule 2).
    if is_own_workload_turn(conn, principal, row, &view.id).await {
        return Ok((view, true));
    }
    // Users with `task::read`/owner rule per §7.4 write through the same check
    // the reads use; Cedar decides.
    let decision = authorize(
        deps,
        principal,
        Action::ArtifactWrite,
        Resource::Artifact {
            org: view.org.clone(),
            id: name.to_owned(),
            task: view.id.clone(),
        },
        request_id,
    )
    .await?;
    if decision.allowed {
        return Ok((view, false));
    }
    // Fall back to `task::read`: owners read their tasks, so they may attach
    // artifacts to them.
    let decision = authorize(
        deps,
        principal,
        Action::TaskRead,
        Resource::Task {
            org: view.org.clone(),
            project: view.project.clone(),
            agent: view.agent.clone(),
            task: view.id.clone(),
            owner: row.principal.clone(),
        },
        request_id,
    )
    .await?;
    if decision.allowed {
        Ok((view, false))
    } else {
        Err(denied(decision))
    }
}

/// Authorizes an artifact read through `artifact::read` on the artifact.
/// Returns `(view, own_turn)`.
async fn authorize_artifact_read(
    deps: &EngineDeps,
    conn: &mut sqlx::postgres::PgConnection,
    principal: &Principal,
    row: &daimyo_store::tasks::TaskRow,
    name: &str,
) -> Result<(crate::TaskView, bool), Problem> {
    let view = crate::TaskView::from_row(row).map_err(|err| {
        Problem::new(ProblemKind::Unavailable)
            .with_detail(format!("stored task could not be read: {err}"))
    })?;
    if is_own_workload_turn(conn, principal, row, &view.id).await {
        return Ok((view, true));
    }
    let decision = authorize(
        deps,
        principal,
        Action::ArtifactRead,
        Resource::Artifact {
            org: view.org.clone(),
            id: name.to_owned(),
            task: view.id.clone(),
        },
        None,
    )
    .await?;
    if decision.allowed {
        Ok((view, false))
    } else {
        Err(denied(decision))
    }
}

/// Evaluates and audits one Cedar request against the principal's org.
async fn authorize(
    deps: &EngineDeps,
    principal: &Principal,
    action: Action,
    resource: Resource,
    request_id: Option<&str>,
) -> Result<daimyo_authz::Decision, Problem> {
    let authorizer = deps.authz.authorizer(principal.org()).await?;
    let context = if principal.is_external() {
        let mut conn = deps.store.engine_conn().await.map_err(unavailable)?;
        crate::admission::caller_context(&mut conn, principal).await
    } else {
        daimyo_authz::AuthzContext::default()
    };
    authorizer
        .authorize(
            &deps.store,
            &AuthzRequest {
                principal: principal.clone(),
                action,
                resource,
                context,
            },
            request_id,
        )
        .await
        .map_err(unavailable)
}

/// A `policy-denied` problem naming the policies that refused the request.
fn denied(decision: daimyo_authz::Decision) -> Problem {
    Problem::new(ProblemKind::PolicyDenied)
        .with_detail("the request is not permitted")
        .with_extra("policies", json!(decision.policy_ids))
}

/// The `409` for an artifact written to a task that has already ended.
fn ended(task: &TaskId, state: daimyo_types::task::TaskState) -> Problem {
    Problem::new(ProblemKind::Conflict).with_detail(format!(
        "task {task} is {state}; artifacts are accepted only until the task ends"
    ))
}
fn unavailable(err: impl std::fmt::Display) -> Problem {
    tracing::warn!(error = %err, "store error during artifact request");
    Problem::new(ProblemKind::Unavailable).with_detail("the request could not be completed")
}
