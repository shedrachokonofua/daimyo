//! `POST /v1/sessions/{id}:fork` — a new session from a session's context (§8.7).
//!
//! A fork copies the parent's workspace and journal up to a turn into a new
//! session that continues independently: its own id, log, turns and pod. The
//! journal's objects are immutable and generation-keyed, so the fork's
//! manifest names the parent's objects directly instead of copying bytes;
//! what is copied is the context the agent sees — the restored workspace and
//! the transcript `history` of the parent's turns up to the fork point.

use std::sync::Arc;
use std::time::Duration;

use chrono::Utc;
use daimyo_archive::journal::{self, MANIFEST_KEY, Manifest};
use daimyo_store::sessions;
use daimyo_types::contract::SessionCheckpoint;
use daimyo_types::events::{CloudEvent, SESSION_V1, source};
use daimyo_types::ids::SessionId;
use daimyo_types::principal::Principal;
use daimyo_types::session::SessionState;
use serde_json::json;
use sqlx::postgres::PgConnection;

use daimyo_authz::{Action, Resource};

use super::{
    AuditRecord, Problem, ProblemKind, SessionView, Sessions, audit, authorize, authorize_session,
    chrono_duration, closed, load_row, load_view, parse, row_unreadable, session_resource,
    session_subject, unavailable,
};
use crate::deps::EngineDeps;

/// The `conflict` a fork below the parent's latest turn gets from a journal
/// without turn tags (§8.7).
const NO_TURN_BOUNDARIES: &str =
    "the session's journal has no turn boundaries; this agent cannot be forked at a turn";

/// The body of `POST /v1/sessions/{id}:fork` (§8.7).
pub struct ForkSession {
    /// The parent turn the fork's context ends at; the parent's last active
    /// turn when absent.
    pub at_turn: Option<u32>,
    /// Queued as the fork's first turn when present (§11a.7).
    pub message: Option<super::RewindMessage>,
    /// Caller-supplied key making the fork at-most-once.
    pub idempotency_key: String,
}

impl Sessions {
    /// Forks `id` into a new independent session at `req.at_turn` (§8.7).
    ///
    /// The caller must read the parent and create sessions on its operation.
    /// The fork starts `cold` with the parent's saved workspace and a journal
    /// manifest filtered to the fork point; its first turn restores that
    /// state and continues the parent's transcript as `history`. Its turn
    /// numbers continue after the fork point, so the transcript it replays
    /// stays monotone.
    pub async fn fork(
        &self,
        principal: &Principal,
        id: &SessionId,
        req: &ForkSession,
    ) -> Result<SessionView, Problem> {
        self.fork_with_checkpoint(principal, id, req, None).await
    }

    /// Fork a recorded controller at its exact transcript turn. A new host
    /// has a fresh identity and no effective grants or data attachments.
    pub async fn fork_with_checkpoint(
        &self,
        principal: &Principal,
        id: &SessionId,
        req: &ForkSession,
        execution_checkpoint: Option<i64>,
    ) -> Result<SessionView, Problem> {
        let deps = &self.deps;
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        let parent = load_row(&mut tx, id).await?;
        if parent.state.is_terminal() {
            return Err(closed(id));
        }
        if parent.swarm_id.is_some() {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail("swarm member sessions cannot be forked"));
        }
        let caller = crate::admission::caller_context(&mut tx, principal).await;
        // Reading the parent is what a fork copies; creating the session is
        // what the fork is.
        authorize_session(deps, principal, Action::SessionRead, &parent, &caller).await?;
        if daimyo_store::execution::restoring(&mut tx, id.as_str())
            .await
            .map_err(unavailable)?
        {
            return Err(Problem::new(ProblemKind::Conflict).with_detail("session is restoring"));
        }
        let org = parent.org().map_err(row_unreadable)?;
        let project = parse::<daimyo_types::ids::ProjectName>("project", &parent.project)?;
        let agent = parse::<daimyo_types::ids::AgentName>("agent", &parent.agent)?;
        let operation =
            parse::<daimyo_types::ids::OperationName>("operation", &parent.turn_operation)?;
        let decision = authorize(
            deps,
            principal,
            Action::SessionCreate,
            Resource::Operation {
                org: org.clone(),
                project: project.clone(),
                agent: agent.clone(),
                operation: operation.clone(),
            },
            &caller,
        )
        .await?;
        if !decision.allowed {
            return Err(super::denied(decision));
        }

        // The fork point addresses a stored turn number, including one a
        // rewind superseded: that is how a client switches back to an old
        // version without losing the current chain (§11a.7). Absent, it is
        // the parent's last active turn.
        let turns = sessions::turns(&mut tx, id).await.map_err(unavailable)?;
        // A fork of a fork has no turn tasks of its own, so the bound is the
        // highest turn its transcript can replay: its own tasks, plus each
        // ancestor's turns up to the turn the child forked at (§11a.7).
        let latest: i32 = sqlx::query_scalar(
            r#"WITH RECURSIVE lineage AS (
                   SELECT id, forked_from, forked_at_turn,
                          NULL::integer AS child_at_turn
                   FROM sessions WHERE id = $1
                   UNION ALL
                   SELECT parent.id, parent.forked_from, parent.forked_at_turn,
                          lineage.forked_at_turn
                   FROM sessions parent
                   JOIN lineage ON parent.id = lineage.forked_from
               )
               SELECT COALESCE(MAX(tasks.turn), 0)
               FROM lineage
               JOIN tasks ON tasks.session_id = lineage.id
               WHERE lineage.child_at_turn IS NULL
                  OR tasks.turn <= lineage.child_at_turn"#,
        )
        .bind(id.as_str())
        .fetch_one(&mut *tx)
        .await
        .map_err(unavailable)?;
        let active = sessions::active_tail(&mut tx, id)
            .await
            .map_err(unavailable)?;
        let saved = if let Some(checkpoint) = execution_checkpoint {
            authorize_session(deps, principal, Action::SessionRewind, &parent, &caller).await?;
            let instance = crate::machine_host::instance_of(&mut tx, id.as_str())
                .await?
                .ok_or_else(|| Problem::new(ProblemKind::NotFound))?;
            let saved = daimyo_store::execution::recorded(&mut tx, &instance.id, checkpoint)
                .await
                .map_err(unavailable)?
                .ok_or_else(|| Problem::new(ProblemKind::NotFound))?;
            let turn = saved["resources"]["turn"]
                .as_u64()
                .and_then(|v| u32::try_from(v).ok())
                .ok_or_else(|| {
                    Problem::new(ProblemKind::Conflict)
                        .with_detail("checkpoint lacks a session turn")
                })?;
            if req.at_turn.is_some_and(|t| t != turn) || saved["revision"] != parent.revision {
                return Err(Problem::new(ProblemKind::Conflict)
                    .with_detail("checkpoint turn or pinned revision does not match the fork"));
            }
            Some((turn, saved))
        } else {
            None
        };
        let at_turn = saved
            .as_ref()
            .map(|s| s.0)
            .or(req.at_turn)
            .unwrap_or(active.unwrap_or(0) as u32);
        if (at_turn < 1 && (saved.is_none() || latest != 0))
            || i32::try_from(at_turn).unwrap_or(i32::MAX) > latest
        {
            return Err(Problem::new(ProblemKind::InvalidInput).with_detail(format!(
                "atTurn {at_turn} is outside the parent's turns 1..={latest}"
            )));
        }

        // A repeated key returns the session the first call forked.
        if let Some(existing) = daimyo_store::idempotency::get(
            &mut tx,
            org.as_str(),
            super::SESSION_SCOPE,
            &req.idempotency_key,
        )
        .await
        .map_err(unavailable)?
        {
            let forked = parse::<SessionId>("session", &existing)?;
            let view = load_view(&mut tx, &forked).await?;
            tx.commit().await.map_err(unavailable)?;
            // The first turn, when the first call queued one, comes back
            // from the same send: its key is the fork's, so a replay
            // queues nothing (§11a.7).
            if let Some(message) = &req.message {
                self.send(
                    principal,
                    &forked,
                    &super::SendMessage {
                        input: message.input.clone(),
                        interrupt: false,
                        steer: None,
                        idempotency_key: format!("{}:turn", req.idempotency_key),
                        trigger: daimyo_types::task::TriggerKind::Api,
                        files: message.files.clone(),
                        outcome: None,
                        ..Default::default()
                    },
                )
                .await?;
            }
            return Ok(view);
        }

        if saved.is_some()
            && at_turn > 0
            && !turns.iter().any(|t| {
                t.superseded_at.is_none() && t.turn.map(i64::from) == Some(i64::from(at_turn))
            })
        {
            return Err(
                Problem::new(ProblemKind::Conflict).with_detail("checkpoint turn was superseded")
            );
        }

        // The journal up to the fork point, written before the row so a fork
        // that commits always has its manifest (§8.7). A fork below the
        // latest turn cuts the parent's state at its turn, which only the
        // journal's turn tags allow: without them the fork is refused.
        let forked_id = SessionId::generate();
        let parent_prefix = journal::session_prefix(&parent.project, &parent.agent, id.as_str());
        let fork_prefix =
            journal::session_prefix(&parent.project, &parent.agent, forked_id.as_str());
        let below_latest = i64::from(at_turn) < i64::from(latest);
        // When the parent uses a persistent block workspace PVC or compacted
        // VolumeSnapshot, clone via CSI VolumeSnapshot instead of S3 archives.
        let fork_workspace_snapshot =
            if parent.workspace_pvc.is_some() || parent.workspace_snapshot.is_some() {
                if below_latest {
                    if deps
                        .cfg
                        .workspace_pvc
                        .as_ref()
                        .is_some_and(|cfg| !cfg.snapshot_class.is_empty())
                        && deps.backend.supports_workspace_pvc()
                    {
                        Some(daimyo_launcher::workspace_snapshot_name(
                            &daimyo_types::workload::Workload::Session(id.clone()),
                            &format!("t{at_turn}"),
                        ))
                    } else {
                        None
                    }
                } else if let Some(parent_pvc) = &parent.workspace_pvc {
                    if let Some(pvc_cfg) = deps
                        .cfg
                        .workspace_pvc
                        .as_ref()
                        .filter(|cfg| !cfg.snapshot_class.is_empty())
                        && deps.backend.supports_workspace_pvc()
                    {
                        let parent_workload = daimyo_types::workload::Workload::Session(id.clone());
                        let snap_name = daimyo_launcher::workspace_snapshot_name(
                            &parent_workload,
                            &format!("fork-{forked_id}"),
                        );
                        let target = daimyo_launcher::LaunchTarget {
                            workload: parent_workload,
                            org: org.clone(),
                            project: project.clone(),
                            agent: agent.clone(),
                        };
                        let namespace = daimyo_types::crd::tasks_namespace(&org);
                        deps.backend
                            .snapshot_workspace_pvc(
                                &namespace,
                                &target,
                                parent_pvc,
                                &snap_name,
                                &pvc_cfg.snapshot_class,
                                true,
                            )
                            .await
                            .map_err(unavailable)?;
                        Some(snap_name)
                    } else {
                        None
                    }
                } else {
                    parent.workspace_snapshot.clone()
                }
            } else {
                None
            };
        let parent_manifest = match parent_journal(deps, &parent, &parent_prefix).await {
            Ok(journal) => journal,
            // A fork at the latest turn (or backed by a CSI VolumeSnapshot)
            // cuts nothing in S3, so an unreadable journal costs only the manifest.
            Err(_) if saved.is_none() && (!below_latest || fork_workspace_snapshot.is_some()) => {
                None
            }
            Err(problem) => return Err(problem),
        };
        if below_latest
            && fork_workspace_snapshot.is_none()
            && !parent_manifest
                .as_ref()
                .is_some_and(|(_, manifest)| manifest.has_turn_tags())
        {
            return Err(Problem::new(ProblemKind::Conflict).with_detail(NO_TURN_BOUNDARIES));
        }
        if let Some((bucket, manifest)) = &parent_manifest {
            write_fork_manifest(
                deps,
                bucket,
                manifest,
                &fork_prefix,
                at_turn,
                below_latest && fork_workspace_snapshot.is_none(),
                saved.is_some(),
            )
            .await?;
        }

        let checkpoint = checkpoint_at(&mut tx, id, at_turn).await?;
        // A fork holds the stores its parent holds (SPEC-0004), each with the
        // parent's access and instructions. The forking principal must be
        // allowed to attach them itself: reading a session does not hand
        // over the memory it was given.
        let held: Vec<daimyo_types::memory::MemoryAttachment> = if saved.is_some() {
            Vec::new()
        } else {
            daimyo_store::memory::attachments(&mut tx, org.as_str(), "session", id.as_str())
                .await
                .map_err(unavailable)?
                .into_iter()
                .map(|row| daimyo_types::memory::MemoryAttachment::Full {
                    access: Some(if row.access == "read" {
                        daimyo_types::memory::MemoryAccess::Read
                    } else {
                        daimyo_types::memory::MemoryAccess::Write
                    }),
                    store: row.store,
                    instructions: row.instructions,
                })
                .collect()
        };
        let parent_revision = parse::<daimyo_types::ids::RevisionId>("revision", &parent.revision)?;
        if !held.is_empty() {
            let compiled =
                super::placement_revision(&mut tx, &org, &agent, &parent_revision).await?;
            crate::memory::check_external_memory(compiled.trust, true)?;
        }
        let attached =
            crate::memory::authorize_attachments(deps, principal, &org, &project, &held, None)
                .await?;
        let (owner, parent_session) = super::resolve_session_owner(&mut tx, principal).await?;
        let lifetime = Duration::from_secs(parent.max_lifetime_s.max(0) as u64);
        let expires_at = Utc::now() + chrono_duration(lifetime);
        sessions::insert(
            &mut tx,
            &sessions::NewSession {
                id: forked_id.clone(),
                org: org.clone(),
                project: project.clone(),
                agent: agent.clone(),
                revision: parent_revision,
                turn_operation: operation.clone(),
                owner,
                // Cold: the fork has no pod until its first message warms it,
                // and that launch restores the copied context.
                state: SessionState::Cold,
                idle_ttl_s: parent.idle_ttl_s,
                max_lifetime_s: parent.max_lifetime_s,
                expires_at,
            },
        )
        .await
        .map_err(unavailable)?;
        sessions::set_runtime(&mut tx, &forked_id, &parent.runtime)
            .await
            .map_err(unavailable)?;
        if let Some((_, saved)) = &saved {
            crate::stores::DataStores::new(deps.clone())
                .fork_state(
                    &mut tx,
                    principal,
                    id.as_str(),
                    forked_id.as_str(),
                    &project,
                    &saved["resources"],
                )
                .await?;
            let empty = daimyo_types::grant_scope::effective_grant_digest(&[]);
            daimyo_store::grant_state::set_session_grants(&mut tx, &forked_id, Some(&[]), &empty)
                .await
                .map_err(unavailable)?;
            let snapshot: daimyo_machine::eval::Snapshot =
                serde_json::from_value(saved["snapshot"].clone()).map_err(unavailable)?;
            let graph = saved["definition"].clone();
            let ceiling = crate::machine_host::ceiling([operation.to_string()], std::iter::empty());
            let inserted = daimyo_store::machines::insert(
                &mut tx,
                &daimyo_store::machines::NewInstance {
                    id: ulid::Ulid::generate().to_string(),
                    org_id: parent.org_id.clone(),
                    project: parent.project.clone(),
                    host_kind: "session".into(),
                    host_id: forked_id.to_string(),
                    def_hash: crate::machine_host::def_hash(&graph),
                    def: graph,
                    revision: Some(parent.revision.clone()),
                    snapshot: saved["snapshot"].clone(),
                    state: snapshot.state,
                    ceiling: serde_json::to_value(ceiling).map_err(unavailable)?,
                    principal: serde_json::to_value(principal).map_err(unavailable)?,
                },
            )
            .await
            .map_err(unavailable)?;
            if !inserted {
                return Err(Problem::new(ProblemKind::Conflict)
                    .with_detail("fork already has a controller"));
            }
        }
        super::record_origin(&mut tx, principal, &forked_id, parent_session.as_ref()).await?;
        crate::memory::record_attachments(
            &mut tx,
            &org,
            &daimyo_types::workload::Workload::Session(forked_id.clone()),
            &attached,
        )
        .await
        .map_err(unavailable)?;
        sessions::set_fork(
            &mut tx,
            &forked_id,
            id,
            i32::try_from(at_turn).unwrap_or(i32::MAX),
        )
        .await
        .map_err(unavailable)?;
        // Turn numbers continue after the fork point.
        for _ in 0..at_turn {
            sessions::bump_next_turn(&mut tx, &forked_id)
                .await
                .map_err(unavailable)?;
        }
        // The parent's saved workspace is the fork's cold-start fallback for
        // the part of the context the journal does not carry; the immutable
        // snapshot object is shared, never copied.
        if let Some(snapshot) = &fork_workspace_snapshot {
            sessions::set_workspace_snapshot(&mut tx, &forked_id, Some(snapshot))
                .await
                .map_err(unavailable)?;
        }
        if !below_latest && let (Some(key), seq) = (&parent.workspace_ref, parent.snapshot_seq) {
            sessions::set_workspace(&mut tx, &forked_id, key, seq, parent.workspace_bytes)
                .await
                .map_err(unavailable)?;
        }
        if let Some(checkpoint) = checkpoint {
            sessions::set_checkpoint(
                &mut tx,
                &forked_id,
                &serde_json::to_value(&checkpoint).expect("a checkpoint serializes"),
            )
            .await
            .map_err(unavailable)?;
        }
        daimyo_store::idempotency::insert(
            &mut tx,
            org.as_str(),
            super::SESSION_SCOPE,
            &req.idempotency_key,
            forked_id.as_str(),
        )
        .await
        .map_err(unavailable)?;
        emit_forked(&mut tx, &org, &project, &agent, &forked_id, id, at_turn).await?;
        audit::append_in(
            &mut tx,
            &AuditRecord {
                org: org.clone(),
                principal: principal.sub(),
                act: daimyo_authz::act_chain(principal),
                action: "session::create".to_owned(),
                resource: format!("agents/{}/sessions/{forked_id}", parent.agent),
                decision: audit::Decision::Allow,
                policy_ids: decision.policy_ids,
                request_id: None,
                detail: json!({"forkedFrom": id.to_string(), "atTurn": at_turn,"executionCheckpoint":execution_checkpoint}),
            },
        )
        .await
        .map_err(unavailable)?;
        let view = load_view(&mut tx, &forked_id).await?;
        tx.commit().await.map_err(unavailable)?;
        if let Some(message) = &req.message {
            self.send(
                principal,
                &forked_id,
                &super::SendMessage {
                    input: message.input.clone(),
                    interrupt: false,
                    steer: None,
                    idempotency_key: format!("{}:turn", req.idempotency_key),
                    trigger: daimyo_types::task::TriggerKind::Api,
                    files: message.files.clone(),
                    outcome: None,
                    ..Default::default()
                },
            )
            .await?;
        }
        Ok(view)
    }
}

/// The parent's journal manifest and the bucket it lives in; `None` when the
/// parent has no journal (no archive, no org bucket, or no manifest yet). A
/// manifest that cannot be read or parsed is `unavailable`: a fork must not
/// mistake an unreadable journal for an absent one (§8.7).
async fn parent_journal(
    deps: &Arc<EngineDeps>,
    parent: &sessions::SessionRow,
    parent_prefix: &str,
) -> Result<Option<(String, Manifest)>, Problem> {
    let Some(archive) = deps.archive.as_ref() else {
        return Ok(None);
    };
    let Some(bucket) = parent_bucket(deps, parent).await else {
        return Ok(None);
    };
    let key = format!("{parent_prefix}{MANIFEST_KEY}");
    let Some(bytes) = journal::read_object(archive.stores(), &bucket, &key)
        .await
        .map_err(unavailable)?
    else {
        return Ok(None);
    };
    let manifest = serde_json::from_slice(&bytes).map_err(|err| {
        unavailable(format!(
            "the parent's journal manifest did not parse: {err}"
        ))
    })?;
    Ok(Some((bucket, manifest)))
}

/// Writes the fork's manifest: the parent's journal filtered to `at_turn`,
/// under the fork's prefix (§8.7). A failed write fails a fork below the
/// latest turn, where the parent's saved snapshot would otherwise restore
/// later turns; at the latest turn the snapshot is the right state, so the
/// write is logged and the fork goes on without it.
async fn write_fork_manifest(
    deps: &Arc<EngineDeps>,
    bucket: &str,
    parent: &Manifest,
    fork_prefix: &str,
    at_turn: u32,
    below_latest: bool,
    exact: bool,
) -> Result<(), Problem> {
    let Some(archive) = deps.archive.as_ref() else {
        return Ok(());
    };
    let cut = if exact && below_latest {
        parent.checkpoint_cut(at_turn).ok_or_else(|| {
            Problem::new(ProblemKind::Conflict)
                .with_detail("checkpoint workspace is outside the retained journal")
        })?
    } else {
        parent.forked(at_turn)
    };
    let body = serde_json::to_vec(&cut).map_err(unavailable)?;
    let key = format!("{fork_prefix}{MANIFEST_KEY}");
    match journal::write_object(archive.stores(), bucket, &key, body.into()).await {
        Ok(()) => Ok(()),
        Err(error) if below_latest || exact => Err(unavailable(error)),
        Err(error) => {
            tracing::warn!(%error, fork = %fork_prefix, "writing the fork's journal manifest failed");
            Ok(())
        }
    }
}

/// The org bucket of a session's org row.
async fn parent_bucket(deps: &Arc<EngineDeps>, parent: &sessions::SessionRow) -> Option<String> {
    crate::journal::org_bucket(deps, &parent.org_id)
        .await
        .ok()
        .flatten()
}

/// The last `checkpoint` event of the parent's turns up to `at_turn`.
pub(super) async fn checkpoint_at(
    conn: &mut PgConnection,
    id: &SessionId,
    at_turn: u32,
) -> Result<Option<SessionCheckpoint>, Problem> {
    let saved: Option<sqlx::types::Json<SessionCheckpoint>> = sqlx::query_scalar(
        "SELECT e.event->'data' FROM tasks t JOIN task_events e ON e.task_id=t.id
         WHERE t.session_id=$1 AND t.turn <= $2 AND t.superseded_at IS NULL
           AND e.event->>'type'=$3 AND e.event#>>'{data,type}'='checkpoint'
         ORDER BY t.turn DESC, e.sequence DESC LIMIT 1",
    )
    .bind(id.as_str())
    .bind(i64::from(at_turn))
    .bind(daimyo_types::events::TASK_EVENT_V1)
    .fetch_optional(conn)
    .await
    .map_err(unavailable)?;
    Ok(saved.map(|v| v.0))
}

/// The fork's first log event: `cold`, naming what it continues.
async fn emit_forked(
    conn: &mut PgConnection,
    org: &daimyo_types::ids::OrgName,
    project: &daimyo_types::ids::ProjectName,
    agent: &daimyo_types::ids::AgentName,
    session: &SessionId,
    from: &SessionId,
    at_turn: u32,
) -> Result<(), Problem> {
    let event = CloudEvent::new(
        source(org, project),
        session_resource(agent, session),
        SESSION_V1,
        0,
        json!({
            "state": SessionState::Cold.as_str(),
            "session": session.to_string(),
            "forkedFrom": from.to_string(),
            "atTurn": at_turn,
        }),
    );
    sessions::append_event(
        conn,
        session,
        event,
        Some(&session_subject(org, project, agent, session)),
    )
    .await
    .map_err(unavailable)?;
    Ok(())
}

/// The session a fork was created from, as the launch path reads it (§8.7).
pub fn forked_from(row: &sessions::SessionRow) -> Option<(SessionId, u32)> {
    let from = row.forked_from.as_deref()?;
    let from = SessionId::new(from).ok()?;
    Some((from, row.forked_at_turn.unwrap_or(0) as u32))
}
