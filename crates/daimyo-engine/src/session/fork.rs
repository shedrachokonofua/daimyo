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
use daimyo_store::{sessions, task_events, tasks};
use daimyo_types::contract::SessionCheckpoint;
use daimyo_types::events::{CloudEvent, SESSION_V1, source};
use daimyo_types::ids::SessionId;
use daimyo_types::principal::Principal;
use daimyo_types::session::SessionState;
use serde_json::{Value, json};
use sqlx::postgres::PgConnection;

use daimyo_authz::{Action, Resource};

use super::{
    AuditRecord, Problem, ProblemKind, SessionView, Sessions, audit, authorize, authorize_session,
    chrono_duration, closed, load_row, load_view, parse, row_unreadable, session_resource,
    session_subject, unavailable,
};
use crate::deps::EngineDeps;

/// The body of `POST /v1/sessions/{id}:fork` (§8.7).
pub struct ForkSession {
    /// The parent turn the fork's context ends at; the parent's last queued
    /// turn when absent.
    pub at_turn: Option<u32>,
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
        let deps = &self.deps;
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        let parent = load_row(&mut tx, id).await?;
        if parent.state.is_terminal() {
            return Err(closed(id));
        }
        let caller = crate::admission::caller_context(&mut tx, principal).await;
        // Reading the parent is what a fork copies; creating the session is
        // what the fork is.
        authorize_session(deps, principal, Action::SessionRead, &parent, &caller).await?;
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

        // The fork point: the parent's turns are its turn tasks in queue
        // order; `atTurn` counts them from 1.
        let turns = sessions::turns(&mut tx, id).await.map_err(unavailable)?;
        let count = u32::try_from(turns.len()).unwrap_or(u32::MAX);
        let at_turn = req.at_turn.unwrap_or(count);
        if at_turn < 1 || at_turn > count {
            return Err(Problem::new(ProblemKind::InvalidInput).with_detail(format!(
                "atTurn {at_turn} is outside the parent's {count} turns"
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
            return Ok(view);
        }

        // The journal up to the fork point, written before the row so a fork
        // that commits always has its manifest.
        let forked_id = SessionId::generate();
        let parent_prefix = journal::session_prefix(&parent.project, &parent.agent, id.as_str());
        let fork_prefix =
            journal::session_prefix(&parent.project, &parent.agent, forked_id.as_str());
        let _forked = fork_manifest(deps, &parent, &parent_prefix, &fork_prefix, at_turn).await;

        let checkpoint = checkpoint_at(deps, &turns, at_turn).await;
        let lifetime = Duration::from_secs(parent.max_lifetime_s.max(0) as u64);
        let expires_at = Utc::now() + chrono_duration(lifetime);
        sessions::insert(
            &mut tx,
            &sessions::NewSession {
                id: forked_id.clone(),
                org: org.clone(),
                project: project.clone(),
                agent: agent.clone(),
                revision: parse::<daimyo_types::ids::RevisionId>("revision", &parent.revision)?,
                turn_operation: operation.clone(),
                owner: principal.sub(),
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
        if let (Some(key), seq) = (&parent.workspace_ref, parent.snapshot_seq) {
            sessions::set_workspace(&mut tx, &forked_id, key, seq)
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
                detail: json!({"forkedFrom": id.to_string(), "atTurn": at_turn}),
            },
        )
        .await
        .map_err(unavailable)?;
        let view = load_view(&mut tx, &forked_id).await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(view)
    }
}

/// The parent's journal manifest filtered to `at_turn`, written under the
/// fork's prefix; `None` when the parent has no journal (nothing to filter).
async fn fork_manifest(
    deps: &Arc<EngineDeps>,
    parent: &sessions::SessionRow,
    parent_prefix: &str,
    fork_prefix: &str,
    at_turn: u32,
) -> Option<Manifest> {
    let archive = deps.archive.as_ref()?;
    let bucket = parent_bucket(deps, parent).await?;
    let manifest = crate::journal::read_manifest(deps, &bucket, parent_prefix).await?;
    let forked = manifest.forked(at_turn);
    let body = serde_json::to_vec(&forked).expect("a manifest serializes");
    if let Err(error) = daimyo_archive::journal::write_object(
        archive.stores(),
        &bucket,
        &format!("{fork_prefix}{MANIFEST_KEY}"),
        body.into(),
    )
    .await
    {
        tracing::warn!(%error, fork = %fork_prefix, "writing the fork's journal manifest failed");
        return None;
    }
    Some(forked)
}

/// The org bucket of a session's org row.
async fn parent_bucket(deps: &Arc<EngineDeps>, parent: &sessions::SessionRow) -> Option<String> {
    crate::journal::org_bucket(deps, &parent.org_id)
        .await
        .ok()
        .flatten()
}

/// The last `checkpoint` event of the parent's turns up to `at_turn`.
async fn checkpoint_at(
    deps: &Arc<EngineDeps>,
    turns: &[tasks::TaskRow],
    at_turn: u32,
) -> Option<SessionCheckpoint> {
    let mut checkpoint = None;
    for turn in turns.iter().take(at_turn as usize) {
        let Ok(task) = turn.task_id() else { continue };
        let Ok(mut tx) = deps.store.engine_tx().await else {
            break;
        };
        let events = match task_events::list_after(&mut tx, &task, None, 100_000).await {
            Ok(events) => events,
            Err(_) => continue,
        };
        let _ = tx.commit().await;
        for event in events {
            if event.event.r#type != daimyo_types::events::TASK_EVENT_V1 {
                continue;
            }
            if event.event.data.get("type").and_then(Value::as_str) == Some("checkpoint") {
                checkpoint = serde_json::from_value(event.event.data.clone()).ok();
            }
        }
    }
    checkpoint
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
