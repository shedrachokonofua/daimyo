//! `POST /v1/sessions/{id}:rewind` — drop a session's turns after a point
//! and restart it there (§11a.7).
//!
//! A rewind supersedes every active turn after `toTurn`, appends one
//! `daimyo.session.v1` event naming them, and optionally queues the next
//! turn. The event log stays append-only: nothing is deleted or renumbered.
//! On a hot session the live pod is stopped and confirmed gone before the
//! rewind changes anything — its sidecar must stop writing the journal
//! before `restore: both` cuts the manifest at `toTurn`, the same filter a
//! fork uses — and the handle stays on the row, so the supervisor takes
//! its vanished-pod path (§8.5) and relaunches the pod from the cut.

use std::sync::Arc;
use std::time::{Duration, Instant};

use daimyo_launcher::Handle;
use tracing::warn;

use daimyo_archive::journal::{self, MANIFEST_KEY, Manifest};
use daimyo_authz::Action;
use daimyo_store::audit::Decision;
use daimyo_store::execution::{self, WorkspaceRestore};
use daimyo_store::{audit, idempotency, sessions, tasks};
use daimyo_types::events::{CloudEvent, SESSION_V1, session_resource, session_subject, source};
use daimyo_types::ids::{AgentName, OrgName, ProjectName, SessionId, TaskId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::session::SessionState;
use serde_json::{Value, json};

use super::{
    SessionView, Sessions, TurnView, authorize_session, closed, load_row, load_view, not_found,
    row_unreadable, unavailable,
};
use crate::deps::EngineDeps;

/// How much of the session a rewind restores (§11a.7).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Restore {
    /// The workspace returns to its journal state at `toTurn`, and the
    /// transcript is cut there.
    Both,
    /// Only the transcript is cut; the workspace stays as it is.
    Conversation,
}

impl Restore {
    /// The wire value.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Both => "both",
            Self::Conversation => "conversation",
        }
    }

    /// Parses the body's `restore`, defaulting to [`Restore::Both`].
    pub fn parse(value: Option<&str>) -> Result<Self, Problem> {
        match value {
            None | Some("both") => Ok(Self::Both),
            Some("conversation") => Ok(Self::Conversation),
            Some(other) => Err(Problem::new(ProblemKind::InvalidInput).with_detail(format!(
                "restore {other:?} is neither \"both\" nor \"conversation\""
            ))),
        }
    }
}

/// The body of `POST /v1/sessions/{id}:rewind` (§11a.7).
pub struct RewindSession {
    /// The turn that becomes the session's last active turn; `0` is the
    /// point before the first turn.
    pub to_turn: u32,
    /// What the rewind restores.
    pub restore: Restore,
    /// Queued atomically as the next turn when present: the same input a
    /// `POST /v1/sessions/{id}/messages` would carry.
    pub message: Option<RewindMessage>,
    /// Caller-supplied key making the rewind at-most-once.
    pub idempotency_key: String,
}

/// A turn queued by a rewind or a fork (§11a.7). It carries the same input
/// and files a session message does.
pub struct RewindMessage {
    /// The turn's input.
    pub input: Value,
    /// Objects copied into `/workspace/inputs` before the turn runs.
    pub files: Vec<daimyo_types::files::FileInput>,
}

/// What [`Sessions::rewind`] did.
#[derive(Debug)]
pub struct Rewind {
    /// The session after the rewind.
    pub session: SessionView,
    /// The turn the rewind queued, when its body carried a message.
    pub turn: Option<TurnView>,
}

/// The `conflict` a `both` rewind below the latest turn gets from a journal
/// without turn tags, the same detail a fork gives (§8.7, §11a.7).
const NO_TURN_BOUNDARIES: &str =
    "the session's journal has no turn boundaries; this agent cannot be forked at a turn";

/// The scope a rewind's idempotency key is recorded under. The turn it
/// queues uses the task scope, under the same key with `:turn` appended.
const REWIND_SCOPE: &str = "session-rewind";

impl Sessions {
    /// Rewinds `id` so `req.to_turn` is its last active turn (§11a.7).
    ///
    /// Refused while a turn is running or queued, and on a closed session.
    /// A replay of `req.idempotency_key` returns the first call's session
    /// and, when the body carries a message, the turn the first call queued.
    pub async fn rewind(
        &self,
        principal: &Principal,
        id: &SessionId,
        req: &RewindSession,
    ) -> Result<Rewind, Problem> {
        self.rewind_with_checkpoint(principal, id, req, None).await
    }

    /// Commit a preflighted controller cut with its transcript and workspace intent.
    pub async fn rewind_with_checkpoint(
        &self,
        principal: &Principal,
        id: &SessionId,
        req: &RewindSession,
        checkpoint: Option<(i64, String)>,
    ) -> Result<Rewind, Problem> {
        let deps = &self.deps;
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        let row = load_row(&mut tx, id).await?;
        if row.state.is_terminal() {
            return Err(closed(id));
        }
        if row.swarm_id.is_some() {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail("swarm member sessions cannot be rewound"));
        }
        let caller = crate::admission::caller_context(&mut tx, principal).await;
        let view = authorize_session(deps, principal, Action::SessionRewind, &row, &caller).await?;
        let org = view.org.clone();

        let replay = idempotency::get(&mut tx, org.as_str(), REWIND_SCOPE, &req.idempotency_key)
            .await
            .map_err(unavailable)?
            .is_some();
        if replay {
            let session = load_view(&mut tx, id).await?;
            tx.commit().await.map_err(unavailable)?;
            finish_restore(deps, id.as_str()).await?;
            let turn = self.queue_message(principal, id, req).await?;
            return Ok(Rewind { session, turn });
        }

        // A refusal must not stop the pod serving an existing turn. A replay
        // above can still return its result while the next turn runs.
        require_idle_turns(&mut tx, id).await?;

        // Background jobs outlive a reply: stopping the pod would lose them
        // mid-flight, and a claimed delivery belongs to its turn. An opted-in
        // session with live jobs or claimed deliveries refuses the rewind
        // before anything stops (§11a.9).
        let compiled = super::load_revision(
            &mut tx,
            &row.org().map_err(row_unreadable)?,
            &super::parse::<AgentName>("agent", &row.agent)?,
            &super::parse::<daimyo_types::ids::RevisionId>("revision", &row.revision)?,
        )
        .await?;
        if crate::session::jobs::opted_in(&compiled.config_contents)
            && crate::session::jobs::rewind_blocked(&mut tx, id).await?
        {
            return Err(Problem::new(ProblemKind::Conflict).with_detail(format!(
                "session {id} has live background jobs or claimed completions; stop them before rewinding"
            )));
        }

        if let Some((number, token)) = &checkpoint {
            drop(tx);
            let preview = self
                .execution(
                    principal,
                    id,
                    crate::machine_host::history::Request::Restore {
                        checkpoint: *number,
                        token: None,
                    },
                )
                .await?;
            if req.restore != Restore::Both
                || preview["plan"]["rewindToTurn"] != req.to_turn
                || preview["token"] != *token
            {
                return Err(Problem::new(ProblemKind::Conflict)
                    .with_detail("rewind must match the checkpoint preview and restore both"));
            }
        } else {
            if crate::machine_host::instance_of(&mut tx, id.as_str())
                .await?
                .is_some()
            {
                return Err(Problem::new(ProblemKind::Conflict).with_detail(
                    "machine rewind requires an execution checkpoint and preview token",
                ));
            }
            drop(tx);
        }

        // The live pod is stopped before the rewind opens its transaction:
        // the wait never holds the row lock, which the supervisor needs to
        // record a replacement pod or go cold while it runs — the same rule
        // the file routes' pod waits follow (§11a.5). The pod's sidecar
        // stops writing the session journal with it, so it cannot
        // resurrect the turns the rewind is about to drop. Nothing has
        // changed yet when the pod does not go away within the bound.
        let pod = row.pod_handle.clone();
        if let Some(pod) = pod {
            stop_pod(deps, &pod).await?;
        }

        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        // The row lock serializes the rewind with a turn being queued and
        // with the supervisor going cold.
        let (state, _) = sessions::lock_state(&mut tx, id)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| not_found(id))?;
        if state.is_terminal() {
            return Err(closed(id));
        }
        let replay = idempotency::get(&mut tx, org.as_str(), REWIND_SCOPE, &req.idempotency_key)
            .await
            .map_err(unavailable)?
            .is_some();
        if replay {
            let session = load_view(&mut tx, id).await?;
            tx.commit().await.map_err(unavailable)?;
            finish_restore(deps, id.as_str()).await?;
            let turn = self.queue_message(principal, id, req).await?;
            return Ok(Rewind { session, turn });
        }

        if execution::restoring(&mut tx, id.as_str())
            .await
            .map_err(unavailable)?
        {
            return Err(Problem::new(ProblemKind::Conflict).with_detail("session is restoring"));
        }
        let machine = crate::machine_host::instance_of(&mut tx, id.as_str()).await?;
        if machine.is_some() != checkpoint.is_some() {
            return Err(
                Problem::new(ProblemKind::Conflict).with_detail("machine attachment changed")
            );
        }
        // A turn could have been queued while the pod was stopping.
        require_idle_turns(&mut tx, id).await?;
        // Re-checked under the row lock: a job registered or a delivery
        // claimed while the pod stopped still refuses the rewind.
        if crate::session::jobs::rewind_blocked(&mut tx, id).await? {
            return Err(Problem::new(ProblemKind::Conflict).with_detail(format!(
                "session {id} has live background jobs or claimed completions; stop them before rewinding"
            )));
        }

        let turns = sessions::turns(&mut tx, id).await.map_err(unavailable)?;
        let latest = turns.iter().filter_map(|turn| turn.turn).max().unwrap_or(0);
        if i64::from(req.to_turn) > i64::from(latest) {
            return Err(Problem::new(ProblemKind::InvalidInput).with_detail(format!(
                "toTurn {} is past the session's latest turn {latest}",
                req.to_turn
            )));
        }

        let exact = checkpoint.is_some();
        if let (Some(machine), Some((number, token))) = (machine, checkpoint) {
            if req.to_turn != 0
                && !turns.iter().any(|t| {
                    t.superseded_at.is_none()
                        && t.turn.map(i64::from) == Some(i64::from(req.to_turn))
                })
            {
                return Err(Problem::new(ProblemKind::Conflict)
                    .with_detail("checkpoint turn was superseded"));
            }
            daimyo_store::vfs::lock_table(&mut tx, &row.org_id, &row.id)
                .await
                .map_err(unavailable)?;
            let locked = daimyo_store::machines::lock(&mut tx, &machine.id)
                .await
                .map_err(unavailable)?
                .ok_or_else(|| not_found(id))?;
            crate::machine_host::history::restore(
                deps,
                &mut tx,
                principal,
                &locked,
                number,
                Some(&token),
                Some(req.to_turn),
            )
            .await?;
        }

        // The pod the row names now that the rewind holds the lock: writes
        // before the lock have settled, and none can land until it commits.
        // The stopped pod's handle stays — the supervisor follows the
        // vanished-pod path (§8.5) and relaunches from what the cut leaves,
        // or goes cold when nothing is queued. A pod that is live again —
        // a turn ran to completion, a warm relaunch won the race — refuses
        // the rewind with nothing changed.
        let current = sessions::get(&mut tx, id).await.map_err(unavailable)?;
        let pod = current
            .as_ref()
            .and_then(|current| current.pod_handle.clone());
        if let Some(pod) = pod {
            match deps.backend.locate(&Handle(pod)).await {
                Ok(None) => {}
                Ok(Some(_)) => {
                    return Err(Problem::new(ProblemKind::Conflict).with_detail(format!(
                        "session {id} regained a live pod while the rewind waited; retry it"
                    )));
                }
                Err(err) => {
                    return Err(unavailable(format!(
                        "the session pod could not be located: {err}"
                    )));
                }
            }
        }

        // Cutting the workspace needs the journal's turn tags for S3-backed
        // sessions. For PVC-backed sessions, `Restore::Both` deletes the
        // current PVC and points `workspace_snapshot` at the turn-boundary
        // `VolumeSnapshot` `ws-<session>-t<to_turn>` (or clears both for
        // `to_turn == 0`), while `Restore::Conversation` leaves the PVC intact.
        let current_pvc = current.as_ref().and_then(|c| c.workspace_pvc.as_deref());
        let is_pvc_session = current_pvc.is_some()
            || current
                .as_ref()
                .and_then(|c| c.workspace_snapshot.as_ref())
                .is_some();
        if req.restore == Restore::Both {
            if is_pvc_session {
                let namespace = daimyo_types::crd::tasks_namespace(&org);
                if req.to_turn == 0 {
                    if let Some(pvc) = current_pvc {
                        execution::stage(
                            &mut tx,
                            id.as_str(),
                            &WorkspaceRestore::Retire {
                                namespace,
                                pvc: pvc.into(),
                            },
                        )
                        .await
                        .map_err(unavailable)?;
                    }
                    sessions::clear_workspace_volume(&mut tx, id)
                        .await
                        .map_err(unavailable)?;
                } else if i64::from(req.to_turn) < i64::from(latest) {
                    let target_snap = daimyo_launcher::workspace_snapshot_name(
                        &daimyo_types::workload::Workload::Session(id.clone()),
                        &format!("t{}", req.to_turn),
                    );
                    if let Some(pvc) = current_pvc {
                        execution::stage(
                            &mut tx,
                            id.as_str(),
                            &WorkspaceRestore::Retire {
                                namespace,
                                pvc: pvc.into(),
                            },
                        )
                        .await
                        .map_err(unavailable)?;
                    }
                    sessions::clear_workspace_pvc(&mut tx, id, Some(&target_snap))
                        .await
                        .map_err(unavailable)?;
                }
            } else if i64::from(req.to_turn) < i64::from(latest)
                && let Some(work) = cut_manifest(
                    deps,
                    current.as_ref().ok_or_else(|| not_found(id))?,
                    req.to_turn,
                    exact,
                )
                .await?
            {
                execution::stage(&mut tx, id.as_str(), &work)
                    .await
                    .map_err(unavailable)?;
            }
        }

        let dropped: Vec<&tasks::TaskRow> = turns
            .iter()
            .filter(|turn| {
                turn.superseded_at.is_none()
                    && i64::from(turn.turn.unwrap_or(0)) > i64::from(req.to_turn)
            })
            .collect();
        if !dropped.is_empty() {
            // A cold resume must not recover state from a superseded turn.
            // Keep snapshot_seq monotonic so future uploads use fresh keys.
            let agent = super::fork::checkpoint_at(&mut tx, id, req.to_turn).await?;
            sqlx::query(
                "UPDATE sessions SET checkpoint=$2,
                 workspace_ref=CASE WHEN $3 THEN NULL ELSE workspace_ref END,
                 workspace_bytes=CASE WHEN $3 THEN NULL ELSE workspace_bytes END,
                 workspace_journal_position=CASE WHEN $3 THEN NULL ELSE workspace_journal_position END
                 WHERE id=$1",
            )
            .bind(id.as_str())
            .bind(agent.map(sqlx::types::Json))
            .bind(req.restore == Restore::Both)
            .execute(&mut *tx)
            .await
            .map_err(unavailable)?;
        }
        let dropped_turns: Vec<i32> = dropped.iter().filter_map(|turn| turn.turn).collect();
        let rewind_id = TaskId::generate();
        for turn in &dropped {
            let task = turn.task_id().map_err(row_unreadable)?;
            tasks::supersede(&mut tx, &task, rewind_id.as_str())
                .await
                .map_err(unavailable)?;
        }
        crate::session::jobs::suppress_dropped_turns(&mut tx, id, &dropped_turns)
            .await
            .map_err(unavailable)?;
        let superseded: Vec<Value> = dropped
            .iter()
            .map(|turn| json!({ "turn": turn.turn.unwrap_or(0), "task": turn.id }))
            .collect();
        let project = view.project.clone();
        let agent = view.agent.clone();
        let event = emit_rewound(
            &mut tx,
            &Rewound {
                org: &org,
                project: &project,
                agent: &agent,
                session: id,
                state,
                to_turn: req.to_turn,
                restore: req.restore,
                superseded: &superseded,
            },
        )
        .await?;

        idempotency::insert(
            &mut tx,
            org.as_str(),
            REWIND_SCOPE,
            &req.idempotency_key,
            event.id.as_str(),
        )
        .await
        .map_err(unavailable)?;
        audit::append_in(
            &mut tx,
            &audit::AuditRecord {
                org: org.clone(),
                principal: principal.sub(),
                act: daimyo_authz::act_chain(principal),
                action: Action::SessionRewind.cedar_id().to_owned(),
                resource: format!("agents/{}/sessions/{id}", row.agent),
                decision: Decision::Allow,
                policy_ids: Vec::new(),
                request_id: None,
                detail: json!({
                    "toTurn": req.to_turn,
                    "restore": req.restore.as_str(),
                    "superseded": superseded,
                }),
            },
        )
        .await
        .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;
        finish_restore(deps, id.as_str()).await?;
        let turn = self.queue_message(principal, id, req).await?;
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        let session = load_view(&mut tx, id).await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(Rewind { session, turn })
    }

    /// Queues the rewind's message, or returns the turn an earlier replay of
    /// the same rewind queued. Nothing is queued when the body has no message.
    async fn queue_message(
        &self,
        principal: &Principal,
        id: &SessionId,
        req: &RewindSession,
    ) -> Result<Option<TurnView>, Problem> {
        let Some(message) = &req.message else {
            return Ok(None);
        };
        let turn = self
            .send(
                principal,
                id,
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
        Ok(Some(turn))
    }
}

async fn require_idle_turns(conn: &mut sqlx::PgConnection, id: &SessionId) -> Result<(), Problem> {
    if sessions::busy(conn, id).await.map_err(unavailable)? {
        return Err(Problem::new(ProblemKind::Conflict).with_detail(format!(
            "session {id} has a turn running or queued; interrupt it before rewinding"
        )));
    }
    Ok(())
}

/// Plans the session's manifest filtered at `to_turn`, the cut a fork makes
/// (§8.7). A journal that cannot be read, or that has no turn tags, refuses
/// the rewind: restoring the latest state for an earlier turn would keep the
/// turns the caller dropped. A session with no journal yet has nothing to cut.
async fn cut_manifest(
    deps: &Arc<EngineDeps>,
    row: &sessions::SessionRow,
    to_turn: u32,
    exact: bool,
) -> Result<Option<WorkspaceRestore>, Problem> {
    let missing = || {
        if exact && row.workspace_ref.is_some() {
            Err(Problem::new(ProblemKind::Conflict)
                .with_detail("cannot recover checkpoint workspace without its journal"))
        } else {
            Ok(None)
        }
    };
    let Some(archive) = deps.archive.as_ref() else {
        return missing();
    };
    let Some(bucket) = crate::journal::org_bucket(deps, &row.org_id)
        .await
        .map_err(unavailable)?
    else {
        return missing();
    };
    let prefix = journal::session_prefix(&row.project, &row.agent, &row.id);
    let key = format!("{prefix}{MANIFEST_KEY}");
    let Some(bytes) = journal::read_object(archive.stores(), &bucket, &key)
        .await
        .map_err(unavailable)?
    else {
        return missing();
    };
    let manifest: Manifest = serde_json::from_slice(&bytes).map_err(|err| {
        unavailable(format!(
            "the session's journal manifest did not parse: {err}"
        ))
    })?;
    if !manifest.has_turn_tags() {
        // Rewinding to turn 0 drops every turn and resets the workspace to
        // empty, so no turn boundaries are needed (e.g. when turn 1 failed
        // during MCP discovery before writing any turn-tagged state archive).
        if to_turn == 0 && !exact {
            let body = serde_json::to_value(Manifest::empty()).map_err(unavailable)?;
            return Ok(Some(WorkspaceRestore::Manifest { bucket, key, body }));
        }
        return Err(Problem::new(ProblemKind::Conflict).with_detail(NO_TURN_BOUNDARIES));
    }
    let cut = if exact {
        manifest.checkpoint_cut(to_turn).ok_or_else(|| {
            Problem::new(ProblemKind::Conflict)
                .with_detail("checkpoint workspace is outside the retained journal")
        })?
    } else {
        manifest.forked(to_turn)
    };
    let body = serde_json::to_value(cut).map_err(unavailable)?;
    Ok(Some(WorkspaceRestore::Manifest { bucket, key, body }))
}

/// The only publisher. A failed PUT or lost process rolls the claim back.
/// The supervisor, a request replay and the periodic sweep all converge here.
pub(super) async fn finish_restore(deps: &EngineDeps, id: &str) -> Result<(), Problem> {
    finish_restore_checked(deps, id).await.map_err(unavailable)
}

pub(super) async fn finish_restore_checked(
    deps: &EngineDeps,
    id: &str,
) -> Result<(), super::SupError> {
    let mut tx = deps.store.engine_tx().await?;
    if let Some(work) = execution::take_restore(&mut tx, id).await? {
        match work {
            WorkspaceRestore::Manifest { bucket, key, body } => {
                let archive = deps
                    .archive
                    .as_ref()
                    .ok_or_else(|| "workspace archive unavailable".to_owned())?;
                journal::write_object(
                    archive.stores(),
                    &bucket,
                    &key,
                    serde_json::to_vec(&body).map_err(|e| e.to_string())?.into(),
                )
                .await
                .map_err(|e| e.to_string())?;
            }
            WorkspaceRestore::Retire { namespace, pvc } => {
                deps.backend
                    .delete_workspace_pvc(&namespace, &pvc)
                    .await
                    .map_err(|e| e.to_string())?;
            }
        }
    }
    tx.commit().await.map_err(super::SupError::from)
}

pub(super) async fn recover(deps: &EngineDeps) {
    let pending = match deps.store.engine_conn().await {
        Ok(mut conn) => execution::interrupted(&mut conn).await,
        Err(error) => {
            warn!(%error,"cannot scan workspace restorations");
            return;
        }
    };
    match pending {
        Ok(ids) => {
            for id in ids {
                if let Err(error) = finish_restore(deps, &id).await {
                    warn!(%id,?error,"workspace remains restoring");
                }
            }
        }
        Err(error) => warn!(%error,"cannot scan workspace restorations"),
    }
}

/// Stops the session's live pod and waits until the backend no longer knows
/// it (§11a.7), on no connection and no lock of the rewind's: the supervisor
/// must stay free to record a replacement pod while the wait runs (§11a.5).
/// Nothing else in the rewind has happened yet — no cut, no supersede, no
/// event — so a pod that stays past the configured bound refuses the call
/// with the session exactly as it was, ready to retry.
async fn stop_pod(deps: &Arc<EngineDeps>, pod: &Value) -> Result<(), Problem> {
    let handle = Handle(pod.clone());
    if let Err(err) = deps.backend.finish(&handle).await {
        warn!(error = %err, "stopping the session pod for a rewind failed");
    }
    let deadline = Instant::now() + deps.cfg.session_pod_wait;
    let mut locate_error;
    loop {
        locate_error = match deps.backend.locate(&handle).await {
            Ok(None) => return Ok(()),
            // A locate error is not proof the pod is alive; it is retried
            // until the bound, the same way the supervisor treats one.
            Ok(Some(_)) => None,
            Err(err) => Some(err.to_string()),
        };
        let now = Instant::now();
        if now >= deadline {
            if let Some(err) = &locate_error {
                warn!(error = %err, "locating the stopped session pod kept failing");
            }
            return Err(unavailable(
                "the session pod did not stop in time; retry the rewind",
            ));
        }
        tokio::time::sleep(Duration::from_millis(250).min(deadline - now)).await;
    }
}

/// The coordinates and body of one rewind's log event (§11a.7).
struct Rewound<'a> {
    org: &'a OrgName,
    project: &'a ProjectName,
    agent: &'a AgentName,
    session: &'a SessionId,
    state: SessionState,
    to_turn: u32,
    restore: Restore,
    superseded: &'a [Value],
}

/// The rewind's log event: the session's current state plus the turns it
/// dropped (§11a.7). Returns the event as stored, whose id names the rewind.
async fn emit_rewound(
    conn: &mut sqlx::PgConnection,
    rewound: &Rewound<'_>,
) -> Result<CloudEvent, Problem> {
    let event = CloudEvent::new(
        source(rewound.org, rewound.project),
        session_resource(rewound.agent, rewound.session),
        SESSION_V1,
        0,
        json!({
            "state": rewound.state.as_str(),
            "session": rewound.session.to_string(),
            "rewound": {
                "toTurn": rewound.to_turn,
                "restore": rewound.restore.as_str(),
                "superseded": rewound.superseded,
            },
        }),
    );
    sessions::append_event(
        conn,
        rewound.session,
        event,
        Some(&session_subject(
            rewound.org,
            rewound.project,
            rewound.agent,
            rewound.session,
        )),
    )
    .await
    .map_err(unavailable)
}
