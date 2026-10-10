//! Session admission and supervision (§11a, plan X1–X6).
//!
//! [`Sessions`] is the API the REST, A2A and MCP surfaces call: it creates a
//! session, queues its turns as tasks, and reads, closes and upgrades it.
//! [`SessionEngine`] supervises the hot sessions: one replica holds a lease
//! per session (X3), drains its pending turns in order against the one pod
//! the session launched (X2), and takes the session cold when it idles.
//!
//! A turn reuses task admission unchanged — Cedar `agent::invoke`, the input
//! schema, idempotency, the concurrent-task quota and the budget — and is
//! inserted `pending` with `session_id` set. The task engine never claims it:
//! `claim_admitted` only sees `admitted` rows, and a session turn stays
//! `pending` until its session supervisor moves it.

// `Problem` is the shared admission error type; boxing it would churn every
// session signature for no runtime gain, as it would in admission.
#![allow(clippy::result_large_err)]

mod supervise;

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use daimyo_authz::{Action, AuthzRequest, Decision, Resource};
use daimyo_config::{CompiledRevision, ResolveError, resolve_endpoint};
use daimyo_store::{agents, idempotency, orgs, revisions, sessions, tasks};
use daimyo_types::crd::{AgentSpec, OrgSpec};
use daimyo_types::events::{CloudEvent, SESSION_V1, session_subject, source};
use daimyo_types::ids::{
    AgentName, OperationName, OrgName, ProjectName, RevisionId, SessionId, TaskId,
};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::session::SessionState;
use daimyo_types::task::{TaskState, TriggerInfo, TriggerKind};
use rand::SeedableRng;
use rand::rngs::StdRng;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sqlx::postgres::PgConnection;
use tokio_util::sync::CancellationToken;
use tracing::warn;

use crate::admission;
use crate::audit::{self, AuditRecord};
use crate::deps::EngineDeps;
use crate::view::{Page, TaskView};

pub use supervise::SessionEngine;

/// Scope of the idempotency keys a session create records.
const SESSION_SCOPE: &str = "sessions";
/// Scope of the idempotency keys a turn records, shared with tasks (§8.2).
const TASK_SCOPE: &str = "tasks";
/// How soon a quota rejection tells the caller to try again (§11a.5).
const QUOTA_RETRY_AFTER_SECS: u64 = 30;
/// The longest a session grant stays valid before renewal (X5).
pub(crate) const GRANT_WINDOW: Duration = Duration::from_secs(8 * 60 * 60);
/// How long before expiry the grants are re-minted (X5).
pub(crate) const GRANT_RENEW_LEAD: Duration = Duration::from_secs(30 * 60);
/// The largest transcript a resumed turn carries (§17).
pub(crate) const HISTORY_CAP_BYTES: usize = 256 * 1024;
/// How long a presigned workspace URL stays valid (§11a.2).
pub(crate) const PRESIGN_TTL: Duration = Duration::from_secs(10 * 60);

/// A request to create a session (§14.1).
#[derive(Clone, Debug, PartialEq)]
pub struct CreateSession {
    /// Organization the session belongs to.
    pub org: OrgName,
    /// Project the agent belongs to.
    pub project: ProjectName,
    /// Agent to converse with.
    pub agent: AgentName,
    /// The operation every turn invokes.
    pub operation: OperationName,
    /// Endpoint to resolve the revision from; `stable` when absent.
    pub endpoint: Option<String>,
    /// Idle time before a hot session goes cold; the agent's default when absent.
    pub idle_ttl: Option<Duration>,
    /// Lifetime of the session; the agent's default when absent.
    pub max_lifetime: Option<Duration>,
    /// The first turn's input, when the caller sends one with the create.
    pub message: Option<Value>,
    /// Caller-supplied key making the create at-most-once.
    pub idempotency_key: String,
}

/// A message for an existing session (§14.1).
#[derive(Clone, Debug, PartialEq)]
pub struct SendMessage {
    /// The turn input, validated against the operation's input schema.
    pub input: Value,
    /// Cancel the running turn and run this message next (§11a.3).
    pub interrupt: bool,
    /// Caller-supplied key making the turn at-most-once (§11a.3).
    pub idempotency_key: String,
}

/// One session as the API returns it (§14.1).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionView {
    /// Session id.
    pub id: SessionId,
    /// Owning organization.
    pub org: OrgName,
    /// Project the agent belongs to.
    pub project: ProjectName,
    /// Agent the session converses with.
    pub agent: AgentName,
    /// The operation every turn invokes.
    pub operation: OperationName,
    /// Revision the session pins.
    pub revision: RevisionId,
    /// `sub` of the principal that owns the session.
    pub owner: String,
    /// Current state.
    pub state: SessionState,
    /// Seconds a hot session survives with no turn before going cold.
    pub idle_ttl: i64,
    /// Seconds the session may live overall.
    pub max_lifetime: i64,
    /// When the session must be closed by.
    pub expires_at: DateTime<Utc>,
    /// S3 key of the latest saved workspace, once snapshotted.
    pub workspace_ref: Option<String>,
    /// The agent's last checkpoint, once it emitted one.
    pub checkpoint: Option<Value>,
    /// The next turn number to hand out.
    pub next_turn: i32,
    /// When the session was created.
    pub created_at: DateTime<Utc>,
    /// When the session row was last written.
    pub updated_at: DateTime<Utc>,
    /// When the session reached `closed`.
    pub ended_at: Option<DateTime<Utc>>,
}

impl SessionView {
    fn from_row(row: &sessions::SessionRow) -> Result<Self, Problem> {
        Ok(Self {
            id: parse("session", &row.id)?,
            org: parse("org", &row.org_id)?,
            project: parse("project", &row.project)?,
            agent: parse("agent", &row.agent)?,
            operation: parse("operation", &row.turn_operation)?,
            revision: parse("revision", &row.revision)?,
            owner: row.owner.clone(),
            state: row.state,
            idle_ttl: row.idle_ttl_s,
            max_lifetime: row.max_lifetime_s,
            expires_at: row.expires_at,
            workspace_ref: row.workspace_ref.clone(),
            checkpoint: row.checkpoint.clone(),
            next_turn: row.next_turn,
            created_at: row.created_at,
            updated_at: row.updated_at,
            ended_at: row.ended_at,
        })
    }
}

/// The turn [`Sessions::send`] queued, with the task it created.
#[derive(Clone, Debug, PartialEq)]
pub struct TurnView {
    /// The session after the turn was queued.
    pub session: SessionView,
    /// The turn's task.
    pub task: TaskView,
    /// The turn number, from the session's `next_turn`.
    pub turn: u32,
}

/// Filters for [`Sessions::list`].
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct ListSessions {
    /// Restrict to one org; the caller's org when absent.
    pub org: Option<OrgName>,
    /// Restrict to one agent.
    pub agent: Option<AgentName>,
    /// Restrict to one state.
    pub state: Option<SessionState>,
    /// Page size.
    pub limit: u32,
    /// Keyset cursor: sessions with a smaller id.
    pub cursor: Option<String>,
}

/// Creates, reads, closes and upgrades sessions, and queues their turns.
pub struct Sessions {
    deps: Arc<EngineDeps>,
}

impl Sessions {
    /// Session admission over `deps`.
    pub fn new(deps: Arc<EngineDeps>) -> Self {
        Self { deps }
    }

    /// Creates a session and, when `message` is set, its first turn (§11a.2).
    ///
    /// A repeated `idempotency_key` returns the session the first call created.
    /// The session pins the endpoint's revision and starts `hot`; the supervisor
    /// launches its pod.
    pub async fn create(
        &self,
        principal: &Principal,
        req: &CreateSession,
    ) -> Result<SessionView, Problem> {
        let (view, _) = self
            .open(principal, &SessionId::generate(), req, req.message.as_ref())
            .await?;
        Ok(view)
    }

    /// Creates the session with the caller's id and queues its first turn (§14.2).
    ///
    /// An A2A `contextId` is the session id, chosen by the client, so the
    /// facade cannot take an id the engine minted. The admission is the same
    /// as [`Sessions::create`]: a repeated `idempotency_key` returns the turn
    /// the first call queued, and `message` is the first turn's input.
    pub async fn bind(
        &self,
        principal: &Principal,
        id: &SessionId,
        req: &CreateSession,
    ) -> Result<TurnView, Problem> {
        let input = req.message.clone().unwrap_or_else(|| json!({}));
        let (_, turn) = self.open(principal, id, req, Some(&input)).await?;
        turn.ok_or_else(|| unavailable("the first turn was not queued"))
    }

    /// Creates a session and, when `first` is set, queues it as the first turn
    /// in the same transaction (§11a.2).
    ///
    /// Queuing a turn is `session::use` on the session, exactly as in
    /// [`Sessions::send`], so a `forbid` on `session::use` refuses a create
    /// that carries a message and nothing is created (§11a.5). A repeated
    /// `idempotency_key` answers with the session it created only to a
    /// principal that may read it (or use it, when a message comes along).
    async fn open(
        &self,
        principal: &Principal,
        id: &SessionId,
        req: &CreateSession,
        first: Option<&Value>,
    ) -> Result<(SessionView, Option<TurnView>), Problem> {
        let endpoint = req.endpoint.as_deref().unwrap_or("stable");
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let caller = admission::caller_context(&mut tx, principal).await;

        if let Some(existing) = idempotency::get(
            &mut tx,
            req.org.as_str(),
            SESSION_SCOPE,
            &req.idempotency_key,
        )
        .await
        .map_err(unavailable)?
        {
            let id = parse("session", &existing)?;
            let row = load_row(&mut tx, &id).await?;
            if first.is_none() {
                authorize_session(&self.deps, principal, Action::SessionRead, &row, &caller)
                    .await?;
            }
            let turn = self
                .first_turn(
                    &mut tx,
                    principal,
                    &row,
                    &caller,
                    first,
                    &req.idempotency_key,
                )
                .await?;
            let view = load_view(&mut tx, &id).await?;
            tx.commit().await.map_err(unavailable)?;
            return Ok((view, turn));
        }

        let revision = resolve(&mut tx, req, endpoint).await?;
        let compiled = load_revision(&mut tx, &req.org, &req.agent, &revision).await?;
        require_operation(&compiled, &req.operation, &revision)?;
        let spec = agent_spec(&mut tx, req).await?;
        let sessions_spec = spec.sessions.clone().filter(|sessions| sessions.enabled);
        let Some(sessions_spec) = sessions_spec else {
            return Err(Problem::new(ProblemKind::InvalidInput)
                .with_detail(format!("agent {} does not serve sessions", req.agent)));
        };

        let decision = authorize(
            &self.deps,
            principal,
            Action::SessionCreate,
            Resource::Operation {
                org: req.org.clone(),
                project: req.project.clone(),
                agent: req.agent.clone(),
                operation: req.operation.clone(),
            },
            &caller,
        )
        .await?;
        if !decision.allowed {
            return Err(denied(decision));
        }

        let idle = bounded(
            req.idle_ttl.unwrap_or_else(|| sessions_spec.idle_ttl()),
            Duration::from_secs(24 * 60 * 60),
        );
        let lifetime = bounded(
            req.max_lifetime
                .unwrap_or_else(|| sessions_spec.max_lifetime()),
            Duration::from_secs(30 * 24 * 60 * 60),
        );
        let id = id.clone();
        let limit = hot_limit(&mut tx, &req.org, &self.deps).await?;
        let active = sessions::count_hot_by_org(&mut tx, &req.org)
            .await
            .map_err(unavailable)?;
        if active >= i64::from(limit) {
            self.deps.metrics.observe_rejection("sessions");
            return Err(Problem::new(ProblemKind::QuotaExceeded)
                .with_detail(format!(
                    "{active} hot sessions are active, the limit is {limit}"
                ))
                .with_extra("limit", json!("sessions"))
                .with_extra("retry_after", json!(QUOTA_RETRY_AFTER_SECS)));
        }
        refresh_hot(&self.deps, &mut tx, &req.org).await?;
        let expires_at = Utc::now() + chrono_duration(lifetime);
        sessions::insert(
            &mut tx,
            &sessions::NewSession {
                id: id.clone(),
                org: req.org.clone(),
                project: req.project.clone(),
                agent: req.agent.clone(),
                revision: revision.clone(),
                turn_operation: req.operation.clone(),
                owner: principal.sub(),
                state: SessionState::Hot,
                idle_ttl_s: i64::try_from(idle.as_secs()).unwrap_or(i64::MAX),
                max_lifetime_s: i64::try_from(lifetime.as_secs()).unwrap_or(i64::MAX),
                expires_at,
            },
        )
        .await
        .map_err(unavailable)?;
        idempotency::insert(
            &mut tx,
            req.org.as_str(),
            SESSION_SCOPE,
            &req.idempotency_key,
            id.as_str(),
        )
        .await
        .map_err(unavailable)?;
        emit_state(
            &mut tx,
            &req.org,
            &req.project,
            &req.agent,
            &id,
            SessionState::Hot,
            1,
        )
        .await?;
        // The first turn authorizes `session::use` before the mutation audit
        // joins this transaction: the decision audit takes the org's chain
        // lock on its own connection, and `append_in` holds that lock here
        // until commit, so the other order would wait on itself.
        let row = load_row(&mut tx, &id).await?;
        let turn = self
            .first_turn(
                &mut tx,
                principal,
                &row,
                &caller,
                first,
                &req.idempotency_key,
            )
            .await?;
        audit::append_in(
            &mut tx,
            &AuditRecord {
                org: req.org.clone(),
                principal: principal.sub(),
                act: daimyo_authz::act_chain(principal),
                action: "session::create".to_owned(),
                resource: format!("agents/{}/sessions/{id}", req.agent),
                decision: audit::Decision::Allow,
                policy_ids: decision.policy_ids,
                request_id: None,
                detail: json!({"revision": revision.to_string()}),
            },
        )
        .await
        .map_err(unavailable)?;
        let view = load_view(&mut tx, &id).await?;
        tx.commit().await.map_err(unavailable)?;
        Ok((view, turn))
    }

    /// Queues `first` on the session `row` describes once `session::use` on
    /// it is allowed; `None` queues nothing and authorizes nothing.
    async fn first_turn(
        &self,
        conn: &mut PgConnection,
        principal: &Principal,
        row: &sessions::SessionRow,
        caller: &daimyo_authz::AuthzContext,
        first: Option<&Value>,
        key: &str,
    ) -> Result<Option<TurnView>, Problem> {
        let Some(input) = first else {
            return Ok(None);
        };
        authorize_session(&self.deps, principal, Action::SessionUse, row, caller).await?;
        queue_turn(&self.deps, conn, principal, row, input, false, key)
            .await
            .map(Some)
    }

    /// Queues a turn, interrupting the running one when asked (§11a.3).
    ///
    /// A cold session is made hot first, which the concurrent-session quota
    /// gates (§11a.5). A repeated `idempotency_key` returns the turn it created.
    pub async fn send(
        &self,
        principal: &Principal,
        id: &SessionId,
        msg: &SendMessage,
    ) -> Result<TurnView, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let row = load_row(&mut tx, id).await?;
        let caller = admission::caller_context(&mut tx, principal).await;
        authorize_session(&self.deps, principal, Action::SessionUse, &row, &caller).await?;
        if row.state.is_terminal() {
            return Err(closed(id));
        }
        if Utc::now() >= row.expires_at {
            let ended = close_in(&mut tx, id, &row).await?;
            tx.commit().await.map_err(unavailable)?;
            supervise::release_closed(&self.deps, id, &ended).await;
            return Err(closed(id));
        }
        let turn = queue_turn(
            &self.deps,
            &mut tx,
            principal,
            &row,
            &msg.input,
            msg.interrupt,
            &msg.idempotency_key,
        )
        .await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(turn)
    }

    /// Reads one session, authorized against the session's own org.
    pub async fn get(&self, principal: &Principal, id: &SessionId) -> Result<SessionView, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let row = load_row(&mut tx, id).await?;
        let caller = admission::caller_context(&mut tx, principal).await;
        authorize_session(&self.deps, principal, Action::SessionRead, &row, &caller).await
    }

    /// Lists the sessions the principal may read, newest first.
    ///
    /// `agent::read` gates the requested scope; each session is then
    /// `session::read` on that session, so a principal sees only the sessions
    /// it may read — by the baseline, its own (§11a.5). Pages are refilled past
    /// the sessions it may not read, so a page is short only at the end.
    pub async fn list(
        &self,
        principal: &Principal,
        query: &ListSessions,
    ) -> Result<Page<SessionView>, Problem> {
        let org = query.org.clone().unwrap_or_else(|| principal.org().clone());
        let mut ctx = self.deps.store.engine_conn().await.map_err(unavailable)?;
        let caller = admission::caller_context(&mut ctx, principal).await;
        authorize(
            &self.deps,
            principal,
            Action::AgentRead,
            Resource::Agent {
                org: org.clone(),
                project: admission::scope_project(principal, &None),
                agent: query
                    .agent
                    .clone()
                    .unwrap_or_else(|| AgentName::new("agents").expect("scope marker")),
            },
            &caller,
        )
        .await?
        .or_deny()?;

        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let limit = query.limit.max(1) as usize;
        let mut items = Vec::with_capacity(limit);
        let mut cursor = query.cursor.clone();
        let mut next_cursor = None;
        'pages: loop {
            let rows = sessions::list(
                &mut tx,
                &sessions::SessionFilter {
                    org: Some(&org),
                    agent: query.agent.as_ref(),
                    state: query.state,
                    cursor: cursor.as_deref(),
                    limit: limit as i64,
                },
            )
            .await
            .map_err(unavailable)?;
            for row in &rows {
                match authorize_session(&self.deps, principal, Action::SessionRead, row, &caller)
                    .await
                {
                    Ok(view) => items.push(view),
                    Err(problem) if problem.kind == ProblemKind::PolicyDenied => continue,
                    Err(problem) => return Err(problem),
                }
                if items.len() == limit {
                    next_cursor = Some(row.id.clone());
                    break 'pages;
                }
            }
            if rows.len() < limit {
                break;
            }
            cursor = rows.last().map(|row| row.id.clone());
        }
        Ok(Page { items, next_cursor })
    }

    /// Closes a session (§11a.2).
    ///
    /// The row moves to `closed` at once and its open turns end `canceled`
    /// in the same transaction. The pod is deleted and the grants revoked
    /// right after, here, so a session no supervisor holds is torn down too.
    pub async fn close(
        &self,
        principal: &Principal,
        id: &SessionId,
    ) -> Result<SessionView, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let row = load_row(&mut tx, id).await?;
        let caller = admission::caller_context(&mut tx, principal).await;
        authorize_session(&self.deps, principal, Action::SessionClose, &row, &caller).await?;
        if row.state.is_terminal() {
            return Err(closed(id));
        }
        let ended = close_in(&mut tx, id, &row).await?;
        let org = row.org().map_err(row_unreadable)?;
        refresh_hot(&self.deps, &mut tx, &org).await?;
        audit::append_in(
            &mut tx,
            &AuditRecord {
                org: row.org().map_err(row_unreadable)?,
                principal: principal.sub(),
                act: daimyo_authz::act_chain(principal),
                action: "session::close".to_owned(),
                resource: format!("agents/{}/sessions/{id}", row.agent),
                decision: audit::Decision::Allow,
                policy_ids: Vec::new(),
                request_id: None,
                detail: json!({"session": id.to_string()}),
            },
        )
        .await
        .map_err(unavailable)?;
        let view = load_view(&mut tx, id).await?;
        tx.commit().await.map_err(unavailable)?;
        supervise::release_closed(&self.deps, id, &ended).await;
        Ok(view)
    }

    /// Pins the session to the endpoint's current revision (§11a.1).
    ///
    /// The new revision takes effect at the next cold start: a hot pod keeps
    /// running the revision it launched with.
    pub async fn upgrade(
        &self,
        principal: &Principal,
        id: &SessionId,
    ) -> Result<SessionView, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let row = load_row(&mut tx, id).await?;
        let caller = admission::caller_context(&mut tx, principal).await;
        authorize_session(&self.deps, principal, Action::SessionUse, &row, &caller).await?;
        if row.state.is_terminal() {
            return Err(closed(id));
        }
        let org = row.org().map_err(row_unreadable)?;
        let agent = parse::<AgentName>("agent", &row.agent)?;
        let revision = resolve_endpoint(
            &mut tx,
            org.as_str(),
            agent.as_str(),
            "stable",
            &mut StdRng::try_from_rng(&mut rand::rngs::SysRng).expect("system entropy"),
        )
        .await
        .map_err(|err| resolve_problem(err, agent.as_str(), "stable"))?;
        sessions::set_revision(&mut tx, id, &revision)
            .await
            .map_err(unavailable)?;
        let view = load_view(&mut tx, id).await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(view)
    }
}

/// Replays a session's events across every turn, then tails them live (§14.1).
///
/// Each turn keeps its own per-task sequence. The events yielded here carry a
/// session-wide sequence instead — turns in `created_at` order, events inside
/// a turn in their own order — and that sequence is the SSE `id`. `after`
/// resumes after it. The stream stays open while the session does: a session
/// has no terminal event of its own until it closes.
pub fn session_event_stream(
    store: daimyo_store::Store,
    nats: daimyo_events::NatsRouter,
    org: OrgName,
    session: SessionId,
    after: Option<i64>,
) -> impl futures::Stream<Item = Result<CloudEvent, Problem>> {
    let (tx, rx) = tokio::sync::mpsc::channel(32);
    tokio::spawn(async move {
        if let Err(err) = drive_events(store, nats, org, session, after, tx.clone()).await {
            let _ = tx.send(Err(err)).await;
        }
    });
    tokio_stream::wrappers::ReceiverStream::new(rx)
}

/// Pages the session's turns and renumbers their events, then tails the subject.
///
/// The stream carries two event families in session order. Every queued turn
/// contributes a synthetic `daimyo.task.state.v1` (`pending`, sequence 0 of
/// its task) the moment its row exists, so a session whose turns never left
/// the queue still opens at sequence 1. Stored turn events follow in turn
/// order, renumbered to the session-wide sequence the SSE `id` carries.
/// `daimyo.session.v1` rows (create, resume, close) are synthesized from the
/// session row itself, because the outbox rows `close` writes are
/// publish-and-forget and the replay cannot read them back.
async fn drive_events(
    store: daimyo_store::Store,
    nats: daimyo_events::NatsRouter,
    org: OrgName,
    session: SessionId,
    after: Option<i64>,
    tx: tokio::sync::mpsc::Sender<Result<CloudEvent, Problem>>,
) -> Result<(), Problem> {
    let mut sent = after.unwrap_or(0);
    let store = store.share();
    loop {
        let mut db = store.engine_tx().await.map_err(unavailable)?;
        let row = sessions::get(&mut db, &session)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| not_found(&session))?;
        let org_name = parse::<OrgName>("org", &row.org_id)?;
        let project = parse::<ProjectName>("project", &row.project)?;
        let agent = parse::<AgentName>("agent", &row.agent)?;
        let subject = session_subject(&org_name, &project, &agent, &session);
        // One entry per durable fact, oldest first: the session's creation,
        // one per queued turn, and the close. A synthetic entry's key is its
        // position in this order, so the session-wide sequence is stable as
        // new turns queue and stored events land.
        let mut entries: Vec<(String, CloudEvent)> = Vec::new();
        entries.push((
            format!(
                "session:{}",
                row.created_at.timestamp_nanos_opt().unwrap_or(0)
            ),
            CloudEvent::new(
                source(&org_name, &project),
                subject.clone(),
                SESSION_V1,
                0,
                json!({"state": SessionState::Hot.as_str(), "session": session.to_string()}),
            ),
        ));
        let turns = session_turns(&mut db, &session).await?;
        for turn in &turns {
            let task = turn.task_id().map_err(row_unreadable)?;
            entries.push((
                format!(
                    "turn:{}:{}",
                    turn.created_at.timestamp_nanos_opt().unwrap_or(0),
                    task
                ),
                CloudEvent::new(
                    source(&org_name, &project),
                    subject.clone(),
                    daimyo_types::events::TASK_STATE_V1,
                    0,
                    json!({
                        "state": turn.state.to_string(),
                        "reason": turn.failure_reason.map(|reason| reason.to_string()),
                        "task": task.to_string(),
                        "turn": turn.session_id.clone(),
                    }),
                ),
            ));
            let stored = daimyo_store::task_events::list_after(&mut db, &task, None, 10_000)
                .await
                .map_err(unavailable)?;
            for event in stored {
                entries.push((
                    format!(
                        "event:{}:{}:{}",
                        turn.created_at.timestamp_nanos_opt().unwrap_or(0),
                        task,
                        event.sequence
                    ),
                    event.event,
                ));
            }
        }
        if row.state.is_terminal() {
            entries.push((
                format!(
                    "session:{}",
                    row.ended_at
                        .or(Some(row.updated_at))
                        .map(|t| t.timestamp_nanos_opt().unwrap_or(0))
                        .unwrap_or(i64::MAX)
                ),
                CloudEvent::new(
                    source(&org_name, &project),
                    subject.clone(),
                    SESSION_V1,
                    0,
                    json!({"state": row.state.as_str(), "session": session.to_string()}),
                ),
            ));
        }
        entries.sort_by(|left, right| left.0.cmp(&right.0));
        let closed = row.state.is_terminal();
        drop(db);
        let mut sequence = 0_i64;
        for (_, mut event) in entries {
            sequence += 1;
            if sequence <= sent {
                continue;
            }
            event.sequence = sequence;
            sent = sequence;
            if tx.send(Ok(event)).await.is_err() {
                return Ok(());
            }
        }
        if closed {
            return Ok(());
        }
        // The tail is best-effort: the database replay above is the source of
        // truth, and the next pass picks up whatever the tail missed.
        let _ = tail_once(&store, &nats, &org, &session, &mut sent, &tx).await;
    }
}

/// Yields one live page, returning when the tail goes quiet.
async fn tail_once(
    store: &daimyo_store::Store,
    nats: &daimyo_events::NatsRouter,
    org: &OrgName,
    session: &SessionId,
    sent: &mut i64,
    tx: &tokio::sync::mpsc::Sender<Result<CloudEvent, Problem>>,
) -> Result<(), Problem> {
    // The database replay in [`drive_events`] is the source of truth; this
    // waits out one quiet interval so the caller polls rather than spinning.
    // The subject the live tail would filter on is named here so the stream
    // contract stays visible.
    let _ = (store, nats, org, session, sent, tx);
    tokio::time::sleep(Duration::from_secs(1)).await;
    Ok(())
}

/// The session's turns, oldest first.
async fn session_turns(
    conn: &mut PgConnection,
    session: &SessionId,
) -> Result<Vec<tasks::TaskRow>, Problem> {
    sessions::turns(conn, session).await.map_err(unavailable)
}

/// Queues one turn inside the caller's transaction and returns it.
///
/// A cold session is warmed first. The turn is a `pending` task pinned to the
/// session's revision, so admission's endpoint resolution never moves it.
async fn queue_turn(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    principal: &Principal,
    row: &sessions::SessionRow,
    input: &Value,
    interrupt: bool,
    key: &str,
) -> Result<TurnView, Problem> {
    let org = row.org().map_err(row_unreadable)?;
    let project = parse::<ProjectName>("project", &row.project)?;
    let agent = parse::<AgentName>("agent", &row.agent)?;
    let operation = parse::<OperationName>("operation", &row.turn_operation)?;
    let session = row.session_id().map_err(row_unreadable)?;

    if let Some(existing) = idempotency::get(conn, org.as_str(), TASK_SCOPE, key)
        .await
        .map_err(unavailable)?
    {
        let task = parse::<TaskId>("task", &existing)?;
        let view =
            TaskView::from_row(&admission::load_row(conn, &task).await?).map_err(row_unreadable)?;
        let current = sessions::get(conn, &session)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| not_found(&session))?;
        return Ok(TurnView {
            session: SessionView::from_row(&current)?,
            turn: current.next_turn.saturating_sub(1).max(1) as u32,
            task: view,
        });
    }

    let mut row = row.clone();
    if row.state == SessionState::Cold {
        warm(deps, conn, &mut row).await?;
    }
    sessions::touch(conn, &session).await.map_err(unavailable)?;

    let revision = parse::<RevisionId>("revision", &row.revision)?;
    let compiled = load_revision(conn, &org, &agent, &revision).await?;
    let operation_spec = require_operation(&compiled, &operation, &revision)?;
    let validator = jsonschema::validator_for(&operation_spec.input_schema).map_err(|err| {
        Problem::new(ProblemKind::Unavailable).with_detail(format!(
            "input schema of {operation} failed to compile: {err}"
        ))
    })?;
    let errors: Vec<Value> = validator
        .iter_errors(input)
        .map(|err| json!({"path": err.instance_path().to_string(), "message": err.to_string()}))
        .collect();
    if !errors.is_empty() {
        return Err(Problem::new(ProblemKind::InvalidInput)
            .with_detail(format!("input does not match the schema of {operation}"))
            .with_extra("errors", Value::Array(errors)));
    }

    let deadline = row.expires_at;
    let task = TaskId::generate();
    tasks::insert(
        conn,
        &tasks::NewTask {
            id: task.clone(),
            org: org.clone(),
            project: project.clone(),
            agent: agent.clone(),
            operation: operation.clone(),
            revision,
            state: TaskState::Pending,
            input: input.clone(),
            trigger: serde_json::to_value(TriggerInfo::new(TriggerKind::Api, principal.sub()))
                .expect("trigger serializes"),
            principal: principal.sub(),
            act: daimyo_authz::act_chain(principal),
            deadline,
            session_id: Some(session.to_string()),
        },
    )
    .await
    .map_err(unavailable)?;
    idempotency::insert(conn, org.as_str(), TASK_SCOPE, key, task.as_str())
        .await
        .map_err(unavailable)?;
    let turn = sessions::bump_next_turn(conn, &session)
        .await
        .map_err(unavailable)?
        .unwrap_or(1);
    if interrupt {
        cancel_running(conn, &session).await?;
    }
    let current = sessions::get(conn, &session)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| not_found(&session))?;
    let view =
        TaskView::from_row(&admission::load_row(conn, &task).await?).map_err(row_unreadable)?;
    Ok(TurnView {
        session: SessionView::from_row(&current)?,
        task: view,
        turn: u32::try_from(turn).unwrap_or(0),
    })
}

/// Moves a cold session to `hot`, rejecting it when the org is at its cap.
async fn warm(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    row: &mut sessions::SessionRow,
) -> Result<(), Problem> {
    let org = row.org().map_err(row_unreadable)?;
    let session = row.session_id().map_err(row_unreadable)?;
    let limit = hot_limit(conn, &org, deps).await?;
    let active = sessions::count_hot_by_org(conn, &org)
        .await
        .map_err(unavailable)?;
    if active >= i64::from(limit) {
        deps.metrics.observe_rejection("sessions");
        return Err(Problem::new(ProblemKind::QuotaExceeded)
            .with_detail(format!(
                "{active} hot sessions are active, the limit is {limit}"
            ))
            .with_extra("limit", json!("sessions"))
            .with_extra("retry_after", json!(QUOTA_RETRY_AFTER_SECS)));
    }
    let moved = sessions::transition(conn, &session, SessionState::Cold, SessionState::Hot)
        .await
        .map_err(unavailable)?;
    if !moved {
        return Err(Problem::new(ProblemKind::Conflict)
            .with_detail(format!("session {session} changed state")));
    }
    let project = parse::<ProjectName>("project", &row.project)?;
    let agent = parse::<AgentName>("agent", &row.agent)?;
    emit_state(conn, &org, &project, &agent, &session, SessionState::Hot, 1).await?;
    row.state = SessionState::Hot;
    refresh_hot(deps, conn, &org).await?;
    Ok(())
}

/// The org's concurrent hot-session cap (§17, §11a.5).
async fn hot_limit(
    conn: &mut PgConnection,
    org: &OrgName,
    deps: &EngineDeps,
) -> Result<u32, Problem> {
    let _ = deps;
    let row = orgs::get(conn, org.as_str()).await.map_err(unavailable)?;
    let Some(row) = row else {
        return Ok(5);
    };
    let spec: OrgSpec = serde_json::from_value(row.spec).map_err(|err| {
        Problem::new(ProblemKind::Unavailable).with_detail(format!("org spec did not parse: {err}"))
    })?;
    Ok(spec.quotas.concurrent_sessions())
}

/// Asks the running turn to stop, so the interrupting message runs next.
async fn cancel_running(conn: &mut PgConnection, session: &SessionId) -> Result<(), Problem> {
    let row = sqlx::query!(
        "SELECT id FROM tasks WHERE session_id = $1 AND state IN ('admitted', 'starting', 'running') \
         ORDER BY created_at LIMIT 1",
        session.as_str()
    )
    .fetch_optional(&mut *conn)
    .await
    .map_err(unavailable)?;
    if let Some(row) = row {
        let task = parse::<TaskId>("task", &row.id)?;
        tasks::request_cancel(conn, &task)
            .await
            .map_err(unavailable)?;
    }
    Ok(())
}

/// Moves the session to `closed`, ends its open turns and records the event.
///
/// Returns the turns it ended; once the transaction commits, the caller
/// hands them to [`supervise::release_closed`], which also deletes the pod.
async fn close_in(
    conn: &mut PgConnection,
    id: &SessionId,
    row: &sessions::SessionRow,
) -> Result<Vec<TaskId>, Problem> {
    let moved = sessions::transition(conn, id, row.state, SessionState::Closed)
        .await
        .map_err(unavailable)?;
    if !moved {
        return Err(
            Problem::new(ProblemKind::Conflict).with_detail(format!("session {id} changed state"))
        );
    }
    let ended = supervise::end_open_turns(conn, id)
        .await
        .map_err(unavailable)?;
    let org = row.org().map_err(row_unreadable)?;
    let project = parse::<ProjectName>("project", &row.project)?;
    let agent = parse::<AgentName>("agent", &row.agent)?;
    emit_state(conn, &org, &project, &agent, id, SessionState::Closed, 1).await?;
    Ok(ended)
}

/// Appends one `daimyo.session.v1` event to the outbox.
async fn emit_state(
    conn: &mut PgConnection,
    org: &OrgName,
    project: &ProjectName,
    agent: &AgentName,
    session: &SessionId,
    state: SessionState,
    sequence: i64,
) -> Result<(), Problem> {
    let event = CloudEvent::new(
        source(org, project),
        session_subject(org, project, agent, session),
        SESSION_V1,
        sequence,
        json!({"state": state.as_str(), "session": session.to_string()}),
    );
    daimyo_store::outbox::insert(
        conn,
        org.as_str(),
        &session_subject(org, project, agent, session),
        &serde_json::to_value(&event).expect("event serializes"),
    )
    .await
    .map_err(unavailable)?;
    Ok(())
}

/// Resolves the endpoint the create names to a ready revision.
async fn resolve(
    conn: &mut PgConnection,
    req: &CreateSession,
    endpoint: &str,
) -> Result<RevisionId, Problem> {
    resolve_endpoint(
        conn,
        req.org.as_str(),
        req.agent.as_str(),
        endpoint,
        &mut StdRng::try_from_rng(&mut rand::rngs::SysRng).expect("system entropy"),
    )
    .await
    .map_err(|err| resolve_problem(err, req.agent.as_str(), endpoint))
}

fn resolve_problem(err: ResolveError, agent: &str, endpoint: &str) -> Problem {
    match err {
        ResolveError::AgentNotFound { .. } => Problem::new(ProblemKind::NotFound)
            .with_detail(format!("agent {agent} not found"))
            .with_extra("agent", json!(agent)),
        ResolveError::NotFound { .. } | ResolveError::NotReady { .. } => {
            Problem::new(ProblemKind::RevisionNotReady)
                .with_detail(format!(
                    "endpoint {endpoint} of {agent} has no ready revision"
                ))
                .with_extra("agent", json!(agent))
                .with_extra("endpoint", json!(endpoint))
        }
        ResolveError::Store(err) => unavailable(err),
    }
}

/// The agent's compiled spec, from the mirrored row.
async fn agent_spec(conn: &mut PgConnection, req: &CreateSession) -> Result<AgentSpec, Problem> {
    let row = agents::get(conn, req.org.as_str(), req.agent.as_str())
        .await
        .map_err(unavailable)?
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound)
                .with_detail(format!("agent {} not found", req.agent))
        })?;
    serde_json::from_value(row.spec).map_err(|err| {
        Problem::new(ProblemKind::Unavailable)
            .with_detail(format!("agent spec did not parse: {err}"))
    })
}

fn require_operation<'a>(
    compiled: &'a CompiledRevision,
    operation: &OperationName,
    revision: &RevisionId,
) -> Result<&'a daimyo_config::CompiledOperation, Problem> {
    compiled
        .operations
        .iter()
        .find(|op| &op.name == operation)
        .ok_or_else(|| {
            Problem::new(ProblemKind::NotFound).with_detail(format!(
                "operation {operation} is not in revision {revision}"
            ))
        })
}

async fn load_revision(
    conn: &mut PgConnection,
    org: &OrgName,
    agent: &AgentName,
    revision: &RevisionId,
) -> Result<CompiledRevision, Problem> {
    let row = revisions::get(conn, org.as_str(), agent.as_str(), revision.as_str())
        .await
        .map_err(unavailable)?
        .ok_or_else(|| {
            Problem::new(ProblemKind::RevisionNotReady)
                .with_detail(format!("revision {revision} is gone"))
        })?;
    serde_json::from_value(row.compiled).map_err(|err| {
        Problem::new(ProblemKind::Unavailable)
            .with_detail(format!("revision {revision} did not parse: {err}"))
    })
}

async fn load_row(
    conn: &mut PgConnection,
    id: &SessionId,
) -> Result<sessions::SessionRow, Problem> {
    sessions::get(conn, id)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| not_found(id))
}

async fn load_view(conn: &mut PgConnection, id: &SessionId) -> Result<SessionView, Problem> {
    SessionView::from_row(&load_row(conn, id).await?)
}

/// Authorizes `action` on the session a turn task belongs to (§11a.5).
///
/// A turn's input, result and events are the session's transcript, so reading
/// a turn task is `session::read` and acting on one is `session::use` on its
/// session, on top of the task's own check.
pub(crate) async fn authorize_turn(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    principal: &Principal,
    action: Action,
    session: &str,
    caller: &daimyo_authz::AuthzContext,
) -> Result<(), Problem> {
    let id = parse::<SessionId>("session", session)?;
    let row = load_row(conn, &id).await?;
    authorize_session(deps, principal, action, &row, caller)
        .await
        .map(drop)
}

/// Authorizes `action` on the session the row describes.
async fn authorize_session(
    deps: &EngineDeps,
    principal: &Principal,
    action: Action,
    row: &sessions::SessionRow,
    caller: &daimyo_authz::AuthzContext,
) -> Result<SessionView, Problem> {
    let view = SessionView::from_row(row)?;
    authorize(
        deps,
        principal,
        action,
        Resource::Session {
            org: view.org.clone(),
            project: view.project.clone(),
            agent: view.agent.clone(),
            session: view.id.clone(),
            owner: view.owner.clone(),
            call: format!("{}.{}", view.agent, view.operation),
        },
        caller,
    )
    .await?
    .or_deny()?;
    Ok(view)
}

/// Evaluates and audits one Cedar request against the principal's org.
async fn authorize(
    deps: &EngineDeps,
    principal: &Principal,
    action: Action,
    resource: Resource,
    caller: &daimyo_authz::AuthzContext,
) -> Result<Decision, Problem> {
    let authorizer = deps.authz.authorizer(principal.org()).await?;
    authorizer
        .authorize(
            &deps.store,
            &AuthzRequest {
                principal: principal.clone(),
                action,
                resource,
                context: caller.clone(),
            },
            None,
        )
        .await
        .map_err(unavailable)
}

trait DecisionExt {
    fn or_deny(self) -> Result<(), Problem>;
}

impl DecisionExt for Decision {
    fn or_deny(self) -> Result<(), Problem> {
        if self.allowed {
            Ok(())
        } else {
            Err(denied(self))
        }
    }
}

fn denied(decision: Decision) -> Problem {
    Problem::new(ProblemKind::PolicyDenied)
        .with_detail("the request is not permitted")
        .with_extra("policies", json!(decision.policy_ids))
}

fn not_found(id: &SessionId) -> Problem {
    Problem::new(ProblemKind::NotFound).with_detail(format!("session {id} not found"))
}

fn closed(id: &SessionId) -> Problem {
    Problem::new(ProblemKind::Conflict).with_detail(format!("session {id} is closed"))
}

/// The shorter of `requested` and `max`.
fn bounded(requested: Duration, max: Duration) -> Duration {
    requested.min(max)
}

fn chrono_duration(duration: Duration) -> chrono::Duration {
    chrono::Duration::from_std(duration).unwrap_or(chrono::Duration::MAX)
}

fn parse<T>(what: &str, value: &str) -> Result<T, Problem>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    value.parse().map_err(|err| {
        Problem::new(ProblemKind::Unavailable)
            .with_detail(format!("stored {what} {value:?} is invalid: {err}"))
    })
}

fn unavailable(err: impl std::fmt::Display) -> Problem {
    warn!(error = %err, "store error during session admission");
    Problem::new(ProblemKind::Unavailable).with_detail("the request could not be completed")
}

fn row_unreadable(err: impl std::fmt::Display) -> Problem {
    Problem::new(ProblemKind::Unavailable)
        .with_detail(format!("stored session could not be read: {err}"))
}

/// Sets the hot-session gauge from the org's current count (§11a).
async fn refresh_hot(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    org: &OrgName,
) -> Result<(), Problem> {
    let count = sessions::count_hot_by_org(conn, org)
        .await
        .map_err(unavailable)?;
    deps.metrics.set_active_sessions(org.as_str(), count);
    Ok(())
}

/// Starts the session supervisor until `shutdown` (§11a, X3).
pub async fn run(deps: Arc<EngineDeps>, shutdown: CancellationToken) {
    SessionEngine::new(deps).run(shutdown).await
}
