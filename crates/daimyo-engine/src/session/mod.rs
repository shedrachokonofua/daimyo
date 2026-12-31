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
//! `claim_admitted`, the adoption scan and `claim_expired` all skip rows with
//! a `session_id`, even while the session supervisor moves the turn through
//! `admitted`, `starting` and `running`.

// `Problem` is the shared admission error type; boxing it would churn every
// session signature for no runtime gain, as it would in admission.
#![allow(clippy::result_large_err)]

pub mod context;
pub mod fork;
pub mod import;
mod machine;
pub mod rewind;
pub mod workspace;
pub mod workspace_compaction;
pub use fork::ForkSession;
pub use import::{ImportSession, ImportSessions, ImportTurn, ImportedSession};
pub use rewind::{Restore, Rewind, RewindMessage, RewindSession};
mod job_approvals;
pub mod jobs;
mod supervise;
mod transcript;

use std::sync::Arc;
use std::time::Duration;

use chrono::{DateTime, Utc};
use daimyo_authz::{Action, AuthzRequest, Decision, Resource};
use daimyo_config::{CompiledRevision, ResolveError, resolve_endpoint};
use daimyo_store::{agents, idempotency, orgs, revisions, session_steers, sessions, tasks, timers};
use daimyo_types::crd::{AgentSpec, AgentTrust, OrgSpec};
use daimyo_types::events::{CloudEvent, SESSION_V1, session_resource, session_subject, source};
use daimyo_types::ids::{
    AgentName, OperationName, OrgName, ProjectName, RevisionId, SessionId, SwarmId, TaskId,
};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::session::{
    MAX_ALARM_MESSAGE_BYTES, MAX_SESSION_ALARM_SECS, MAX_SESSION_ALARMS, MIN_SESSION_ALARM_SECS,
    SessionClosedPolicy, SessionMissingPolicy, SessionState, validate_session_key,
};
use daimyo_types::task::{TaskState, TriggerInfo, TriggerKind};
use daimyo_types::workload::Workload;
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
pub(crate) use supervise::{SupError, org_bucket, release_closed};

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

/// The `reason` a `daimyo.session.v1` event carries when the session it
/// names was evicted to free a hot slot (§11a.2); absent for every other
/// state change, where `null` keeps the idle-timeout reading.
pub(crate) const EVICTED_REASON: &str = "evicted";

/// What woke a cold session and was stamped into its `warm_trigger`: a
/// queued message (the `trigger` label `message` of the cold-resume
/// histogram, §15.4).
pub(crate) const WARMED_BY_MESSAGE: &str = "message";
/// What woke a cold session: a `:warm` (`trigger` label `warm`, §15.4).
pub(crate) const WARMED_BY_WARM: &str = "warm";
/// What woke a cold session: a finished background agent call whose result
/// is owed to the session (§11a.9, `trigger` label `job`).
pub(crate) const WARMED_BY_JOB: &str = "job";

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
    /// File inputs staged into `/workspace/inputs` for the initial message (§8.6).
    /// Rejected with `invalid-input` if non-empty without an initial `message`.
    pub files: Vec<daimyo_types::files::FileInput>,
    /// Grade the first turn's result and iterate on the feedback (§6.4).
    pub outcome: Option<daimyo_types::outcome::ResolvedOutcome>,
    /// Caller-supplied key making the create at-most-once.
    pub idempotency_key: String,
    /// How the session was reached; the first turn's `trigger.kind`.
    pub trigger: TriggerKind,
    /// The memory stores the caller attaches to the session (SPEC-0004),
    /// added to the ones the agent's spec lists.
    pub memory: Vec<daimyo_types::memory::MemoryAttachment>,
    /// Optional stable lookup key scoped to `(org, project, agent, owner)` (SPEC-0005 Stage 2).
    pub key: Option<String>,
    /// Behavior when `key` matches a previously closed session (defaults to `Recreate`).
    pub on_closed: SessionClosedPolicy,
    /// Optional expected revision id; fails with `409 revision_changed` on drift (§8.6).
    pub expected_revision: Option<RevisionId>,
    /// Optional narrow-only subset of the pinned revision's grants (§8.6).
    pub grant_scope: Option<Vec<daimyo_types::crd::GrantSpec>>,
    /// Optional accounting binding fixed for the session's lifetime (§8.3).
    pub accounting: Option<daimyo_types::budget::AccountingBinding>,
}

impl Default for CreateSession {
    fn default() -> Self {
        Self {
            org: OrgName::new("default").expect("valid org"),
            project: ProjectName::new("default").expect("valid project"),
            agent: AgentName::new("default").expect("valid agent"),
            operation: OperationName::new("default").expect("valid operation"),
            endpoint: None,
            idle_ttl: None,
            max_lifetime: None,
            message: None,
            files: Vec::new(),
            outcome: None,
            idempotency_key: String::new(),
            trigger: TriggerKind::Api,
            memory: Vec::new(),
            key: None,
            on_closed: SessionClosedPolicy::Recreate,
            expected_revision: None,
            grant_scope: None,
            accounting: None,
        }
    }
}

/// Request to deliver a turn to a keyed session, creating, reusing, recreating, or
/// dropping according to `on_missing` and `on_closed` (SPEC-0005 Stage 2).
#[derive(Clone, Debug, PartialEq)]
pub struct SendKeyedSession {
    /// Owning organization.
    pub org: OrgName,
    /// Project the agent belongs to.
    pub project: ProjectName,
    /// Agent to converse with.
    pub agent: AgentName,
    /// Turn operation on `agent`.
    pub operation: OperationName,
    /// Endpoint to resolve the revision from when creating; `stable` when absent.
    pub endpoint: Option<String>,
    /// Stable lookup key scoped to `(org, project, agent, owner)`.
    pub key: String,
    /// Behavior when no session exists for `key`.
    pub on_missing: SessionMissingPolicy,
    /// Behavior when the latest session for `key` is closed.
    pub on_closed: SessionClosedPolicy,
    /// Optional idle TTL override when creating a fresh session.
    pub idle_ttl: Option<Duration>,
    /// Optional max lifetime override when creating a fresh session.
    pub max_lifetime: Option<Duration>,
    /// Turn input payload.
    pub input: Value,
    /// Optional outcome grading config for this turn.
    pub outcome: Option<daimyo_types::outcome::ResolvedOutcome>,
    /// Caller-supplied idempotency key for the turn.
    pub idempotency_key: String,
    /// How the turn arrived (`Trigger`, `Workflow`, `Api`, ...).
    pub trigger: TriggerKind,
    /// Optional file inputs for this turn.
    pub files: Vec<daimyo_types::files::FileInput>,
    /// Request-time memory attachments applied if a new session is created.
    pub memory: Vec<daimyo_types::memory::MemoryAttachment>,
    /// Spec-declared memory mounts (from a Workflow or Trigger spec) applied if a new session is created.
    pub declared_memory: Vec<daimyo_types::memory::MemoryMount>,
}

/// Outcome of [`Sessions::send_to_keyed`].
#[derive(Clone, Debug, PartialEq)]
pub enum KeyedSessionOutcome {
    /// A turn was queued (or replayed via idempotency) on the keyed session.
    Started(Box<TurnView>),
    /// No turn was started because policy (`onMissing: drop` or `onClosed: drop`) dropped it.
    Dropped {
        /// Machine-readable reason (`"missing"` or `"closed"`).
        reason: String,
    },
}

/// Request to schedule a durable `session_alarm` timer (SPEC-0005 Stage 2).
#[derive(Clone, Debug, PartialEq)]
pub struct CreateSessionAlarm {
    /// Optional stable alarm name; replaces any open alarm with the same name.
    pub name: Option<String>,
    /// Seconds from now until the alarm fires (mutually exclusive with `fire_at`).
    pub delay_seconds: Option<u64>,
    /// Absolute UTC timestamp when the alarm fires (mutually exclusive with `delay_seconds`).
    pub fire_at: Option<DateTime<Utc>>,
    /// Message delivered back to the session when the alarm fires (<= 4 KiB).
    pub message: String,
    /// Optional opaque structured payload echoed in the alarm delivery (<= 8 KiB).
    pub payload: Option<Value>,
}

/// API projection of an open durable `session_alarm` timer (SPEC-0005 Stage 2).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionAlarmView {
    /// Alarm (timer) id.
    pub id: String,
    /// Session id the alarm will wake.
    pub session_id: SessionId,
    /// When the alarm will fire.
    pub due_at: DateTime<Utc>,
    /// Message delivered when the alarm fires.
    pub message: String,
    /// Optional opaque structured payload.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub payload: Option<Value>,
    /// When the alarm was scheduled.
    pub created_at: DateTime<Utc>,
}

/// A message for an existing session (§14.1).
#[derive(Clone, Debug, PartialEq)]
pub struct SendMessage {
    /// The turn input, validated against the operation's input schema.
    pub input: Value,
    /// Cancel the running turn and run this message next (§11a.3).
    pub interrupt: bool,
    /// Whether to steer a running turn instead of queueing a new one (§14.1).
    /// `None` and `Some(true)` steer when supported; `Some(false)` always queues.
    /// `Some(true)` together with `interrupt: true` is rejected with 422.
    pub steer: Option<bool>,
    /// Caller-supplied key making the turn at-most-once (§11a.3).
    pub idempotency_key: String,
    /// How the message arrived (REST, A2A, MCP); the turn's `trigger.kind`.
    pub trigger: TriggerKind,
    /// Objects copied into `/workspace/inputs` before the turn's agent runs
    /// (§11c.2). A turn that carries inputs the session's live pod never
    /// fetched restarts that pod, so an input is never silently dropped.
    pub files: Vec<daimyo_types::files::FileInput>,
    /// Grade this turn's result and iterate on the feedback (§6.4).
    pub outcome: Option<daimyo_types::outcome::ResolvedOutcome>,
    /// Optional model override for this turn (harness agents only).
    pub model: Option<String>,
    /// Optional reasoning effort override for this turn (supported harnesses only).
    pub reasoning_effort: Option<String>,
    /// Optional narrow-only subset of the session's effective grants for this turn (§8.6).
    pub grant_scope: Option<Vec<daimyo_types::crd::GrantSpec>>,
    /// Optional per-turn accounting binding (must match session budget/label if set, §8.3).
    pub accounting: Option<daimyo_types::budget::AccountingBinding>,
    /// Optional caller dispatch assignment UUID for this turn (§8.3).
    pub assignment: Option<String>,
}

impl Default for SendMessage {
    fn default() -> Self {
        Self {
            input: Value::Null,
            interrupt: false,
            steer: None,
            idempotency_key: String::new(),
            trigger: TriggerKind::Api,
            files: Vec::new(),
            outcome: None,
            model: None,
            reasoning_effort: None,
            grant_scope: None,
            accounting: None,
            assignment: None,
        }
    }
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
    /// The session this one was forked from (§11a.7); absent for an original.
    pub forked_from: Option<SessionId>,
    /// The parent turn the fork's context ends at (§11a.7).
    pub forked_at_turn: Option<u32>,
    /// The session whose workload spawned this session (SPEC-0005 Stage 0).
    pub parent_session: Option<SessionId>,
    /// Owning runtime swarm id when this session is a swarm member (SPEC-0005).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swarm_id: Option<SwarmId>,
    /// Member alias inside `swarm_id` (SPEC-0005).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swarm_alias: Option<String>,
    /// Optional stable lookup key scoped to `(org, project, agent, owner)` (SPEC-0005 Stage 2).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub key: Option<String>,
    /// Background-job capability of the pinned revision (§11a.9).
    pub background_jobs: daimyo_types::jobs::BackgroundJobCapability,
    /// In-turn steer capability of the session's runtime (§14.1).
    pub steer: daimyo_types::session::SteerCapability,
    /// Live agent and command jobs, independent of the foreground turn.
    pub job_counts: daimyo_types::jobs::JobCounts,
    /// Canonical SHA-256 hex digest of the effective grants admitted for this session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effective_grant_digest: Option<String>,
    /// Grant epoch bound to this session.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grant_epoch: Option<i64>,
    /// Accounting binding fixed for this session's lifetime, when present (§8.3).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub accounting: Option<daimyo_types::budget::AccountingBinding>,
}

impl SessionView {
    pub(crate) fn resource(&self) -> Resource {
        Resource::Session {
            org: self.org.clone(),
            project: self.project.clone(),
            agent: self.agent.clone(),
            session: self.id.clone(),
            owner: self.owner.clone(),
            call: format!("{}.{}", self.agent, self.operation),
        }
    }

    pub(crate) fn from_row(row: &sessions::SessionRow) -> Result<Self, Problem> {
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
            forked_from: row
                .forked_from
                .as_deref()
                .map(|id| parse("session", id))
                .transpose()?,
            forked_at_turn: row
                .forked_at_turn
                .map(|turn| u32::try_from(turn).unwrap_or(0)),
            parent_session: row
                .parent_session
                .as_deref()
                .map(|id| parse("session", id))
                .transpose()?,
            swarm_id: row
                .swarm_id
                .as_deref()
                .map(|id| parse("swarm", id))
                .transpose()?,
            swarm_alias: row.swarm_alias.clone(),
            key: row.session_key.clone(),
            background_jobs: daimyo_types::jobs::BackgroundJobCapability {
                supported: false,
                kinds: Vec::new(),
            },
            steer: daimyo_types::session::SteerCapability {
                supported: row
                    .pod_handle
                    .as_ref()
                    .and_then(|h| h.get("runtime"))
                    .and_then(Value::as_str)
                    == Some("molecule"),
            },
            job_counts: daimyo_types::jobs::JobCounts::default(),
            effective_grant_digest: None,
            grant_epoch: None,
            accounting: None,
        })
    }
}

/// Metadata returned when a sent message was admitted as an in-turn steer
/// rather than queued as a new turn (§14.1).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SteerView {
    /// Stable identifier of the steered message, matching session steer events.
    pub message_id: String,
    /// The running turn this steer targets.
    pub target_turn: u32,
}

/// The turn [`Sessions::send`] queued, with the task it created.
#[derive(Clone, Debug, PartialEq, serde::Serialize, serde::Deserialize)]
pub struct TurnView {
    /// The session after the turn was queued.
    pub session: SessionView,
    /// The turn's task.
    pub task: TaskView,
    /// The turn number, from the session's `next_turn`.
    pub turn: u32,
    /// Present when this send was admitted as an in-turn steer rather than a new turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub steer: Option<SteerView>,
}

/// The result of [`Sessions::warm_session`]: the session after the warm,
/// and whether this call moved it `cold` → `hot`.
///
/// `launched` is decided under the session row's lock inside the warm,
/// so it names exactly the transition this call made: `true` means the
/// supervisor will launch (or is launching) a pod for a session that was
/// cold, `false` means the session was already hot and nothing launched.
#[derive(Clone, Debug, PartialEq)]
pub struct Warmed {
    /// The session after the warm.
    pub view: SessionView,
    /// Whether this call moved the session from `cold` to `hot`.
    pub launched: bool,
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
    /// Restrict to sessions forked from this one (§11a.7).
    pub forked_from: Option<SessionId>,
    /// Restrict to member sessions of one runtime swarm (SPEC-0005).
    pub swarm: Option<SwarmId>,
    /// Restrict to sessions with this lookup key (SPEC-0005 Stage 2).
    pub key: Option<String>,
    /// Restrict to non-closed (`hot` or `cold`) sessions (SPEC-0005 Stage 2).
    pub open_only: bool,
    /// Restrict to sessions whose id appears in this set.
    pub ids: Option<Vec<SessionId>>,
    /// Page size.
    pub limit: u32,
    /// Keyset cursor: sessions with a smaller id.
    pub cursor: Option<String>,
}

/// Creates, reads, closes and upgrades sessions, and queues their turns.
pub struct Sessions {
    deps: Arc<EngineDeps>,
    /// Live-pod workspace reader for hot sessions (§11a); `None` reads
    /// every session from its journal.
    live: Option<Arc<dyn workspace::LiveWorkspace>>,
}

impl Sessions {
    /// Session admission over `deps`.
    pub fn new(deps: Arc<EngineDeps>) -> Self {
        Self { deps, live: None }
    }

    /// Installs the live-pod reader used for hot sessions (§11a).
    ///
    /// The server wires the sandbox service's pod reader; without one a hot
    /// session falls back to its journal, exactly as when a pod read fails.
    pub fn with_live_workspace(mut self, live: Arc<dyn workspace::LiveWorkspace>) -> Self {
        self.live = Some(live);
        self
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
        if !req.files.is_empty() && first.is_none() {
            return Err(Problem::new(ProblemKind::InvalidInput)
                .with_detail("files on session creation require an initial message"));
        }
        if let Some(raw_key) = req.key.as_deref() {
            validate_session_key(raw_key)
                .map_err(|msg| Problem::new(ProblemKind::InvalidInput).with_detail(msg))?;
        }
        if let Some(acct) = &req.accounting {
            acct.validate()
                .map_err(|msg| Problem::new(ProblemKind::InvalidInput).with_detail(msg))?;
            if let Some(payer) = &acct.budget_org
                && payer != &req.org
            {
                return Err(Problem::new(ProblemKind::PolicyDenied).with_detail(format!(
                    "cross-org budget binding ({payer} != {}) is not configured",
                    req.org
                )));
            }
        }
        // Read before the transaction: no database lock is held across it.
        let runner_git_support = self.deps.backend.molecule_git_support().await;
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let caller = admission::caller_context(&mut tx, principal).await;
        let sub = principal.sub();
        let session_hash = session_request_hash(req, endpoint, first);
        let session_key_ref = idempotency::KeyRef {
            org_id: req.org.as_str(),
            scope: SESSION_SCOPE,
            principal: &sub,
            key: &req.idempotency_key,
        };

        if let Some((existing, held_hash)) = idempotency::held_with_hash(&mut tx, session_key_ref)
            .await
            .map_err(unavailable)?
        {
            let hash_mismatch = held_hash.as_deref().is_some_and(|h| h != session_hash)
                || (held_hash.is_none()
                    && (req.expected_revision.is_some() || req.grant_scope.is_some()));
            if hash_mismatch {
                return Err(admission::idempotency_conflict_problem());
            }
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
                    &req.files,
                    &req.idempotency_key,
                    req.trigger,
                    req.outcome.clone(),
                )
                .await?;
            let view = load_view(&mut tx, &id).await?;
            tx.commit().await.map_err(unavailable)?;
            return Ok((view, turn));
        }

        let (owner, parent_session) = resolve_session_owner(&mut tx, principal).await?;
        let mut expired_to_release: Option<(SessionId, Vec<TaskId>)> = None;

        if let Some(raw_key) = req.key.as_deref() {
            sessions::lock_key_scope(&mut tx, &req.org, &req.project, &req.agent, &owner, raw_key)
                .await
                .map_err(unavailable)?;
            if let Some(existing) = sessions::find_by_key_active(
                &mut tx,
                &req.org,
                &req.project,
                &req.agent,
                &owner,
                raw_key,
            )
            .await
            .map_err(unavailable)?
            {
                let existing_id = existing.session_id().map_err(row_unreadable)?;
                if expired(&mut tx, &existing).await? {
                    let ended = close_in(&mut tx, &existing_id, &existing).await?;
                    expired_to_release = Some((existing_id, ended));
                } else {
                    if first.is_none() {
                        authorize_session(
                            &self.deps,
                            principal,
                            Action::SessionRead,
                            &existing,
                            &caller,
                        )
                        .await?;
                    }
                    let turn = self
                        .first_turn(
                            &mut tx,
                            principal,
                            &existing,
                            &caller,
                            first,
                            &req.files,
                            &req.idempotency_key,
                            req.trigger,
                            req.outcome.clone(),
                        )
                        .await?;
                    match idempotency::claim(
                        &mut tx,
                        session_key_ref,
                        existing_id.as_str(),
                        &session_hash,
                    )
                    .await
                    .map_err(unavailable)?
                    {
                        idempotency::Claim::Owned => {}
                        idempotency::Claim::Held {
                            request_hash: held, ..
                        } => {
                            if held.as_deref().is_some_and(|h| h != session_hash) {
                                return Err(admission::idempotency_conflict_problem());
                            }
                        }
                    }
                    let view = load_view(&mut tx, &existing_id).await?;
                    tx.commit().await.map_err(unavailable)?;
                    return Ok((view, turn));
                }
            }
            if req.on_closed != SessionClosedPolicy::Recreate {
                let had_closed = expired_to_release.is_some()
                    || sessions::find_by_key_latest(
                        &mut tx,
                        &req.org,
                        &req.project,
                        &req.agent,
                        &owner,
                        raw_key,
                    )
                    .await
                    .map_err(unavailable)?
                    .is_some();
                if had_closed {
                    if let Some((expired_id, ended)) = expired_to_release {
                        tx.commit().await.map_err(unavailable)?;
                        supervise::release_closed(&self.deps, expired_id, ended);
                    }
                    return Err(Problem::new(ProblemKind::Conflict)
                        .with_detail(format!("session key {raw_key:?} was previously closed")));
                }
            }
        }

        let revision = resolve(&mut tx, req, endpoint).await?;
        if let Some(expected) = &req.expected_revision
            && *expected != revision
        {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail(format!(
                    "endpoint {endpoint:?} resolved to revision {revision}, expected {expected}"
                ))
                .with_extra("code", json!("revision_changed"))
                .with_extra("expectedRevision", json!(expected.as_str()))
                .with_extra("actualRevision", json!(revision.as_str())));
        }
        let compiled = placement_revision(&mut tx, &req.org, &req.agent, &revision).await?;
        let narrowed_grants = match &req.grant_scope {
            Some(scope) => {
                let narrowed = daimyo_types::grant_scope::narrow_grants(&compiled.grants, scope)
                    .map_err(|detail| {
                        Problem::new(ProblemKind::PolicyDenied)
                            .with_detail(detail)
                            .with_extra("code", json!("grant_scope_denied"))
                    })?;
                Some(narrowed)
            }
            None => None,
        };
        if runtime_class(&compiled) == "molecule" {
            crate::admission::refuse_unsupported_git(
                &runner_git_support,
                narrowed_grants
                    .as_deref()
                    .unwrap_or(compiled.grants.as_slice()),
            )?;
        }
        if runtime_class(&compiled) == "molecule" && req.files.iter().any(|f| f.file_set.is_some())
        {
            return Err(Problem::new(ProblemKind::PolicyDenied)
                .with_detail("fileSet inputs are unsupported on molecule runtime")
                .with_extra("code", json!("file_set_unsupported_runtime")));
        }
        let effective_grant_digest = daimyo_types::grant_scope::effective_grant_digest(
            narrowed_grants
                .as_deref()
                .unwrap_or(compiled.grants.as_slice()),
        );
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
        // External agents may never attach memory stores (SPEC-0005 Stage 0).
        crate::memory::check_external_memory(compiled.trust, !req.memory.is_empty())?;
        // The stores the caller attaches (SPEC-0004): each must exist, belong
        // to the project, and be the caller's to attach with that access.
        let attached = crate::memory::authorize_attachments(
            &self.deps,
            principal,
            &req.org,
            &req.project,
            &req.memory,
            None,
        )
        .await?;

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
        // Parent-before-org lock order matches task admission. queue_turn
        // validates/counts under this same lock before inserting the turn.
        if first.is_some() {
            admission::workload_parent(&mut tx, principal).await?;
        }
        let runtime = runtime_class(&compiled);
        match idempotency::claim(&mut tx, session_key_ref, id.as_str(), &session_hash)
            .await
            .map_err(unavailable)?
        {
            idempotency::Claim::Owned => {}
            idempotency::Claim::Held {
                resource_id,
                request_hash: held,
            } => {
                if held.as_deref().is_some_and(|h| h != session_hash) {
                    return Err(admission::idempotency_conflict_problem());
                }
                let existing_id = parse("session", &resource_id)?;
                let row = load_row(&mut tx, &existing_id).await?;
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
                        &req.files,
                        &req.idempotency_key,
                        req.trigger,
                        req.outcome.clone(),
                    )
                    .await?;
                let view = load_view(&mut tx, &existing_id).await?;
                tx.commit().await.map_err(unavailable)?;
                return Ok((view, turn));
            }
        }
        admit_hot(&mut tx, &self.deps, &req.org, runtime, None).await?;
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
                owner,
                state: SessionState::Hot,
                idle_ttl_s: i64::try_from(idle.as_secs()).unwrap_or(i64::MAX),
                max_lifetime_s: i64::try_from(lifetime.as_secs()).unwrap_or(i64::MAX),
                expires_at,
            },
        )
        .await
        .map_err(unavailable)?;
        sessions::set_runtime(&mut tx, &id, runtime)
            .await
            .map_err(unavailable)?;
        daimyo_store::grant_state::set_session_grants(
            &mut tx,
            &id,
            narrowed_grants.as_deref(),
            &effective_grant_digest,
        )
        .await
        .map_err(unavailable)?;
        if let Some(acct) = &req.accounting {
            if daimyo_store::budgets::get(&mut tx, req.org.as_str(), &acct.budget_id)
                .await
                .map_err(unavailable)?
                .is_none()
            {
                return Err(Problem::new(ProblemKind::NotFound)
                    .with_detail(format!("budget {} not found", acct.budget_id)));
            }
            daimyo_store::budgets::set_session_accounting(
                &mut tx,
                &id,
                Some(acct.budget_id.as_str()),
                acct.label.as_deref(),
                None,
            )
            .await
            .map_err(unavailable)?;
        }
        // Back a background-jobs session ceiling on an org-owned `Budget` resource
        // (`00-read-first.md` §0.2 item 9), parenting it under the session's bound
        // budget when present.
        if let Some(bg_usd) = background_jobs_budget_usd(&compiled.config_contents)
            && let Ok(limit_microusd) = daimyo_types::budget::usd_f64_to_microusd(bg_usd)
        {
            let bg_budget_id = format!("session-bg:{id}");
            crate::budgets::ensure_internal_budget_in_tx(
                &mut tx,
                &req.org,
                &bg_budget_id,
                req.accounting.as_ref().map(|a| a.budget_id.as_str()),
                limit_microusd,
                &principal.sub(),
            )
            .await?;
            daimyo_store::budgets::set_session_accounting(
                &mut tx,
                &id,
                None,
                None,
                Some(bg_budget_id.as_str()),
            )
            .await
            .map_err(unavailable)?;
        }
        record_origin(&mut tx, principal, &id, parent_session.as_ref()).await?;
        if let Some(raw_key) = req.key.as_deref() {
            sessions::set_key(&mut tx, &id, raw_key)
                .await
                .map_err(unavailable)?;
        }
        crate::memory::record_attachments(
            &mut tx,
            &req.org,
            &daimyo_types::workload::Workload::Session(id.clone()),
            &attached,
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
        )
        .await?;
        // The first turn authorizes `session::use` before the mutation audit
        // joins this transaction: the decision audit takes the org's chain
        // lock on its own connection, and `append_in` holds that lock here
        // until commit, so the other order would wait on itself.
        let row = load_row(&mut tx, &id).await?;
        let turn = if let Some((def, ceiling)) =
            compiled_session_machine(&compiled, narrowed_grants.as_deref())
        {
            // A machine session (roadmap #2): the first message is the
            // machine's input and its first inbox item; the machine decides
            // whether and how it becomes a turn.
            if first.is_some() {
                authorize_session(&self.deps, principal, Action::SessionUse, &row, &caller).await?;
            }
            crate::machine_host::attach(
                &self.deps,
                &mut tx,
                principal,
                &row,
                def,
                ceiling,
                first,
                &req.idempotency_key,
            )
            .await?
        } else {
            self.first_turn(
                &mut tx,
                principal,
                &row,
                &caller,
                first,
                &req.files,
                &req.idempotency_key,
                req.trigger,
                req.outcome.clone(),
            )
            .await?
        };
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
        if let Some((expired_id, ended)) = expired_to_release {
            supervise::release_closed(&self.deps, expired_id, ended);
        }
        // The session's root span starts the trace its pod continues (§15.4).
        crate::TraceContext::for_session(&id).record_session_root(
            &id,
            req.org.as_str(),
            req.project.as_str(),
            req.agent.as_str(),
        );
        Ok((view, turn))
    }

    /// Delivers a turn to a keyed session, enforcing `on_missing` and `on_closed`
    /// policies atomically (used by Workflow `AgentStep.session` and `AgentSpec.triggers`,
    /// SPEC-0005 Stage 2).
    pub async fn send_to_keyed(
        &self,
        principal: &Principal,
        req: &SendKeyedSession,
    ) -> Result<KeyedSessionOutcome, Problem> {
        validate_session_key(&req.key)
            .map_err(|msg| Problem::new(ProblemKind::InvalidInput).with_detail(msg))?;
        let endpoint = req.endpoint.as_deref().unwrap_or("stable");
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let caller = admission::caller_context(&mut tx, principal).await;
        let (owner, parent_session) = resolve_session_owner(&mut tx, principal).await?;

        let sub = principal.sub();
        let keyed_ref = idempotency::KeyRef {
            org_id: req.org.as_str(),
            scope: TASK_SCOPE,
            principal: &sub,
            key: &req.idempotency_key,
        };
        if let Some((existing_task_id, _)) = idempotency::held_with_hash(&mut tx, keyed_ref)
            .await
            .map_err(unavailable)?
        {
            let task_id = parse::<TaskId>("task", &existing_task_id)?;
            let task = admission::load_row(&mut tx, &task_id).await?;
            if let Some(sid_str) = task.session_id.as_deref() {
                let sid = parse::<SessionId>("session", sid_str)?;
                let row = load_row(&mut tx, &sid).await?;
                authorize_session(&self.deps, principal, Action::SessionUse, &row, &caller).await?;
                let view = load_view(&mut tx, &sid).await?;
                let turn_num = u32::try_from(task.turn.unwrap_or(0)).unwrap_or(0);
                tx.commit().await.map_err(unavailable)?;
                return Ok(KeyedSessionOutcome::Started(Box::new(TurnView {
                    session: view,
                    task: TaskView::from_row(&task).map_err(row_unreadable)?,
                    turn: turn_num,
                    steer: None,
                })));
            }
        }

        sessions::lock_key_scope(
            &mut tx,
            &req.org,
            &req.project,
            &req.agent,
            &owner,
            &req.key,
        )
        .await
        .map_err(unavailable)?;

        let mut expired_to_release: Option<(SessionId, Vec<TaskId>)> = None;
        if let Some(existing) = sessions::find_by_key_active(
            &mut tx,
            &req.org,
            &req.project,
            &req.agent,
            &owner,
            &req.key,
        )
        .await
        .map_err(unavailable)?
        {
            let existing_id = existing.session_id().map_err(row_unreadable)?;
            if expired(&mut tx, &existing).await? {
                let ended = close_in(&mut tx, &existing_id, &existing).await?;
                expired_to_release = Some((existing_id, ended));
            } else {
                authorize_session(
                    &self.deps,
                    principal,
                    Action::SessionUse,
                    &existing,
                    &caller,
                )
                .await?;
                let turn = queue_turn(
                    &self.deps,
                    &mut tx,
                    principal,
                    &existing,
                    &req.input,
                    false,
                    &req.idempotency_key,
                    req.trigger,
                    &req.files,
                    req.outcome.clone(),
                )
                .await?;
                tx.commit().await.map_err(unavailable)?;
                return Ok(KeyedSessionOutcome::Started(Box::new(turn)));
            }
        }

        let had_closed = expired_to_release.is_some()
            || sessions::find_by_key_latest(
                &mut tx,
                &req.org,
                &req.project,
                &req.agent,
                &owner,
                &req.key,
            )
            .await
            .map_err(unavailable)?
            .is_some();

        if had_closed {
            match req.on_closed {
                SessionClosedPolicy::Drop => {
                    tx.commit().await.map_err(unavailable)?;
                    if let Some((expired_id, ended)) = expired_to_release {
                        supervise::release_closed(&self.deps, expired_id, ended);
                    }
                    return Ok(KeyedSessionOutcome::Dropped {
                        reason: "closed".to_owned(),
                    });
                }
                SessionClosedPolicy::Reject => {
                    tx.commit().await.map_err(unavailable)?;
                    if let Some((expired_id, ended)) = expired_to_release {
                        supervise::release_closed(&self.deps, expired_id, ended);
                    }
                    return Err(Problem::new(ProblemKind::Conflict)
                        .with_detail(format!("session key {:?} was previously closed", req.key)));
                }
                SessionClosedPolicy::Recreate => {}
            }
        } else if req.on_missing == SessionMissingPolicy::Drop {
            tx.commit().await.map_err(unavailable)?;
            return Ok(KeyedSessionOutcome::Dropped {
                reason: "missing".to_owned(),
            });
        }

        // Create a fresh keyed session and queue the turn atomically.
        let create_probe = CreateSession {
            org: req.org.clone(),
            project: req.project.clone(),
            agent: req.agent.clone(),
            operation: req.operation.clone(),
            endpoint: req.endpoint.clone(),
            idle_ttl: req.idle_ttl,
            max_lifetime: req.max_lifetime,
            message: None,
            files: Vec::new(),
            outcome: None,
            idempotency_key: req.idempotency_key.clone(),
            trigger: req.trigger,
            memory: req.memory.clone(),
            key: Some(req.key.clone()),
            on_closed: req.on_closed,
            ..Default::default()
        };
        let revision = resolve(&mut tx, &create_probe, endpoint).await?;
        let compiled = placement_revision(&mut tx, &req.org, &req.agent, &revision).await?;
        require_operation(&compiled, &req.operation, &revision)?;
        let spec = agent_spec(&mut tx, &create_probe).await?;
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
        crate::memory::check_external_memory(
            compiled.trust,
            !req.memory.is_empty() || !req.declared_memory.is_empty(),
        )?;
        let mut attached = crate::memory::authorize_attachments(
            &self.deps,
            principal,
            &req.org,
            &req.project,
            &req.memory,
            None,
        )
        .await?;
        let declared = crate::memory::resolve_declared(
            &self.deps,
            &req.org,
            &req.project,
            &req.declared_memory,
        )
        .await?;
        for mount in declared {
            if !attached
                .iter()
                .any(|existing| existing.store == mount.store)
            {
                attached.push(mount);
            }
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
        admission::workload_parent(&mut tx, principal).await?;
        let runtime = runtime_class(&compiled);
        admit_hot(&mut tx, &self.deps, &req.org, runtime, None).await?;
        let id = SessionId::generate();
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
                owner,
                state: SessionState::Hot,
                idle_ttl_s: i64::try_from(idle.as_secs()).unwrap_or(i64::MAX),
                max_lifetime_s: i64::try_from(lifetime.as_secs()).unwrap_or(i64::MAX),
                expires_at,
            },
        )
        .await
        .map_err(unavailable)?;
        sessions::set_runtime(&mut tx, &id, runtime)
            .await
            .map_err(unavailable)?;
        let digest = daimyo_types::grant_scope::effective_grant_digest(&compiled.grants);
        daimyo_store::grant_state::set_session_grants(&mut tx, &id, None, &digest)
            .await
            .map_err(unavailable)?;
        record_origin(&mut tx, principal, &id, parent_session.as_ref()).await?;
        sessions::set_key(&mut tx, &id, &req.key)
            .await
            .map_err(unavailable)?;
        crate::memory::record_attachments(
            &mut tx,
            &req.org,
            &Workload::Session(id.clone()),
            &attached,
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
        )
        .await?;
        let row = load_row(&mut tx, &id).await?;
        authorize_session(&self.deps, principal, Action::SessionUse, &row, &caller).await?;
        let turn = queue_turn(
            &self.deps,
            &mut tx,
            principal,
            &row,
            &req.input,
            false,
            &req.idempotency_key,
            req.trigger,
            &req.files,
            req.outcome.clone(),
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
                detail: json!({"revision": revision.to_string(), "key": req.key}),
            },
        )
        .await
        .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;
        if let Some((expired_id, ended)) = expired_to_release {
            supervise::release_closed(&self.deps, expired_id, ended);
        }
        Ok(KeyedSessionOutcome::Started(Box::new(turn)))
    }

    /// Queues `first` on the session `row` describes once `session::use` on
    /// it is allowed; `None` queues nothing and authorizes nothing.
    #[allow(clippy::too_many_arguments)]
    async fn first_turn(
        &self,
        conn: &mut PgConnection,
        principal: &Principal,
        row: &sessions::SessionRow,
        caller: &daimyo_authz::AuthzContext,
        first: Option<&Value>,
        files: &[daimyo_types::files::FileInput],
        key: &str,
        trigger: TriggerKind,
        outcome: Option<daimyo_types::outcome::ResolvedOutcome>,
    ) -> Result<Option<TurnView>, Problem> {
        let Some(input) = first else {
            return Ok(None);
        };
        authorize_session(&self.deps, principal, Action::SessionUse, row, caller).await?;
        queue_turn(
            &self.deps, conn, principal, row, input, false, key, trigger, files, outcome,
        )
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
        self.send_inner(principal, id, msg, None).await
    }

    /// Sends a message carrying an explicitly requested operation.
    /// A different operation retains the existing next-turn behavior.
    pub async fn send_for_operation(
        &self,
        principal: &Principal,
        id: &SessionId,
        msg: &SendMessage,
        operation: &OperationName,
    ) -> Result<TurnView, Problem> {
        self.send_inner(principal, id, msg, Some(operation)).await
    }

    async fn send_inner(
        &self,
        principal: &Principal,
        id: &SessionId,
        msg: &SendMessage,
        operation: Option<&OperationName>,
    ) -> Result<TurnView, Problem> {
        if msg.interrupt && msg.steer == Some(true) {
            return Err(Problem::new(ProblemKind::InvalidInput)
                .with_detail("steer and interrupt cannot both be set"));
        }
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let row = load_row(&mut tx, id).await?;
        let caller = admission::caller_context(&mut tx, principal).await;
        authorize_session(&self.deps, principal, Action::SessionUse, &row, &caller).await?;
        if row.state.is_terminal() {
            return Err(closed(id));
        }
        if expired(&mut tx, &row).await? {
            let ended = close_in(&mut tx, id, &row).await?;
            tx.commit().await.map_err(unavailable)?;
            supervise::release_closed(&self.deps, id.clone(), ended);
            return Err(closed(id));
        }
        if let Some(instance) = crate::machine_host::instance_of(&mut tx, &row.id).await?
            && matches!(instance.status.as_str(), "active" | "faulted")
        {
            // A machine session takes every message through its inbox (#5):
            // the machine's state decides whether it runs, steers, waits or
            // is rejected. A message it holds is durable once this commits.
            let receipt = crate::machine_host::deliver_message(
                &mut tx,
                &instance,
                principal,
                &msg.input,
                Some(&msg.idempotency_key),
            )
            .await?;
            let pumped = crate::machine_host::pump(&self.deps, &mut tx, &instance.id).await?;
            tx.commit().await.map_err(unavailable)?;
            return match pumped.turns.into_iter().next() {
                Some(turn) => Ok(turn),
                None => Err(crate::machine_host::held(id, &receipt)),
            };
        }
        let steer_allowed = msg.model.is_none()
            && msg.reasoning_effort.is_none()
            && msg.grant_scope.is_none()
            && msg.accounting.is_none()
            && msg.assignment.is_none()
            && operation.is_none_or(|operation| operation.as_str() == row.turn_operation);
        if let Some(turn) =
            admit_steer(&self.deps, &mut tx, principal, &row, msg, steer_allowed).await?
        {
            tx.commit().await.map_err(unavailable)?;
            return Ok(turn);
        }
        let turn = queue_turn_with_overrides(
            &self.deps,
            &mut tx,
            principal,
            &row,
            &msg.input,
            msg.interrupt,
            &msg.idempotency_key,
            msg.trigger,
            &msg.files,
            msg.outcome.clone(),
            msg.model.as_deref(),
            msg.reasoning_effort.as_deref(),
            msg.grant_scope.as_deref(),
            msg.accounting.as_ref(),
            msg.assignment.as_deref(),
        )
        .await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(turn)
    }

    /// Reads one session, authorized against the session's own org.
    pub async fn get(&self, principal: &Principal, id: &SessionId) -> Result<SessionView, Problem> {
        // Release the read connection before `authorize_session` acquires a
        // second connection to append the audit row; holding one connection
        // while waiting for a second deadlocks the pool under concurrency.
        let (row, caller) = {
            let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
            let row = load_row(&mut conn, id).await?;
            let caller = admission::caller_context(&mut conn, principal).await;
            (row, caller)
        };
        authorize_session(&self.deps, principal, Action::SessionRead, &row, &caller).await?;
        let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
        load_view(&mut conn, id).await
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
        // Released before `engine_tx` below, as in `Admission::list`: holding
        // one engine connection while waiting for a second deadlocks the pool.
        let caller = {
            let mut ctx = self.deps.store.engine_conn().await.map_err(unavailable)?;
            admission::caller_context(&mut ctx, principal).await
        };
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

        let ids_filter: Option<Vec<String>> = query
            .ids
            .as_ref()
            .map(|ids| ids.iter().map(|id| id.as_str().to_owned()).collect());
        let authorizer = self.deps.authz.authorizer(principal.org()).await?;
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let limit = query.limit.max(1) as usize;
        let mut items = Vec::with_capacity(limit);
        let mut cursor = query.cursor.clone();
        let mut next_cursor = None;
        let mut _withheld = 0;
        'pages: loop {
            let rows = sessions::list(
                &mut tx,
                &sessions::SessionFilter {
                    org: Some(&org),
                    agent: query.agent.as_ref(),
                    state: query.state,
                    forked_from: query.forked_from.as_ref(),
                    swarm: query.swarm.as_ref(),
                    key: query.key.as_deref(),
                    open_only: query.open_only,
                    ids: ids_filter.as_deref(),
                    cursor: cursor.as_deref(),
                    limit: limit as i64,
                },
            )
            .await
            .map_err(unavailable)?;
            for row in &rows {
                let view = SessionView::from_row(row)?;
                let decision = authorizer.evaluate(&AuthzRequest {
                    principal: principal.clone(),
                    action: Action::SessionRead,
                    resource: view.resource(),
                    context: caller.clone(),
                });
                if !decision.allowed {
                    _withheld += 1;
                    continue;
                }
                items.push(view);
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
    /// in the same transaction, and the call returns. The workspace save,
    /// the pod deletion and the grant revocation follow in the background,
    /// so a session no supervisor holds is torn down too and a snapshot
    /// stuck on the network never holds the caller.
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
        daimyo_store::grant_state::mark_session_revoking(&mut tx, id)
            .await
            .map_err(unavailable)?;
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
        let _ = fence_session_grants_for(&self.deps, id).await;
        supervise::release_closed(&self.deps, id.clone(), ended);
        Ok(view)
    }

    /// Reads the durable grant revocation and drain state of session `id` (§8.6).
    pub async fn grant_state(
        &self,
        principal: &Principal,
        id: &SessionId,
    ) -> Result<crate::view::GrantStateView, Problem> {
        let (row, caller) = {
            let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
            let row = load_row(&mut conn, id).await?;
            let caller = admission::caller_context(&mut conn, principal).await;
            (row, caller)
        };
        authorize_session(&self.deps, principal, Action::SessionRead, &row, &caller).await?;
        let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
        let mut state = daimyo_store::grant_state::get_session(&mut conn, id)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| not_found(id))?;
        if state.effective_grant_digest.is_none() {
            state.effective_grant_digest =
                resolve_session_effective_digest(&mut conn, &row, &state).await?;
        }
        Ok(session_grant_state_view(id, state))
    }

    /// Revokes session `id`'s grants durably and fences any running sidecar (§8.6).
    pub async fn revoke_grants(
        &self,
        principal: &Principal,
        id: &SessionId,
        req: &crate::view::RevokeGrants,
    ) -> Result<crate::view::GrantStateView, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let row = load_row(&mut tx, id).await?;
        let caller = admission::caller_context(&mut tx, principal).await;
        authorize_session(&self.deps, principal, Action::SessionClose, &row, &caller).await?;
        let mut current = daimyo_store::grant_state::get_session(&mut tx, id)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| not_found(id))?;
        if current.effective_grant_digest.is_none() {
            current.effective_grant_digest =
                resolve_session_effective_digest(&mut tx, &row, &current).await?;
        }
        let Some(expected_epoch) = req.epoch else {
            return Err(Problem::new(ProblemKind::InvalidInput)
                .with_detail("epoch is required on revoke-grants"));
        };
        let Some(expected_digest) = req.effective_digest.as_deref().filter(|d| !d.is_empty())
        else {
            return Err(Problem::new(ProblemKind::InvalidInput)
                .with_detail("effectiveDigest is required on revoke-grants"));
        };
        if expected_epoch != current.grant_epoch {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail(format!(
                    "grant epoch mismatch: expected {expected_epoch}, current {}",
                    current.grant_epoch
                ))
                .with_extra("code", json!("grant_epoch_mismatch")));
        }
        if current.effective_grant_digest.as_deref() != Some(expected_digest) {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail("effective grant digest mismatch")
                .with_extra("code", json!("grant_digest_mismatch")));
        }
        if current.drain_state == daimyo_store::grant_state::GrantDrainState::Drained {
            tx.commit().await.map_err(unavailable)?;
            return Ok(session_grant_state_view(id, current));
        }
        let revoking = daimyo_store::grant_state::mark_session_revoking(&mut tx, id)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| not_found(id))?;
        audit::append_in(
            &mut tx,
            &AuditRecord {
                org: row.org().map_err(row_unreadable)?,
                principal: principal.sub(),
                act: daimyo_authz::act_chain(principal),
                action: "session::revoke_grants".to_owned(),
                resource: format!("agents/{}/sessions/{id}", row.agent),
                decision: audit::Decision::Allow,
                policy_ids: Vec::new(),
                request_id: None,
                detail: json!({
                    "session": id.to_string(),
                    "epoch": revoking.grant_epoch,
                }),
            },
        )
        .await
        .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;

        match fence_session_grants_for(&self.deps, id).await {
            Ok(outcome) => Ok(session_grant_state_view(id, outcome.into_state())),
            Err(_) => Ok(session_grant_state_view(id, revoking)),
        }
    }

    /// Pins the session to the endpoint's current revision (§11a.1).
    ///
    /// The new revision takes effect before the next turn. A running turn
    /// finishes on its existing pod before the supervisor cycles revisions.
    pub async fn upgrade(
        &self,
        principal: &Principal,
        id: &SessionId,
    ) -> Result<SessionView, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        sessions::lock_state(&mut tx, id)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| not_found(id))?;
        let row = load_row(&mut tx, id).await?;
        let caller = admission::caller_context(&mut tx, principal).await;
        authorize_session(&self.deps, principal, Action::SessionUse, &row, &caller).await?;
        if row.state.is_terminal() {
            return Err(closed(id));
        }
        let compiled = load_revision(
            &mut tx,
            &row.org().map_err(row_unreadable)?,
            &parse::<AgentName>("agent", &row.agent)?,
            &parse::<RevisionId>("revision", &row.revision)?,
        )
        .await?;
        if jobs::opted_in(&compiled.config_contents)
            && jobs::pins_hot(&mut tx, id).await.map_err(unavailable)?
        {
            return Err(jobs::rotation_conflict(id));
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
        let next = placement_revision(&mut tx, &org, &agent, &revision).await?;
        let shared_budget = |contents: &serde_json::Value| {
            jobs::opted_in(contents).then(|| {
                contents
                    .pointer("/harness/backgroundJobs/budgetUsd")
                    .and_then(serde_json::Value::as_f64)
            })
        };
        // A session's provider user and spend baseline share one cap. The
        // accounting mode is fixed and the cap may only grow: the next key
        // minted on the new revision raises the provider user to match it.
        let allowed = match (
            shared_budget(&compiled.config_contents),
            shared_budget(&next.config_contents),
        ) {
            (None, None) => true,
            (Some(Some(current)), Some(Some(next))) => next >= current,
            _ => false,
        };
        if !allowed {
            return Err(Problem::new(ProblemKind::Conflict).with_detail(
                "background job accounting mode cannot change and its budget cannot shrink within a session; create a new session",
            ));
        }
        if row.revision != revision.as_str()
            && let Some(machine) =
                crate::machine_host::instance_of(&mut tx, row.id.as_str()).await?
        {
            let target = next.session_machine.as_ref().ok_or_else(|| {
                Problem::new(ProblemKind::Conflict)
                    .with_detail("target revision has no pinned session machine")
            })?;
            daimyo_store::vfs::lock_table(&mut tx, &row.org_id, &row.id)
                .await
                .map_err(unavailable)?;
            crate::machine_host::history::upgrade_session(
                &mut tx,
                &machine.id,
                principal,
                target,
                revision.as_str(),
            )
            .await?;
        }
        sessions::set_revision(&mut tx, id, &revision)
            .await
            .map_err(unavailable)?;
        sessions::set_runtime(&mut tx, id, runtime_class(&next))
            .await
            .map_err(unavailable)?;
        if let Some(Some(next_bg_usd)) = shared_budget(&next.config_contents)
            && let Ok(new_limit) = daimyo_types::budget::usd_f64_to_microusd(next_bg_usd)
            && let Ok(Some((_, _, Some(bg_budget_id)))) =
                daimyo_store::budgets::get_session_accounting(&mut tx, id).await
        {
            crate::budgets::raise_internal_budget_limit_in_tx(
                &mut tx,
                &org,
                &bg_budget_id,
                new_limit,
            )
            .await?;
        }
        let view = load_view(&mut tx, id).await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(view)
    }
    /// Warms a session without queuing a turn (§11a.2, `:warm`).
    ///
    /// A `cold` session moves to `hot` through [`warm`], so hot-limit
    /// admission applies exactly as for a message, and its idle timer
    /// restarts at the warm: the supervisor claims the hot row, launches
    /// one pod (restoring the saved workspace) and, with no turn queued,
    /// takes the session cold again after `idle_ttl`. Nothing is queued
    /// and nothing is written to the transcript. An already-`hot` session
    /// is returned unchanged — no second transition, no launch of its
    /// own (a pod already starting is left to start) — except that its
    /// idle timer also restarts, so re-warming an opened thread keeps it
    /// warm. A `closed` session is a conflict, as for a message.
    pub async fn warm_session(
        &self,
        principal: &Principal,
        id: &SessionId,
    ) -> Result<Warmed, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let mut row = load_row(&mut tx, id).await?;
        let caller = admission::caller_context(&mut tx, principal).await;
        authorize_session(&self.deps, principal, Action::SessionUse, &row, &caller).await?;
        if row.state.is_terminal() {
            return Err(closed(id));
        }
        if expired(&mut tx, &row).await? {
            let ended = close_in(&mut tx, id, &row).await?;
            tx.commit().await.map_err(unavailable)?;
            supervise::release_closed(&self.deps, id.clone(), ended);
            return Err(closed(id));
        }
        // The state is decided under the session row's lock, as in
        // `queue_turn`: a supervisor going cold takes the same lock, so
        // the warm either lands before its queued check (and keeps the
        // session hot) or finds the session cold and warms it afresh.
        let (state, stamped) = sessions::lock_state(&mut tx, id)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| not_found(id))?;
        row.state = state;
        if row.state.is_terminal() {
            return Err(closed(id));
        }
        let launched = row.state == SessionState::Cold;
        if launched {
            warm(&self.deps, &mut tx, &mut row, WARMED_BY_WARM).await?;
        } else if stamped {
            // Opening a thread whose hot session is stamped for eviction
            // is use, as a message is: re-admit it the same way, so the
            // session the user just opened is not put to sleep.
            let org = row.org().map_err(row_unreadable)?;
            if readmit_stamped(&self.deps, &mut tx, &org, &row.runtime, id).await? {
                row.evict_requested_at = None;
            }
        }
        sessions::touch(&mut tx, id).await.map_err(unavailable)?;
        let view = load_view(&mut tx, id).await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(Warmed { view, launched })
    }

    /// Schedules a durable `session_alarm` timer that will wake `id` (even from
    /// `cold`) at `due_at` via `queue_completion_batch` (SPEC-0005 Stage 2).
    pub async fn create_alarm(
        &self,
        principal: &Principal,
        id: &SessionId,
        req: &CreateSessionAlarm,
    ) -> Result<SessionAlarmView, Problem> {
        let now = Utc::now();
        let due_at = match (req.delay_seconds, req.fire_at) {
            (Some(secs), None) => {
                if !(MIN_SESSION_ALARM_SECS..=MAX_SESSION_ALARM_SECS).contains(&secs) {
                    return Err(Problem::new(ProblemKind::InvalidInput).with_detail(format!(
                        "delaySeconds must be between {MIN_SESSION_ALARM_SECS} and {MAX_SESSION_ALARM_SECS}"
                    )));
                }
                now + chrono::Duration::seconds(secs as i64)
            }
            (None, Some(at)) => {
                let delta = (at - now).num_seconds();
                if delta < MIN_SESSION_ALARM_SECS as i64 || delta > MAX_SESSION_ALARM_SECS as i64 {
                    return Err(Problem::new(ProblemKind::InvalidInput).with_detail(format!(
                        "fireAt must be between {MIN_SESSION_ALARM_SECS}s and {MAX_SESSION_ALARM_SECS}s in the future"
                    )));
                }
                at
            }
            (Some(_), Some(_)) => {
                return Err(Problem::new(ProblemKind::InvalidInput)
                    .with_detail("set either delaySeconds or fireAt, not both"));
            }
            (None, None) => {
                return Err(Problem::new(ProblemKind::InvalidInput)
                    .with_detail("either delaySeconds or fireAt is required"));
            }
        };
        if req.message.trim().is_empty() {
            return Err(Problem::new(ProblemKind::InvalidInput)
                .with_detail("alarm message must not be empty"));
        }
        if req.message.len() > MAX_ALARM_MESSAGE_BYTES {
            return Err(Problem::new(ProblemKind::InvalidInput).with_detail(format!(
                "alarm message exceeds {MAX_ALARM_MESSAGE_BYTES} bytes"
            )));
        }
        if let Some(payload) = &req.payload {
            let encoded = serde_json::to_vec(payload).map_err(|err| {
                Problem::new(ProblemKind::InvalidInput)
                    .with_detail(format!("alarm payload did not serialize: {err}"))
            })?;
            if encoded.len() > daimyo_types::swarm::MAX_SWARM_METADATA_BYTES {
                return Err(Problem::new(ProblemKind::InvalidInput).with_detail(format!(
                    "alarm payload exceeds {} bytes",
                    daimyo_types::swarm::MAX_SWARM_METADATA_BYTES
                )));
            }
        }

        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let row = load_row(&mut tx, id).await?;
        let caller = admission::caller_context(&mut tx, principal).await;
        authorize_session_alarm(&self.deps, principal, Action::SessionUse, &row, &caller).await?;
        let (state, _) = sessions::lock_state(&mut tx, id)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| not_found(id))?;
        if state.is_terminal() || expired(&mut tx, &row).await? {
            return Err(closed(id));
        }
        let open_count = timers::count_open_session_alarms(&mut tx, id.as_str())
            .await
            .map_err(unavailable)?;
        if open_count >= MAX_SESSION_ALARMS as i64 {
            return Err(Problem::new(ProblemKind::Conflict).with_detail(format!(
                "session {id} already has the maximum of {MAX_SESSION_ALARMS} open alarms"
            )));
        }
        let alarm_id = ulid::Ulid::generate().to_string();
        let stored_payload = json!({
            "message": req.message,
            "payload": req.payload,
        });
        let inserted = if let Some(raw_name) = req.name.as_deref() {
            if let Err(err) = daimyo_types::trigger_source::validate_subscription_name(raw_name) {
                return Err(Problem::new(ProblemKind::InvalidInput)
                    .with_detail(format!("invalid alarm name: {err}")));
            }
            let (row, _replaced) = timers::upsert_named_session_alarm(
                &mut tx,
                &alarm_id,
                &row.org_id,
                due_at,
                id.as_str(),
                raw_name,
                &stored_payload,
            )
            .await
            .map_err(unavailable)?;
            row
        } else {
            timers::insert_with_payload(
                &mut tx,
                &alarm_id,
                &row.org_id,
                due_at,
                timers::KIND_SESSION_ALARM,
                id.as_str(),
                Some(&stored_payload),
            )
            .await
            .map_err(unavailable)?;
            timers::get(&mut tx, &alarm_id)
                .await
                .map_err(unavailable)?
                .ok_or_else(|| unavailable("inserted alarm vanished"))?
        };
        daimyo_store::log_wake::notify_work(&mut tx, "timers")
            .await
            .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;
        alarm_view_from_row(id, &inserted)
    }

    /// Cancels an open named `session_alarm` timer by name.
    pub async fn cancel_alarm_by_name(
        &self,
        principal: &Principal,
        id: &SessionId,
        name: &str,
    ) -> Result<(), Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let row = load_row(&mut tx, id).await?;
        let caller = admission::caller_context(&mut tx, principal).await;
        authorize_session_alarm(&self.deps, principal, Action::SessionUse, &row, &caller).await?;
        let canceled = timers::cancel_session_alarm_by_name(&mut tx, id.as_str(), name)
            .await
            .map_err(unavailable)?;
        if !canceled {
            return Err(Problem::new(ProblemKind::NotFound)
                .with_detail(format!("no open alarm named {name:?} on session {id}")));
        }
        tx.commit().await.map_err(unavailable)?;
        Ok(())
    }

    /// Lists open (unfired, uncanceled) `session_alarm` timers for `id`, soonest first.
    pub async fn list_alarms(
        &self,
        principal: &Principal,
        id: &SessionId,
    ) -> Result<Vec<SessionAlarmView>, Problem> {
        let (row, caller) = {
            let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
            let row = load_row(&mut conn, id).await?;
            let caller = admission::caller_context(&mut conn, principal).await;
            (row, caller)
        };
        authorize_session_alarm(&self.deps, principal, Action::SessionRead, &row, &caller).await?;
        let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
        let rows = timers::list_session_alarms(&mut conn, id.as_str())
            .await
            .map_err(unavailable)?;
        rows.iter().map(|r| alarm_view_from_row(id, r)).collect()
    }

    /// Cancels one open `session_alarm` timer for `id`.
    pub async fn cancel_alarm(
        &self,
        principal: &Principal,
        id: &SessionId,
        alarm_id: &str,
    ) -> Result<(), Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let row = load_row(&mut tx, id).await?;
        let caller = admission::caller_context(&mut tx, principal).await;
        authorize_session_alarm(&self.deps, principal, Action::SessionUse, &row, &caller).await?;
        let canceled = timers::cancel_session_alarm(&mut tx, id.as_str(), alarm_id)
            .await
            .map_err(unavailable)?;
        if !canceled {
            return Err(Problem::new(ProblemKind::NotFound)
                .with_detail(format!("open alarm {alarm_id} not found for session {id}")));
        }
        tx.commit().await.map_err(unavailable)?;
        Ok(())
    }
}

/// Authorizes managing or listing alarms on `row`: allowed for the session's own
/// non-external workload token, or any caller authorized for `action` on the session.
async fn authorize_session_alarm(
    deps: &EngineDeps,
    principal: &Principal,
    action: Action,
    row: &sessions::SessionRow,
    caller: &daimyo_authz::AuthzContext,
) -> Result<(), Problem> {
    if let Principal::Workload {
        workload: Workload::Session(sid),
        trust,
        ..
    } = principal
        && sid.as_str() == row.id
    {
        if *trust == AgentTrust::External {
            return Err(Problem::new(ProblemKind::PolicyDenied)
                .with_detail("external sessions may not manage alarms"));
        }
        return Ok(());
    }
    authorize_session(deps, principal, action, row, caller)
        .await
        .map(drop)
}

fn alarm_view_from_row(
    session_id: &SessionId,
    row: &timers::TimerRow,
) -> Result<SessionAlarmView, Problem> {
    let message = row
        .payload
        .as_ref()
        .and_then(|v| v.get("message"))
        .and_then(Value::as_str)
        .unwrap_or_default()
        .to_owned();
    let payload = row
        .payload
        .as_ref()
        .and_then(|v| v.get("payload"))
        .filter(|v| !v.is_null())
        .cloned();
    Ok(SessionAlarmView {
        id: row.id.clone(),
        session_id: session_id.clone(),
        due_at: row.due_at,
        message,
        payload,
        created_at: row.created_at,
    })
}

/// Replays a session's events across every turn, then follows them live (§14.1).
///
/// The stream is the session log (`session_events`): the session's own
/// `daimyo.session.v1` events, each queued turn's `pending` event, and every
/// turn's stored task events, copied in turn order with each turn's events
/// in their own sequence. Each event keeps the id it was stored with, and its
/// `sequence` is its log position — the SSE `id` — so a replay returns the
/// same ids every time and `after` resumes exactly after an event. The log is
/// append-only, so following it by sequence delivers every event once. The
/// stream stays open while the session does and ends after its close.
///
/// A commit that appends to the log publishes a wake, and the stream wakes on
/// it. Initial replay need not wait for the listener: attaching it triggers
/// another read to cover commits before it was ready. `backstop` is how often
/// it re-reads anyway, covering a wake missed while reconnecting.
pub fn session_event_stream(
    store: daimyo_store::Store,
    session: SessionId,
    after: Option<i64>,
) -> impl futures::Stream<Item = Result<CloudEvent, Problem>> {
    session_event_stream_with(store, session, after, LOG_BACKSTOP)
}

/// [`session_event_stream`] with the backstop interval chosen by the caller.
///
/// Tests pass an interval longer than the test so a stored event can only
/// arrive through the wake, never through the backstop read.
pub fn session_event_stream_with(
    store: daimyo_store::Store,
    session: SessionId,
    after: Option<i64>,
    backstop: Duration,
) -> impl futures::Stream<Item = Result<CloudEvent, Problem>> {
    let (tx, rx) = tokio::sync::mpsc::channel(32);
    tokio::spawn(async move {
        if let Err(err) = drive_events(store, session, after, backstop, tx.clone()).await {
            let _ = tx.send(Err(err)).await;
        }
    });
    tokio_stream::wrappers::ReceiverStream::new(rx)
}

/// How many log events one pass of [`drive_events`] reads.
const LOG_PAGE: i64 = 500;

/// How often [`drive_events`] re-reads a caught-up log when no wake arrived.
///
/// The wake is the prompt path. This only covers a wake missed while the
/// replica's one subscription was reconnecting.
const LOG_BACKSTOP: Duration = Duration::from_secs(30);

/// Pages the session log after `after` until the session closes.
async fn drive_events(
    store: daimyo_store::Store,
    session: SessionId,
    after: Option<i64>,
    backstop: Duration,
    tx: tokio::sync::mpsc::Sender<Result<CloudEvent, Problem>>,
) -> Result<(), Problem> {
    let mut sent = after.unwrap_or(0);
    let mut wake = daimyo_store::log_wake::LogWake::session(&store, session.as_str());
    let attached = daimyo_store::log_wake::listener_attached_for(&store);
    tokio::pin!(attached);
    // An already-attached listener covers the first read; only a pending
    // attachment needs an extra pass to recover commits before LISTEN.
    let mut attaching = futures::FutureExt::now_or_never(attached.as_mut()).is_none();
    loop {
        // Only discard hints before the read they cover: a commit during the
        // read or a backpressured send must still trigger another pass.
        wake.drain();
        let (closed, page) = session_log_page(&store, &session, sent, LOG_PAGE).await?;
        let full = page.len() as i64 == LOG_PAGE;
        for event in page {
            sent = event.sequence;
            if tx.send(Ok(event)).await.is_err() {
                return Ok(());
            }
        }
        if full {
            continue;
        }
        if closed {
            return Ok(());
        }
        tokio::select! {
            // Initial replay may precede LISTEN. Re-read once it attaches so
            // commits in that gap do not have to wait for the backstop.
            _ = &mut attached, if attaching => attaching = false,
            _ = wake.changed() => {}
            () = tokio::time::sleep(backstop) => {}
        }
    }
}
/// Finite recent-events snapshot returned by [`session_recent_events`].
#[derive(Clone, Debug)]
pub struct RecentSessionEvents {
    /// Highest durable sequence recorded in the session log (`0` when empty).
    pub head_sequence: i64,
    /// Matching durable events in ascending sequence order (oldest first).
    pub events: Vec<CloudEvent>,
    /// Whether additional matching events exist beyond the returned window.
    pub has_more: bool,
}

/// Reads recent durable events of `session` after syncing any pending turn
/// events into `session_events`.
///
/// The caller authorizes the read first. When `after` is `None`, returns the
/// newest `limit` matching events (oldest first); when `after` is `Some(seq)`,
/// returns up to `limit` matching events strictly after `seq`.
pub async fn session_recent_events(
    store: &daimyo_store::Store,
    session: &SessionId,
    after: Option<i64>,
    kinds: Option<&[String]>,
    limit: i64,
) -> Result<RecentSessionEvents, Problem> {
    let mut db = store.engine_tx().await.map_err(unavailable)?;
    let _ = sessions::get(&mut db, session)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| not_found(session))?;
    sessions::sync_log(&mut db, session)
        .await
        .map_err(unavailable)?;
    let head_sequence = sessions::head_log_sequence(&mut db, session)
        .await
        .map_err(unavailable)?;
    let (events, has_more) = sessions::log_recent(&mut db, session, after, kinds, limit)
        .await
        .map_err(unavailable)?;
    db.commit().await.map_err(unavailable)?;
    Ok(RecentSessionEvents {
        head_sequence,
        events,
        has_more,
    })
}

/// Reads one page of a session's log after `after` (exclusive), oldest first.
///
/// Copies any turn events not yet in the log first, so the page is current.
/// Also answers whether the session was already closed before the page was
/// read: a closed session's page ends with its close event, so a reader that
/// gets a short page of a closed session has seen the whole log. The caller
/// authorizes the read.
pub async fn session_log_page(
    store: &daimyo_store::Store,
    session: &SessionId,
    after: i64,
    limit: i64,
) -> Result<(bool, Vec<CloudEvent>), Problem> {
    let mut db = store.engine_tx().await.map_err(unavailable)?;
    // The state is read before the log: once it says closed, the close has
    // committed and its event is in the log.
    let closed = sessions::get(&mut db, session)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| not_found(session))?
        .state
        .is_terminal();
    sessions::sync_log(&mut db, session)
        .await
        .map_err(unavailable)?;
    let page = sessions::log_after(&mut db, session, after, limit)
        .await
        .map_err(unavailable)?;
    db.commit().await.map_err(unavailable)?;
    Ok((closed, page))
}

#[derive(Serialize, Deserialize)]
struct SteerAdmission {
    principal: Principal,
    parent_task: Option<TaskId>,
}

pub(crate) async fn admit_steer(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    principal: &Principal,
    row: &sessions::SessionRow,
    msg: &SendMessage,
    steer_allowed: bool,
) -> Result<Option<TurnView>, Problem> {
    let session = row.session_id().map_err(row_unreadable)?;
    let org = row.org().map_err(row_unreadable)?;
    let (state, _) = sessions::lock_state(conn, &session)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| not_found(&session))?;
    if state.is_terminal() {
        return Err(closed(&session));
    }
    let current = sessions::get(conn, &session)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| not_found(&session))?;
    if let Some(existing) = session_steers::get(conn, &session, &msg.idempotency_key)
        .await
        .map_err(unavailable)?
    {
        let task = existing
            .fallback_task_id
            .as_deref()
            .unwrap_or(&existing.task_id);
        let task = parse::<TaskId>("task", task)?;
        let task = admission::load_row(conn, &task).await?;
        let current = sessions::get(conn, &session)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| not_found(&session))?;
        let turn_num = u32::try_from(task.turn.unwrap_or(0)).unwrap_or(0);
        let steer = existing.fallback_task_id.is_none().then(|| SteerView {
            message_id: existing.message_id.clone(),
            target_turn: turn_num,
        });
        return Ok(Some(TurnView {
            session: SessionView::from_row(&current)?,
            turn: turn_num,
            task: TaskView::from_row(&task).map_err(row_unreadable)?,
            steer,
        }));
    }
    if msg.interrupt
        || msg.steer == Some(false)
        || !steer_allowed
        || !msg.files.is_empty()
        || msg.outcome.is_some()
        || matches!(msg.trigger, TriggerKind::Job)
        || current
            .pod_handle
            .as_ref()
            .and_then(|h| h.get("runtime"))
            .and_then(Value::as_str)
            != Some("molecule")
        || {
            let sub = principal.sub();
            let key_ref = idempotency::KeyRef {
                org_id: org.as_str(),
                scope: TASK_SCOPE,
                principal: &sub,
                key: &msg.idempotency_key,
            };
            idempotency::held_with_hash(conn, key_ref)
                .await
                .map_err(unavailable)?
                .is_some()
        }
    {
        return Ok(None);
    }
    let Some(running) = sessions::running_turn(conn, &session)
        .await
        .map_err(unavailable)?
    else {
        return Ok(None);
    };
    let Some(runner_task_id) = running.a2a_task_id.clone() else {
        return Ok(None);
    };
    if running.operation != row.turn_operation {
        return Ok(None);
    }
    let workload_parent = admission::admit_workload_call(conn, principal, &deps.cfg, true).await?;
    let agent = parse::<AgentName>("agent", &row.agent)?;
    let operation = parse::<OperationName>("operation", &running.operation)?;
    let revision = parse::<RevisionId>("revision", &running.revision)?;
    let compiled = placement_revision(conn, &org, &agent, &revision).await?;
    let spec = require_operation(&compiled, &operation, &revision)?;
    // Plain-text mid-turn steers (e.g. `daimyoctl chat`) append guidance to the
    // running turn rather than starting a new operation; fallback admission still
    // enforces `spec.input_schema` if the turn ends before delivery.
    if daimyo_types::session::plain_text_steer(&msg.input).is_none() {
        validate_turn_input(&msg.input, msg.trigger, &spec.input_schema, &operation)?;
    }
    let message_id = TaskId::generate().to_string();
    session_steers::admit(
        conn,
        &session_steers::NewSteer {
            org_id: org.to_string(),
            session_id: session.clone(),
            task_id: running.id.clone(),
            runner_task_id,
            idempotency_key: msg.idempotency_key.clone(),
            message_id: message_id.clone(),
            input: msg.input.clone(),
            principal: serde_json::to_value(SteerAdmission {
                principal: principal.clone(),
                parent_task: workload_parent,
            })
            .expect("steer admission serializes"),
            trigger: serde_json::to_value(msg.trigger).expect("trigger serializes"),
        },
    )
    .await
    .map_err(unavailable)?;
    sessions::touch(conn, &session).await.map_err(unavailable)?;
    let project = parse::<ProjectName>("project", &row.project)?;
    let target_turn = u32::try_from(running.turn.unwrap_or(0)).unwrap_or(0);
    sessions::append_event(
        conn,
        &session,
        CloudEvent::new(
            source(&org, &project),
            session_resource(&agent, &session),
            SESSION_V1,
            0,
            json!({
                "session": session.to_string(),
                "task": running.id,
                "turn": target_turn,
                "messageId": message_id,
                "input": msg.input,
                "principal": principal.sub(),
                "action": "steer_admitted",
            }),
        ),
        Some(&session_subject(&org, &project, &agent, &session)),
    )
    .await
    .map_err(unavailable)?;
    let current = sessions::get(conn, &session)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| not_found(&session))?;
    Ok(Some(TurnView {
        session: SessionView::from_row(&current)?,
        turn: target_turn,
        task: TaskView::from_row(&running).map_err(row_unreadable)?,
        steer: Some(SteerView {
            message_id,
            target_turn,
        }),
    }))
}

/// Queues one turn inside the caller's transaction and returns it.
///
/// A cold session is warmed first. The turn is a `pending` task pinned to the
/// session's revision, so admission's endpoint resolution never moves it.
/// Attempts an owner-initiated in-turn steer on a hot swarm member session.
pub(crate) async fn admit_steer_for_swarm(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    principal: &Principal,
    row: &sessions::SessionRow,
    input: Value,
    idempotency_key: &str,
) -> Result<Option<TurnView>, Problem> {
    let msg = SendMessage {
        input,
        interrupt: false,
        steer: Some(true),
        idempotency_key: idempotency_key.to_owned(),
        trigger: TriggerKind::Api,
        files: Vec::new(),
        outcome: None,
        ..Default::default()
    };
    admit_steer(deps, conn, principal, row, &msg, true).await
}

#[allow(clippy::too_many_arguments)]
async fn queue_turn(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    principal: &Principal,
    row: &sessions::SessionRow,
    input: &Value,
    interrupt: bool,
    key: &str,
    trigger: TriggerKind,
    files: &[daimyo_types::files::FileInput],
    outcome: Option<daimyo_types::outcome::ResolvedOutcome>,
) -> Result<TurnView, Problem> {
    queue_turn_inner(
        deps, conn, principal, row, input, interrupt, key, trigger, files, outcome, None, 0, None,
        None, None, None, None, None, None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
async fn queue_turn_with_overrides(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    principal: &Principal,
    row: &sessions::SessionRow,
    input: &Value,
    interrupt: bool,
    key: &str,
    trigger: TriggerKind,
    files: &[daimyo_types::files::FileInput],
    outcome: Option<daimyo_types::outcome::ResolvedOutcome>,
    model: Option<&str>,
    reasoning_effort: Option<&str>,
    grant_scope: Option<&[daimyo_types::crd::GrantSpec]>,
    accounting: Option<&daimyo_types::budget::AccountingBinding>,
    assignment: Option<&str>,
) -> Result<TurnView, Problem> {
    queue_turn_inner(
        deps,
        conn,
        principal,
        row,
        input,
        interrupt,
        key,
        trigger,
        files,
        outcome,
        None,
        0,
        model,
        reasoning_effort,
        grant_scope,
        accounting,
        assignment,
        None,
        None,
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn queue_turn_with_hop(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    principal: &Principal,
    row: &sessions::SessionRow,
    input: &Value,
    interrupt: bool,
    key: &str,
    trigger: TriggerKind,
    files: &[daimyo_types::files::FileInput],
    outcome: Option<daimyo_types::outcome::ResolvedOutcome>,
    swarm_hop: i32,
) -> Result<TurnView, Problem> {
    queue_turn_inner(
        deps, conn, principal, row, input, interrupt, key, trigger, files, outcome, None,
        swarm_hop, None, None, None, None, None, None, None,
    )
    .await
}

/// What a session machine adds to a turn it queues (#7, D7).
pub(crate) struct MachineTurn<'a> {
    /// The state's effective capabilities.
    pub caps: &'a daimyo_types::machine::Capabilities,
    /// Lease-bound grants whose binding lease is not held.
    pub withheld: Vec<String>,
    /// The context the turn starts from (D9); `carry` changes nothing.
    pub context: daimyo_types::machine::ContextPolicy,
    /// Optional sandbox pod UID required for this turn (`runTurn.requireSandbox`).
    pub require_sandbox_pod_uid: Option<String>,
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn queue_turn_inner(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    principal: &Principal,
    row: &sessions::SessionRow,
    input: &Value,
    interrupt: bool,
    key: &str,
    trigger: TriggerKind,
    files: &[daimyo_types::files::FileInput],
    outcome: Option<daimyo_types::outcome::ResolvedOutcome>,
    preadmitted: Option<Option<TaskId>>,
    swarm_hop: i32,
    model: Option<&str>,
    reasoning_effort: Option<&str>,
    grant_scope: Option<&[daimyo_types::crd::GrantSpec]>,
    accounting: Option<&daimyo_types::budget::AccountingBinding>,
    assignment: Option<&str>,
    operation_override: Option<&OperationName>,
    machine: Option<&MachineTurn<'_>>,
) -> Result<TurnView, Problem> {
    let org = row.org().map_err(row_unreadable)?;
    let project = parse::<ProjectName>("project", &row.project)?;
    let agent = parse::<AgentName>("agent", &row.agent)?;
    // A multi-operation session (#3) may run another declared operation of
    // its pinned revision for one turn; `require_operation` below checks it.
    let operation = match operation_override {
        Some(operation) => operation.clone(),
        None => parse::<OperationName>("operation", &row.turn_operation)?,
    };
    let session = row.session_id().map_err(row_unreadable)?;

    if let Some(acct) = accounting {
        acct.validate()
            .map_err(|msg| Problem::new(ProblemKind::InvalidInput).with_detail(msg))?;
        if let Some(payer) = &acct.budget_org
            && payer != &org
        {
            return Err(Problem::new(ProblemKind::PolicyDenied).with_detail(format!(
                "cross-org budget binding ({payer} != {org}) is not configured"
            )));
        }
    }

    let sub = principal.sub();
    let turn_hash = turn_request_hash(
        &session,
        input,
        interrupt,
        trigger,
        files,
        outcome.as_ref(),
        model,
        reasoning_effort,
        grant_scope,
        accounting,
        assignment,
    );
    let turn_key_ref = idempotency::KeyRef {
        org_id: org.as_str(),
        scope: TASK_SCOPE,
        principal: &sub,
        key,
    };

    if let Some((existing, held_hash)) = idempotency::held_with_hash(conn, turn_key_ref)
        .await
        .map_err(unavailable)?
    {
        let hash_mismatch = held_hash.as_deref().is_some_and(|h| h != turn_hash)
            || (held_hash.is_none() && grant_scope.is_some());
        if hash_mismatch {
            return Err(admission::idempotency_conflict_problem());
        }
        let task = parse::<TaskId>("task", &existing)?;
        let task_row = admission::load_row(conn, &task).await?;
        let turn_num = task_row
            .turn
            .and_then(|t| u32::try_from(t).ok())
            .unwrap_or(1);
        let view = TaskView::from_row(&task_row).map_err(row_unreadable)?;
        let current = sessions::get(conn, &session)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| not_found(&session))?;
        return Ok(TurnView {
            session: SessionView::from_row(&current)?,
            turn: turn_num,
            task: view,
            steer: None,
        });
    }

    // The state is read under the session row's lock, which a supervisor that
    // goes cold after a pod loss takes too: this turn is either seen by that
    // supervisor's queued check, or the session is found cold here and warmed.
    let mut row = row.clone();
    let (state, stamped) = sessions::lock_state(conn, &session)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| not_found(&session))?;
    row.state = state;
    if row.state.is_terminal() {
        return Err(closed(&session));
    }
    let revision = parse::<RevisionId>("revision", &row.revision)?;
    let compiled = placement_revision(conn, &org, &agent, &revision).await?;
    let operation_spec = require_operation(&compiled, &operation, &revision)?;
    validate_turn_input(input, trigger, &operation_spec.input_schema, &operation)?;
    admission::validate_harness_overrides(&compiled, model, reasoning_effort)?;
    let session_grant_state = daimyo_store::grant_state::get_session(conn, &session)
        .await
        .map_err(unavailable)?;
    let session_ceiling = session_grant_state
        .as_ref()
        .and_then(|s| s.effective_grants.as_deref())
        .unwrap_or(compiled.grants.as_slice());
    let turn_effective_grants = match grant_scope {
        Some(scope) => {
            let narrowed = daimyo_types::grant_scope::narrow_grants(session_ceiling, scope)
                .map_err(|detail| {
                    Problem::new(ProblemKind::PolicyDenied)
                        .with_detail(detail)
                        .with_extra("code", json!("grant_scope_denied"))
                })?;
            Some(narrowed)
        }
        None => session_grant_state.and_then(|s| s.effective_grants),
    };
    // A machine state's capabilities (#7) keep only the grants and MCP tools
    // it names: the turn is admitted with exactly that set, never wider.
    // Lease-bound grants (D7) the machine does not hold a binding lease for
    // are withheld from the turn.
    let turn_effective_grants = match machine {
        Some(m) if m.caps.grants.is_some() || m.caps.tools.is_some() || !m.withheld.is_empty() => {
            let base = turn_effective_grants
                .as_deref()
                .unwrap_or(compiled.grants.as_slice());
            let mut kept =
                daimyo_machine::caps::apply_to_grants(m.caps, base).map_err(|detail| {
                    Problem::new(ProblemKind::PolicyDenied)
                        .with_detail(detail)
                        .with_extra("code", json!("capabilities_denied"))
                })?;
            kept.retain(|g| !m.withheld.contains(&g.name));
            Some(kept)
        }
        _ => turn_effective_grants,
    };
    let turn_grant_digest = daimyo_types::grant_scope::effective_grant_digest(
        turn_effective_grants
            .as_deref()
            .unwrap_or(compiled.grants.as_slice()),
    );

    // Replaying an existing task costs nothing. Check new turns (including
    // job deliveries) before warming a cold session or reserving swarm spend.
    if let Some((scope, remaining)) =
        admission::budget_exceeded(conn, &org, &project, &compiled).await?
    {
        deps.metrics.observe_rejection("budget");
        return Err(admission::budget_problem(&scope, remaining));
    }

    // Interrupt/close lock the session before its turn. Match that order even
    // when the sender is this session's running turn; retain both through commit.
    let workload_parent = match preadmitted {
        Some(parent) => parent,
        None => admission::admit_workload_call(conn, principal, &deps.cfg, true).await?,
    };
    if row.state == SessionState::Cold {
        warm(deps, conn, &mut row, WARMED_BY_MESSAGE).await?;
    } else if stamped {
        // A message reached this session while it was stamped for
        // eviction and still hot (its pod is up, or its supervisor is
        // mid-snapshot): the session is in use again, so it re-admits
        // itself — clearing the stamp and taking a counted hot slot,
        // evicting another idle session when the org is still at its
        // limit. When no slot can be freed (every other hot session is
        // busy) the stamp stays and today's behavior holds: the turn is
        // served on the up pod and the session goes cold after, rather
        // than rejecting a message to a session that is still hot.
        if readmit_stamped(deps, conn, &org, &row.runtime, &session).await? {
            row.evict_requested_at = None;
        }
    }
    sessions::touch(conn, &session).await.map_err(unavailable)?;

    // Molecule stages inputs into the mutable work directory; refuse `fileSet`
    // inputs there until a read-only tree exists (§8.6).
    if row.runtime == "molecule" && files.iter().any(|f| f.file_set.is_some()) {
        return Err(Problem::new(ProblemKind::PolicyDenied)
            .with_detail("fileSet inputs are unsupported on molecule runtime")
            .with_extra("code", json!("file_set_unsupported_runtime")));
    }

    // The turn's inputs are checked and pinned here, exactly as a task's are at
    // admission: an unreadable, released, overlapping, or missing input queues
    // no turn (§11c.2, §8.6).
    let pinned_inputs =
        crate::files::check_inputs(conn, deps, principal, &org, files, assignment).await?;

    let deadline = turn_deadline(row.expires_at, Utc::now(), operation_spec.deadline);
    let task = TaskId::generate();

    // Claim the principal's idempotency key BEFORE reserving spend on any swarm
    // or Budget hierarchy so a concurrent identical retry that loses the race
    // never inserts orphaned `budget_reservation_legs` rows (§8.3, 1.3).
    match idempotency::claim(conn, turn_key_ref, task.as_str(), &turn_hash)
        .await
        .map_err(unavailable)?
    {
        idempotency::Claim::Owned => {}
        idempotency::Claim::Held {
            resource_id,
            request_hash: held,
        } => {
            if held.as_deref().is_some_and(|h| h != turn_hash) {
                return Err(admission::idempotency_conflict_problem());
            }
            let existing = parse::<TaskId>("task", &resource_id)?;
            let task_row = admission::load_row(conn, &existing).await?;
            let turn_num = task_row
                .turn
                .and_then(|t| u32::try_from(t).ok())
                .unwrap_or(1);
            let view = TaskView::from_row(&task_row).map_err(row_unreadable)?;
            let current = sessions::get(conn, &session)
                .await
                .map_err(unavailable)?
                .ok_or_else(|| not_found(&session))?;
            return Ok(TurnView {
                session: SessionView::from_row(&current)?,
                turn: turn_num,
                task: view,
                steer: None,
            });
        }
    }

    // Swarm turns lock the swarm & its backing Budget hierarchy and reserve tail-safe spend.
    let swarm_reservation = crate::swarm::reserve_turn_budget(conn, &row, &task).await?;

    // Resolve effective turn accounting: a session's budget_id and label are
    // fixed for its lifetime (§8.3); a turn may supply its own operation and
    // must match the session's budget_id / label when already bound.
    let session_acct = daimyo_store::budgets::get_session_accounting(conn, &session)
        .await
        .map_err(unavailable)?;
    let (sess_budget_id, sess_label) = session_acct.map(|(b, l, _)| (b, l)).unwrap_or((None, None));
    let effective_budget_id = match (&sess_budget_id, accounting.map(|a| &a.budget_id)) {
        (Some(sb), Some(tb)) if sb != tb => {
            return Err(Problem::new(ProblemKind::InvalidInput).with_detail(format!(
                "turn accounting.budgetId ({tb}) does not match session budgetId ({sb})"
            )));
        }
        (Some(sb), _) => Some(sb.clone()),
        (None, Some(tb)) => Some(tb.clone()),
        (None, None) => None,
    };
    let effective_label = match (&sess_label, accounting.and_then(|a| a.label.as_ref())) {
        (Some(sl), Some(tl)) if sl != tl => {
            return Err(Problem::new(ProblemKind::InvalidInput).with_detail(format!(
                "turn accounting.label ({tl}) does not match session label ({sl})"
            )));
        }
        (Some(sl), _) => Some(sl.clone()),
        (None, Some(tl)) => Some(tl.clone()),
        (None, None) => None,
    };
    let effective_operation = accounting.and_then(|a| a.operation.clone());

    // Reserve spend on the named Budget hierarchy when this turn is paid and
    // not already reserved via the swarm's backing budget (§8.3–8.4).
    if swarm_reservation.is_none()
        && let Some(budget_id) = &effective_budget_id
    {
        let grants_slice = turn_effective_grants
            .as_deref()
            .unwrap_or(compiled.grants.as_slice());
        if let Some(mg) = grants_slice.iter().find_map(|g| g.model.as_ref()) {
            let desired_cap = row
                .swarm_turn_budget_usd
                .or(mg.budget_usd)
                .and_then(|u| daimyo_types::budget::usd_f64_to_microusd(u).ok());
            crate::budgets::reserve_for_task(conn, &org, budget_id, &task, desired_cap).await?;
        }
    }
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
            trigger: serde_json::to_value(TriggerInfo::new(trigger, principal.sub()))
                .expect("trigger serializes"),
            principal: principal.sub(),
            act: daimyo_authz::act_chain(principal),
            deadline,
            session_id: Some(session.to_string()),
            files: serde_json::to_value(files).expect("file inputs serialize"),
            outcome: outcome
                .map(|outcome| serde_json::to_value(&outcome).expect("outcome serializes")),
            endpoint: None,
            config_version: i64::from(compiled.config_version()),
            fingerprint: Some(compiled.content_hash.clone()),
            turn: None,
            parent_turn: None,
            background_call: false,
            model: model.map(str::to_owned),
            reasoning_effort: compiled.effective_reasoning_effort(&operation, reasoning_effort),
        },
    )
    .await
    .map_err(unavailable)?;
    tasks::set_runtime(conn, &task, runtime_class(&compiled))
        .await
        .map_err(unavailable)?;
    if let Some(op_deadline) = operation_spec.deadline {
        let budget_secs = i64::try_from(op_deadline.as_secs())
            .unwrap_or(daimyo_store::lease_groups::MAX_EXECUTION_BUDGET_SECS)
            .min(daimyo_store::lease_groups::MAX_EXECUTION_BUDGET_SECS);
        daimyo_store::lease_groups::set_task_execution_budget(conn, &task, budget_secs)
            .await
            .map_err(unavailable)?;
    }
    if let Some(uid) = machine.and_then(|m| m.require_sandbox_pod_uid.as_deref()) {
        tasks::set_required_sandbox_pod_uid(conn, &task, uid)
            .await
            .map_err(unavailable)?;
        daimyo_store::swarm_sandbox_slots::unpark_for_pod(conn, row.id.as_str(), uid)
            .await
            .map_err(unavailable)?;
    }
    if let Some(policy) = machine.and_then(|m| match m.context {
        daimyo_types::machine::ContextPolicy::Carry => None,
        daimyo_types::machine::ContextPolicy::Compact => Some(context::Policy::Compact),
        daimyo_types::machine::ContextPolicy::Isolated => Some(context::Policy::Isolated),
    }) {
        sqlx::query("UPDATE tasks SET context_policy = $2 WHERE id = $1")
            .bind(task.as_str())
            .bind(policy.as_str())
            .execute(&mut *conn)
            .await
            .map_err(unavailable)?;
    }
    daimyo_store::grant_state::set_task_grants(
        conn,
        &task,
        turn_effective_grants.as_deref(),
        &turn_grant_digest,
    )
    .await
    .map_err(unavailable)?;
    if effective_budget_id.is_some() || assignment.is_some() {
        daimyo_store::budgets::set_task_accounting(
            conn,
            &task,
            effective_budget_id.as_deref(),
            effective_label.as_deref(),
            effective_operation.as_deref(),
            assignment,
        )
        .await
        .map_err(unavailable)?;
    }
    crate::files::persist_pinned_inputs(conn, &org, &task, &pinned_inputs).await?;
    if let Some((swarm_id, reserved_usd)) = swarm_reservation {
        tasks::set_swarm_turn(conn, &task, &swarm_id, reserved_usd, swarm_hop)
            .await
            .map_err(unavailable)?;
    }
    if let Some(parent) = workload_parent {
        tasks::set_parent(conn, &task, &parent)
            .await
            .map_err(unavailable)?;
    }
    let turn = sessions::bump_next_turn(conn, &session)
        .await
        .map_err(unavailable)?
        .unwrap_or(1);
    // The turn follows the latest active turn; a rewind's chain ends
    // earlier than the highest stored number, so the parent is read, not
    // counted (§11a.7).
    let parent = sessions::active_tail(conn, &session)
        .await
        .map_err(unavailable)?;
    tasks::set_turn(conn, &task, turn, parent)
        .await
        .map_err(unavailable)?;
    sessions::append_event(
        conn,
        &session,
        queued_event(&org, &project, &agent, &task, turn, parent),
        None,
    )
    .await
    .map_err(unavailable)?;
    if interrupt {
        cancel_running(conn, &session, &task).await?;
    }
    let current = sessions::get(conn, &session)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| not_found(&session))?;
    let mut view =
        TaskView::from_row(&admission::load_row(conn, &task).await?).map_err(row_unreadable)?;
    view.assignment = assignment.map(str::to_owned);
    view.assignment_digest = pinned_inputs.assignment_digest;
    Ok(TurnView {
        session: SessionView::from_row(&current)?,
        task: view,
        turn: u32::try_from(turn).unwrap_or(0),
        steer: None,
    })
}

fn validate_turn_input(
    input: &Value,
    trigger: TriggerKind,
    schema: &Value,
    operation: &OperationName,
) -> Result<(), Problem> {
    if matches!(trigger, TriggerKind::Job) {
        let batch: crate::session::jobs::CompletionBatch = serde_json::from_value(input.clone())
            .map_err(|err| {
                Problem::new(ProblemKind::InvalidInput)
                    .with_detail(format!("completion envelope is malformed: {err}"))
            })?;
        batch
            .validate()
            .map_err(|detail| Problem::new(ProblemKind::InvalidInput).with_detail(detail))?;
    } else {
        let validator = jsonschema::validator_for(schema).map_err(|err| {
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
    }
    Ok(())
}

/// Moves a cold session to `hot`, evicting the org's least-recently-used
/// idle hot session when the org is at its cap (§11a.2, §11a.5).
///
/// A session stamped for eviction has no pending eviction any more once
/// it is warmed again: it went cold under its supervisor and this message
/// (or `:warm`) resumed it, so the stamp is cleared with the transition.
/// The transition is also stamped for the cold-resume histogram (§15.4):
/// [`WARMED_BY_MESSAGE`], [`WARMED_BY_WARM`] or [`WARMED_BY_JOB`], whichever
/// woke the session.
async fn warm(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    row: &mut sessions::SessionRow,
    trigger: &str,
) -> Result<(), Problem> {
    let org = row.org().map_err(row_unreadable)?;
    let session = row.session_id().map_err(row_unreadable)?;
    crate::swarm::check_swarm_hot_cap(conn, row).await?;
    admit_hot(conn, deps, &org, &row.runtime, Some(&session)).await?;
    let moved = sessions::transition(conn, &session, SessionState::Cold, SessionState::Hot)
        .await
        .map_err(unavailable)?;
    if !moved {
        return Err(Problem::new(ProblemKind::Conflict)
            .with_detail(format!("session {session} changed state")));
    }
    sessions::mark_warm(conn, &session, trigger)
        .await
        .map_err(unavailable)?;
    sessions::clear_eviction(conn, &session)
        .await
        .map_err(unavailable)?;
    row.evict_requested_at = None;
    let project = parse::<ProjectName>("project", &row.project)?;
    let agent = parse::<AgentName>("agent", &row.agent)?;
    emit_state(conn, &org, &project, &agent, &session, SessionState::Hot).await?;
    row.state = SessionState::Hot;
    Ok(())
}

/// Admits one more hot session for `org` inside the caller's transaction
/// (§11a.5): the single hot-slot admission both session creation and
/// [`warm`] go through.
///
/// Under the org's admission lock the count is exact: below the limit the
/// caller is admitted at once. At the limit the least-recently-used idle
/// hot session of the org — no turn running and none queued — is stamped
/// for eviction and the caller is admitted in its place: the stamp stops
/// the victim counting toward the limit immediately, so a racing
/// admission at the limit picks a different victim and never over-admits,
/// and the victim's supervisor, which polls the row it already reloads,
/// takes it cold through the ordinary go-cold path (workspace saved, pod
/// deleted, grants revoked; transcript and checkpoint kept). Only when
/// every hot session is busy (or already being evicted) is the caller
/// rejected with the `quota-exceeded` problem, unchanged.
///
/// `exclude` is the session being warmed, when the caller warms one: it
/// is never its own eviction victim. The eviction is counted and logged
/// on the victim's session log in this transaction; if the transaction
/// rolls back, neither the admission nor the eviction happened.
pub(crate) async fn admit_hot(
    conn: &mut PgConnection,
    deps: &EngineDeps,
    org: &OrgName,
    runtime: &str,
    exclude: Option<&SessionId>,
) -> Result<(), Problem> {
    sessions::lock_hot_admission_runtime(conn, org, runtime)
        .await
        .map_err(unavailable)?;
    let limit = hot_limit(conn, org, runtime, deps).await?;
    let active = sessions::count_hot_by_org_runtime(conn, org, runtime)
        .await
        .map_err(unavailable)?;
    if active < i64::from(limit) {
        return Ok(());
    }
    let Some(victim) = sessions::pick_eviction_victim_runtime(conn, org, runtime, exclude)
        .await
        .map_err(unavailable)?
    else {
        deps.metrics.observe_rejection("sessions");
        return Err(Problem::new(ProblemKind::QuotaExceeded)
            .with_detail(format!(
                "{active} hot sessions are active, the limit is {limit}"
            ))
            .with_extra("limit", json!("sessions"))
            .with_extra("retry_after", json!(QUOTA_RETRY_AFTER_SECS)));
    };
    let victim_id = victim.session_id().map_err(row_unreadable)?;
    if !sessions::mark_eviction(conn, &victim_id, Utc::now())
        .await
        .map_err(unavailable)?
    {
        // The victim filled with a turn between the pick and the stamp:
        // it is busy now, so this admission is the rejection the caller
        // would have got had it been busy all along.
        deps.metrics.observe_rejection("sessions");
        return Err(Problem::new(ProblemKind::QuotaExceeded)
            .with_detail(format!(
                "{active} hot sessions are active, the limit is {limit}"
            ))
            .with_extra("limit", json!("sessions"))
            .with_extra("retry_after", json!(QUOTA_RETRY_AFTER_SECS)));
    }
    let project = parse::<ProjectName>("project", &victim.project)?;
    let agent = parse::<AgentName>("agent", &victim.agent)?;
    emit_evicted(conn, org, &project, &agent, &victim_id).await?;
    deps.metrics.observe_eviction(org.as_str());
    tracing::info!(
        org = %org,
        victim = %victim_id,
        limit,
        "evicting the least-recently-used idle hot session to free a hot slot"
    );
    Ok(())
}

/// Re-admits a hot session that was stamped for eviction and then
/// received a message (§11a.2): clears the stamp so the session counts
/// toward the org's limit again, freeing a slot first when the org is
/// at its limit by evicting another idle hot session through
/// [`admit_hot`].
///
/// The caller holds the session's row lock (see `queue_turn`), and the
/// stamp is cleared before `admit_hot` counts: unstamping raises the
/// count by one, so at the limit `admit_hot` evicts the new LRU idle
/// session (never this one — a message is being queued on it under its
/// row lock, so it is not idle, and it is also passed as `exclude`).
/// `false`, with the stamp left in place, when `admit_hot` cannot free
/// a slot: the caller then serves the turn on the still-up pod and the
/// session goes cold after, as an evicted session does. No event names
/// the un-eviction: the victim never left `hot`, and its eviction event
/// is followed by the turns the message queued; the cancellation is
/// counted in `session_evictions_total{org, result="canceled"}`.
async fn readmit_stamped(
    deps: &EngineDeps,
    conn: &mut PgConnection,
    org: &OrgName,
    runtime: &str,
    session: &SessionId,
) -> Result<bool, Problem> {
    sessions::clear_eviction(conn, session)
        .await
        .map_err(unavailable)?;
    match admit_hot(conn, deps, org, runtime, Some(session)).await {
        Ok(()) => {
            deps.metrics.observe_eviction_canceled(org.as_str());
            tracing::info!(
                org = %org,
                session = %session,
                "a message re-admitted a session stamped for eviction; eviction canceled"
            );
            Ok(true)
        }
        Err(problem) if problem.kind == ProblemKind::QuotaExceeded => {
            // Re-stamp: no slot could be freed, so the eviction stands.
            // `admit_hot` already counted this as a rejection; the stamp
            // keeps the session uncounted while its last turn runs.
            if !sessions::mark_eviction(conn, session, Utc::now())
                .await
                .map_err(unavailable)?
            {
                return Err(unavailable("re-stamping a session for eviction failed"));
            }
            Ok(false)
        }
        Err(problem) => Err(problem),
    }
}

/// Appends the victim's eviction event to its session log and the outbox
/// (§11a.2): a `daimyo.session.v1` event that still names `cold` — the
/// state the victim is entering — with `reason: "evicted"`, so a reader
/// of the victim's stream can tell an eviction from an idle timeout
/// (whose cold event carries `reason: null`). The supervisor appends the
/// plain cold event when the transition lands.
pub(crate) async fn emit_evicted(
    conn: &mut PgConnection,
    org: &OrgName,
    project: &ProjectName,
    agent: &AgentName,
    session: &SessionId,
) -> Result<(), Problem> {
    sessions::append_event(
        conn,
        session,
        evicted_event(org, project, agent, session),
        Some(&session_subject(org, project, agent, session)),
    )
    .await
    .map_err(unavailable)?;
    Ok(())
}

/// The eviction event of session `session` (§11a.2): the cold state it is
/// entering, with the eviction reason.
fn evicted_event(
    org: &OrgName,
    project: &ProjectName,
    agent: &AgentName,
    session: &SessionId,
) -> CloudEvent {
    CloudEvent::new(
        source(org, project),
        session_resource(agent, session),
        SESSION_V1,
        0,
        json!({
            "state": SessionState::Cold.as_str(),
            "reason": EVICTED_REASON,
            "session": session.to_string(),
        }),
    )
}

/// Internal runtime placement class (`"molecule"` vs `"pod"`) for quota
/// partitioning (SPEC-0005 Stage 1A).
pub(crate) fn runtime_class(compiled: &CompiledRevision) -> &'static str {
    if compiled.harness.is_some_and(|kind| kind.is_molecule()) {
        "molecule"
    } else {
        "pod"
    }
}

/// The org's concurrent hot-session cap for one internal runtime pool
/// (§17, §11a.5, SPEC-0005 Stage 1A).
async fn hot_limit(
    conn: &mut PgConnection,
    org: &OrgName,
    runtime: &str,
    deps: &EngineDeps,
) -> Result<u32, Problem> {
    if runtime == "molecule" {
        return Ok(deps.cfg.quota_default_molecule_sessions);
    }
    let row = orgs::get(conn, org.as_str()).await.map_err(unavailable)?;
    let Some(row) = row else {
        return Ok(5);
    };
    let spec: OrgSpec = serde_json::from_value(row.spec).map_err(|err| {
        Problem::new(ProblemKind::Unavailable).with_detail(format!("org spec did not parse: {err}"))
    })?;
    Ok(spec.quotas.concurrent_sessions())
}

async fn record_origin(
    conn: &mut PgConnection,
    principal: &Principal,
    child: &SessionId,
    parent: Option<&SessionId>,
) -> Result<(), Problem> {
    let mut task = principal.task_id().cloned();
    if let Some(parent) = parent {
        let (state, _) = sessions::lock_state(conn, parent)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| not_found(parent))?;
        if state.is_terminal() {
            return Err(closed(parent));
        }
        sessions::set_parent_session(conn, child, parent)
            .await
            .map_err(unavailable)?;
        if task.is_none() {
            task = sessions::running_turn(conn, parent)
                .await
                .map_err(unavailable)?
                .map(|t| t.task_id().map_err(row_unreadable))
                .transpose()?;
        }
    }
    if let Some(task) = task {
        let linked = sqlx::query(
            "UPDATE sessions SET spawned_by_task=$2 WHERE id=$1
            AND EXISTS (SELECT FROM tasks WHERE id=$2 AND org_id=sessions.org_id
                AND ended_at IS NULL AND NOT cancel_requested FOR SHARE)",
        )
        .bind(child.as_str())
        .bind(task.as_str())
        .execute(conn)
        .await
        .map_err(unavailable)?;
        if linked.rows_affected() != 1 {
            return Err(
                Problem::new(ProblemKind::Conflict).with_detail("spawning task has stopped")
            );
        }
    }
    Ok(())
}

/// Recheck durable parent state after a crash. Claim the child alone so
/// cancellation never holds a task lock while waiting for its session.
pub(crate) async fn close_abandoned(deps: &Arc<EngineDeps>) -> Result<bool, Problem> {
    let mut worked = false;
    for _ in 0..32 {
        let mut tx = deps.store.engine_tx().await.map_err(unavailable)?;
        let next: Option<String> = sqlx::query_scalar(
            "SELECT s.id FROM sessions s
          LEFT JOIN sessions p ON p.id=s.parent_session AND p.org_id=s.org_id
          LEFT JOIN tasks t ON t.id=s.spawned_by_task AND t.org_id=s.org_id
          WHERE s.state <> 'closed' AND (s.parent_session IS NOT NULL OR s.spawned_by_task IS NOT NULL)
            AND (p.state='closed' OR t.cancel_requested OR t.state IN ('canceled','lost','timed_out'))
          ORDER BY s.id LIMIT 1 FOR UPDATE OF s SKIP LOCKED",
        )
        .fetch_optional(&mut *tx)
        .await
        .map_err(unavailable)?;
        let Some(next) = next else { break };
        let id = parse::<SessionId>("session", &next)?;
        let row = load_row(&mut tx, &id).await?;
        let ended = close_in(&mut tx, &id, &row).await?;
        tx.commit().await.map_err(unavailable)?;
        release_closed(deps, id, ended);
        worked = true;
    }
    Ok(worked)
}

/// Asks the running or queued turn to stop, so the interrupting message runs next.
async fn cancel_running(
    conn: &mut PgConnection,
    session: &SessionId,
    exclude: &TaskId,
) -> Result<(), Problem> {
    let row: Option<String> = sqlx::query_scalar(
        "SELECT id FROM tasks \
         WHERE session_id = $1 AND id <> $2 \
           AND state IN ('pending', 'admitted', 'starting', 'running') \
         ORDER BY created_at, id LIMIT 1",
    )
    .bind(session.as_str())
    .bind(exclude.as_str())
    .fetch_optional(&mut *conn)
    .await
    .map_err(unavailable)?;
    if let Some(id) = row {
        let task = parse::<TaskId>("task", &id)?;
        tasks::request_cancel(conn, &task)
            .await
            .map_err(unavailable)?;
    }
    Ok(())
}

/// Whether a session's lifetime is over. A turn that waits for its place in a
/// lease group has it still to be moved.
pub(crate) async fn expired(
    conn: &mut PgConnection,
    row: &sessions::SessionRow,
) -> Result<bool, Problem> {
    Ok(Utc::now() >= row.expires_at
        && !daimyo_store::lease_groups::session_waits(conn, &row.id)
            .await
            .map_err(unavailable)?)
}

/// Moves the session to `closed`, ends its open turns and records the event.
///
/// Returns the turns it ended; once the transaction commits, the caller
/// hands them to [`supervise::release_closed`], which also deletes the pod.
pub(crate) async fn close_in(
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
    for job in jobs::end_live(conn, id, daimyo_types::jobs::JobState::Canceled)
        .await
        .map_err(unavailable)?
    {
        job_approvals::cancel(conn, &job.id, "session:close")
            .await
            .map_err(unavailable)?;
        jobs::emit_job(conn, row, &job).await?;
    }
    jobs::stop_agent_calls(conn, row)
        .await
        .map_err(unavailable)?;
    jobs::suppress_wakes(conn, id).await.map_err(unavailable)?;
    crate::machine_host::close_host(conn, crate::machine_host::HOST, id.as_str()).await?;
    timers::cancel_all_session_alarms(conn, id.as_str())
        .await
        .map_err(unavailable)?;
    let org = row.org().map_err(row_unreadable)?;
    let project = parse::<ProjectName>("project", &row.project)?;
    let agent = parse::<AgentName>("agent", &row.agent)?;
    emit_state(conn, &org, &project, &agent, id, SessionState::Closed).await?;
    Ok(ended)
}

/// Appends one `daimyo.session.v1` event to the session log and the outbox.
pub(crate) async fn emit_state(
    conn: &mut PgConnection,
    org: &OrgName,
    project: &ProjectName,
    agent: &AgentName,
    session: &SessionId,
    state: SessionState,
) -> Result<(), Problem> {
    sessions::append_event(
        conn,
        session,
        state_event(org, project, agent, session, state),
        Some(&session_subject(org, project, agent, session)),
    )
    .await
    .map_err(unavailable)?;
    Ok(())
}

/// A `daimyo.session.v1` event for `state` (§12.1).
///
/// `subject` is the session's resource path; the log assigns `sequence`.
fn state_event(
    org: &OrgName,
    project: &ProjectName,
    agent: &AgentName,
    session: &SessionId,
    state: SessionState,
) -> CloudEvent {
    state_event_with_reason(org, project, agent, session, state, None)
}

/// [`state_event`] carrying an optional fixed, content-free reason.
pub(crate) fn state_event_with_reason(
    org: &OrgName,
    project: &ProjectName,
    agent: &AgentName,
    session: &SessionId,
    state: SessionState,
    reason: Option<&str>,
) -> CloudEvent {
    CloudEvent::new(
        source(org, project),
        session_resource(agent, session),
        SESSION_V1,
        0,
        json!({"state": state.as_str(), "reason": reason, "session": session.to_string()}),
    )
}

/// The `pending` state event of turn `turn`, queued as `task` (§14.1).
///
/// It is logged, not published: the task's own subject starts with its
/// admission, and a queued turn must still show in the session stream.
fn queued_event(
    org: &OrgName,
    project: &ProjectName,
    agent: &AgentName,
    task: &TaskId,
    turn: i32,
    parent: Option<i32>,
) -> CloudEvent {
    CloudEvent::new(
        source(org, project),
        format!("agents/{agent}/tasks/{task}"),
        daimyo_types::events::TASK_STATE_V1,
        0,
        json!({
            "state": TaskState::Pending.to_string(),
            "reason": null,
            "task": task.to_string(),
            "turn": turn,
            "parentTurn": parent,
        }),
    )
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

pub(crate) fn resolve_problem(err: ResolveError, agent: &str, endpoint: &str) -> Problem {
    match err {
        ResolveError::AgentNotFound { .. } => Problem::new(ProblemKind::NotFound)
            .with_detail(format!("agent {agent} not found"))
            .with_extra("agent", json!(agent)),
        ResolveError::NotReady { condition, .. } => {
            crate::admission::not_ready_problem(agent, endpoint, condition.as_ref())
        }
        ResolveError::NotFound { .. } => Problem::new(ProblemKind::RevisionNotReady)
            .with_detail(format!(
                "endpoint {endpoint} of {agent} has no ready revision"
            ))
            .with_extra("agent", json!(agent))
            .with_extra("endpoint", json!(endpoint)),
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

/// Selects the session machine and its capability ceiling from the endpoint's
/// resolved compiled revision.
///
/// The compiler omits `sessionMachine` when a revision declares no machine, so
/// a missing field never falls back to mutable `agents.spec` (which may hold a
/// newer, rejected generation).
pub(crate) fn compiled_session_machine<'a>(
    compiled: &'a CompiledRevision,
    narrowed_grants: Option<&[daimyo_types::crd::GrantSpec]>,
) -> Option<(
    &'a daimyo_types::machine::MachineDef,
    daimyo_types::machine::Capabilities,
)> {
    let def = compiled.session_machine.as_ref()?;
    let effective = narrowed_grants.unwrap_or(compiled.grants.as_slice());
    let ceiling = crate::machine_host::ceiling(
        compiled.operations.iter().map(|op| op.name.to_string()),
        effective.iter().map(|g| g.name.clone()),
    );
    Some((def, ceiling))
}

pub(crate) fn require_operation<'a>(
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

/// Read-only inspection and cleanup must remain possible without placement.
pub(crate) async fn load_revision(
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
    let compiled = serde_json::from_value(row.compiled).map_err(|err| {
        Problem::new(ProblemKind::Unavailable)
            .with_detail(format!("revision {revision} did not parse: {err}"))
    })?;
    Ok(compiled)
}

pub(crate) async fn placement_revision(
    conn: &mut PgConnection,
    org: &OrgName,
    agent: &AgentName,
    revision: &RevisionId,
) -> Result<CompiledRevision, Problem> {
    let compiled = load_revision(conn, org, agent, revision).await?;
    daimyo_config::egress::check_placement(
        conn,
        org.as_str(),
        agent.as_str(),
        revision.as_str(),
        &compiled,
    )
    .await
    .map_err(|detail| Problem::new(ProblemKind::RevisionNotReady).with_detail(detail))?;
    Ok(compiled)
}

pub(crate) async fn load_row(
    conn: &mut PgConnection,
    id: &SessionId,
) -> Result<sessions::SessionRow, Problem> {
    sessions::get(conn, id)
        .await
        .map_err(unavailable)?
        .ok_or_else(|| not_found(id))
}

async fn load_view(conn: &mut PgConnection, id: &SessionId) -> Result<SessionView, Problem> {
    let row = load_row(conn, id).await?;
    let mut view = SessionView::from_row(&row)?;
    let compiled = load_revision(conn, &view.org, &view.agent, &view.revision).await?;
    view.background_jobs = jobs::capability(&compiled);
    view.steer = steer_capability(&compiled, &row);
    view.job_counts = jobs::counts(conn, id).await;
    if let Some(grant_state) = daimyo_store::grant_state::get_session(conn, id)
        .await
        .map_err(unavailable)?
    {
        view.effective_grant_digest = grant_state.effective_grant_digest;
        view.grant_epoch = Some(grant_state.grant_epoch);
    }
    if let Some((Some(budget_id), label, _)) =
        daimyo_store::budgets::get_session_accounting(conn, id)
            .await
            .map_err(unavailable)?
    {
        view.accounting = Some(daimyo_types::budget::AccountingBinding {
            budget_id,
            budget_org: None,
            label,
            operation: None,
        });
    }
    Ok(view)
}

fn steer_capability(
    compiled: &CompiledRevision,
    row: &sessions::SessionRow,
) -> daimyo_types::session::SteerCapability {
    let from_revision = compiled
        .config_contents
        .pointer("/harness/kind")
        .and_then(Value::as_str)
        == Some("molecule");
    let from_pod = row
        .pod_handle
        .as_ref()
        .and_then(|h| h.get("runtime"))
        .and_then(Value::as_str)
        == Some("molecule");
    daimyo_types::session::SteerCapability {
        supported: from_revision || from_pod,
    }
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
pub(crate) async fn authorize_session_row(
    deps: &EngineDeps,
    principal: &Principal,
    action: Action,
    row: &sessions::SessionRow,
    caller: &daimyo_authz::AuthzContext,
) -> Result<SessionView, Problem> {
    authorize_session(deps, principal, action, row, caller).await
}

pub(crate) async fn authorize_session(
    deps: &EngineDeps,
    principal: &Principal,
    action: Action,
    row: &sessions::SessionRow,
    caller: &daimyo_authz::AuthzContext,
) -> Result<SessionView, Problem> {
    let view = SessionView::from_row(row)?;
    authorize(deps, principal, action, view.resource(), caller)
        .await?
        .or_deny()?;
    Ok(view)
}

async fn resolve_session_effective_digest(
    conn: &mut PgConnection,
    row: &sessions::SessionRow,
    state: &daimyo_store::grant_state::WorkloadGrantState,
) -> Result<Option<String>, Problem> {
    if let Some(digest) = &state.effective_grant_digest {
        return Ok(Some(digest.clone()));
    }
    if let Some(grants) = &state.effective_grants {
        return Ok(Some(daimyo_types::grant_scope::effective_grant_digest(
            grants,
        )));
    }
    if let Ok(org) = row.org()
        && let Ok(agent) = AgentName::new(&row.agent)
        && let Ok(rev) = RevisionId::new(&row.revision)
        && let Ok(compiled) = load_revision(conn, &org, &agent, &rev).await
    {
        return Ok(Some(daimyo_types::grant_scope::effective_grant_digest(
            &compiled.grants,
        )));
    }
    Ok(Some(daimyo_types::grant_scope::effective_grant_digest(&[])))
}

fn session_grant_state_view(
    id: &SessionId,
    state: daimyo_store::grant_state::WorkloadGrantState,
) -> crate::view::GrantStateView {
    crate::view::GrantStateView {
        workload_kind: "session".to_owned(),
        workload_id: id.to_string(),
        epoch: state.grant_epoch,
        revoked_epoch: state.grant_revoked_epoch,
        effective_digest: state.effective_grant_digest,
        state: state.drain_state,
        revoked_at: state.revoked_at,
        drained_at: state.drained_at,
    }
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

pub(crate) fn closed(id: &SessionId) -> Problem {
    Problem::new(ProblemKind::Conflict).with_detail(format!("session {id} is closed"))
}

/// The shorter of `requested` and `max`.
fn bounded(requested: Duration, max: Duration) -> Duration {
    requested.min(max)
}

fn chrono_duration(duration: Duration) -> chrono::Duration {
    chrono::Duration::from_std(duration).unwrap_or(chrono::Duration::MAX)
}

/// Bounds a session turn's deadline by the operation's declared deadline when
/// set, never extending past the session's own expiry.
fn turn_deadline(
    session_expires_at: DateTime<Utc>,
    now: DateTime<Utc>,
    operation_deadline: Option<daimyo_types::crd::Duration>,
) -> DateTime<Utc> {
    match operation_deadline {
        Some(op) => now
            .checked_add_signed(chrono_duration(Duration::from_secs(op.as_secs())))
            .map_or(session_expires_at, |limit| session_expires_at.min(limit)),
        None => session_expires_at,
    }
}

pub(crate) fn parse<T>(what: &str, value: &str) -> Result<T, Problem>
where
    T: std::str::FromStr,
    T::Err: std::fmt::Display,
{
    value.parse().map_err(|err| {
        Problem::new(ProblemKind::Unavailable)
            .with_detail(format!("stored {what} {value:?} is invalid: {err}"))
    })
}

/// Executes broker credential revocation and live pod grant fencing for a
/// revoking session without holding any DB connection or advisory lock across
/// backend I/O (R3 G2). Called both inline from `Sessions::revoke_grants` and
/// from the background reconciler for any session still in `revoking` (R3 G2 New 2).
pub(crate) async fn fence_session_grants_for(
    deps: &EngineDeps,
    id: &SessionId,
) -> Result<crate::admission::FenceOutcome, ()> {
    let workload = daimyo_types::workload::Workload::Session(id.clone());
    let (fresh_row, retiring_handle) = {
        let mut tx = deps.store.engine_tx().await.map_err(|_| ())?;
        let _ = daimyo_store::grant_state::get_session_for_update(&mut tx, id)
            .await
            .map_err(|_| ())?;
        let row = sessions::get(&mut tx, id)
            .await
            .map_err(|_| ())?
            .ok_or(())?;
        let retiring = sessions::retiring_pod(&mut tx, id).await.ok().flatten();
        tx.commit().await.map_err(|_| ())?;
        (row, retiring)
    };
    if let Ok(mut conn) = deps.store.engine_conn().await {
        let _ = deps.broker.revoke_except_models(&mut conn, &workload).await;
    }
    let mut legacy_installed = false;
    let drained = if let Some(raw_handle) = fresh_row.pod_handle.clone().or(retiring_handle) {
        let handle = daimyo_launcher::Handle(raw_handle);
        let empty = daimyo_types::grants::GrantsFile::revoked(workload);
        match deps.backend.replace_grants(&handle, &empty).await {
            Ok(()) | Err(daimyo_launcher::LaunchError::PodVanished(_)) => true,
            Err(daimyo_launcher::LaunchError::LegacyRevocationNotDrained) => {
                if (fresh_row.state.is_terminal() || fresh_row.state == SessionState::Cold)
                    && matches!(
                        deps.backend.finish(&handle).await,
                        Ok(()) | Err(daimyo_launcher::LaunchError::PodVanished(_))
                    )
                {
                    true
                } else {
                    let window_elapsed = match deps.store.engine_conn().await {
                        Ok(mut conn) => daimyo_store::grant_state::get_session(&mut conn, id)
                            .await
                            .ok()
                            .flatten()
                            .and_then(|gs| gs.revoked_at)
                            .is_some_and(|at| Utc::now() - at >= chrono::Duration::seconds(60)),
                        Err(_) => false,
                    };
                    if !window_elapsed {
                        legacy_installed = true;
                        tracing::info!(
                            %id,
                            "legacy sidecar revoked without --wait-drain; staying revoking until pod teardown or push drain window"
                        );
                    }
                    window_elapsed
                }
            }
            Err(error) => {
                if (fresh_row.state.is_terminal() || fresh_row.state == SessionState::Cold)
                    && matches!(
                        deps.backend.finish(&handle).await,
                        Ok(()) | Err(daimyo_launcher::LaunchError::PodVanished(_))
                    )
                {
                    true
                } else {
                    tracing::warn!(%id, %error, "live session grant fence did not confirm drain yet");
                    false
                }
            }
        }
    } else if fresh_row.state.is_terminal() {
        true
    } else {
        // If the session is `Hot` without a recorded handle yet, or `Cold`
        // with a LIVE (unexpired) supervisor lease (waking), never claim
        // `drained` prematurely (1.4). A `Cold` session whose lease has
        // already expired (crashed replica) CAN drain cleanly (R2 §2.3).
        let has_live_lease = fresh_row.lease_owner.is_some()
            && fresh_row
                .lease_expires_at
                .is_some_and(|exp| exp > Utc::now());
        fresh_row.state == SessionState::Cold && !has_live_lease
    };
    let mut conn = deps.store.engine_conn().await.map_err(|_| ())?;
    if drained {
        let state = daimyo_store::grant_state::mark_session_drained(&mut conn, id)
            .await
            .map_err(|_| ())?
            .ok_or(())?;
        Ok(crate::admission::FenceOutcome::Drained(state))
    } else {
        let state = daimyo_store::grant_state::get_session(&mut conn, id)
            .await
            .map_err(|_| ())?
            .ok_or(())?;
        if legacy_installed {
            Ok(crate::admission::FenceOutcome::LegacyInstalled(state))
        } else {
            Ok(crate::admission::FenceOutcome::Pending(state))
        }
    }
}

pub(crate) fn unavailable(err: impl std::fmt::Display) -> Problem {
    warn!(error = %err, "store error during session admission");
    Problem::new(ProblemKind::Unavailable).with_detail("the request could not be completed")
}

fn row_unreadable(err: impl std::fmt::Display) -> Problem {
    Problem::new(ProblemKind::Unavailable)
        .with_detail(format!("stored session could not be read: {err}"))
}

fn is_workload_sub(sub: &str) -> bool {
    sub.starts_with("task:") || sub.starts_with("session:")
}

/// Resolves the durable human or service owner and optional spawning session
/// for a newly created session (SPEC-0005 Stage 0).
///
/// Sessions are always owned by the human or service principal at the top of
/// the delegation chain, never by a workload (`task:` or `session:`), so
/// engine-woken turns never reconstruct a workload as a `Service`.
pub(crate) async fn resolve_session_owner(
    conn: &mut PgConnection,
    principal: &Principal,
) -> Result<(String, Option<SessionId>), Problem> {
    let Principal::Workload { workload, act, .. } = principal else {
        return Ok((principal.sub(), None));
    };

    let parent_session = match workload {
        daimyo_types::workload::Workload::Session(session_id) => Some(session_id.clone()),
        daimyo_types::workload::Workload::Task(task_id) => tasks::get(conn, task_id)
            .await
            .map_err(unavailable)?
            .and_then(|row| row.session_id)
            .map(|id| parse("session", &id))
            .transpose()?,
    };

    if let Some(top) = act.as_ref().and_then(|actor| actor.chain().pop())
        && !top.is_empty()
        && !is_workload_sub(&top)
    {
        return Ok((top, parent_session));
    }

    if let Some(ref sid) = parent_session
        && let Some(row) = sessions::get(conn, sid).await.map_err(unavailable)?
        && !row.owner.is_empty()
        && !is_workload_sub(&row.owner)
    {
        return Ok((row.owner, parent_session));
    }

    if let daimyo_types::workload::Workload::Task(task_id) = workload {
        let mut cursor = Some(task_id.clone());
        let mut hops = 0usize;
        while let Some(tid) = cursor {
            if hops >= 16 {
                break;
            }
            hops += 1;
            let Some(row) = tasks::get(conn, &tid).await.map_err(unavailable)? else {
                break;
            };
            if let Some(sid_str) = row.session_id {
                let sid: SessionId = parse("session", &sid_str)?;
                if let Some(srow) = sessions::get(conn, &sid).await.map_err(unavailable)?
                    && !srow.owner.is_empty()
                    && !is_workload_sub(&srow.owner)
                {
                    return Ok((srow.owner, Some(sid)));
                }
            }
            if !row.principal.is_empty() && !is_workload_sub(&row.principal) {
                return Ok((row.principal, parent_session));
            }
            cursor = tasks::parent_link(conn, &tid)
                .await
                .map_err(unavailable)?
                .map(|(parent, _)| parent);
        }
    }

    Err(Problem::new(ProblemKind::InvalidInput).with_detail(
        "workload principal has no owning user or service at the top of its call chain",
    ))
}

/// Canonical semantic hash for session creation idempotency (§8.3).
fn session_request_hash(req: &CreateSession, endpoint: &str, first: Option<&Value>) -> String {
    let mut shape = json!({
        "project": req.project.as_str(),
        "agent": req.agent.as_str(),
        "operation": req.operation.as_str(),
        "endpoint": endpoint,
        "idleTtl": req.idle_ttl.map(|d| d.as_secs()),
        "maxLifetime": req.max_lifetime.map(|d| d.as_secs()),
        "message": first,
        "key": req.key,
        "onClosed": req.on_closed,
        "trigger": req.trigger,
        "outcome": &req.outcome,
    });
    if !req.memory.is_empty() {
        shape["memory"] = json!(&req.memory);
    }
    if !req.files.is_empty() {
        shape["files"] = json!(&req.files);
    }
    if let Some(expected) = &req.expected_revision {
        shape["expectedRevision"] = json!(expected.as_str());
    }
    if let Some(scope) = &req.grant_scope {
        shape["grantScope"] = json!(scope);
    }
    if let Some(acct) = &req.accounting {
        shape["accounting"] = json!(acct);
    }
    idempotency::request_hash(&shape)
}

/// Canonical semantic hash for session turn idempotency (§8.3).
#[allow(clippy::too_many_arguments)]
fn turn_request_hash(
    session: &SessionId,
    input: &Value,
    interrupt: bool,
    trigger: TriggerKind,
    files: &[daimyo_types::files::FileInput],
    outcome: Option<&daimyo_types::outcome::ResolvedOutcome>,
    model: Option<&str>,
    reasoning_effort: Option<&str>,
    grant_scope: Option<&[daimyo_types::crd::GrantSpec]>,
    accounting: Option<&daimyo_types::budget::AccountingBinding>,
    assignment: Option<&str>,
) -> String {
    let mut shape = json!({
        "session": session.as_str(),
        "input": input,
        "interrupt": interrupt,
        "trigger": trigger,
        "outcome": outcome,
    });
    if !files.is_empty() {
        shape["files"] = json!(files);
    }
    if let Some(model) = model {
        shape["model"] = json!(model);
    }
    if let Some(effort) = reasoning_effort {
        shape["reasoningEffort"] = json!(effort);
    }
    if let Some(scope) = grant_scope {
        shape["grantScope"] = json!(scope);
    }
    if let Some(acct) = accounting {
        shape["accounting"] = json!(acct);
    }
    if let Some(assign) = assignment {
        shape["assignment"] = json!(assign);
    }
    idempotency::request_hash(&shape)
}

/// Extracts `harness.backgroundJobs.budgetUsd` when background jobs are enabled.
fn background_jobs_budget_usd(config_contents: &Value) -> Option<f64> {
    let config = config_contents.pointer("/harness/backgroundJobs")?;
    (config.get("enabled").and_then(Value::as_bool) == Some(true))
        .then(|| config.get("budgetUsd").and_then(Value::as_f64))
        .flatten()
        .filter(|v| v.is_finite() && *v > 0.0)
}

/// Starts the session supervisor until `shutdown` (§11a, X3).
pub async fn run(deps: Arc<EngineDeps>, shutdown: CancellationToken) {
    SessionEngine::new(deps).run(shutdown).await
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn turn_deadline_clamps_to_operation_deadline_and_session_expiry() {
        let now = chrono::Utc::now();
        let thirty_days = now + chrono::Duration::days(30);
        let ten_secs = now + chrono::Duration::seconds(10);
        let op_deadline = Some(daimyo_types::crd::Duration::from_secs(300));

        assert_eq!(turn_deadline(thirty_days, now, None), thirty_days);
        assert_eq!(
            turn_deadline(thirty_days, now, op_deadline),
            now + chrono::Duration::seconds(300)
        );
        assert_eq!(turn_deadline(ten_secs, now, op_deadline), ten_secs);
        assert_eq!(
            turn_deadline(
                thirty_days,
                now,
                Some(daimyo_types::crd::Duration::from_secs(u64::MAX)),
            ),
            thirty_days
        );
    }
}
