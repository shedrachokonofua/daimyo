//! The declarative machine IR shared by session, swarm and workflow hosts
//! (roadmap D1, #1–#9).
//!
//! A machine is data: states, ordered event handlers with CEL guards and
//! assignments, and the effects a transition asks its host to perform. The
//! pure kernel in `daimyo-machine` evaluates it without I/O; hosts persist
//! the instance and apply effects with the primitives they already have
//! (turns, steers, alarms, board settlement, leases). There is no user-facing
//! machine resource: a machine belongs to the session or swarm that runs it.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};

use crate::crd::{AgentTrust, Duration, FreeformJson, GrantSpec};

/// Default `maxTransitions` for a long-lived machine.
pub const DEFAULT_MAX_TRANSITIONS: u32 = 100_000;
/// Default causal hop cap across every wake vector (messages, signals,
/// board events, store wakes): a chain of machine-caused events longer than
/// this is dead-lettered instead of delivered (D9).
pub const DEFAULT_HOP_LIMIT: u32 = 16;

fn default_max_transitions() -> u32 {
    DEFAULT_MAX_TRANSITIONS
}

fn is_default_max(value: &u32) -> bool {
    *value == DEFAULT_MAX_TRANSITIONS
}

/// A declarative state machine.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct MachineDef {
    /// Omitted means legacy language 1. Version 2 opts into supervised execution.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub version: Option<u8>,
    /// Optional machine input contract for typed CEL selections.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input_schema: Option<FreeformJson>,
    /// Payload schemas indexed by event kind or kind/name.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub event_schemas: BTreeMap<String, FreeformJson>,
    /// Explicitly permit paths outside declared contracts.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub allow_untyped: bool,
    /// Workflow step output contracts for board results. The host adds the step/output wrapper.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub workflow_outputs: BTreeMap<String, FreeformJson>,
    /// Pinned workflow step schemas by member alias. Each request selects one producer.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub workflow_member_outputs: BTreeMap<String, BTreeMap<String, FreeformJson>>,
    /// Absolute lifetime from creation, including time spent recovering.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_lifetime: Option<Duration>,
    /// Fallback state for unhandled action failures.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_error: Option<String>,

    /// Parameterized action sequences.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub action_groups: BTreeMap<String, ActionGroup>,
    /// Lazy, event-independent snapshot expressions.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub derived: BTreeMap<String, String>,
    /// The state a new instance starts in.
    pub initial: String,
    /// Typed control-plane variables (#4).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub data: Option<DataDecl>,
    /// Committed transitions allowed before `onLimit` (or failure).
    #[serde(
        default = "default_max_transitions",
        skip_serializing_if = "is_default_max"
    )]
    pub max_transitions: u32,
    /// State entered when the transition budget runs out.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub on_limit: Option<String>,
    /// Causal hop cap for events this machine's effects cause; 16 by default.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hop_limit: Option<u32>,
    /// The ceiling every state's capabilities narrow from. `None` means the
    /// host's own grants, tools and operations.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<Capabilities>,
    /// States by name.
    pub states: BTreeMap<String, StateDef>,
}

impl MachineDef {
    /// Whether the host must supervise decisions.
    pub fn supervised(&self) -> bool {
        self.version == Some(2)
    }
    /// Contract pinned to each workflow board request.
    pub fn workflow_result(&self, alias: Option<&str>) -> Option<serde_json::Value> {
        let outputs = if self.workflow_member_outputs.is_empty() {
            &self.workflow_outputs
        } else {
            self.workflow_member_outputs.get(alias?)?
        };
        let props: BTreeMap<_,_> = outputs.iter().map(|(step,s)| (step,
            serde_json::json!({"type":"object","required":["output"],"properties":{"output":s.0}}))).collect();
        (!props.is_empty()).then(|| serde_json::json!({"type":"object","required":props.keys().collect::<Vec<_>>(),"properties":props}))
    }

    /// The effective causal hop cap.
    pub fn hop_limit(&self) -> u32 {
        self.hop_limit.unwrap_or(DEFAULT_HOP_LIMIT)
    }

    /// Whether any state in this definition declares a handler matching
    /// `(kind, name)` (ignoring guards, senders and filters).
    pub fn handles_event(&self, kind: EventKind, name: Option<&str>) -> bool {
        self.states.values().any(|state| {
            state.on.iter().any(|h| {
                h.event.kind == kind
                    && h.event.name.as_deref().is_none_or(|pattern| {
                        name.is_some_and(|n| daimyo_kernel::caps::covers(pattern, n))
                    })
            })
        })
    }
}

/// Typed machine `data` (#4): a JSON Schema every committed value must
/// satisfy, and CEL initializers evaluated once, with `input` bound to the
/// instance's creation input.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct DataDecl {
    /// JSON Schema of the whole `data` object.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<FreeformJson>,
    /// Initial values: top-level key to CEL expression.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub initial: BTreeMap<String, String>,
}

/// One state.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct StateDef {
    /// The declared agent operation turns in this state run (#3). `None`
    /// keeps the session's own operation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation: Option<String>,
    /// Model override for turns in this state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    /// Reasoning-effort override for turns in this state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<String>,
    /// What LLM context entering this state keeps (D9).
    #[serde(default, skip_serializing_if = "ContextPolicy::is_carry")]
    pub context: ContextPolicy,
    /// How an arrival is treated while a turn is in flight (D9).
    #[serde(default, skip_serializing_if = "BusyPolicy::is_default")]
    pub busy: BusyPolicy,
    /// What a plain message no handler takes does in this state.
    #[serde(default, skip_serializing_if = "MessagePolicy::is_run")]
    pub messages: MessagePolicy,
    /// Narrowed capabilities while in this state (#7, D10). `None` inherits.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capabilities: Option<Capabilities>,
    /// Effects performed on every entry into this state.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub enter: Vec<Action>,
    /// Ordered event handlers. The first whose matcher and guard pass wins.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub on: Vec<Handler>,
    /// Leave the state after a quiet period: a durable alarm the host
    /// schedules on entry and cancels on exit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<StateTimeout>,
    /// A terminal state: the instance completes on entry.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub terminal: bool,
}

/// Context carried into a state (D9).
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "lowercase")]
pub enum ContextPolicy {
    /// Keep the conversation as it is.
    #[default]
    Carry,
    /// Summarize the conversation before the next turn.
    Compact,
    /// Start the next turn from an empty conversation (the workspace stays).
    Isolated,
}

impl ContextPolicy {
    fn is_carry(&self) -> bool {
        *self == Self::Carry
    }
}

/// How an arriving message or turn request is treated while a turn runs.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct BusyPolicy {
    /// The default arrival.
    #[serde(default)]
    pub mode: BusyMode,
    /// Senders that may steer the running turn even when `mode` is `queue`.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub steer_from: Vec<SenderMatch>,
    /// Senders that may interrupt the running turn.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub interrupt_from: Vec<SenderMatch>,
}

impl BusyPolicy {
    fn is_default(&self) -> bool {
        *self == Self::default()
    }
}

/// The arrival used for a message while a turn is in flight.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "lowercase")]
pub enum BusyMode {
    /// Queue behind the running turn.
    #[default]
    Queue,
    /// Deliver into the running turn when its runtime can take a steer.
    Steer,
    /// Cancel the running turn and run this next.
    Interrupt,
}

/// What a plain `message` no handler takes does.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "lowercase")]
pub enum MessagePolicy {
    /// Run it as a turn of the state's operation, under the busy policy.
    #[default]
    Run,
    /// Keep it pending until a later state takes it.
    Defer,
    /// Refuse it (it is recorded as rejected with the reason).
    Reject,
}

impl MessagePolicy {
    fn is_run(&self) -> bool {
        *self == Self::Run
    }
}

/// Matches an event's verified provenance (D9).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SenderMatch {
    /// The sender's kind.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub author_kind: Option<AuthorKind>,
    /// The sender's trust.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub trust: Option<AgentTrust>,
    /// The sender's id or alias (`owner`, a member alias, a principal).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender: Option<String>,
}

/// Who caused an inbox item. Recorded by the host from the authenticated
/// caller, never from the payload.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "lowercase")]
pub enum AuthorKind {
    /// A person through the API.
    #[default]
    User,
    /// A service principal or trigger.
    Service,
    /// Another swarm member or session.
    Member,
    /// Daimyo itself (alarms, board events, turn ends, store wakes).
    Engine,
    /// A machine's own effect.
    Machine,
}

impl AuthorKind {
    /// The stored spelling.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::User => "user",
            Self::Service => "service",
            Self::Member => "member",
            Self::Engine => "engine",
            Self::Machine => "machine",
        }
    }

    /// Parses the stored spelling.
    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "user" => Self::User,
            "service" => Self::Service,
            "member" => Self::Member,
            "engine" => Self::Engine,
            "machine" => Self::Machine,
            _ => return None,
        })
    }
}

/// Capabilities a state may use (#7, D10). Each `Some` list restricts to its
/// entries; `None` inherits the enclosing ceiling. A state can only narrow.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Capabilities {
    /// Grant names kept (a subset of the session's effective grants).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grants: Option<Vec<String>>,
    /// Narrowed grant specs (`grant_scope`), e.g. a branch-limited GitLab grant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grant_scope: Option<Vec<GrantSpec>>,
    /// Tool names (or `server.*` prefixes) kept.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tools: Option<Vec<String>>,
    /// Agent operations turns may run.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operations: Option<Vec<String>>,
    /// Message targets (`owner`, aliases, `role:<name>`, session ids).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message_targets: Option<Vec<String>>,
    /// `pg_cedar` disclosure profiles for attached stores (P1b).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub db_profiles: Option<Vec<String>>,
}

/// Leave a state after it has been quiet for `after`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct StateTimeout {
    /// CEL over data for the board item whose serving turns pause this deadline.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub awaits_item: Option<String>,
    /// How long after entry.
    pub after: Duration,
    /// The state entered when it fires.
    pub to: String,
}

/// An event handler.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Handler {
    /// Sequential immutable values evaluated before the guard.
    #[serde(default, rename = "let", skip_serializing_if = "Vec::is_empty")]
    pub bindings: Vec<Binding>,
    /// Which inbox items this handler considers.
    pub event: EventMatch,
    /// How many matching items a win consumes.
    #[serde(default, skip_serializing_if = "ConsumeMode::is_one")]
    pub consume: ConsumeMode,
    /// CEL over `event` ordering candidates for `latest`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub order_by: Option<String>,
    /// CEL over `data`/`state`: candidates ordering at or below it are retired.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub supersede_through: Option<String>,
    /// CEL guard over `event` (or `events`), `data`, `state` and `machine`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub when: Option<String>,
    /// Data assignments: dotted path under `data` to CEL, applied in order.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub assign: BTreeMap<String, String>,
    /// Effects to perform.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub actions: Vec<Action>,
    /// Target state. `None` stays in the current state without re-entry.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to: Option<String>,
}

/// Which items a handler considers.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct EventMatch {
    /// The item kind.
    pub kind: EventKind,
    /// The item name (`*` suffix matches a prefix).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Provenance the sender must have.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub from: Option<SenderMatch>,
    /// CEL filter over `event`. False leaves the item for other handlers.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<String>,
}

/// Inbox item kinds: every wake vector enters one inbox (#5).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum EventKind {
    /// A conversational message for the session.
    Message,
    /// A typed, named signal.
    Signal,
    /// A turn of this session ended (payload: outcome, result, failure).
    TurnEnded,
    /// A board item changed (payload: item, status, verdict).
    Board,
    /// A durable alarm fired.
    Alarm,
    /// An approval was resolved.
    Approval,
    /// An attached store changed (P1b).
    Store,
    /// A lease was granted, lost or released (#16).
    Lease,
    /// A swarm member changed state (#11).
    Member,
    /// A state timeout fired.
    Timeout,
    /// An external JetStream bridge delivered an event.
    External,
    /// A `call` action's call ended (payload: ok, result, error, attempts).
    CallEnded,
    /// A named outbox action completed (correlation, ok, result, error).
    EffectEnded,
    /// An approval this machine's `requestApproval` opened ended (name: its
    /// correlation key; payload: approvalId, key, state, decision, values,
    /// resolvedBy, at). Delivered once (INV-APPROVAL-1).
    ApprovalResolved,
    /// A `prepareSandbox` action ended (name: action name; payload follows
    /// contract `sandbox-prepare-v1`). Delivered once.
    SandboxPrepared,
}

impl EventKind {
    /// The stored spelling.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Message => "message",
            Self::Signal => "signal",
            Self::TurnEnded => "turnEnded",
            Self::Board => "board",
            Self::Alarm => "alarm",
            Self::Approval => "approval",
            Self::Store => "store",
            Self::Lease => "lease",
            Self::Member => "member",
            Self::Timeout => "timeout",
            Self::External => "external",
            Self::CallEnded => "callEnded",
            Self::EffectEnded => "effectEnded",
            Self::ApprovalResolved => "approvalResolved",
            Self::SandboxPrepared => "sandboxPrepared",
        }
    }

    /// Parses the stored spelling.
    pub fn parse(value: &str) -> Option<Self> {
        Some(match value {
            "message" => Self::Message,
            "signal" => Self::Signal,
            "turnEnded" => Self::TurnEnded,
            "board" => Self::Board,
            "alarm" => Self::Alarm,
            "approval" => Self::Approval,
            "store" => Self::Store,
            "lease" => Self::Lease,
            "member" => Self::Member,
            "timeout" => Self::Timeout,
            "external" => Self::External,
            "callEnded" => Self::CallEnded,
            "effectEnded" => Self::EffectEnded,
            "approvalResolved" => Self::ApprovalResolved,
            "sandboxPrepared" => Self::SandboxPrepared,
            _ => return None,
        })
    }
}

/// How many items a winning handler consumes.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "lowercase")]
pub enum ConsumeMode {
    /// The oldest match.
    #[default]
    One,
    /// Every match pending at this check, bound as `events`.
    All,
    /// The greatest by `orderBy` (last arrival by default); the rest are superseded.
    Latest,
}

impl ConsumeMode {
    fn is_one(&self) -> bool {
        *self == Self::One
    }
}

/// An effect a transition asks the host to perform. CEL strings are
/// evaluated by the kernel; the host receives resolved JSON.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum Action {
    /// Invoke a statically declared group.
    Use(UseAction),
    /// Run a turn (#3). The busy policy decides queue, steer or interrupt.
    RunTurn(RunTurnAction),
    /// Deliver into the running turn.
    Steer(InputAction),
    /// Cancel the running turn and run this input next.
    Interrupt(InputAction),
    /// Send a typed signal to a target (`self`, a member alias, `role:<r>`,
    /// `owner`, a session id or a workflow run id).
    Signal(SignalAction),
    /// Schedule a named durable alarm.
    Alarm(AlarmAction),
    /// Cancel a named alarm.
    CancelAlarm(NameAction),
    /// Settle a board item.
    SettleBoard(SettleAction),
    /// Cancel one item on the collective machine's own board.
    CancelBoard(CancelBoardAction),
    /// Request a board item.
    RequestBoard(RequestBoardAction),
    /// Request a batch of keyed board items, a DAG, in one transaction
    /// (INV-BOARD-10).
    RequestBoardMany(RequestBoardManyAction),
    /// Acquire a lease (#16).
    AcquireLease(LeaseAction),
    /// Release a lease (#16).
    ReleaseLease(NameAction),
    /// Recruit a swarm member (#15).
    Recruit(RecruitAction),
    /// Retire a swarm member (#15).
    Retire(RetireAction),
    /// Write a record in an attached store (#26).
    StoreWrite(StoreWriteAction),
    /// Publish an event to the instance's event stream.
    Emit(SignalAction),
    /// One deterministic HTTP or MCP call through a grant the state keeps;
    /// its outcome comes back as a `callEnded` event (INV-CALL-1).
    Call(CallAction),
    /// Open a durable approval in the shared approvals table (the one
    /// Workflows and tool calls use: one inbox, one audit trail, one
    /// resolve path). Its end comes back once as an `approvalResolved`
    /// event named by its key (INV-APPROVAL-1).
    RequestApproval(RequestApprovalAction),
    /// Take back a question this instance no longer needs answered.
    WithdrawApproval(WithdrawApprovalAction),
    /// Prepare the member session's sandbox checkout and run ordered shell
    /// commands inside it. Its outcome comes back once as `sandboxPrepared`
    /// (contract `sandbox-prepare-v1`).
    PrepareSandbox(PrepareSandboxAction),
}

/// `prepareSandbox` action (contract `sandbox-prepare-v1`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PrepareSandboxAction {
    /// Event name delivered on `sandboxPrepared`.
    pub name: String,
    /// Total budget covering allocation, checkout and commands.
    pub timeout: Duration,
    /// Checkout specification inside the sandbox working directory.
    pub checkout: PrepareSandboxCheckout,
    /// CEL expression evaluating to `string[]`, run in order in the checkout.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub commands: Option<String>,
}

/// Checkout specification for `prepareSandbox`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct PrepareSandboxCheckout {
    /// CEL expression evaluating to a directory relative to the sandbox working directory.
    pub path: String,
    /// CEL expression evaluating to a git repo path (for example `org/app`).
    pub repo: String,
    /// CEL expression evaluating to a 40-character hex commit SHA.
    pub commit: String,
}

/// `runTurn.requireSandbox` guard (contract `sandbox-prepare-v1`).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RequireSandbox {
    /// CEL expression evaluating to the expected Kubernetes pod UID string.
    pub pod_uid: String,
}

/// `runTurn`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RunTurnAction {
    /// CEL for the board item this member serves. Empty means no link.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub item: Option<String>,
    /// Opt in to safe launch retries.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry: Option<TurnRetry>,
    /// Select an operation instead of specifying a literal.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub select: Option<OperationSelection>,
    /// Operation; the state's operation when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub operation: Option<String>,
    /// CEL for the turn input; the triggering event's payload when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<String>,
    /// Guard requiring the turn to run only in this sandbox pod UID.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub require_sandbox: Option<RequireSandbox>,
}

/// An action carrying one CEL input.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct InputAction {
    /// CEL for the input.
    pub input: String,
}

/// An action naming one thing.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct NameAction {
    /// The name (CEL when it starts with `=`).
    pub name: String,
}

/// `signal` / `emit`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SignalAction {
    /// Target (CEL when it starts with `=`); ignored for `emit`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub to: Option<String>,
    /// Signal name.
    pub name: String,
    /// CEL input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<String>,
}

/// `alarm`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct AlarmAction {
    /// Alarm name; re-scheduling a name replaces it.
    pub name: String,
    /// Fire after this long.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub after: Option<Duration>,
    /// CEL for an RFC 3339 instant.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub at: Option<String>,
}

impl Action {
    /// Notification declaration for actions dispatched by the generic outbox.
    pub fn notification(&self) -> Option<&EffectNotification> {
        match self {
            Action::RequestBoard(a) => Some(&a.completion),
            Action::RequestBoardMany(a) => Some(&a.completion),
            Action::SettleBoard(a) => Some(&a.completion),
            Action::CancelBoard(a) => Some(&a.completion),
            Action::RequestApproval(a) => Some(&a.completion),
            Action::WithdrawApproval(a) => Some(&a.completion),
            Action::Recruit(a) => Some(&a.completion),
            Action::Retire(a) => a.completion.as_ref(),
            _ => None,
        }
    }
}

/// Optional notification of outbox completion. Omitting both fields is silent.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct EffectNotification {
    /// Literal effectEnded event name (1-128 letters, digits, _, ., : or -).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// CEL evaluated at scheduling time. Requires name. Use a non-secret
    /// identifier or small JSON value (up to 4096 encoded bytes).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation: Option<String>,
}

/// A retirement already names the member, so its notification is nested.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RetireAction {
    /// Alias (CEL when prefixed with =).
    pub name: String,
    /// Optional receipt for the retirement.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub completion: Option<EffectNotification>,
}

/// `settleBoard`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct SettleAction {
    /// Opt in to an effectEnded event.
    #[serde(flatten)]
    pub completion: EffectNotification,
    /// CEL for the item id.
    pub item: String,
    /// `done` or `failed` settle the item; `accepted` accepts an item a
    /// member already settled `done` (INV-BOARD-9: the swarm's machine as
    /// verifier, never the worker).
    pub outcome: String,
    /// CEL for the result.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<String>,
}

/// When cancellation completes for a running board item.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "camelCase")]
pub enum BoardCancelMode {
    /// Record cancellation immediately and steer the holder.
    #[default]
    Try,
    /// Wait for acknowledgement or the end of the owning turn.
    Wait,
}

/// `cancelBoard` uses the same cooperative cancellation as workflow boards.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CancelBoardAction {
    /// Opt in to an effectEnded event.
    #[serde(flatten)]
    pub completion: EffectNotification,
    /// CEL for a board item id.
    pub item: String,
    /// Optional reason template.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// Completion policy for work in progress.
    #[serde(default)]
    pub mode: BoardCancelMode,
}

/// `requestBoard`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RequestBoardAction {
    /// Opt in to an effectEnded event.
    #[serde(flatten)]
    pub completion: EffectNotification,
    /// Item title.
    pub title: String,
    /// Member alias or `role:<name>`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignee: Option<String>,
    /// CEL input.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub input: Option<String>,
    /// CEL list of item ids the new item waits on (usually ids bound by
    /// earlier `requestBoard`s). The board checks they exist in the swarm
    /// and form no cycle; the item opens when they are all `done`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub blocked_by: Option<String>,
    /// JSON Schema the item's `done` result must satisfy (a literal schema,
    /// checked when the machine is validated, as on a workflow board
    /// request).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_schema: Option<crate::crd::FreeformJson>,
    /// Name under `data` that receives the new item id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bind: Option<String>,
}

/// `requestBoardMany`: a dynamic fan-out. `items` is CEL for a list of
/// objects `{key, title, assignee?, input?, blockedBy?, group?}`; each
/// `blockedBy` entry is a key in this batch, the key of an item that exists,
/// or an item id. The whole batch is created at once or not at all; keys
/// that already exist in the swarm are skipped, so a retried or repeated
/// fan-out creates nothing twice.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RequestBoardManyAction {
    /// Opt in to an effectEnded event.
    #[serde(flatten)]
    pub completion: EffectNotification,
    /// CEL for the list of items, e.g.
    /// `event.payload.repos.map(r, {"key": "scan:" + r, "title": "scan " + r})`.
    pub items: String,
    /// Group of items that name none: `board/group_settled` reaches the
    /// swarm's machine once the group settles (INV-BOARD-11).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
    /// JSON Schema every item's `done` result must satisfy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_schema: Option<crate::crd::FreeformJson>,
    /// Name under `data` that receives `{key: item id}` for the batch.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bind: Option<String>,
}

/// What one call attempt establishes about the requested operation.
/// The diagnostic is for the receipt and never drives the retry policy.
#[derive(Debug, thiserror::Error)]
pub enum CallFailure {
    /// Local validation or an explicit, permanent upstream refusal.
    #[error("{0}")]
    Refused(String),
    /// A temporary rejection before the operation ran (e.g. rate limiting).
    #[error("{0}")]
    Retryable(String),
    /// Dispatch may have taken effect. Only replayable calls may retry.
    #[error("{0}")]
    Ambiguous(String),
}

/// `call`: one HTTP request or MCP `tools/call` through a grant, made
/// out of band by the host (no turn, no LLM) with the host's credential for
/// the grant, within the state's capabilities. The outcome arrives as
/// `{kind: callEnded, name}` with payload `{ok, result, error, attempts}`.
/// A single call: loops and pipelines belong in a Workflow; a person's
/// decision is `requestApproval`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct CallAction {
    /// Operation contract for a version 2 write.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mutation: Option<Mutation>,
    /// Repeat a read-only entry probe until the state visit ends.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub every: Option<Every>,

    /// Local lease name. Dispatch requires the original live grant. HTTP
    /// calls carry its authoritative X-Daimyo-Fence-Token.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fence: Option<String>,
    /// The `callEnded` event's name; the grant's name when absent.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Grant (an `http` or `mcp` grant of the host) the state keeps.
    pub grant: String,
    /// HTTP method (default `GET`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub method: Option<String>,
    /// CEL for the path under the grant's base URL, checked against its
    /// path prefixes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub path: Option<String>,
    /// Request headers, values in CEL.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
    /// CEL for the HTTP body.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    /// MCP tool, within the grant's tools and the state's `tools`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tool: Option<String>,
    /// Explicit read-only declaration for MCP calls under version 2 supervision.
    /// Runtime dispatch independently verifies `readOnly: true` and `policy: allow`
    /// on the `McpGrant`; discovery annotations alone never authorize a read.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub read_only: bool,
    /// CEL for the MCP arguments object.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub arguments: Option<String>,
    /// Per-attempt timeout (default 30s, at most 5m).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<Duration>,
    /// The target guarantees deduplication of repeated mutations. A retry
    /// count or an Idempotency-Key header alone is not such a guarantee.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub idempotent: bool,
    /// Attempts after the first on failure (default 2, at most 5), with
    /// backoff; every attempt carries the same `Idempotency-Key`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retries: Option<u32>,
}

/// `requestApproval`: opens one approval in the machine's own org and
/// project, resolved through the ordinary approval API and MCP tool
/// (`approval_resolve`) under Cedar `approval::resolve`. While an approval
/// with the same `key` is open, a repeat keeps it (nothing new is opened).
/// It ends once, as `{kind: approvalResolved, name: <key>}` with payload
/// `{approvalId, key, state, decision, values, resolvedBy, at}`, `state`
/// being `resolved`, `expired` or `canceled`. A machine may withdraw an
/// open question. Stopping the machine cancels its remaining questions.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RequestApprovalAction {
    /// Opt in to an effectEnded event.
    #[serde(flatten)]
    pub completion: EffectNotification,
    /// Correlation key, 1-128 of `A-Z a-z 0-9 _ . : -` (CEL when it starts
    /// with `=`): the `approvalResolved` event's name.
    pub key: String,
    /// Title the inbox shows (CEL when it starts with `=`).
    pub title: String,
    /// CEL for the longer message (a string).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub message: Option<String>,
    /// Decisions the resolver chooses from (default `approve`, `deny`).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub decisions: Vec<String>,
    /// JSON Schema the resolution's `values` must satisfy (a literal
    /// schema, compiled when the machine is validated).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub form: Option<crate::crd::FreeformJson>,
    /// Who may resolve it: literal `user:<id>` or `group:<id>`, never CEL,
    /// so no event can choose its own approver. Absent: the swarm's
    /// `approvers`, else the machine's owner when that is a user; an
    /// approval with no assignee is decided by org policy.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub assignees: Vec<String>,
    /// Expire unresolved after this long (at most 30 days).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<Duration>,
    /// Name under `data` that receives the approval id.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bind: Option<String>,
}

/// `withdrawApproval` ends only this instance's open question with this
/// key. A winning withdrawal delivers `approvalResolved` with state
/// `canceled` and no decision. If a resolution won, its answer stands.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WithdrawApprovalAction {
    /// Optional receipt for the withdrawal attempt.
    #[serde(flatten)]
    pub completion: EffectNotification,
    /// The original request's correlation key (CEL after `=`).
    pub key: String,
}

/// `acquireLease`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct LeaseAction {
    /// Local name the grant is known by in `leases`.
    pub name: String,
    /// Resource key, e.g. `env:prod` (CEL when it starts with `=`).
    pub resource: String,
    /// `exclusive`, `shared` or `capacity`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<String>,
    /// Capacity for `capacity` mode.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub capacity: Option<u32>,
    /// `org`, `project` or `swarm`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<String>,
    /// Release on `turn`, `state` (default) or `run`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub release_on: Option<String>,
    /// Lease TTL; heartbeated while held.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ttl: Option<Duration>,
    /// Grants bound to this lease (capability-bound, D7): a turn the machine
    /// runs holds them only while this lease is held.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub grants: Option<Vec<String>>,
}

/// `recruit`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct RecruitAction {
    /// Opt in to an effectEnded event.
    #[serde(flatten)]
    pub completion: EffectNotification,
    /// Role to recruit into.
    pub role: String,
    /// Optional alias (CEL when it starts with `=`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub alias: Option<String>,
}

/// `storeWrite`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct StoreWriteAction {
    /// Attached StateStore name (a DocStore changes through patch ops, not
    /// machine writes).
    pub store: String,
    /// Collection.
    pub collection: String,
    /// CEL for the record key.
    pub key: String,
    /// CEL for the record value (put) or merge patch (patch); unused by
    /// `delete`, `inc` and `dec`.
    #[serde(default)]
    pub value: String,
    /// `put` (default), `patch`, `delete`, `inc` or `dec`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub op: Option<String>,
    /// `inc` / `dec`: the dotted counter field.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub field: Option<String>,
    /// `inc` / `dec`: CEL for the positive amount (default 1).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub by: Option<String>,
    /// `inc` / `dec`: the floor the counter may not pass.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<i64>,
    /// `inc` / `dec`: the ceiling the counter may not pass.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<i64>,
    /// A lease the machine holds, by name: the write carries its fencing
    /// token and is refused once the lease is no longer held (D7).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fence: Option<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn a_builder_machine_round_trips() {
        let def: MachineDef = serde_json::from_value(json!({
            "initial": "studying",
            "data": {"initial": {"attempts": "0"}},
            "states": {
                "studying": {
                    "operation": "study",
                    "capabilities": {"grants": ["gitlab-read"]},
                    "on": [{"event": {"kind": "turnEnded"}, "to": "implementing"}]
                },
                "implementing": {
                    "operation": "implement",
                    "busy": {"mode": "steer", "interruptFrom": [{"authorKind": "user"}]},
                    "on": [{
                        "event": {"kind": "signal", "name": "ci.*", "filter": "event.payload.status == 'failed'"},
                        "assign": {"attempts": "data.attempts + 1"},
                        "actions": [{"runTurn": {"operation": "diagnose"}}],
                        "to": "diagnosing"
                    }]
                },
                "diagnosing": {"context": "carry", "terminal": true}
            }
        }))
        .unwrap();
        assert_eq!(def.max_transitions, DEFAULT_MAX_TRANSITIONS);
        assert_eq!(def.states["implementing"].busy.mode, BusyMode::Steer);
        let back: MachineDef = serde_json::from_value(serde_json::to_value(&def).unwrap()).unwrap();
        assert_eq!(back, def);
        assert_eq!(EventKind::parse("turnEnded"), Some(EventKind::TurnEnded));
        assert_eq!(
            AuthorKind::parse(AuthorKind::Machine.as_str()),
            Some(AuthorKind::Machine)
        );
    }

    #[test]
    fn handles_event_matches_across_states_and_globs() {
        let def: MachineDef = serde_json::from_value(serde_json::json!({
            "initial": "waiting",
            "states": {
                "waiting": {
                    "messages": "defer",
                    "on": [{"event": {"kind": "signal", "name": "go"}, "to": "listening"}]
                },
                "listening": {
                    "on": [
                        {"event": {"kind": "external", "name": "idle"}},
                        {"event": {"kind": "external", "name": "swarm.*"}}
                    ]
                }
            }
        }))
        .unwrap();
        assert!(def.handles_event(EventKind::External, Some("idle")));
        assert!(def.handles_event(EventKind::External, Some("swarm.closed")));
        assert!(!def.handles_event(EventKind::External, Some("closing")));
        assert!(!def.handles_event(EventKind::External, None));

        let unnamed: MachineDef = serde_json::from_value(serde_json::json!({
            "initial": "only",
            "states": {
                "only": {"on": [{"event": {"kind": "external"}}]}
            }
        }))
        .unwrap();
        assert!(unnamed.handles_event(EventKind::External, Some("anything")));
        assert!(unnamed.handles_event(EventKind::External, None));

        let none: MachineDef = serde_json::from_value(serde_json::json!({
            "initial": "only",
            "states": {
                "only": {"on": [{"event": {"kind": "board", "name": "done"}}]}
            }
        }))
        .unwrap();
        assert!(!none.handles_event(EventKind::External, Some("idle")));
        assert!(none.handles_event(EventKind::Board, Some("done")));
    }
}

/// A CEL choice among exact operation names. No patterns or fallback.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct OperationSelection {
    /// Pure CEL returning one name.
    pub expr: String,
    /// Finite choices checked at admission.
    pub allowed: Vec<String>,
}

impl OperationSelection {
    /// Validate even for simulations that bypass admission.
    pub fn valid_choices(&self) -> bool {
        let mut seen = std::collections::BTreeSet::new();
        !self.allowed.is_empty()
            && self
                .allowed
                .iter()
                .all(|op| crate::ids::OperationName::new(op).is_ok() && seen.insert(op))
    }
}

/// One pre-assignment CEL value.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
pub struct Binding {
    /// Identifier accessible through local.
    pub name: String,
    /// Pure CEL expression.
    pub value: String,
}

/// Only failures certified before running the agent can be retried.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct TurnRetry {
    /// Total attempts, including the first.
    pub attempts: u32,
    /// Exponential delay capped by max.
    pub backoff: crate::crd::StepBackoff,
    /// Explicit pre-execution failures.
    pub on: Vec<LaunchFailure>,
}

/// Infrastructure failures before execution.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum LaunchFailure {
    /// Agent failed to start.
    Start,
    /// Required pinned input was unavailable.
    AvailabilityHold,
}

impl TurnRetry {
    /// Bound retry cost and the time a turn can retain a lease.
    pub fn valid(&self) -> bool {
        (2..=16).contains(&self.attempts)
            && !self.on.is_empty()
            && (1..=86400).contains(&self.backoff.max.as_secs())
            && (1..=self.backoff.max.as_secs()).contains(&self.backoff.initial.as_secs())
    }
}

/// A statically named sequence of ordinary actions.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ActionGroup {
    /// Exact set of named arguments.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub params: Vec<String>,
    /// Inlined at the call site, with a private local scope.
    pub actions: Vec<Action>,
}

/// Invoke a named sequence. Each argument is CEL in the caller's scope.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct UseAction {
    /// Literal group name.
    pub group: String,
    /// Parameter name to CEL expression.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub args: BTreeMap<String, String>,
}

/// Durable polling interval with capped exponential backoff or fixed cadence.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Every {
    /// First interval (or fixed interval when `fixed` is `true`).
    pub after: Duration,
    /// Maximum interval (must be `>= after` and `<= 1d`).
    pub cap: Duration,
    /// When `true`, repeat on the fixed `after` cadence without exponential backoff or jitter.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub fixed: bool,
}

/// External target contract.
#[derive(Clone, Copy, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum MutationKind {
    /// Conditional request guarded by the target's entity tag.
    Ensure,
    /// Target durably remembers Idempotency-Key.
    Deduplicated,
    /// Never resend after ambiguous dispatch.
    Once,
}

/// Logical operation identity, independent of host or effect identity.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct Mutation {
    /// Target protocol.
    pub kind: MutationKind,
    /// CEL returning the canonical opaque resource.
    pub resource: String,
    /// Stable operation name.
    pub operation: String,
    /// CEL semantic input, including desired revision.
    pub inputs: String,
    /// Explicit generation, pinned in the decision.
    #[serde(default)]
    #[schemars(schema_with = "generation_schema")]
    pub generation: OperationGeneration,
}

/// A generation comes from the recorded decision, never from the dispatcher.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(untagged)]
pub enum OperationGeneration {
    /// A fixed generation, zero by default.
    Number(u32),
    /// Snapshot-only CEL returning an integer or nonempty string.
    Expression(String),
}
impl Default for OperationGeneration {
    fn default() -> Self {
        Self::Number(0)
    }
}

fn generation_schema(generator: &mut schemars::SchemaGenerator) -> schemars::Schema {
    // kube's structural generator omits the meta-schema and hoists types
    // out of anyOf. Use its native scalar union there.
    if generator.settings().meta_schema.is_none() {
        schemars::json_schema!({"x-kubernetes-int-or-string":true})
    } else {
        schemars::json_schema!({"anyOf":[{"type":"integer","minimum":0,"maximum":4294967295u32},{"type":"string"}]})
    }
}
