//! Zero-LLM machine evaluation (roadmap #2, #4, #5, #8).
//!
//! [`evaluate`] takes a machine definition, the instance's snapshot and its
//! pending inbox, and returns one [`Decision`]: which items were consumed,
//! superseded, rejected or dead-lettered, the new snapshot, the effects the
//! host must apply, and a bounded trace of every match and rejection. It
//! performs no I/O; the host commits the decision atomically (#6) and loops
//! while it makes progress.

use std::cmp::Ordering;

use chrono::{DateTime, Utc};
use daimyo_expr::{Expr, Scope};
use daimyo_types::crd::AgentTrust;
use daimyo_types::machine::{
    Action, AuthorKind, BusyMode, Capabilities, ConsumeMode, ContextPolicy, EventKind, EventMatch,
    Handler, MachineDef, MessagePolicy, SenderMatch, StateDef,
};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value, json};

use crate::caps;
use crate::refusal::{Cause, Refusal};

/// Trace entries kept per decision; the rest are counted, not stored.
pub const TRACE_LIMIT: usize = 64;

/// Facts of the most recent state timeout that fired (`machine.timedOut`).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TimedOut {
    /// The state whose timeout fired.
    pub state: String,
    /// Configured timeout of that state, in seconds.
    pub after_secs: u64,
    /// Total place wait excluded during that visit, in seconds (0 when none).
    pub queue_wait_secs: u64,
    /// `false` only when the visit requested a turn that had not started when
    /// the timeout fired. Omitted when the visit requested no turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_started: Option<bool>,
}

/// The persisted state of one instance.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Snapshot {
    /// The active state.
    pub state: String,
    /// Typed machine data.
    pub data: Value,
    /// The instance's creation input.
    pub input: Value,
    /// Entries into any state so far (a state visit's identity).
    pub visit: u64,
    /// Committed transitions.
    pub transitions: u64,
    /// Whether the host has a turn in flight.
    pub turn_in_flight: bool,
    /// Strongest context policy entered since the last turn. Only
    /// `run_turn` consumes it. Carry is represented by absence.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_context: Option<ContextPolicy>,
    /// Facts of the most recent state timeout that fired. Absent until one
    /// fires; overwritten on each subsequent timeout.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timed_out: Option<TimedOut>,
    /// The instance reached a terminal state (or failed).
    pub completed: bool,
    /// Why it failed, when it did.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub failure: Option<String>,
    /// Read-only projections the host supplies for this evaluation (a
    /// swarm's `members`, `board`, `leases`, …): CEL variables beside
    /// `data`. Never persisted; the host recomputes them under the lock.
    #[serde(skip)]
    pub world: serde_json::Map<String, Value>,
}

/// One inbox item with its verified provenance (#5, D9).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct InboxItem {
    /// Item id.
    pub id: String,
    /// Inbox order.
    pub seq: i64,
    /// What kind of wake this is.
    pub kind: EventKind,
    /// Its name (signal name, alarm name, board item status, ...).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Its payload.
    pub payload: Value,
    /// Who caused it, as the host authenticated it.
    pub author_kind: AuthorKind,
    /// The sender's trust.
    pub trust: AgentTrust,
    /// The sender's id or alias.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sender: Option<String>,
    /// Causal hops since a non-machine origin.
    pub hop: u32,
    /// When it arrived.
    pub at: DateTime<Utc>,
}

impl InboxItem {
    /// The item as CEL sees it (`event`).
    pub fn as_event(&self) -> Value {
        json!({
            "id": self.id, "seq": self.seq, "kind": self.kind.as_str(), "name": self.name,
            "payload": self.payload, "authorKind": self.author_kind.as_str(),
            "trust": self.trust, "sender": self.sender, "hop": self.hop, "at": self.at,
        })
    }
}

/// What happened to an inbox item.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Settlement {
    /// A handler (or the message policy) took it.
    Consumed,
    /// A newer or greater item replaced it, or a cutoff retired it.
    Superseded,
    /// It could not be evaluated (filter error, hop cap, invalid data).
    DeadLetter,
    /// The state refused it.
    Rejected,
    /// Nothing in this state wanted it and it does not wait.
    Ignored,
}

impl Settlement {
    /// The stored spelling.
    pub fn as_str(&self) -> &'static str {
        match self {
            Self::Consumed => "consumed",
            Self::Superseded => "superseded",
            Self::DeadLetter => "dead_letter",
            Self::Rejected => "rejected",
            Self::Ignored => "ignored",
        }
    }
}

/// One settled inbox item.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Settled {
    /// The item.
    pub id: String,
    /// What happened.
    pub status: Settlement,
    /// Why, for anything but a plain consume.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    /// The publishable cause of a dead letter; `reason` is private detail.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cause: Option<Cause>,
}

/// How a turn request arrives while a turn may be running.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Arrival {
    /// Start now, or queue behind the running turn.
    Queue,
    /// Deliver into the running turn.
    Steer,
    /// Cancel the running turn and run this next.
    Interrupt,
}

/// A durable notification captured in the action's original CEL scope.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Completion {
    /// Literal handler name.
    pub name: String,
    /// Bounded JSON, never an expression to evaluate during retries.
    pub correlation: Value,
    /// Carry the originating event's trust through the deferred wake.
    pub trust: AgentTrust,
    /// Preserve the machine's causal hop budget.
    pub hop: u32,
}

fn completion(
    action: &Action,
    scope: &Scope,
    trigger: Option<&InboxItem>,
    hop: u32,
) -> Result<Option<Completion>, String> {
    let Some(spec) = action.notification() else {
        return Ok(None);
    };
    let Some(name) = &spec.name else {
        if spec.correlation.is_some() {
            return Err("correlation requires an effect name".into());
        }
        return Ok(None);
    };
    if !daimyo_kernel::fanout::valid_key(name) {
        return Err("invalid effect name".into());
    }
    let correlation = spec
        .correlation
        .as_deref()
        .map(|source| eval(source, scope, "correlation"))
        .transpose()?
        .unwrap_or(Value::Null);
    if serde_json::to_vec(&correlation)
        .map_err(|e| e.to_string())?
        .len()
        > 4096
    {
        return Err("effect correlation exceeds 4096 bytes".into());
    }
    // Never silently change a correlation key: two different requests
    // could otherwise become indistinguishable after truncation/redaction.
    if daimyo_types::tool_policy::redact_arguments(&correlation) != correlation {
        return Err("effect correlation would be redacted or truncated".into());
    }
    Ok(Some(Completion {
        hop,
        trust: trigger.map(|item| item.trust).unwrap_or_default(),
        name: name.clone(),
        correlation,
    }))
}

/// A resolved effect for the host to apply, in order.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", tag = "effect")]
pub enum Effect {
    /// Run a turn.
    RunTurn {
        /// Resolved board item, pinned across retries.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        item: Option<String>,
        /// Optional pre-execution retries.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        retry: Option<daimyo_types::machine::TurnRetry>,
        /// Operation; `None` keeps the session's.
        operation: Option<String>,
        /// Turn input.
        input: Value,
        /// Model override.
        model: Option<String>,
        /// Reasoning-effort override.
        reasoning_effort: Option<String>,
        /// Queue, steer or interrupt.
        arrival: Arrival,
        /// Context to apply before the turn.
        context: ContextPolicy,
        /// The capabilities the turn runs with.
        capabilities: Capabilities,
        /// Optional sandbox pod UID guard pinned across retries.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        require_sandbox_pod_uid: Option<String>,
    },
    /// Deliver into the running turn.
    Steer {
        /// Input.
        input: Value,
    },
    /// Cancel the running turn and run this next.
    Interrupt {
        /// Input.
        input: Value,
    },
    /// Send a typed signal.
    Signal {
        /// Target.
        to: String,
        /// Name.
        name: String,
        /// Input.
        input: Value,
        /// The causal hop the delivered item carries.
        hop: u32,
    },
    /// Publish an observer event.
    Emit {
        /// Name.
        name: String,
        /// Input.
        input: Value,
    },
    /// Schedule (or replace) a named alarm.
    Alarm {
        /// Name.
        name: String,
        /// When.
        at: DateTime<Utc>,
    },
    /// Cancel a named alarm.
    CancelAlarm {
        /// Name.
        name: String,
    },
    /// Settle a board item.
    SettleBoard {
        /// Opt-in completion receipt.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        completion: Option<Completion>,
        /// Item id.
        item: String,
        /// `done` or `failed`.
        outcome: String,
        /// Result.
        result: Value,
    },
    /// Cancel one board item.
    CancelBoard {
        /// Opt-in completion receipt.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        completion: Option<Completion>,
        /// Item id.
        item: String,
        /// Reason recorded on the item.
        reason: String,
        /// Completion policy.
        mode: daimyo_types::machine::BoardCancelMode,
    },
    /// Request a board item.
    RequestBoard {
        /// Opt-in completion receipt.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        completion: Option<Completion>,
        /// Title.
        title: String,
        /// Assignee alias or role.
        assignee: Option<String>,
        /// Input.
        input: Value,
        /// Item ids the new item waits on.
        #[serde(default, rename = "blockedBy", skip_serializing_if = "Vec::is_empty")]
        blocked_by: Vec<String>,
        /// JSON Schema of the item's `done` result.
        #[serde(
            default,
            rename = "resultSchema",
            skip_serializing_if = "Option::is_none"
        )]
        result_schema: Option<Value>,
        /// Data key receiving the id.
        bind: Option<String>,
    },
    /// Request a batch of keyed board items (INV-BOARD-10).
    RequestBoardMany {
        /// Opt-in completion receipt.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        completion: Option<Completion>,
        /// The items, in creation order (dependencies first).
        items: Vec<FanoutItem>,
        /// JSON Schema of every item's `done` result.
        #[serde(
            default,
            rename = "resultSchema",
            skip_serializing_if = "Option::is_none"
        )]
        result_schema: Option<Value>,
        /// Data key receiving `{key: id}`.
        bind: Option<String>,
    },
    /// One HTTP or MCP call, made out of band; the host delivers
    /// `callEnded` named `name` (INV-CALL-1). Every expression is already
    /// evaluated: the effect is the whole request.
    Call {
        /// Durable semantic identity for external writes.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        mutation: Option<Value>,
        /// Visit-scoped read-only polling policy.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        every: Option<Value>,
        /// The local lease required at dispatch, if any.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        fence: Option<String>,
        /// The `callEnded` event's name.
        name: String,
        /// Explicit read-only declaration for unattended MCP probes under v2.
        #[serde(
            default,
            rename = "readOnly",
            skip_serializing_if = "std::ops::Not::not"
        )]
        read_only: bool,
        /// The resolved request (`grant`, `method`, `path`, `headers`,
        /// `body`, `tool`, `arguments`).
        request: Value,
        /// Per-attempt timeout, seconds.
        #[serde(rename = "timeoutSecs")]
        timeout_secs: u64,
        /// Explicit contract of the target.
        #[serde(default)]
        idempotent: bool,
        /// Attempts in all.
        attempts: u32,
        /// The state's capabilities, which narrow the host's grants.
        capabilities: Capabilities,
    },
    /// Open an approval in the shared approvals table, in the decision's
    /// transaction (INV-APPROVAL-1). Every expression is already
    /// evaluated; the host adds the org, project and default assignees.
    RequestApproval {
        /// Opt-in completion receipt.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        completion: Option<Completion>,
        /// Correlation key: the `approvalResolved` event's name.
        key: String,
        /// Title.
        title: String,
        /// Longer message.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        message: Option<String>,
        /// Allowed decisions.
        decisions: Vec<String>,
        /// JSON Schema of the resolution's values.
        form: Value,
        /// Literal assignees; empty takes the host's defaults.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        assignees: Vec<String>,
        /// When it expires unresolved.
        #[serde(default, rename = "expiresAt", skip_serializing_if = "Option::is_none")]
        expires_at: Option<DateTime<Utc>>,
        /// Data key receiving the approval id.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        bind: Option<String>,
    },
    /// Withdraw this instance's open question by key, without answering it.
    WithdrawApproval {
        /// Optional completion receipt.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        completion: Option<Completion>,
        /// Original request key.
        key: String,
    },
    /// Acquire a lease.
    AcquireLease {
        /// Local name.
        name: String,
        /// Resource key.
        resource: String,
        /// `exclusive`, `shared` or `capacity`.
        mode: String,
        /// Capacity for `capacity`.
        capacity: Option<u32>,
        /// Scope kind.
        scope: String,
        /// `turn`, `state` or `run`.
        release_on: String,
        /// TTL in seconds.
        ttl_secs: Option<u64>,
    },
    /// Release a lease.
    ReleaseLease {
        /// Local name.
        name: String,
    },
    /// Recruit a member.
    Recruit {
        /// Opt-in completion receipt.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        completion: Option<Completion>,
        /// Role.
        role: String,
        /// Alias.
        alias: Option<String>,
    },
    /// Retire a member.
    Retire {
        /// Opt-in completion receipt.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        completion: Option<Completion>,
        /// Alias.
        name: String,
    },
    /// Write to an attached store.
    StoreWrite {
        /// Store.
        store: String,
        /// Collection.
        collection: String,
        /// Key.
        key: String,
        /// Value.
        value: Value,
        /// `put`, `patch`, `delete`, `inc` or `dec` (value is then
        /// `{field, by, min, max}`).
        op: String,
        /// The held lease whose fencing token guards the write.
        fence: Option<String>,
    },
    /// The instance left a state visit: release state-bound leases and
    /// cancel its timeout.
    ExitState {
        /// State.
        state: String,
        /// Visit.
        visit: u64,
    },
    /// The instance entered a state visit.
    EnterState {
        /// State.
        state: String,
        /// Visit.
        visit: u64,
        /// Effective capabilities in the new state.
        capabilities: Capabilities,
        /// When its timeout fires, if it has one.
        timeout_at: Option<DateTime<Utc>>,
    },
    /// The instance completed in a terminal state.
    Completed {
        /// The terminal state.
        state: String,
    },
    /// The instance failed.
    Failed {
        /// Why.
        reason: String,
    },
    /// Prepare the member session's sandbox checkout and run ordered commands
    /// (contract `sandbox-prepare-v1`).
    PrepareSandbox {
        /// Event name delivered on `sandboxPrepared`.
        name: String,
        /// Total budget in seconds covering allocation, checkout and commands.
        timeout_secs: u64,
        /// Checkout directory relative to the sandbox working directory.
        path: String,
        /// Git repository path (for example `org/app`).
        repo: String,
        /// Exact 40-character lowercase hex commit SHA.
        commit: String,
        /// Commands run in order in the checkout (may be empty).
        commands: Vec<String>,
    },
}

/// One entry of the bounded evaluation trace (#5, #10).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TraceEntry {
    /// The item considered.
    pub item: String,
    /// The handler index, when one was involved.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handler: Option<usize>,
    /// `matched`, `won`, `kind`, `name`, `from`, `filter`, `when`, `cutoff`,
    /// `hop`, `policy`, `error` ...
    pub outcome: String,
    /// Detail.
    pub detail: String,
}

/// The result of one evaluation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Decision {
    /// The snapshot to commit.
    pub snapshot: Snapshot,
    /// Settled inbox items.
    pub settled: Vec<Settled>,
    /// Effects to apply, in order.
    pub effects: Vec<Effect>,
    /// `(from, to)` when a transition was committed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub transition: Option<(String, String)>,
    /// The winning handler, when one won.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub handler: Option<usize>,
    /// Bounded trace.
    pub trace: Vec<TraceEntry>,
    /// Trace entries dropped past [`TRACE_LIMIT`].
    pub trace_dropped: usize,
}

impl Decision {
    /// Whether committing this decision changes anything: the host loops
    /// while this holds.
    pub fn progressed(&self) -> bool {
        !self.settled.is_empty() || !self.effects.is_empty() || self.transition.is_some()
    }

    fn trace(
        &mut self,
        item: &str,
        handler: Option<usize>,
        outcome: &str,
        detail: impl Into<String>,
    ) {
        if self.trace.len() < TRACE_LIMIT {
            self.trace.push(TraceEntry {
                item: item.to_owned(),
                handler,
                outcome: outcome.to_owned(),
                detail: detail.into(),
            });
        } else {
            self.trace_dropped += 1;
        }
    }

    fn settle(&mut self, id: &str, status: Settlement, reason: Option<String>) {
        if !self.settled.iter().any(|s| s.id == id) {
            self.settled.push(Settled {
                id: id.to_owned(),
                status,
                reason,
                cause: None,
            });
        }
    }

    /// Settles `id` as dead-lettered, keeping why in its typed form.
    fn dead_letter(&mut self, id: &str, refusal: impl Into<Refusal>) {
        if !self.settled.iter().any(|s| s.id == id) {
            let refusal = refusal.into();
            self.settled.push(Settled {
                id: id.to_owned(),
                status: Settlement::DeadLetter,
                reason: Some(refusal.detail),
                cause: Some(refusal.cause),
            });
        }
    }
}

/// Inputs from the host that are not part of the definition.
#[derive(Clone, Debug, Default)]
pub struct HostContext {
    /// The evaluation instant (simulated in tests).
    pub now: DateTime<Utc>,
    /// The host's own capability ceiling (the session's effective grants,
    /// tools and operations).
    pub ceiling: Capabilities,
}

/// The effective capabilities of `state` under the host ceiling.
pub fn state_capabilities(
    def: &MachineDef,
    state: &StateDef,
    host: &HostContext,
) -> Result<Capabilities, Refusal> {
    let machine = caps::narrow(&host.ceiling, &def.capabilities.clone().unwrap_or_default())?;
    caps::narrow(&machine, &state.capabilities.clone().unwrap_or_default())
}

/// Evaluates `source` as CEL when it starts with `=`, else as a literal.
fn text(source: &str, scope: &Scope, role: &str) -> Result<String, String> {
    match source.strip_prefix('=') {
        Some(expr) => match eval(expr, scope, role)? {
            Value::String(s) => Ok(s),
            other => Ok(other.to_string()),
        },
        None => Ok(source.to_owned()),
    }
}

/// Resolve at timer claim, after asynchronous board bindings have committed.
/// Missing data is normal while the request is still in the outbox.
pub fn awaited_item(source: &str, data: &Value) -> Option<String> {
    let mut scope = Scope::new();
    scope.add("data", data.clone());
    match eval(source, &scope, "timeout.awaitsItem") {
        Ok(Value::String(id)) if !id.is_empty() => Some(id),
        _ => None,
    }
}

fn eval(source: &str, scope: &Scope, role: &str) -> Result<Value, String> {
    Expr::compile(source)
        .map_err(|e| e.to_string())?
        .eval(scope, role)
        .map_err(|e| e.to_string())
}

fn eval_bool(source: &str, scope: &Scope, role: &str) -> Result<bool, String> {
    Expr::compile(source)
        .map_err(|e| e.to_string())?
        .eval_bool(scope, role)
        .map_err(|e| e.to_string())
}

/// The CEL scope of a snapshot.
pub fn scope_of(def: &MachineDef, snap: &Snapshot) -> Scope {
    let mut machine = json!({
        "transitions": snap.transitions,
        "maxTransitions": def.max_transitions,
        "turnInFlight": snap.turn_in_flight,
    });
    if let Some(timed_out) = &snap.timed_out {
        machine["timedOut"] = serde_json::to_value(timed_out).unwrap_or(Value::Null);
    }
    let mut scope = Scope::new()
        .with_derived(&def.derived)
        .with_input(snap.input.clone())
        .with_state(json!({"name": snap.state, "visit": snap.visit}))
        .with_machine(machine);
    scope.add("data", snap.data.clone());
    for (name, value) in &snap.world {
        scope.add(name, value.clone());
    }
    scope
}

/// Sets `data.<path>` (dotted) to `value`, creating objects on the way.
pub fn assign_path(data: &mut Value, path: &str, value: Value) -> Result<(), String> {
    let mut cursor = data;
    let parts: Vec<&str> = path.split('.').collect();
    for (i, part) in parts.iter().enumerate() {
        if part.is_empty() {
            return Err(format!("empty segment in assign path `{path}`"));
        }
        if !cursor.is_object() {
            if cursor.is_null() {
                *cursor = Value::Object(Map::new());
            } else {
                return Err(format!("`{path}` crosses a non-object value"));
            }
        }
        let Some(map) = cursor.as_object_mut() else {
            return Err(format!("`{path}` crosses a non-object value"));
        };
        if i + 1 == parts.len() {
            map.insert((*part).to_owned(), value);
            return Ok(());
        }
        cursor = map.entry((*part).to_owned()).or_insert(Value::Null);
    }
    Ok(())
}

/// Validates `data` against the declared schema.
pub fn check_data(def: &MachineDef, data: &Value) -> Result<(), String> {
    let Some(schema) = def.data.as_ref().and_then(|d| d.schema.as_ref()) else {
        return Ok(());
    };
    let validator = jsonschema::validator_for(&schema.0).map_err(|e| e.to_string())?;
    validator
        .validate(data)
        .map_err(|e| format!("data{}: {e}", e.instance_path()))
}

/// Evaluates `data.initial` with `input` bound.
pub fn initial_data(def: &MachineDef, input: &Value) -> Result<Value, String> {
    let mut data = Value::Object(Map::new());
    if let Some(decl) = &def.data {
        let scope = Scope::new().with_input(input.clone());
        for (key, expr) in &decl.initial {
            let value = eval(expr, &scope, "data.initial")?;
            assign_path(&mut data, key, value)?;
        }
    }
    Ok(data)
}

/// Starts an instance: evaluates `data.initial`, enters `initial` and
/// returns its entry effects.
pub fn start(def: &MachineDef, input: Value, host: &HostContext) -> Result<Decision, String> {
    start_in(def, input, host, Default::default())
}

/// [`start`] with the host's read-only projections in scope from the start.
pub fn start_in(
    def: &MachineDef,
    input: Value,
    host: &HostContext,
    world: serde_json::Map<String, Value>,
) -> Result<Decision, String> {
    if let Some(schema) = &def.input_schema
        && !jsonschema::validator_for(&schema.0).is_ok_and(|v| v.is_valid(&input))
    {
        return Err("input violates inputSchema".into());
    }
    let data = initial_data(def, &input)?;
    check_data(def, &data)?;
    let state = def
        .states
        .get(&def.initial)
        .ok_or_else(|| format!("unknown initial state `{}`", def.initial))?;
    let mut decision = Decision {
        snapshot: Snapshot {
            state: def.initial.clone(),
            data,
            input,
            visit: 0,
            transitions: 0,
            turn_in_flight: false,
            pending_context: None,
            timed_out: None,
            completed: false,
            failure: None,
            world,
        },
        settled: vec![],
        effects: vec![],
        transition: None,
        handler: None,
        trace: vec![],
        trace_dropped: 0,
    };
    enter(def, &def.initial, state, &mut decision, host, None)?;
    Ok(decision)
}

fn sender_matches(m: &SenderMatch, item: &InboxItem) -> bool {
    m.author_kind.is_none_or(|k| k == item.author_kind)
        && m.trust.is_none_or(|t| t == item.trust)
        && m.sender
            .as_ref()
            .is_none_or(|s| item.sender.as_deref() == Some(s.as_str()))
}

fn name_matches(pattern: &str, name: Option<&str>) -> bool {
    let Some(name) = name else { return false };
    caps::covers(pattern, name)
}

/// Why `item` does not match `m`, or `None` when it does. A filter that
/// cannot be evaluated is `Err`: the item is dead-lettered (#5).
/// Whether `item` matches `m`. `base` is the machine scope (`data`,
/// `input`, `state`, host projections): a filter may read it as well as
/// `event`.
fn match_item(
    m: &EventMatch,
    item: &InboxItem,
    base: &Scope,
) -> Result<Option<(String, String)>, String> {
    if m.kind != item.kind {
        return Ok(Some((
            "kind".into(),
            format!("wants {}, item is {}", m.kind.as_str(), item.kind.as_str()),
        )));
    }
    if let Some(pattern) = &m.name
        && !name_matches(pattern, item.name.as_deref())
    {
        return Ok(Some((
            "name".into(),
            format!(
                "wants `{pattern}`, item is `{}`",
                item.name.as_deref().unwrap_or("")
            ),
        )));
    }
    if let Some(from) = &m.from
        && !sender_matches(from, item)
    {
        return Ok(Some((
            "from".into(),
            format!(
                "sender {} {:?} {} does not match",
                item.author_kind.as_str(),
                item.trust,
                item.sender.as_deref().unwrap_or("-")
            ),
        )));
    }
    if let Some(filter) = &m.filter {
        let scope = base.clone().with_event(item.as_event());
        if !eval_bool(filter, &scope, "event.filter")? {
            return Ok(Some(("filter".into(), format!("`{filter}` is false"))));
        }
    }
    Ok(None)
}

fn compare(a: &Value, b: &Value) -> Option<Ordering> {
    match (a, b) {
        (Value::String(a), Value::String(b)) => Some(a.cmp(b)),
        (Value::Number(a), Value::Number(b)) => match (a.as_i64(), b.as_i64()) {
            (Some(x), Some(y)) => Some(x.cmp(&y)),
            _ => a.as_f64()?.partial_cmp(&b.as_f64()?),
        },
        _ => None,
    }
}

/// Evaluates one step of the machine against its pending inbox.
///
/// A turn end clears `turnInFlight` in the decision that sees it, so it is
/// settled in that same decision even when nothing handles it (a timeout or
/// another handler won): left pending, it would clear the flag again for a
/// turn a later state starts.
pub fn evaluate(
    def: &MachineDef,
    snap: &Snapshot,
    pending: &[InboxItem],
    host: &HostContext,
) -> Result<Decision, String> {
    let mut decision = evaluate_step(def, snap, pending, host)?;
    if def.supervised() {
        // Never commit another winner from a batch containing a poisoned event.
        if let Some(bad) = decision
            .settled
            .iter()
            .find(|s| s.status == Settlement::DeadLetter)
            .cloned()
        {
            decision.snapshot = snap.clone();
            if pending
                .iter()
                .any(|i| i.id == bad.id && i.kind == EventKind::TurnEnded)
            {
                decision.snapshot.turn_in_flight = false;
            }
            decision.effects.clear();
            decision.transition = None;
            decision.handler = None;
            decision.settled = vec![bad];
            return Ok(decision);
        }
    }
    for item in pending.iter().filter(|i| i.kind == EventKind::TurnEnded) {
        if !decision.settled.iter().any(|s| s.id == item.id) {
            decision.settle(
                &item.id,
                Settlement::Ignored,
                Some("the turn ended; nothing in this step handled it".into()),
            );
            decision.trace(
                &item.id,
                None,
                "turnEnded",
                "settled with the flag it cleared",
            );
        }
    }
    Ok(decision)
}

fn evaluate_step(
    def: &MachineDef,
    snap: &Snapshot,
    pending: &[InboxItem],
    host: &HostContext,
) -> Result<Decision, Refusal> {
    let mut decision = Decision {
        snapshot: snap.clone(),
        settled: vec![],
        effects: vec![],
        transition: None,
        handler: None,
        trace: vec![],
        trace_dropped: 0,
    };
    let mut items: Vec<&InboxItem> = pending.iter().collect();
    items.sort_by_key(|i| i.seq);
    if snap.completed {
        for item in items {
            decision.settle(
                &item.id,
                Settlement::Rejected,
                Some("machine completed".into()),
            );
            decision.trace(&item.id, None, "completed", "the machine has completed");
        }
        return Ok(decision);
    }
    if def.supervised() {
        items.retain(|item| {
            if item.author_kind == AuthorKind::Engine
                && (matches!(
                    item.kind,
                    EventKind::CallEnded | EventKind::EffectEnded | EventKind::SandboxPrepared
                ) || (item.kind == EventKind::Board
                    && item.name.as_deref() == Some("effectFailed")))
                && item.payload["sourceVisit"]
                    .as_u64()
                    .is_some_and(|visit| visit != snap.visit)
            {
                decision.settle(
                    &item.id,
                    Settlement::Ignored,
                    Some("late completion from a previous visit".into()),
                );
                return false;
            }
            true
        });
    }
    // Hop caps hold across every wake vector (D9).
    let cap = def.hop_limit();
    items.retain(|item| {
        if item.hop > cap {
            decision.dead_letter(
                &item.id,
                Refusal::new(
                    Cause::HopLimit,
                    format!("causal hop {} exceeds the cap {cap}", item.hop),
                ),
            );
            decision.trace(&item.id, None, "hop", format!("hop {} > {cap}", item.hop));
            false
        } else {
            true
        }
    });
    // A turn end clears the in-flight flag before anything else looks at it.
    if items.iter().any(|i| i.kind == EventKind::TurnEnded) {
        decision.snapshot.turn_in_flight = false;
    }
    let state = def
        .states
        .get(&snap.state)
        .ok_or_else(|| format!("unknown state `{}`", snap.state))?;

    // A state timeout for this visit transitions; a stale one is dropped.
    if let Some(item) = items.iter().find(|i| i.kind == EventKind::Timeout) {
        let current = item.payload["state"] == json!(snap.state)
            && item.payload["visit"] == json!(snap.visit);
        match (&state.timeout, current) {
            (Some(timeout), true) => {
                decision.settle(&item.id, Settlement::Consumed, None);
                decision.trace(&item.id, None, "timeout", format!("to {}", timeout.to));
                let queue_wait_secs = item
                    .payload
                    .get("queueWaitSecs")
                    .and_then(Value::as_u64)
                    .unwrap_or(0);
                let turn_started = item.payload.get("turnStarted").and_then(Value::as_bool);
                decision.snapshot.timed_out = Some(TimedOut {
                    state: snap.state.clone(),
                    after_secs: timeout.after.as_secs(),
                    queue_wait_secs,
                    turn_started,
                });
                let to = timeout.to.clone();
                if let Err(error) = transition(def, &mut decision, &to, host, Some(item)) {
                    decision.snapshot.timed_out = snap.timed_out.clone();
                    if !def.supervised() {
                        return Err(error);
                    }
                    decision.settled.retain(|s| s.id != item.id);
                    decision.dead_letter(&item.id, error);
                }
                return Ok(decision);
            }
            _ => {
                decision.settle(&item.id, Settlement::Ignored, Some("stale timeout".into()));
                decision.trace(&item.id, None, "timeout", "stale visit");
            }
        }
    }
    let items: Vec<&InboxItem> = items
        .into_iter()
        .filter(|i| !decision.settled.iter().any(|s| s.id == i.id))
        .collect();

    let base = scope_of(def, &decision.snapshot);
    for (index, handler) in state.on.iter().enumerate() {
        let mut candidates = vec![];
        for item in &items {
            if decision.settled.iter().any(|s| s.id == item.id) {
                continue;
            }
            if def.supervised()
                && item.kind == handler.event.kind
                && handler
                    .event
                    .name
                    .as_ref()
                    .is_none_or(|n| name_matches(n, item.name.as_deref()))
                && handler
                    .event
                    .from
                    .as_ref()
                    .is_none_or(|from| sender_matches(from, item))
            {
                let kind = item.kind.as_str();
                let key = format!("{kind}/{}", item.name.as_deref().unwrap_or(""));
                if let Some(schema) = def
                    .event_schemas
                    .get(&key)
                    .or_else(|| def.event_schemas.get(kind))
                    && !jsonschema::validator_for(&schema.0)
                        .is_ok_and(|v| v.is_valid(&item.payload))
                {
                    decision.dead_letter(
                        &item.id,
                        Refusal::new(Cause::Other, "event payload violates pinned schema"),
                    );
                    continue;
                }
            }
            match match_item(&handler.event, item, &base) {
                Ok(None) => candidates.push(*item),
                Ok(Some((outcome, detail))) => {
                    if outcome != "kind" {
                        decision.trace(&item.id, Some(index), &outcome, detail);
                    }
                }
                Err(error) => {
                    decision.dead_letter(&item.id, error.clone());
                    decision.trace(&item.id, Some(index), "error", error);
                }
            }
        }
        if candidates.is_empty() {
            continue;
        }
        let first = candidates[0];
        let selected = match select(def, snap, handler, index, candidates, &mut decision) {
            Ok(s) => s,
            Err(error) if def.supervised() => {
                decision.settled.retain(|s| s.id != first.id);
                decision.dead_letter(&first.id, error);
                return Ok(decision);
            }
            Err(error) => return Err(error.into()),
        };
        let Some(selected) = selected else {
            continue;
        };
        let mut scope = event_scope(def, &decision.snapshot, handler, &selected);
        if let Err(error) = bind(&mut scope, &handler.bindings) {
            for item in &selected {
                decision.dead_letter(&item.id, error.clone());
                decision.trace(&item.id, Some(index), "error", error.clone());
            }
            continue;
        }
        if let Some(guard) = &handler.when {
            match eval_bool(guard, &scope, "handler.when") {
                Ok(true) => {}
                Ok(false) => {
                    for item in &selected {
                        decision.trace(
                            &item.id,
                            Some(index),
                            "when",
                            format!("`{guard}` is false"),
                        );
                    }
                    continue;
                }
                Err(error) => {
                    for item in &selected {
                        decision.dead_letter(&item.id, error.clone());
                        decision.trace(&item.id, Some(index), "error", error.clone());
                    }
                    continue;
                }
            }
        }
        match fire(def, &mut decision, handler, index, &selected, scope, host) {
            Ok(()) => return Ok(decision),
            Err(error) => {
                // The win is void: nothing it assigned or emitted is kept.
                let mut voided = Decision {
                    snapshot: snap.clone(),
                    settled: decision
                        .settled
                        .iter()
                        .filter(|s| s.status != Settlement::Consumed)
                        .cloned()
                        .collect(),
                    effects: vec![],
                    transition: None,
                    handler: None,
                    trace: decision.trace.clone(),
                    trace_dropped: decision.trace_dropped,
                };
                voided.snapshot.turn_in_flight = decision.snapshot.turn_in_flight;
                for item in &selected {
                    voided.dead_letter(&item.id, error.clone());
                    voided.trace(&item.id, Some(index), "error", error.clone());
                }
                return Ok(voided);
            }
        }
    }

    // Nothing won: apply the message policy and drop notifications nobody
    // in this state handles. Signals and external events wait.
    let leftovers: Vec<&InboxItem> = items
        .into_iter()
        .filter(|i| !decision.settled.iter().any(|s| s.id == i.id))
        .collect();
    for item in &leftovers {
        if def.supervised()
            && item.author_kind == AuthorKind::Engine
            && !(item.kind == EventKind::EffectEnded && item.payload["reportedByBoard"] == true)
            && ((matches!(
                item.kind,
                EventKind::CallEnded
                    | EventKind::EffectEnded
                    | EventKind::TurnEnded
                    | EventKind::SandboxPrepared
            ) && (item.payload["ok"] == false
                || matches!(
                    item.payload["outcome"].as_str(),
                    Some("failed" | "lost" | "timed_out" | "rejected")
                )))
                || (item.kind == EventKind::Board && item.name.as_deref() == Some("effectFailed"))
                || (matches!(item.kind, EventKind::Lease | EventKind::Store)
                    && item.name.as_deref() == Some("refused")))
        {
            if let Some(to) = &def.on_error
                && to != &snap.state
            {
                decision.settle(&item.id, Settlement::Consumed, None);
                if let Err(error) = transition(def, &mut decision, to, host, Some(item)) {
                    if !def.supervised() {
                        return Err(error);
                    }
                    decision.settled.retain(|s| s.id != item.id);
                    decision.dead_letter(&item.id, error);
                }
                return Ok(decision);
            }
            decision.dead_letter(
                &item.id,
                Refusal::new(Cause::UnhandledFailure, "unhandled action failure"),
            );
            return Ok(decision);
        }
        match item.kind {
            EventKind::Message => match state.messages {
                MessagePolicy::Run => {
                    let action = daimyo_types::machine::RunTurnAction::default();
                    let scope = event_scope(def, &decision.snapshot, &noop_handler(), &[item]);
                    match run_turn(
                        def,
                        &mut decision,
                        &action,
                        &scope,
                        host,
                        Some(item),
                        &snap.state,
                    ) {
                        Ok(effect) => {
                            decision.effects.push(effect);
                            decision.settle(&item.id, Settlement::Consumed, None);
                            decision.trace(&item.id, None, "policy", "message runs as a turn");
                        }
                        Err(error) => {
                            if def.supervised() {
                                decision.dead_letter(&item.id, error.clone());
                            } else {
                                decision.settle(
                                    &item.id,
                                    Settlement::Rejected,
                                    Some(error.detail.clone()),
                                );
                            }
                            decision.trace(&item.id, None, "policy", error);
                        }
                    }
                    // One message turn per evaluation keeps arrivals ordered.
                    return Ok(decision);
                }
                MessagePolicy::Reject => {
                    let reason = format!("state `{}` rejects messages", snap.state);
                    decision.settle(&item.id, Settlement::Rejected, Some(reason.clone()));
                    decision.trace(&item.id, None, "policy", reason);
                }
                MessagePolicy::Defer => {
                    decision.trace(&item.id, None, "policy", "deferred until a later state");
                }
            },
            EventKind::Signal | EventKind::External => {
                decision.trace(&item.id, None, "pending", "no handler in this state; waits");
            }
            _ => {
                decision.settle(&item.id, Settlement::Ignored, Some("no handler".into()));
                decision.trace(&item.id, None, "ignored", "no handler in this state");
            }
        }
    }
    Ok(decision)
}

fn noop_handler() -> Handler {
    Handler {
        bindings: vec![],
        event: EventMatch {
            kind: EventKind::Message,
            name: None,
            from: None,
            filter: None,
        },
        consume: ConsumeMode::One,
        order_by: None,
        supersede_through: None,
        when: None,
        assign: Default::default(),
        actions: vec![],
        to: None,
    }
}

/// Applies supersession and the consume mode. Returns the selected items.
fn select<'a>(
    def: &MachineDef,
    snap: &Snapshot,
    handler: &Handler,
    index: usize,
    candidates: Vec<&'a InboxItem>,
    decision: &mut Decision,
) -> Result<Option<Vec<&'a InboxItem>>, String> {
    let order_of = |item: &InboxItem| -> Result<Value, String> {
        match &handler.order_by {
            Some(expr) => eval(
                expr,
                &scope_of(def, snap).with_event(item.as_event()),
                "orderBy",
            ),
            None => Ok(json!(item.seq)),
        }
    };
    let cutoff = match &handler.supersede_through {
        Some(expr) => Some(eval(expr, &scope_of(def, snap), "supersedeThrough")?),
        None => None,
    };
    let mut live = vec![];
    for item in candidates {
        let order = match order_of(item) {
            Ok(order) => order,
            Err(error) => {
                decision.dead_letter(&item.id, error.clone());
                decision.trace(&item.id, Some(index), "error", error);
                continue;
            }
        };
        if let Some(cutoff) = &cutoff {
            match compare(&order, cutoff) {
                Some(Ordering::Greater) => {}
                Some(_) => {
                    decision.settle(
                        &item.id,
                        Settlement::Superseded,
                        Some(format!("{order} at or below cutoff {cutoff}")),
                    );
                    decision.trace(
                        &item.id,
                        Some(index),
                        "cutoff",
                        format!("{order} <= {cutoff}"),
                    );
                    continue;
                }
                None => {
                    let reason = format!("{order} cannot be compared with cutoff {cutoff}");
                    decision.dead_letter(&item.id, reason.clone());
                    decision.trace(&item.id, Some(index), "error", reason);
                    continue;
                }
            }
        }
        live.push((item, order));
    }
    if live.is_empty() {
        return Ok(None);
    }
    Ok(Some(match handler.consume {
        ConsumeMode::One => vec![live[0].0],
        ConsumeMode::All => live.into_iter().map(|(i, _)| i).collect(),
        ConsumeMode::Latest => {
            let mut best = 0;
            for i in 1..live.len() {
                match compare(&live[i].1, &live[best].1) {
                    Some(Ordering::Less) => {}
                    Some(_) => best = i,
                    None => {
                        let reason = "incomparable orderBy".to_owned();
                        decision.dead_letter(&live[i].0.id, reason.clone());
                        decision.trace(&live[i].0.id, Some(index), "error", reason);
                    }
                }
            }
            let winner = live[best].0;
            for (item, _) in &live {
                if item.id != winner.id && !decision.settled.iter().any(|s| s.id == item.id) {
                    decision.settle(
                        &item.id,
                        Settlement::Superseded,
                        Some(format!("superseded by {}", winner.id)),
                    );
                    decision.trace(
                        &item.id,
                        Some(index),
                        "latest",
                        format!("lost to {}", winner.id),
                    );
                }
            }
            vec![winner]
        }
    }))
}

/// Evaluate a sequence of immutable machine locals in order.
pub fn bind(scope: &mut Scope, bindings: &[daimyo_types::machine::Binding]) -> Result<(), String> {
    let mut values = Map::new();
    for binding in bindings {
        let value = eval(&binding.value, scope, "let")?;
        if values.insert(binding.name.clone(), value).is_some() {
            return Err("duplicate local".into());
        }
        scope.add("local", Value::Object(values.clone()));
    }
    Ok(())
}

fn event_scope(
    def: &MachineDef,
    snap: &Snapshot,
    handler: &Handler,
    selected: &[&InboxItem],
) -> Scope {
    let mut scope = scope_of(def, snap);
    if handler.consume == ConsumeMode::All {
        scope.add(
            "events",
            Value::Array(selected.iter().map(|i| i.as_event()).collect()),
        );
        if let Some(first) = selected.first() {
            scope = scope.with_event(first.as_event());
        }
    } else if let Some(item) = selected.first() {
        scope = scope.with_event(item.as_event());
    }
    scope
}

/// Commits a winning handler: assignments, actions, transition.
fn fire(
    def: &MachineDef,
    decision: &mut Decision,
    handler: &Handler,
    index: usize,
    selected: &[&InboxItem],
    mut scope: Scope,
    host: &HostContext,
) -> Result<(), Refusal> {
    let mut data = decision.snapshot.data.clone();
    for (path, expr) in &handler.assign {
        let value = eval(expr, &scope, "assign")?;
        assign_path(&mut data, path, value)?;
        // Later assignments see earlier ones.
        scope.add("data", data.clone());
    }
    check_data(def, &data)?;
    decision.snapshot.data = data;
    for item in selected {
        decision.settle(&item.id, Settlement::Consumed, None);
        decision.trace(&item.id, Some(index), "won", format!("handler {index}"));
    }
    decision.handler = Some(index);
    let trigger = selected.first().copied();
    // Actions run in the state the machine is in after the transition: its
    // operation, capabilities and entry context apply to a turn they start.
    if let Some(to) = &handler.to {
        transition(def, decision, to, host, trigger)?;
        if decision.snapshot.failure.is_some() {
            return Ok(());
        }
    }
    let after = decision.snapshot.state.clone();
    run_actions(
        def,
        decision,
        &handler.actions,
        scope,
        host,
        trigger,
        &after,
        &format!("on[{index}].actions"),
    )?;
    Ok(())
}

/// Moves to `to`, honoring the transition budget and `onLimit`.
fn transition(
    def: &MachineDef,
    decision: &mut Decision,
    to: &str,
    host: &HostContext,
    trigger: Option<&InboxItem>,
) -> Result<(), Refusal> {
    let from = decision.snapshot.state.clone();
    let target_def = def
        .states
        .get(to)
        .ok_or_else(|| format!("unknown target state `{to}`"))?;
    let target = if !target_def.terminal
        && decision.snapshot.transitions >= u64::from(def.max_transitions)
    {
        match &def.on_limit {
            Some(limit) if *limit != from => limit.clone(),
            _ => {
                decision.snapshot.completed = true;
                decision.snapshot.failure = Some("max_transitions".into());
                decision.effects.push(Effect::ExitState {
                    state: from,
                    visit: decision.snapshot.visit,
                });
                decision.effects.push(Effect::Failed {
                    reason: "max_transitions".into(),
                });
                return Ok(());
            }
        }
    } else {
        to.to_owned()
    };
    decision.effects.push(Effect::ExitState {
        state: from.clone(),
        visit: decision.snapshot.visit,
    });
    decision.snapshot.transitions += 1;
    decision.transition = Some((from, target.clone()));
    let state = def
        .states
        .get(&target)
        .ok_or_else(|| format!("unknown target state `{target}`"))?;
    enter(def, &target, state, decision, host, trigger)
}

fn enter(
    def: &MachineDef,
    name: &str,
    state: &StateDef,
    decision: &mut Decision,
    host: &HostContext,
    trigger: Option<&InboxItem>,
) -> Result<(), Refusal> {
    decision.snapshot.state = name.to_owned();
    decision.snapshot.visit += 1;
    // Turnless visits can strengthen the next turn's policy but never relax it.
    use ContextPolicy::{Carry, Compact, Isolated};
    decision.snapshot.pending_context = match (
        decision.snapshot.pending_context.unwrap_or_default(),
        state.context,
    ) {
        (Isolated, _) | (_, Isolated) => Some(Isolated),
        (Compact, _) | (_, Compact) => Some(Compact),
        (Carry, Carry) => None,
    };
    let capabilities = state_capabilities(def, state, host)?;
    decision.effects.push(Effect::EnterState {
        state: name.to_owned(),
        visit: decision.snapshot.visit,
        capabilities,
        timeout_at: state
            .timeout
            .as_ref()
            .map(|t| host.now + chrono::TimeDelta::seconds(t.after.as_secs() as i64)),
    });
    let mut scope = scope_of(def, &decision.snapshot);
    if let Some(item) = trigger {
        scope = scope.with_event(item.as_event());
    }
    run_actions(
        def,
        decision,
        &state.enter,
        scope,
        host,
        trigger,
        name,
        &format!("states.{name}.enter"),
    )?;
    if state.terminal {
        decision.snapshot.completed = true;
        decision.effects.push(Effect::Completed {
            state: name.to_owned(),
        });
    }
    Ok(())
}

fn arrival(state: &StateDef, in_flight: bool, trigger: Option<&InboxItem>) -> Arrival {
    if !in_flight {
        return Arrival::Queue;
    }
    if let Some(item) = trigger {
        if state
            .busy
            .interrupt_from
            .iter()
            .any(|m| sender_matches(m, item))
        {
            return Arrival::Interrupt;
        }
        if state
            .busy
            .steer_from
            .iter()
            .any(|m| sender_matches(m, item))
        {
            return Arrival::Steer;
        }
    }
    match state.busy.mode {
        BusyMode::Queue => Arrival::Queue,
        BusyMode::Steer => Arrival::Steer,
        BusyMode::Interrupt => Arrival::Interrupt,
    }
}

fn run_turn(
    def: &MachineDef,
    decision: &mut Decision,
    action: &daimyo_types::machine::RunTurnAction,
    scope: &Scope,
    host: &HostContext,
    trigger: Option<&InboxItem>,
    state_name: &str,
) -> Result<Effect, Refusal> {
    let state = def
        .states
        .get(state_name)
        .ok_or_else(|| format!("unknown state `{state_name}`"))?;
    let capabilities = state_capabilities(def, state, host)?;
    let operation = if let Some(select) = &action.select {
        if action.operation.is_some() || !select.valid_choices() {
            return Err("invalid runTurn.select choices".into());
        }
        let choice = eval(&select.expr, scope, "runTurn.select")?;
        let op = choice
            .as_str()
            .and_then(|v| select.allowed.iter().find(|candidate| *candidate == v))
            .ok_or("runTurn.select expected a declared operation")?;
        Some(op.clone())
    } else {
        action.operation.clone().or_else(|| state.operation.clone())
    };
    if let Some(op) = &operation
        && !caps::allows(&capabilities.operations, op)
    {
        return Err(Refusal::new(
            Cause::CapabilityRefused,
            format!("operation `{op}` is not allowed in state `{state_name}`"),
        ));
    }
    let input = match &action.input {
        Some(expr) => eval(expr, scope, "runTurn.input")?,
        None => trigger.map(|t| t.payload.clone()).unwrap_or(Value::Null),
    };
    let item = match &action.item {
        None => None,
        Some(source) => match eval(source, scope, "runTurn.item")? {
            Value::String(id) => (!id.is_empty()).then_some(id),
            _ => return Err("runTurn.item expected a string".into()),
        },
    };
    let require_sandbox_pod_uid = match &action.require_sandbox {
        None => None,
        Some(guard) => match eval(&guard.pod_uid, scope, "runTurn.requireSandbox.podUid")? {
            Value::String(uid) if !uid.trim().is_empty() => Some(uid),
            _ => return Err("runTurn.requireSandbox.podUid expected a non-empty string".into()),
        },
    };
    let mut arrival = arrival(state, decision.snapshot.turn_in_flight, trigger);
    // Steering would silently execute the input under the running operation or
    // inside a different sandbox pod.
    if (item.is_some()
        || action.select.is_some()
        || action.retry.is_some()
        || require_sandbox_pod_uid.is_some())
        && arrival == Arrival::Steer
    {
        arrival = Arrival::Queue;
    }
    let context = decision.snapshot.pending_context.take().unwrap_or_default();
    decision.snapshot.turn_in_flight = true;
    if action.retry.as_ref().is_some_and(|p| !p.valid()) {
        return Err("invalid runTurn.retry".into());
    }
    Ok(Effect::RunTurn {
        item,
        retry: action.retry.clone(),
        operation,
        input,
        model: state.model.clone(),
        reasoning_effort: state.reasoning_effort.clone(),
        arrival,
        context,
        capabilities,
        require_sandbox_pod_uid,
    })
}

#[allow(clippy::too_many_arguments)]
fn run_actions(
    def: &MachineDef,
    decision: &mut Decision,
    actions: &[Action],
    mut scope: Scope,
    host: &HostContext,
    trigger: Option<&InboxItem>,
    state: &str,
    path: &str,
) -> Result<(), Refusal> {
    use crate::groups::{Step, expand};
    let mut stack = Vec::new();
    for (site, step) in expand(def, actions, path)? {
        match step {
            Step::Push(call) => {
                let mut args = Map::new();
                for (name, expr) in &call.args {
                    args.insert(
                        name.clone(),
                        eval(expr, &scope, &format!("{site}.args.{name}"))?,
                    );
                }
                stack.push(scope.clone());
                scope.add("local", Value::Object(args));
            }
            Step::Pop => scope = stack.pop().expect("balanced group plan"),
            Step::Action(action) => {
                let effect =
                    resolve(def, decision, action, &scope, host, trigger, state).map_err(|e| {
                        if stack.is_empty() {
                            e
                        } else {
                            Refusal::new(e.cause.clone(), format!("{site}: {e}"))
                        }
                    })?;
                if let Some(effect) = effect {
                    decision.effects.push(effect)
                }
            }
        }
    }
    Ok(())
}

fn resolve(
    def: &MachineDef,
    decision: &mut Decision,
    action: &Action,
    scope: &Scope,
    host: &HostContext,
    trigger: Option<&InboxItem>,
    state_name: &str,
) -> Result<Option<Effect>, Refusal> {
    let opt = |expr: &Option<String>, role: &str| -> Result<Value, String> {
        expr.as_ref()
            .map(|e| eval(e, scope, role))
            .transpose()
            .map(|v| v.unwrap_or(Value::Null))
    };
    let hop = trigger.map(|t| t.hop.saturating_add(1)).unwrap_or(1);
    let completion = completion(action, scope, trigger, hop)?;
    Ok(Some(match action {
        Action::Use(_) => unreachable!("groups expanded before evaluation"),
        Action::RunTurn(a) => run_turn(def, decision, a, scope, host, trigger, state_name)?,
        Action::Steer(a) => Effect::Steer {
            input: eval(&a.input, scope, "steer.input")?,
        },
        Action::Interrupt(a) => Effect::Interrupt {
            input: eval(&a.input, scope, "interrupt.input")?,
        },
        Action::Signal(a) => {
            let to = text(a.to.as_deref().unwrap_or("self"), scope, "signal.to")?;
            let state = def.states.get(state_name).ok_or("unknown state")?;
            let capabilities = state_capabilities(def, state, host)?;
            if to != "self" && !caps::allows(&capabilities.message_targets, &to) {
                return Err(Refusal::new(
                    Cause::CapabilityRefused,
                    format!("message target `{to}` is not allowed in state `{state_name}`"),
                ));
            }
            Effect::Signal {
                to,
                name: text(&a.name, scope, "signal.name")?,
                input: opt(&a.input, "signal.input")?,
                hop,
            }
        }
        Action::Emit(a) => Effect::Emit {
            name: text(&a.name, scope, "emit.name")?,
            input: opt(&a.input, "emit.input")?,
        },
        Action::Alarm(a) => {
            let at = match (&a.after, &a.at) {
                (Some(after), _) => host.now + chrono::TimeDelta::seconds(after.as_secs() as i64),
                (None, Some(expr)) => match eval(expr, scope, "alarm.at")? {
                    Value::String(s) => s
                        .parse::<DateTime<Utc>>()
                        .map_err(|e| format!("alarm.at: {e}"))?,
                    other => return Err(format!("alarm.at evaluated to {other}").into()),
                },
                (None, None) => return Err("alarm needs `after` or `at`".into()),
            };
            Effect::Alarm {
                name: text(&a.name, scope, "alarm.name")?,
                at,
            }
        }
        Action::CancelAlarm(a) => Effect::CancelAlarm {
            name: text(&a.name, scope, "alarm.name")?,
        },
        Action::CancelBoard(a) => Effect::CancelBoard {
            completion,
            item: eval(&a.item, scope, "cancelBoard.item")?
                .as_str()
                .ok_or("cancelBoard.item must be a string")?
                .to_owned(),
            reason: text(
                a.reason.as_deref().unwrap_or("canceled by swarm machine"),
                scope,
                "cancelBoard.reason",
            )?,
            mode: a.mode,
        },
        Action::SettleBoard(a) => {
            if !["done", "failed", "accepted"].contains(&a.outcome.as_str()) {
                return Err(format!(
                    "settleBoard outcome `{}` is not done, failed or accepted",
                    a.outcome
                )
                .into());
            }
            Effect::SettleBoard {
                completion,
                item: match eval(&a.item, scope, "settleBoard.item")? {
                    Value::String(s) => s,
                    other => other.to_string(),
                },
                outcome: a.outcome.clone(),
                result: opt(&a.result, "settleBoard.result")?,
            }
        }
        Action::RequestBoard(a) => {
            let assignee = a
                .assignee
                .as_ref()
                .map(|s| text(s, scope, "requestBoard.assignee"))
                .transpose()?;
            Effect::RequestBoard {
                completion,
                title: text(&a.title, scope, "requestBoard.title")?,
                input: opt(&a.input, "requestBoard.input")?,
                blocked_by: match opt(&a.blocked_by, "requestBoard.blockedBy")? {
                    Value::Null => Vec::new(),
                    Value::Array(ids) => ids
                        .into_iter()
                        .map(|id| match id {
                            Value::String(id) => Ok(id),
                            other => {
                                Err(format!("requestBoard.blockedBy holds {other}, not an id"))
                            }
                        })
                        .collect::<Result<_, _>>()?,
                    other => {
                        return Err(format!("requestBoard.blockedBy evaluated to {other}").into());
                    }
                },
                result_schema: def
                    .workflow_result(assignee.as_deref())
                    .or_else(|| a.result_schema.as_ref().map(|s| s.0.clone())),
                assignee,
                bind: a.bind.clone(),
            }
        }
        Action::Call(a) => call(def, a, scope, host, state_name)?,
        Action::PrepareSandbox(a) => prepare_sandbox(a, scope)?,
        Action::RequestApproval(a) => request_approval(a, scope, host, completion)?,
        Action::WithdrawApproval(a) => Effect::WithdrawApproval {
            key: approval_key(&a.key, scope, "withdrawApproval.key")?,
            completion,
        },
        Action::RequestBoardMany(a) => Effect::RequestBoardMany {
            completion,
            items: fanout_items(
                eval(&a.items, scope, "requestBoardMany.items")?,
                a.group.as_deref(),
            )?
            .into_iter()
            .map(|mut item| {
                item.result_schema = if def.workflow_member_outputs.is_empty() {
                    None
                } else {
                    def.workflow_result(item.assignee.as_deref())
                };
                item
            })
            .collect(),
            result_schema: def
                .workflow_result(None)
                .or_else(|| a.result_schema.as_ref().map(|s| s.0.clone())),
            bind: a.bind.clone(),
        },
        Action::AcquireLease(a) => {
            let mode = a.mode.clone().unwrap_or_else(|| "exclusive".into());
            if !["exclusive", "shared", "capacity"].contains(&mode.as_str()) {
                return Err(
                    format!("lease mode `{mode}` is not exclusive, shared or capacity").into(),
                );
            }
            Effect::AcquireLease {
                name: a.name.clone(),
                resource: text(&a.resource, scope, "lease.resource")?,
                mode,
                capacity: a.capacity,
                scope: a.scope.clone().unwrap_or_else(|| "project".into()),
                release_on: a.release_on.clone().unwrap_or_else(|| "state".into()),
                ttl_secs: a.ttl.as_ref().map(|t| t.as_secs()),
            }
        }
        Action::ReleaseLease(a) => Effect::ReleaseLease {
            name: text(&a.name, scope, "lease.name")?,
        },
        Action::Recruit(a) => Effect::Recruit {
            completion,
            role: a.role.clone(),
            alias: a
                .alias
                .as_ref()
                .map(|s| text(s, scope, "recruit.alias"))
                .transpose()?,
        },
        Action::Retire(a) => Effect::Retire {
            completion,
            name: text(&a.name, scope, "retire.name")?,
        },
        Action::StoreWrite(a) => {
            let op = a.op.clone().unwrap_or_else(|| "put".into());
            let value = match op.as_str() {
                "delete" => Value::Null,
                "put" | "patch" => eval(&a.value, scope, "storeWrite.value")?,
                "inc" | "dec" => {
                    let field = a
                        .field
                        .clone()
                        .ok_or_else(|| format!("storeWrite {op} needs field"))?;
                    let by = match &a.by {
                        Some(by) => eval(by, scope, "storeWrite.by")?
                            .as_i64()
                            .filter(|n| *n >= 0)
                            .ok_or("storeWrite.by is not a non-negative integer")?,
                        None => 1,
                    };
                    serde_json::json!({"field": field, "by": by, "min": a.min, "max": a.max})
                }
                _ => {
                    return Err(format!(
                        "storeWrite op `{op}` is not put, patch, delete, inc or dec"
                    )
                    .into());
                }
            };
            Effect::StoreWrite {
                store: a.store.clone(),
                collection: a.collection.clone(),
                key: match eval(&a.key, scope, "storeWrite.key")? {
                    Value::String(s) => s,
                    other => other.to_string(),
                },
                value,
                op,
                fence: a.fence.clone(),
            }
        }
    }))
}

/// Evaluates until the machine stops making progress (bounded), feeding each
/// decision's snapshot into the next. Items settled by an earlier decision
/// are not offered again. Returns every decision, in order.
pub fn settle(
    def: &MachineDef,
    snap: &Snapshot,
    pending: &[InboxItem],
    host: &HostContext,
    max_steps: usize,
) -> Result<Vec<Decision>, String> {
    let mut snap = snap.clone();
    let mut remaining: Vec<InboxItem> = pending.to_vec();
    let mut out = vec![];
    for _ in 0..max_steps {
        let decision = evaluate(def, &snap, &remaining, host)?;
        if !decision.progressed() {
            break;
        }
        remaining.retain(|i| !decision.settled.iter().any(|s| s.id == i.id));
        snap = decision.snapshot.clone();
        let fault = def.supervised()
            && decision
                .settled
                .iter()
                .any(|s| s.status == Settlement::DeadLetter);
        out.push(decision);
        if fault {
            break;
        }
        if snap.completed && remaining.is_empty() {
            break;
        }
    }
    Ok(out)
}

/// One item of a `requestBoardMany` fan-out, as evaluated.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct FanoutItem {
    /// Set by the kernel after resolving the member, never by a CEL item.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result_schema: Option<Value>,
    /// Key, unique in the swarm.
    pub key: String,
    /// Title.
    pub title: String,
    /// Member alias or `role:<name>`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignee: Option<String>,
    /// Input.
    #[serde(default)]
    pub input: Value,
    /// Keys (in the batch or existing) or item ids it waits on.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub blocked_by: Vec<String>,
    /// Group.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub group: Option<String>,
}

/// Reads a fan-out list and plans it (INV-BOARD-10): every element is an
/// object with a string `key` and `title`; the batch is within the cap,
/// keys and groups are well-formed and unique, and in-batch dependencies
/// form no cycle. The items come back in creation order.
fn fanout_items(list: Value, group: Option<&str>) -> Result<Vec<FanoutItem>, String> {
    use daimyo_kernel::fanout;
    let Value::Array(list) = list else {
        return Err(format!(
            "requestBoardMany.items evaluated to {list}, not a list"
        ));
    };
    let mut items = Vec::with_capacity(list.len());
    for (i, v) in list.into_iter().enumerate() {
        let mut item: FanoutItem =
            serde_json::from_value(v).map_err(|e| format!("requestBoardMany.items[{i}]: {e}"))?;
        if item.group.is_none() {
            item.group = group.map(str::to_owned);
        }
        if let Some(g) = &item.group
            && !fanout::valid_key(g)
        {
            return Err(format!(
                "requestBoardMany.items[{i}].group {g:?} is malformed"
            ));
        }
        if item.blocked_by.len() > 32 {
            return Err(format!(
                "requestBoardMany.items[{i}] waits on more than 32 items"
            ));
        }
        items.push(item);
    }
    let specs: Vec<fanout::Spec> = items
        .iter()
        .map(|i| fanout::Spec {
            key: i.key.clone(),
            blocked_by: i.blocked_by.clone(),
        })
        .collect();
    let order =
        fanout::plan(&specs, fanout::MAX_FANOUT).map_err(|e| format!("requestBoardMany: {e}"))?;
    let mut slots: Vec<Option<FanoutItem>> = items.into_iter().map(Some).collect();
    Ok(order.into_iter().filter_map(|i| slots[i].take()).collect())
}

/// Default per-attempt timeout of a `call`, seconds.
pub const CALL_TIMEOUT_SECS: u64 = 30;
/// Longest per-attempt timeout of a `call`, seconds.
pub const MAX_CALL_TIMEOUT_SECS: u64 = 300;
/// Longest timeout of a `prepareSandbox` action, seconds (matches shell max).
pub const MAX_PREPARE_TIMEOUT_SECS: u64 = 4 * 3600;
/// Default retries of a `call`.
pub const CALL_RETRIES: u32 = 2;
/// Most retries of a `call`.
pub const MAX_CALL_RETRIES: u32 = 5;

/// Validates a relative checkout directory inside the sandbox working directory.
fn valid_relative_checkout_path(path: &str) -> bool {
    if path.is_empty()
        || path.starts_with('/')
        || path.contains('\\')
        || path.chars().any(char::is_control)
    {
        return false;
    }
    let mut saw_normal = false;
    for part in path.split('/') {
        if part.is_empty() || part == "." {
            continue;
        }
        if part == ".." {
            return false;
        }
        saw_normal = true;
    }
    saw_normal
}

/// Validates a git repository path such as `org/app`.
fn valid_repo_path(repo: &str) -> bool {
    if repo.is_empty()
        || repo.starts_with('/')
        || repo.ends_with('/')
        || repo.contains("://")
        || repo.contains('\\')
        || repo.contains('?')
        || repo.contains('#')
        || repo.chars().any(|c| c.is_control() || c.is_whitespace())
    {
        return false;
    }
    let parts: Vec<&str> = repo.split('/').collect();
    parts.len() >= 2
        && parts
            .iter()
            .all(|part| !part.is_empty() && *part != "." && *part != "..")
}

/// Resolves a `prepareSandbox` action into a concrete outbox effect.
fn prepare_sandbox(
    action: &daimyo_types::machine::PrepareSandboxAction,
    scope: &Scope,
) -> Result<Effect, Refusal> {
    if action.name.trim().is_empty() {
        return Err("prepareSandbox.name must not be empty".into());
    }
    let timeout_secs = action.timeout.as_secs();
    if timeout_secs == 0 || timeout_secs > MAX_PREPARE_TIMEOUT_SECS {
        return Err(format!(
            "prepareSandbox.timeout must be between 1s and {MAX_PREPARE_TIMEOUT_SECS}s"
        )
        .into());
    }
    let path = match eval(&action.checkout.path, scope, "prepareSandbox.checkout.path")? {
        Value::String(path) if valid_relative_checkout_path(&path) => path,
        _ => {
            return Err(
                "prepareSandbox.checkout.path expected a relative directory without `..`".into(),
            );
        }
    };
    let repo = match eval(&action.checkout.repo, scope, "prepareSandbox.checkout.repo")? {
        Value::String(repo) if valid_repo_path(&repo) => repo,
        _ => {
            return Err(
                "prepareSandbox.checkout.repo expected a git repo path like org/app".into(),
            );
        }
    };
    let commit = match eval(
        &action.checkout.commit,
        scope,
        "prepareSandbox.checkout.commit",
    )? {
        Value::String(commit)
            if commit.len() == 40 && commit.bytes().all(|b| b.is_ascii_hexdigit()) =>
        {
            commit.to_ascii_lowercase()
        }
        _ => {
            return Err(
                "prepareSandbox.checkout.commit expected a 40-character hex commit SHA".into(),
            );
        }
    };
    let commands = match &action.commands {
        None => Vec::new(),
        Some(expr) => match eval(expr, scope, "prepareSandbox.commands")? {
            Value::Array(items) => {
                let mut out = Vec::with_capacity(items.len());
                for (i, item) in items.into_iter().enumerate() {
                    match item {
                        Value::String(cmd) => out.push(cmd),
                        _ => {
                            return Err(
                                format!("prepareSandbox.commands[{i}] expected a string").into()
                            );
                        }
                    }
                }
                out
            }
            _ => return Err("prepareSandbox.commands expected a list of strings".into()),
        },
    };
    Ok(Effect::PrepareSandbox {
        name: action.name.clone(),
        timeout_secs,
        path,
        repo,
        commit,
        commands,
    })
}

/// Resolves a `call` (INV-CALL-1): its grant (and MCP tool) within the
/// state's capabilities, every expression evaluated now, so the effect is
/// the whole request and the host only carries it out.
/// Rebuild only the read schedules of a recovered visit. No entry mutation,
/// turn or approval is reissued. The normal call resolver still checks caps.
pub fn recovery_probes(
    def: &MachineDef,
    snap: &Snapshot,
    host: &HostContext,
) -> Result<Vec<Effect>, String> {
    let scope = scope_of(def, snap);
    let mut probes = Vec::new();
    for action in &def.states[&snap.state].enter {
        if let Action::Call(a) = action
            && a.every.is_some()
        {
            let http_read = a.tool.is_none()
                && matches!(
                    a.method
                        .as_deref()
                        .unwrap_or("GET")
                        .to_ascii_uppercase()
                        .as_str(),
                    "GET" | "HEAD" | "OPTIONS"
                );
            let mcp_read = a.tool.is_some() && a.read_only && a.mutation.is_none();
            if a.mutation.is_some() || (!http_read && !mcp_read) {
                return Err(
                    "recovery probes must be HTTP reads or explicitly readOnly MCP calls".into(),
                );
            }
            probes.push(call(def, a, &scope, host, &snap.state)?);
        }
    }
    Ok(probes)
}

fn call(
    def: &MachineDef,
    a: &daimyo_types::machine::CallAction,
    scope: &Scope,
    host: &HostContext,
    state_name: &str,
) -> Result<Effect, Refusal> {
    let state = def
        .states
        .get(state_name)
        .ok_or_else(|| format!("unknown state `{state_name}`"))?;
    let capabilities = state_capabilities(def, state, host)?;
    if !caps::allows(&capabilities.grants, &a.grant) {
        return Err(Refusal::new(
            Cause::grant(&a.grant),
            format!("grant `{}` is not allowed in state `{state_name}`", a.grant),
        ));
    }
    if let Some(tool) = &a.tool
        && !caps::allows(&capabilities.tools, &format!("{}.{tool}", a.grant))
    {
        return Err(Refusal::new(
            Cause::CapabilityRefused,
            format!(
                "tool `{}.{tool}` is not allowed in state `{state_name}`",
                a.grant
            ),
        ));
    }
    let opt = |expr: &Option<String>, role: &str| -> Result<Option<Value>, String> {
        expr.as_ref().map(|e| eval(e, scope, role)).transpose()
    };
    let path = match opt(&a.path, "call.path")? {
        None => None,
        Some(Value::String(p)) => Some(p),
        Some(other) => return Err(format!("call.path evaluated to {other}, not a string").into()),
    };
    let mut headers = serde_json::Map::new();
    for (name, expr) in &a.headers {
        let value = match eval(expr, scope, "call.headers")? {
            Value::String(v) => v,
            other => other.to_string(),
        };
        headers.insert(name.clone(), Value::String(value));
    }
    let arguments = opt(&a.arguments, "call.arguments")?;
    if arguments.as_ref().is_some_and(|v| !v.is_object()) {
        return Err("call.arguments must evaluate to an object".into());
    }
    let mut request = serde_json::json!({"grant": a.grant});
    let fields = [
        ("method", a.method.clone().map(Value::String)),
        ("path", path.map(Value::String)),
        (
            "headers",
            (!headers.is_empty()).then_some(Value::Object(headers)),
        ),
        ("body", opt(&a.body, "call.body")?),
        ("tool", a.tool.clone().map(Value::String)),
        ("arguments", arguments),
    ];
    for (key, value) in fields {
        if let Some(value) = value {
            request[key] = value;
        }
    }
    let mutation = if let Some(m) = &a.mutation {
        let resource = eval(&m.resource, scope, "mutation.resource")?;
        if !resource.as_str().is_some_and(|r| {
            !r.is_empty() && r.len() <= 512 && r == r.trim() && !r.contains(char::is_control)
        }) {
            return Err("invalid mutation resource".into());
        }
        let inputs = eval(&m.inputs, scope, "mutation.inputs")?;
        if inputs.is_null() {
            return Err("missing mutation inputs".into());
        }
        use daimyo_types::machine::OperationGeneration;
        let generation = match &m.generation {
            OperationGeneration::Number(n) => json!(n),
            OperationGeneration::Expression(source) => eval(source, scope, "mutation.generation")?,
        };
        if !generation.is_u64()
            && !generation
                .as_str()
                .is_some_and(|v| !v.trim().is_empty() && v.len() <= 256)
        {
            return Err("mutation.generation must produce a nonnegative integer or a nonempty string of at most 256 bytes".into());
        }
        Some(
            json!({"kind":m.kind,"resource":resource,"operation":m.operation,"inputs":inputs,"generation":generation}),
        )
    } else {
        None
    };
    Ok(Effect::Call {
        mutation,
        every: a.every.as_ref().map(|r| {
            if r.fixed {
                json!({"after": r.after.as_secs(), "cap": r.cap.as_secs(), "fixed": true})
            } else {
                json!({"after": r.after.as_secs(), "cap": r.cap.as_secs()})
            }
        }),
        fence: a.fence.clone(),
        name: a.name.clone().unwrap_or_else(|| a.grant.clone()),
        read_only: a.tool.is_some() && a.read_only && a.mutation.is_none(),
        request,
        timeout_secs: a
            .timeout
            .map_or(CALL_TIMEOUT_SECS, |t| t.as_secs())
            .clamp(1, MAX_CALL_TIMEOUT_SECS),
        idempotent: a.mutation.as_ref().map_or(a.idempotent, |m| {
            m.kind != daimyo_types::machine::MutationKind::Once
        }),
        attempts: 1 + a.retries.unwrap_or(CALL_RETRIES).min(MAX_CALL_RETRIES),
        capabilities,
    })
}

fn approval_key(raw: &str, scope: &Scope, field: &str) -> Result<String, String> {
    let key = text(raw, scope, field)?;
    if !daimyo_kernel::approval::valid_key(&key) {
        return Err(format!(
            "{field} {key:?} must be 1-128 of A-Z a-z 0-9 _ . : -"
        ));
    }
    Ok(key)
}

/// Resolves a `requestApproval` (INV-APPROVAL-1): the key, title and
/// message evaluated now and checked, the decisions defaulted, the
/// deadline fixed. Assignees stay literal (validated at admission), so no
/// event can name its own approver.
fn request_approval(
    a: &daimyo_types::machine::RequestApprovalAction,
    scope: &Scope,
    host: &HostContext,
    completion: Option<Completion>,
) -> Result<Effect, String> {
    use daimyo_kernel::approval;
    let key = approval_key(&a.key, scope, "requestApproval.key")?;
    let title = text(&a.title, scope, "requestApproval.title")?;
    if title.trim().is_empty() {
        return Err("requestApproval.title is empty".into());
    }
    let message = match &a.message {
        None => None,
        Some(expr) => match eval(expr, scope, "requestApproval.message")? {
            Value::Null => None,
            Value::String(s) => Some(s),
            other => Some(other.to_string()),
        },
    };
    let decisions: Vec<String> = if a.decisions.is_empty() {
        approval::DEFAULT_DECISIONS
            .iter()
            .map(|d| (*d).to_owned())
            .collect()
    } else {
        a.decisions.clone()
    };
    let refs: Vec<&str> = decisions.iter().map(String::as_str).collect();
    if !approval::valid_decisions(&refs) {
        return Err("requestApproval.decisions must be 1-16 distinct names".into());
    }
    if let Some(bad) = a.assignees.iter().find(|x| !approval::valid_assignee(x)) {
        return Err(format!(
            "requestApproval.assignees: {bad:?} is not user:<id> or group:<id>"
        ));
    }
    let expires_at = a.timeout.map(|t| {
        host.now
            + chrono::TimeDelta::seconds(t.as_secs().clamp(1, approval::MAX_TIMEOUT_SECS) as i64)
    });
    Ok(Effect::RequestApproval {
        completion,
        key,
        title,
        message,
        decisions,
        form: a
            .form
            .as_ref()
            .map_or_else(|| json!({"type": "object"}), |f| f.0.clone()),
        assignees: a.assignees.clone(),
        expires_at,
        bind: a.bind.clone(),
    })
}
