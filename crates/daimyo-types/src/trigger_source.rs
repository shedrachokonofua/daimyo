//! Shared source selection, heartbeat/inactivity policies, and finding shapes
//! for durable event observations across triggers, workflow waits, schedules,
//! machines, and runtime subscriptions.
//!
//! Keeping these types in `daimyo-types` lets every consumer (`Agent`
//! `TriggerSpec`, `WorkflowTrigger`, `WaitEventStep`, `ScheduleSpec`, Machine
//! `TriggerSubscription`, and runtime `EventSubscription`) validate and
//! serialize one source contract without inventing a separate Watch CRD.

use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};
use sha2::{Digest, Sha256};

use crate::crd::Duration;
use crate::events::CloudEvent;

/// Maximum number of items one observed read sample may track for diffing.
pub const DEFAULT_OBSERVED_MAX_ITEMS: u32 = 500;
/// Hard ceiling on items one observed read sample may track.
pub const MAX_OBSERVED_MAX_ITEMS: u32 = 2_000;
/// Maximum number of events one MCP poll page may request.
pub const MAX_MCP_EVENT_PAGE: u32 = 500;
/// Default poll interval for MCP `events/poll` fallback.
pub const DEFAULT_MCP_POLL_INTERVAL_SECS: u64 = 5;
/// Minimum allowed observed read interval in seconds.
pub const MIN_OBSERVED_EVERY_SECS: u64 = 5;
/// Maximum allowed observed read interval in seconds (1 day).
pub const MAX_OBSERVED_EVERY_SECS: u64 = 86_400;
/// Maximum length of a subscription name.
pub const MAX_SUBSCRIPTION_NAME_LEN: usize = 63;
/// Maximum number of runtime subscriptions one non-admin owner may hold per org.
pub const MAX_SUBSCRIPTIONS_PER_OWNER: i64 = 64;

/// A typed event or observed-state source shared by every trigger consumer.
///
/// The existing `subject: "..."` field on `TriggerSpec`, `WorkflowTrigger`,
/// `WaitEventStep`, and `TriggerSubscription` stays valid as shorthand for
/// [`TriggerSource::Nats`]; declaring both `subject` and `source` is rejected.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "camelCase", deny_unknown_fields)]
pub enum TriggerSource {
    /// Existing NATS CloudEvent subject pattern matching the transport subject.
    Nats {
        /// Subject pattern (`*`, `>` wildcards allowed).
        subject: String,
    },
    /// Internal Daimyo lifecycle event stream (read in-process, no Meridian hop).
    Native(NativeEventSource),
    /// External MCP server SEP-3415 event stream/poll authorized by an `McpGrant`.
    McpEvent(McpEventSource),
    /// Periodic HTTP or explicitly read-only MCP tool read diffed into change events.
    ObservedRead(ObservedReadSource),
}

impl TriggerSource {
    /// Returns the NATS subject pattern if this is [`TriggerSource::Nats`].
    pub fn nats_subject(&self) -> Option<&str> {
        match self {
            Self::Nats { subject } => Some(subject.as_str()),
            _ => None,
        }
    }

    /// Stable source kind tag (`nats`, `native`, `mcpEvent`, `observedRead`).
    pub fn kind_name(&self) -> &'static str {
        match self {
            Self::Nats { .. } => "nats",
            Self::Native(_) => "native",
            Self::McpEvent(_) => "mcpEvent",
            Self::ObservedRead(_) => "observedRead",
        }
    }

    /// Canonical source identity string (used for deduplication and reader keys).
    pub fn identity_key(&self) -> String {
        let mut hasher = Sha256::new();
        let canonical = serde_json::to_vec(self).unwrap_or_default();
        hasher.update(canonical);
        format!(
            "{}:{}",
            self.kind_name(),
            hex::encode(&hasher.finalize()[..16])
        )
    }

    /// Collects CEL expressions embedded inside this source for validation.
    pub fn cel_expressions(&self, prefix: &str, out: &mut Vec<(String, String)>) {
        if let Self::ObservedRead(obs) = self {
            out.push((format!("{prefix}.identity"), obs.identity.clone()));
            if let Some(proj) = &obs.project {
                out.push((format!("{prefix}.project"), proj.clone()));
            }
        }
    }
}

impl schemars::JsonSchema for TriggerSource {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("TriggerSource")
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "object",
            "description": "Typed event source (`nats`, `native`, `mcpEvent`, or `observedRead`). Validated by the controller on admission.",
            "x-kubernetes-preserve-unknown-fields": true,
        })
    }
}

/// Catalog event names served internally by Daimyo's native event reader and
/// externally by `io.modelcontextprotocol/events`.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize, schemars::JsonSchema)]
pub enum NativeEventKind {
    /// `task.events` (requires `taskId`).
    #[serde(rename = "task.events")]
    TaskEvents,
    /// `session.events` (requires `sessionId`).
    #[serde(rename = "session.events")]
    SessionEvents,
    /// `workflow.events` (requires `workflowRunId`).
    #[serde(rename = "workflow.events")]
    WorkflowEvents,
    /// `approval.events` (requires `org`, optional `assignee`).
    #[serde(rename = "approval.events")]
    ApprovalEvents,
    /// `machine.events` (requires `sessionId` or `swarmId`).
    #[serde(rename = "machine.events")]
    MachineEvents,
}

impl NativeEventKind {
    /// The catalog wire name (`task.events`, etc.).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::TaskEvents => "task.events",
            Self::SessionEvents => "session.events",
            Self::WorkflowEvents => "workflow.events",
            Self::ApprovalEvents => "approval.events",
            Self::MachineEvents => "machine.events",
        }
    }

    /// Cursor kind tag used inside opaque native cursors.
    pub fn cursor_kind(self) -> &'static str {
        match self {
            Self::TaskEvents => "task",
            Self::SessionEvents => "session",
            Self::WorkflowEvents => "workflow",
            Self::ApprovalEvents => "approval",
            Self::MachineEvents => "machine",
        }
    }
}

/// Native Daimyo lifecycle event source selector.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct NativeEventSource {
    /// Named Daimyo event stream.
    pub event: NativeEventKind,
    /// Target task ULID for `task.events`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    /// Target session ULID for `session.events` or `machine.events`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub session_id: Option<String>,
    /// Target workflow run id for `workflow.events`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub workflow_run_id: Option<String>,
    /// Target swarm ULID for `machine.events`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub swarm_id: Option<String>,
    /// Organization name for `approval.events`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub org: Option<String>,
    /// Optional assignee filter (`"me"`, `"user:<sub>"`, or group id) for `approval.events`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assignee: Option<String>,
    /// Optional emitted event name filter for `machine.events`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    /// Optional finding key filter for `machine.events`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finding_key: Option<String>,
}

/// Delivery mode for consuming an external MCP server's SEP-3415 events.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "camelCase")]
pub enum McpEventMode {
    /// Prefer resumable `events/stream`, falling back to `events/poll`.
    #[default]
    Auto,
    /// Require resumable `events/stream`.
    Stream,
    /// Always use stateless `events/poll`.
    Poll,
}

/// External MCP SEP-3415 event source selector.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct McpEventSource {
    /// Declared `mcp` grant name whose permissions authorize reading this event.
    pub grant: String,
    /// Upstream catalog event name (must be allowed by the grant's `events` list).
    pub event: String,
    /// Schema-checked arguments sent to the upstream event method.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub arguments: BTreeMap<String, Value>,
    /// Preferred delivery mode (`auto`, `stream`, or `poll`).
    #[serde(default)]
    pub mode: McpEventMode,
    /// Maximum events requested per `events/poll` page (1..=500).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_events: Option<u32>,
    /// Poll interval hint when using `events/poll`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub poll_interval: Option<Duration>,
}

/// Reader definition for observed-state polling or pre-admission checks.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(tag = "transport", rename_all = "camelCase", deny_unknown_fields)]
pub enum ObservedReader {
    /// Approved HTTP read (`GET`, `HEAD`, or `OPTIONS`) through an `http` grant.
    Http {
        /// Declared grant name (`http` for HTTP reads, `mcp` for MCP reads).
        grant: String,
        /// Read-only HTTP method (`GET` when omitted).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        method: Option<String>,
        /// Path relative to the grant's base URL.
        path: String,
        /// Optional static request headers.
        #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
        headers: BTreeMap<String, String>,
    },
    /// Explicitly read-only MCP `tools/call` through an `mcp` grant.
    Mcp {
        /// Declared grant name (`http` for HTTP reads, `mcp` for MCP reads).
        grant: String,
        /// Tool name (must have `policy: allow` and explicit `readOnly: true` on the grant).
        tool: String,
        /// Static arguments object passed to the tool.
        #[serde(default, skip_serializing_if = "Map::is_empty")]
        arguments: Map<String, Value>,
    },
}

impl schemars::JsonSchema for ObservedReader {
    fn schema_name() -> std::borrow::Cow<'static, str> {
        std::borrow::Cow::Borrowed("ObservedReader")
    }

    fn json_schema(_: &mut schemars::SchemaGenerator) -> schemars::Schema {
        schemars::json_schema!({
            "type": "object",
            "description": "Approved read-only reader (`http` GET/HEAD/OPTIONS or explicitly readOnly `mcp` tool). Validated by the controller on admission.",
            "x-kubernetes-preserve-unknown-fields": true,
        })
    }
}

/// Behavior for the first complete successful sample of an [`ObservedReadSource`].
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "camelCase")]
pub enum InitialSampleMode {
    /// Emit initial items as `opened` events on the first complete read.
    #[default]
    Snapshot,
    /// Record the first complete sample silently and emit only subsequent changes.
    Baseline,
}

/// Periodic approved read diffed into comparable change events.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ObservedReadSource {
    /// Approved read-only HTTP or MCP reader.
    pub reader: ObservedReader,
    /// Fixed cadence between samples (`5s..=1d`).
    pub every: Duration,
    /// CEL expression over `item` producing a stable identity key for diffing.
    pub identity: String,
    /// Optional CEL expression over `item` producing the comparable projected value.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub project: Option<String>,
    /// Whether the first complete sample emits items or seeds a silent baseline.
    #[serde(default)]
    pub initial: InitialSampleMode,
    /// Per-read timeout (capped at 5m).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<Duration>,
    /// Maximum items allowed in a complete sample before marking degraded.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_items: Option<u32>,
}

/// Policy when a scheduled check or heartbeat deadline was missed during downtime.
#[derive(
    Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema,
)]
#[serde(rename_all = "camelCase")]
pub enum MissedDeadlinePolicy {
    /// Reconcile once after downtime without replaying every skipped tick.
    #[default]
    ReconcileOnce,
    /// Preserve the explicit missed deadline and record a missed-deadline notice.
    ReportMissed,
}

/// Active window in an IANA timezone restricting when checks or escalations run.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ActiveHours {
    /// IANA timezone (e.g. `America/New_York`, `UTC`).
    pub timezone: String,
    /// ISO weekday numbers (`1` = Monday .. `7` = Sunday); empty means every day.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub days: Vec<u8>,
    /// Window start time `HH:MM` (inclusive).
    pub start: String,
    /// Window end time `HH:MM` (exclusive).
    pub end: String,
}

impl ActiveHours {
    /// Parses `(start_minutes, end_minutes)` after validating `HH:MM` format.
    pub fn bounds_minutes(&self) -> Result<(u32, u32), String> {
        Ok((parse_hh_mm(&self.start)?, parse_hh_mm(&self.end)?))
    }
}

fn parse_hh_mm(value: &str) -> Result<u32, String> {
    let (h, m) = value
        .split_once(':')
        .ok_or_else(|| format!("expected HH:MM time, got {value:?}"))?;
    let hour: u32 = h
        .parse()
        .map_err(|_| format!("invalid hour in HH:MM time {value:?}"))?;
    let minute: u32 = m
        .parse()
        .map_err(|_| format!("invalid minute in HH:MM time {value:?}"))?;
    if hour > 23 || minute > 59 || h.len() != 2 || m.len() != 2 {
        return Err(format!("invalid HH:MM time {value:?}"));
    }
    Ok(hour * 60 + minute)
}

/// Read-and-predicate gate evaluated before admitting a model turn.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PreAdmissionCheck {
    /// Approved read-only HTTP or MCP reader.
    pub reader: ObservedReader,
    /// CEL predicate over `result` and `event`; `false` suppresses turn admission.
    pub predicate: String,
    /// Timeout for the read (capped at 5m).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout: Option<Duration>,
}

/// Rules defining which events count as genuine forward progress.
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProgressMatcher {
    /// Event `type` values that qualify as progress (empty allows any non-noise type).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub kinds: Vec<String>,
    /// Optional event `data.name` values that qualify as progress.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub names: Vec<String>,
    /// Optional CEL predicate over `event` deciding whether an occurrence is progress.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub filter: Option<String>,
    /// Senders whose events never count as progress (observer/monitor traffic).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub ignore_senders: Vec<String>,
    /// Event `type` values that mark work as finished/terminal (suppressing escalation).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub terminal_kinds: Vec<String>,
}

impl ProgressMatcher {
    /// Returns `true` if `event` is transport/observer noise that must never
    /// reset an inactivity deadline.
    pub fn is_noise_event(
        event: &CloudEvent,
        sender: Option<&str>,
        self_sender: Option<&str>,
    ) -> bool {
        let ty = event.r#type.as_str();
        if ty.ends_with(".keepalive")
            || ty.ends_with(".heartbeat")
            || ty.ends_with(".reconnect")
            || ty.ends_with(".retry")
            || ty == "daimyo.observation.inactivity.v1"
        {
            return true;
        }
        if let (Some(s), Some(me)) = (sender, self_sender)
            && s == me
        {
            return true;
        }
        if let Some(kind) = event.data.get("kind").and_then(Value::as_str)
            && matches!(
                kind,
                "keepalive" | "heartbeat" | "reconnect" | "retry" | "observer"
            )
        {
            return true;
        }
        false
    }

    /// Returns `true` if `event` matches a declared terminal event kind.
    pub fn is_terminal(&self, event: &CloudEvent) -> bool {
        self.terminal_kinds.iter().any(|k| k == &event.r#type)
    }

    /// Structural match against `kinds`, `names`, and `ignore_senders` (CEL
    /// `filter` is evaluated by the caller when present).
    pub fn matches_shape(
        &self,
        event: &CloudEvent,
        sender: Option<&str>,
        self_sender: Option<&str>,
    ) -> bool {
        if Self::is_noise_event(event, sender, self_sender) {
            return false;
        }
        if let Some(s) = sender
            && self.ignore_senders.iter().any(|ignored| ignored == s)
        {
            return false;
        }
        if !self.kinds.is_empty() && !self.kinds.iter().any(|k| k == &event.r#type) {
            return false;
        }
        if !self.names.is_empty() {
            let name = event
                .data
                .get("name")
                .and_then(Value::as_str)
                .or_else(|| event.data.get("eventType").and_then(Value::as_str));
            if !name.is_some_and(|n| self.names.iter().any(|want| want == n)) {
                return false;
            }
        }
        true
    }
}

/// Progress-driven inactivity escalation policy.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct InactivityPolicy {
    /// Quiet period after the last qualifying progress before checking/escalating.
    pub threshold: Duration,
    /// Events that count as forward progress (and terminal completion).
    #[serde(default)]
    pub progress: ProgressMatcher,
    /// Optional read-and-predicate gate run before escalating.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub recheck: Option<PreAdmissionCheck>,
    /// Optional stable incident key prefix (defaults to subscription identity).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub escalation_key: Option<String>,
}

/// Bounded heartbeat, budget, pre-admission check, and inactivity rules.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct HeartbeatPolicy {
    /// Optional active window in an IANA timezone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_hours: Option<ActiveHours>,
    /// Minimum interval between admitted deliveries/wakes.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cooldown: Option<Duration>,
    /// Absolute expiry timestamp; never silently renewed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<DateTime<Utc>>,
    /// Maximum concurrent in-flight checks for this observer.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_concurrent: Option<u32>,
    /// Lifetime budget of upstream reads/checks.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_reads: Option<u64>,
    /// Lifetime budget of escalations/turn admissions.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_escalations: Option<u64>,
    /// What to do when a check deadline was missed across downtime.
    #[serde(default)]
    pub missed_deadline: MissedDeadlinePolicy,
    /// Optional read-and-predicate gate run before admitting a model turn.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub check: Option<PreAdmissionCheck>,
    /// Optional progress-driven inactivity escalation policy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub inactivity: Option<InactivityPolicy>,
    /// Periodic full snapshot reconciliation cadence for native approval/state sources.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reconcile_every: Option<Duration>,
}

impl HeartbeatPolicy {
    /// Collects CEL expressions embedded in this policy for validation.
    pub fn cel_expressions(&self, prefix: &str, out: &mut Vec<(String, String)>) {
        if let Some(check) = &self.check {
            out.push((format!("{prefix}.check.predicate"), check.predicate.clone()));
        }
        if let Some(inactivity) = &self.inactivity {
            if let Some(filter) = &inactivity.progress.filter {
                out.push((
                    format!("{prefix}.inactivity.progress.filter"),
                    filter.clone(),
                ));
            }
            if let Some(recheck) = &inactivity.recheck {
                out.push((
                    format!("{prefix}.inactivity.recheck.predicate"),
                    recheck.predicate.clone(),
                ));
            }
        }
    }
}

/// Lifecycle state of an observation finding.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum FindingState {
    /// Newly observed active condition.
    Open,
    /// Existing active condition whose observed result changed.
    Updated,
    /// Condition is no longer active based on a complete authoritative read or event.
    Resolved,
    /// Condition was withdrawn by its owner/producer without resolving.
    Withdrawn,
}

impl FindingState {
    /// Wire name (`open`, `updated`, `resolved`, `withdrawn`).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Open => "open",
            Self::Updated => "updated",
            Self::Resolved => "resolved",
            Self::Withdrawn => "withdrawn",
        }
    }

    /// Parses a stored finding state string.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "open" => Some(Self::Open),
            "updated" => Some(Self::Updated),
            "resolved" => Some(Self::Resolved),
            "withdrawn" => Some(Self::Withdrawn),
            _ => None,
        }
    }

    /// Whether this finding state is terminal.
    pub fn is_terminal(self) -> bool {
        matches!(self, Self::Resolved | Self::Withdrawn)
    }
}

/// Typed, replayable observation finding emitted by monitors and machines.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub struct Finding {
    /// Stable key identifying the responsibility + subject.
    pub key: String,
    /// Monotonic revision, advanced only when state or payload digest changes.
    pub revision: u64,
    /// Current finding state.
    pub state: FindingState,
    /// Observation timestamp from the authoritative source occurrence.
    pub observed_at: DateTime<Utc>,
    /// Source occurrence references justifying this state.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub source_refs: Vec<Value>,
    /// Bounded typed result payload.
    pub result: Value,
    /// SHA-256 digest of the canonical result used to avoid spurious revisions.
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub payload_digest: String,
}

/// Computes a deterministic SHA-256 hex digest of a canonical JSON value.
pub fn canonical_json_digest(value: &Value) -> String {
    let mut hasher = Sha256::new();
    let canonical = canonicalize_json(value);
    hasher.update(serde_json::to_vec(&canonical).unwrap_or_default());
    hex::encode(hasher.finalize())
}

/// Sorts object keys recursively so JSON comparisons are order-independent.
pub fn canonicalize_json(value: &Value) -> Value {
    match value {
        Value::Object(map) => {
            let sorted: BTreeMap<String, Value> = map
                .iter()
                .map(|(k, v)| (k.clone(), canonicalize_json(v)))
                .collect();
            Value::Object(sorted.into_iter().collect())
        }
        Value::Array(items) => Value::Array(items.iter().map(canonicalize_json).collect()),
        other => other.clone(),
    }
}

/// Target kind bound to a runtime [`EventSubscription`].
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum SubscriptionTargetKind {
    /// Admit one Task for an Agent operation.
    AgentOperation,
    /// Route matching events into a keyed Session.
    Session,
    /// Route matching events into a standing or keyed Swarm.
    Swarm,
    /// Start or signal a Workflow run.
    Workflow,
    /// Satisfy an active Workflow `waitEvent` step.
    WaitEvent,
    /// Deliver an `external` inbox item to a Session Machine.
    SessionMachine,
    /// Deliver an `external` inbox item to a Swarm Machine.
    SwarmMachine,
    /// Record findings without invoking a turn or starting a Task.
    FindingOnly,
}

impl SubscriptionTargetKind {
    /// Stored wire name (`snake_case` matching SQL CHECK constraint).
    pub fn as_str(self) -> &'static str {
        match self {
            Self::AgentOperation => "agent_operation",
            Self::Session => "session",
            Self::Swarm => "swarm",
            Self::Workflow => "workflow",
            Self::WaitEvent => "wait_event",
            Self::SessionMachine => "session_machine",
            Self::SwarmMachine => "swarm_machine",
            Self::FindingOnly => "finding_only",
        }
    }

    /// Parses a stored target kind string.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "agent_operation" => Some(Self::AgentOperation),
            "session" => Some(Self::Session),
            "swarm" => Some(Self::Swarm),
            "workflow" => Some(Self::Workflow),
            "wait_event" => Some(Self::WaitEvent),
            "session_machine" => Some(Self::SessionMachine),
            "swarm_machine" => Some(Self::SwarmMachine),
            "finding_only" => Some(Self::FindingOnly),
            _ => None,
        }
    }
}

/// Lifecycle state of a runtime subscription.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "camelCase")]
pub enum SubscriptionStatus {
    /// Actively observing and delivering.
    Active,
    /// Paused; checkpoint preserved, no new reads or deliveries.
    Paused,
    /// Running with an explicit gap/error/partial read condition.
    Degraded,
    /// Lifetime expired; will not silently renew.
    Expired,
    /// Deleted; fenced against in-flight work, audit history retained.
    Deleted,
}

impl SubscriptionStatus {
    /// Wire/SQL name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Paused => "paused",
            Self::Degraded => "degraded",
            Self::Expired => "expired",
            Self::Deleted => "deleted",
        }
    }

    /// Parses a stored status string.
    pub fn parse(value: &str) -> Option<Self> {
        match value {
            "active" => Some(Self::Active),
            "paused" => Some(Self::Paused),
            "degraded" => Some(Self::Degraded),
            "expired" => Some(Self::Expired),
            "deleted" => Some(Self::Deleted),
            _ => None,
        }
    }
}

/// Recorded disposition for a single occurrence handled by an observer.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, schemars::JsonSchema)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryDisposition {
    /// Delivered to destination or finding ledger.
    Delivered,
    /// Rejected by CEL filter.
    SuppressedFilter,
    /// Rejected by pre-admission check predicate.
    SuppressedCheck,
    /// Suppressed by cooldown window.
    SuppressedCooldown,
    /// Suppressed outside configured active hours.
    SuppressedActiveHours,
    /// Suppressed because read or escalation budget is exhausted.
    SuppressedBudget,
    /// Recorded as progress or completion without escalating.
    SuppressedProgress,
    /// Suppressed to prevent self-triggering loops.
    SuppressedSelf,
    /// Deduplicated against a previously handled occurrence.
    SuppressedDuplicate,
    /// Suppressed because target policy dropped the delivery (e.g. `onClosed: drop`).
    SuppressedPolicy,
    /// Delivery or evaluation failed.
    Failed,
    /// Source read was incomplete, revoked, truncated, or cursor expired.
    Degraded,
}

impl DeliveryDisposition {
    /// Wire/SQL name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Delivered => "delivered",
            Self::SuppressedFilter => "suppressed_filter",
            Self::SuppressedCheck => "suppressed_check",
            Self::SuppressedCooldown => "suppressed_cooldown",
            Self::SuppressedActiveHours => "suppressed_active_hours",
            Self::SuppressedBudget => "suppressed_budget",
            Self::SuppressedProgress => "suppressed_progress",
            Self::SuppressedSelf => "suppressed_self",
            Self::SuppressedDuplicate => "suppressed_duplicate",
            Self::SuppressedPolicy => "suppressed_policy",
            Self::Failed => "failed",
            Self::Degraded => "degraded",
        }
    }
}

/// Resolves the mutually exclusive `subject` shorthand vs typed `source` field.
pub fn resolve_source(
    subject: Option<&str>,
    source: Option<&TriggerSource>,
) -> Result<TriggerSource, String> {
    match (subject, source) {
        (Some(_), Some(_)) => Err("specify either `subject` or `source`, not both".to_owned()),
        (None, None) => Err("specify either `subject` or `source`".to_owned()),
        (Some(subject), None) => {
            if subject.trim().is_empty() {
                return Err("`subject` must not be empty".to_owned());
            }
            Ok(TriggerSource::Nats {
                subject: subject.to_owned(),
            })
        }
        (None, Some(source)) => Ok(source.clone()),
    }
}

/// Validates a subscription name (DNS-label-like identifier, 1..=63 chars).
pub fn validate_subscription_name(name: &str) -> Result<(), String> {
    let mut chars = name.chars();
    let Some(first) = chars.next() else {
        return Err("subscription name must not be empty".to_owned());
    };
    if name.len() > MAX_SUBSCRIPTION_NAME_LEN {
        return Err(format!(
            "subscription name exceeds {MAX_SUBSCRIPTION_NAME_LEN} bytes"
        ));
    }
    if !first.is_ascii_lowercase() {
        return Err("subscription name must start with a lowercase ASCII letter".to_owned());
    }
    if !chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || matches!(c, '-' | '_')) {
        return Err(
            "subscription name may only contain lowercase ASCII letters, digits, '-' and '_'"
                .to_owned(),
        );
    }
    Ok(())
}

/// Validates structural invariants of a [`TriggerSource`] (CEL compilation is
/// checked by callers with access to `daimyo-expr`).
pub fn validate_source_syntax(source: &TriggerSource) -> Vec<String> {
    let mut issues = Vec::new();
    match source {
        TriggerSource::Nats { subject } => {
            if subject.trim().is_empty() {
                issues.push("nats source subject must not be empty".to_owned());
            }
        }
        TriggerSource::Native(native) => match native.event {
            NativeEventKind::TaskEvents => {
                if native.task_id.as_deref().is_none_or(str::is_empty) {
                    issues.push("task.events requires taskId".to_owned());
                }
            }
            NativeEventKind::SessionEvents => {
                if native.session_id.as_deref().is_none_or(str::is_empty) {
                    issues.push("session.events requires sessionId".to_owned());
                }
            }
            NativeEventKind::WorkflowEvents => {
                if native.workflow_run_id.as_deref().is_none_or(str::is_empty) {
                    issues.push("workflow.events requires workflowRunId".to_owned());
                }
            }
            NativeEventKind::ApprovalEvents => {
                if native.org.as_deref().is_none_or(str::is_empty) {
                    issues.push("approval.events requires org".to_owned());
                }
            }
            NativeEventKind::MachineEvents => {
                let has_session = native.session_id.as_deref().is_some_and(|s| !s.is_empty());
                let has_swarm = native.swarm_id.as_deref().is_some_and(|s| !s.is_empty());
                if has_session == has_swarm {
                    issues.push(
                        "machine.events requires exactly one of sessionId or swarmId".to_owned(),
                    );
                }
            }
        },
        TriggerSource::McpEvent(mcp) => {
            if mcp.grant.trim().is_empty() {
                issues.push("mcpEvent source grant must not be empty".to_owned());
            }
            if mcp.event.trim().is_empty() {
                issues.push("mcpEvent source event must not be empty".to_owned());
            }
            if let Some(max) = mcp.max_events
                && !(1..=MAX_MCP_EVENT_PAGE).contains(&max)
            {
                issues.push(format!(
                    "mcpEvent maxEvents must be between 1 and {MAX_MCP_EVENT_PAGE}"
                ));
            }
            if let Some(interval) = mcp.poll_interval
                && interval.as_secs() == 0
            {
                issues.push("mcpEvent pollInterval must be at least 1s".to_owned());
            }
        }
        TriggerSource::ObservedRead(obs) => {
            validate_reader(&obs.reader, "observedRead.reader", &mut issues);
            let every_secs = obs.every.as_secs();
            if !(MIN_OBSERVED_EVERY_SECS..=MAX_OBSERVED_EVERY_SECS).contains(&every_secs) {
                issues.push(format!(
                    "observedRead every must be between {MIN_OBSERVED_EVERY_SECS}s and {MAX_OBSERVED_EVERY_SECS}s"
                ));
            }
            if obs.identity.trim().is_empty() {
                issues.push("observedRead identity expression must not be empty".to_owned());
            }
            if let Some(timeout) = obs.timeout
                && (timeout.as_secs() == 0 || timeout.as_secs() > 300)
            {
                issues.push("observedRead timeout must be between 1s and 5m".to_owned());
            }
            if let Some(max_items) = obs.max_items
                && !(1..=MAX_OBSERVED_MAX_ITEMS).contains(&max_items)
            {
                issues.push(format!(
                    "observedRead maxItems must be between 1 and {MAX_OBSERVED_MAX_ITEMS}"
                ));
            }
        }
    }
    issues
}

/// Validates structural invariants of a [`HeartbeatPolicy`].
pub fn validate_heartbeat_policy(policy: &HeartbeatPolicy) -> Vec<String> {
    let mut issues = Vec::new();
    if let Some(hours) = &policy.active_hours {
        if hours.timezone.trim().is_empty() {
            issues.push("activeHours.timezone must not be empty".to_owned());
        }
        if hours.days.iter().any(|d| !(1..=7).contains(d)) {
            issues.push("activeHours days must be in 1..=7".to_owned());
        }
        if let Err(err) = parse_hh_mm(&hours.start) {
            issues.push(format!("activeHours.start: {err}"));
        }
        if let Err(err) = parse_hh_mm(&hours.end) {
            issues.push(format!("activeHours.end: {err}"));
        }
    }
    if let Some(max) = policy.max_concurrent
        && max == 0
    {
        issues.push("heartbeat maxConcurrent must be at least 1".to_owned());
    }
    if let Some(check) = &policy.check {
        validate_reader(&check.reader, "heartbeat.check.reader", &mut issues);
        if check.predicate.trim().is_empty() {
            issues.push("heartbeat.check.predicate must not be empty".to_owned());
        }
        if let Some(timeout) = check.timeout
            && (timeout.as_secs() == 0 || timeout.as_secs() > 300)
        {
            issues.push("heartbeat.check.timeout must be between 1s and 5m".to_owned());
        }
    }
    if let Some(inactivity) = &policy.inactivity {
        if inactivity.threshold.as_secs() == 0 {
            issues.push("heartbeat.inactivity.threshold must be at least 1s".to_owned());
        }
        if let Some(recheck) = &inactivity.recheck {
            validate_reader(
                &recheck.reader,
                "heartbeat.inactivity.recheck.reader",
                &mut issues,
            );
            if recheck.predicate.trim().is_empty() {
                issues.push("heartbeat.inactivity.recheck.predicate must not be empty".to_owned());
            }
        }
    }
    if let Some(reconcile) = policy.reconcile_every
        && reconcile.as_secs() < MIN_OBSERVED_EVERY_SECS
    {
        issues.push(format!(
            "heartbeat.reconcileEvery must be at least {MIN_OBSERVED_EVERY_SECS}s"
        ));
    }
    issues
}

fn validate_reader(reader: &ObservedReader, at: &str, issues: &mut Vec<String>) {
    match reader {
        ObservedReader::Http {
            grant,
            method,
            path,
            ..
        } => {
            if grant.trim().is_empty() {
                issues.push(format!("{at}.grant must not be empty"));
            }
            if path.trim().is_empty() {
                issues.push(format!("{at}.path must not be empty"));
            }
            let verb = method.as_deref().unwrap_or("GET").to_ascii_uppercase();
            if !matches!(verb.as_str(), "GET" | "HEAD" | "OPTIONS") {
                issues.push(format!(
                    "{at}.method must be GET, HEAD, or OPTIONS for unattended reads (got {verb})"
                ));
            }
        }
        ObservedReader::Mcp { grant, tool, .. } => {
            if grant.trim().is_empty() {
                issues.push(format!("{at}.grant must not be empty"));
            }
            if tool.trim().is_empty() {
                issues.push(format!("{at}.tool must not be empty"));
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::crd::McpGrant;
    use crate::tool_policy::{
        McpEventPermission, McpEventPermissionEntry, McpTool, ToolPolicy, ToolPolicyEntry,
    };
    use serde_json::json;

    fn mcp_grant(tools: Option<Vec<McpTool>>, events: Option<Vec<McpEventPermission>>) -> McpGrant {
        McpGrant {
            optional: false,
            on_demand: false,
            url: url::Url::parse("https://mcp.example.test/mcp").unwrap(),
            auth: None,
            tools,
            files: None,
            events,
        }
    }

    #[test]
    fn resolve_source_enforces_mutual_exclusion() {
        let native = TriggerSource::Native(NativeEventSource {
            event: NativeEventKind::ApprovalEvents,
            task_id: None,
            session_id: None,
            workflow_run_id: None,
            swarm_id: None,
            org: Some("acme".into()),
            assignee: Some("me".into()),
            name: None,
            finding_key: None,
        });
        assert!(resolve_source(None, None).is_err());
        assert!(resolve_source(Some("daimyo.acme.ext.x"), Some(&native)).is_err());
        assert_eq!(
            resolve_source(Some("daimyo.acme.ext.x"), None).unwrap(),
            TriggerSource::Nats {
                subject: "daimyo.acme.ext.x".into()
            }
        );
        assert_eq!(resolve_source(None, Some(&native)).unwrap(), native);
    }

    #[test]
    fn all_trigger_sources_round_trip_json() {
        let sources = vec![
            TriggerSource::Nats {
                subject: "daimyo.org.ext.ci".into(),
            },
            TriggerSource::Native(NativeEventSource {
                event: NativeEventKind::MachineEvents,
                task_id: None,
                session_id: Some("01SESSION".into()),
                workflow_run_id: None,
                swarm_id: None,
                org: None,
                assignee: None,
                name: Some("finding".into()),
                finding_key: None,
            }),
            TriggerSource::McpEvent(McpEventSource {
                grant: "github".into(),
                event: "pr.events".into(),
                arguments: BTreeMap::from([("repo".into(), json!("so/daimyo"))]),
                mode: McpEventMode::Auto,
                max_events: Some(50),
                poll_interval: Some(Duration::from_secs(10)),
            }),
            TriggerSource::ObservedRead(ObservedReadSource {
                reader: ObservedReader::Mcp {
                    grant: "status".into(),
                    tool: "list_alerts".into(),
                    arguments: Map::new(),
                },
                every: Duration::from_secs(60),
                identity: "item.id".into(),
                project: Some("item.state".into()),
                initial: InitialSampleMode::Baseline,
                timeout: Some(Duration::from_secs(15)),
                max_items: Some(100),
            }),
        ];
        for src in sources {
            let encoded = serde_json::to_value(&src).unwrap();
            let decoded: TriggerSource = serde_json::from_value(encoded).unwrap();
            assert_eq!(decoded, src);
            assert!(validate_source_syntax(&src).is_empty());
        }
    }

    #[test]
    fn mcp_grant_events_fail_closed_and_enforce_constraints() {
        let mut args = Map::new();
        args.insert("repo".into(), json!("so/daimyo"));

        // Omitting events permits nothing.
        assert!(!mcp_grant(None, None).allows_event("pr.events", &args));

        // Deny wins over allow; arg mismatch denied.
        let grant = mcp_grant(
            None,
            Some(vec![
                McpEventPermission::Entry(McpEventPermissionEntry {
                    name: "pr.*".into(),
                    policy: ToolPolicy::Allow,
                    arguments: Some(BTreeMap::from([("repo".into(), json!("so/daimyo"))])),
                }),
                McpEventPermission::Entry(McpEventPermissionEntry {
                    name: "pr.admin".into(),
                    policy: ToolPolicy::Deny,
                    arguments: None,
                }),
            ]),
        );
        assert!(grant.allows_event("pr.opened", &args));
        assert!(!grant.allows_event("pr.admin", &args));
        let mut wrong = Map::new();
        wrong.insert("repo".into(), json!("so/other"));
        assert!(!grant.allows_event("pr.opened", &wrong));
    }

    #[test]
    fn mcp_unattended_read_requires_explicit_allow_and_read_only() {
        assert!(
            mcp_grant(None, None)
                .is_unattended_read_tool("read_it")
                .is_err()
        );

        let plain = mcp_grant(Some(vec![McpTool::Plain("read_it".into())]), None);
        assert!(plain.is_unattended_read_tool("read_it").is_err());

        let ask = mcp_grant(
            Some(vec![McpTool::Entry(ToolPolicyEntry {
                name: "read_it".into(),
                policy: ToolPolicy::Ask,
                when: None,
                read_only: true,
            })]),
            None,
        );
        assert!(ask.is_unattended_read_tool("read_it").is_err());

        let guarded = mcp_grant(
            Some(vec![McpTool::Entry(ToolPolicyEntry {
                name: "read_it".into(),
                policy: ToolPolicy::Allow,
                when: Some("\"allow\"".into()),
                read_only: true,
            })]),
            None,
        );
        assert!(guarded.is_unattended_read_tool("read_it").is_err());

        let allowed = mcp_grant(
            Some(vec![McpTool::Entry(ToolPolicyEntry {
                name: "read_it".into(),
                policy: ToolPolicy::Allow,
                when: None,
                read_only: true,
            })]),
            None,
        );
        assert_eq!(allowed.is_unattended_read_tool("read_it"), Ok(()));
    }

    #[test]
    fn progress_matcher_excludes_keepalives_and_self_traffic() {
        let matcher = ProgressMatcher {
            kinds: vec!["daimyo.task.event.v1".into()],
            names: Vec::new(),
            filter: None,
            ignore_senders: vec!["monitor:self".into()],
            terminal_kinds: vec!["daimyo.task.state.v1".into()],
        };
        let keepalive = CloudEvent::new(
            "/orgs/a/projects/p",
            "tasks/1",
            "daimyo.task.keepalive",
            1,
            json!({}),
        );
        assert!(!matcher.matches_shape(&keepalive, Some("engine"), Some("obs:1")));

        let machine_obs = CloudEvent::new(
            "/orgs/a/projects/p",
            "machines/1",
            "daimyo.machine.v1",
            1,
            json!({}),
        );
        // Machine events are real progress (not noise) when matched by `kinds`.
        let mut machine_matcher = matcher.clone();
        machine_matcher.kinds.push("daimyo.machine.v1".into());
        assert!(machine_matcher.matches_shape(&machine_obs, Some("engine"), Some("obs:1")));

        let inactivity_obs = CloudEvent::new(
            "/orgs/a/projects/p",
            "observations/1/inactivity",
            "daimyo.observation.inactivity.v1",
            1,
            json!({}),
        );
        assert!(!matcher.matches_shape(&inactivity_obs, Some("engine"), Some("obs:1")));

        let real = CloudEvent::new(
            "/orgs/a/projects/p",
            "tasks/1",
            "daimyo.task.event.v1",
            2,
            json!({"step": "compiled"}),
        );
        assert!(matcher.matches_shape(&real, Some("engine"), Some("obs:1")));
        assert!(!matcher.matches_shape(&real, Some("monitor:self"), Some("obs:1")));
        assert!(!matcher.matches_shape(&real, Some("obs:1"), Some("obs:1")));

        let done = CloudEvent::new(
            "/orgs/a/projects/p",
            "tasks/1",
            "daimyo.task.state.v1",
            3,
            json!({"state": "succeeded"}),
        );
        assert!(matcher.is_terminal(&done));
    }

    #[test]
    fn canonical_json_digest_ignores_key_order() {
        assert_eq!(
            canonical_json_digest(&json!({"b": 1, "a": {"y": 2, "x": 3}})),
            canonical_json_digest(&json!({"a": {"x": 3, "y": 2}, "b": 1}))
        );
    }
}
