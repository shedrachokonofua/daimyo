//! Session background jobs (§11a.9).
//!
//! A job is work a session turn launched that may continue after that turn's
//! reply ends. The engine admits parent model work; these types only name the
//! snapshot, the runtime report, and the completion the admitted turn receives.
//! JSON is camelCase. Timestamps are RFC3339. Identifiers are opaque strings
//! except the session, which is a [`SessionId`].

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::ids::SessionId;

/// The reserved generation of engine-owned `agent_call` jobs. Runtime
/// generations are ULIDs, so a runtime can never report against it.
pub const ENGINE_GENERATION: &str = "engine";

/// Stable primary key for one job of one session generation. The same
/// session, generation and native id always name the same row; another
/// session or generation cannot collide with it. An `agent_call` job is
/// `scoped_job_id(session, ENGINE_GENERATION, child_task)`.
pub fn scoped_job_id(session: &SessionId, generation: &str, native_id: &str) -> String {
    format!("job-{session}-{generation}-{native_id}")
}

/// What a background job is (§11a.9).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobKind {
    /// A native subagent with its own model context.
    Subagent,
    /// A process and its output stream, including a named service.
    Command,
    /// A background call to another Daimyo agent. The engine owns it and its
    /// execution is the child task, never a native process.
    AgentCall,
    /// An engine-delivered peer or owner message in a runtime swarm (SPEC-0005).
    SwarmMessage,
    /// An engine-delivered work-item assignment or unblock wake in a runtime swarm (SPEC-0005).
    SwarmItem,
    /// A durable Postgres `session_alarm` timer firing into its session (SPEC-0005 Stage 2).
    SessionAlarm,
}

impl JobKind {
    /// Kinds a native runtime may report and advertise, in declaration order.
    /// `agent_call`, `swarm_message`, `swarm_item`, and `session_alarm` are engine-owned and never native.
    pub const NATIVE: [JobKind; 2] = [Self::Subagent, Self::Command];

    /// Whether this kind runs natively inside the session pod/Wasm runtime.
    pub fn is_native(self) -> bool {
        matches!(self, Self::Subagent | Self::Command)
    }

    /// The wire name: `subagent`, `command`, `agent_call`, `swarm_message`, `swarm_item`, or `session_alarm`.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Subagent => "subagent",
            Self::Command => "command",
            Self::AgentCall => "agent_call",
            Self::SwarmMessage => "swarm_message",
            Self::SwarmItem => "swarm_item",
            Self::SessionAlarm => "session_alarm",
        }
    }
}

/// How far a background job has got (§11a.9).
///
/// Terminal states are monotone. A later snapshot of the same terminal state
/// may enrich output; it cannot reopen execution or change the outcome.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobState {
    /// The native job is still executing.
    Running,
    /// A stop was recorded and native acknowledgement has not arrived.
    Stopping,
    /// The job finished successfully.
    Succeeded,
    /// The job finished with a failure.
    Failed,
    /// Native execution acknowledged cancellation.
    Canceled,
    /// The runtime disappeared without a terminal result.
    Lost,
}

impl JobState {
    /// Every state, in declaration order.
    pub const ALL: [JobState; 6] = [
        Self::Running,
        Self::Stopping,
        Self::Succeeded,
        Self::Failed,
        Self::Canceled,
        Self::Lost,
    ];

    /// The wire name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Running => "running",
            Self::Stopping => "stopping",
            Self::Succeeded => "succeeded",
            Self::Failed => "failed",
            Self::Canceled => "canceled",
            Self::Lost => "lost",
        }
    }

    /// Whether the job is still executing or waiting on a stop.
    pub fn is_live(self) -> bool {
        matches!(self, Self::Running | Self::Stopping)
    }

    /// Whether execution has ended and cannot restart.
    pub fn is_terminal(self) -> bool {
        !self.is_live()
    }
}

/// A named long-running command (§11a.9).
///
/// Readiness is not an exit. Only `service` exists today; the field stays an
/// enum so an unknown mode fails to parse instead of being ignored.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum JobMode {
    /// A long-running command whose readiness is distinct from exit.
    Service,
}
impl JobMode {
    /// The wire name: `service`.
    pub fn as_wire(self) -> &'static str {
        match self {
            Self::Service => "service",
        }
    }
}

/// Largest retained output window, in UTF-8 bytes (§11a.9).
pub const JOB_OUTPUT_SNAPSHOT_MAX_BYTES: usize = 65_536;

/// Where a completion sits relative to an admitted turn (§11a.9).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DeliveryState {
    /// Retained until an admitted turn claims it.
    Pending,
    /// Claimed by a task; not yet acknowledged inside model context.
    Claimed,
    /// Acknowledged by the admitted task. It must not be injected again.
    Delivered,
    /// Session close, rewind, or a lost generation kept it from waking.
    Suppressed,
    /// Admission refused this completion for now.
    ///
    /// It is neither claimable nor busy. An explicit policy or budget retry
    /// may return it to `pending`; lifecycle and output reports never do.
    Refused,
}

impl DeliveryState {
    /// The wire name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "pending",
            Self::Claimed => "claimed",
            Self::Delivered => "delivered",
            Self::Suppressed => "suppressed",
            Self::Refused => "refused",
        }
    }

    /// Whether cooling and eviction must treat the session as busy.
    ///
    /// A durably retained blocked delivery is `suppressed` or stays `pending`
    /// only while still runnable. `delivered`, `refused`, and `suppressed` do
    /// not pin the session.
    pub fn is_runnable(self) -> bool {
        matches!(self, Self::Pending | Self::Claimed)
    }
}

/// One background job snapshot (§11a.9).
///
/// `generation` fences the runtime launch. `revision` increases by one on
/// every accepted lifecycle change. `nativeId` is meaningful only inside
/// that generation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackgroundJob {
    /// Stable job id.
    pub id: String,
    /// Session the job belongs to.
    pub session: SessionId,
    /// Runtime generation that owns the native process.
    pub generation: String,
    /// Identifier the runtime uses for this job inside `generation`.
    pub native_id: String,
    /// Monotone snapshot revision, starting at 1.
    pub revision: u64,
    /// Subagent or command.
    pub kind: JobKind,
    /// `service` when a command's readiness is distinct from its exit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mode: Option<JobMode>,
    /// Task that launched the job, or the registered parent job's origin task.
    pub origin_task: String,
    /// Turn number of `origin_task`.
    pub origin_turn: u32,
    /// Tool call inside the origin turn that launched the job.
    pub parent_tool_call_id: String,
    /// Parent job when this job was launched by another job.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub parent_job_id: Option<String>,
    /// Short display name.
    pub label: String,
    /// Current lifecycle state.
    pub state: JobState,
    /// When the job was first registered.
    pub created_at: DateTime<Utc>,
    /// When native execution started.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub started_at: Option<DateTime<Utc>>,
    /// When the job reached a terminal state.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub ended_at: Option<DateTime<Utc>>,
    /// Command text, for a command job, after redaction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    /// Working directory, for a command job, after redaction.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cwd: Option<String>,
    /// Process exit status, once known.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exit_code: Option<i32>,
    /// Bounded terminal or progress summary.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub summary: Option<String>,
    /// Bounded terminal result. Large output stays a referenced artifact.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub result: Option<Value>,
    /// Latest retained output cursor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_cursor: Option<u64>,
    /// Why a completion could not be delivered, when delivery was refused.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub delivery_error: Option<String>,
    /// Latest bounded retained output window reported by the runtime.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub output_snapshot: Option<JobOutputSnapshot>,
    /// The child task an `agent_call` job runs as. Absent for native jobs.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub child_task: Option<String>,
}

/// A retained output tail for one job (§11a.9).
///
/// `text` contains the bytes beginning at `base_cursor`; at most
/// [`JOB_OUTPUT_SNAPSHOT_MAX_BYTES`] UTF-8 bytes are retained.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JobOutputSnapshot {
    /// Byte cursor of the first retained byte.
    pub base_cursor: u64,
    /// Retained UTF-8 output tail.
    pub text: String,
    /// Whether the runtime says the retained stream has ended.
    pub eof: bool,
}

/// A runtime lifecycle report (§11a.9).
///
/// `eventId` is idempotent inside `(session, generation)`. `consumedBy` set to
/// the admitted task id acknowledges a claimed completion; a report alone
/// never injects a result into a model turn.
///
/// The retained output tail travels inside [`BackgroundJob::output_snapshot`]
/// so a report carries exactly one snapshot. An omitted snapshot keeps the
/// durable window the store already holds.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JobReport {
    /// Runtime generation the report claims to come from.
    pub generation: String,
    /// Stable native event id. A repeat returns the stored snapshot.
    pub event_id: String,
    /// The snapshot the runtime observed.
    pub job: BackgroundJob,
    /// Admitted task that consumed this completion, when acknowledging it.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub consumed_by: Option<String>,
}

/// One completion attached to an admitted turn (§11a.9).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JobDelivery {
    /// Stable delivery receipt. Redelivery uses the same id.
    pub id: String,
    /// Terminal snapshot to deliver.
    pub job: BackgroundJob,
}

/// A bounded output read (§11a.9).
///
/// `gap` is present when bytes before `cursor` were not retained. The engine
/// caps `text` at 64 KiB; this type does not enforce that bound.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JobOutput {
    /// Retained bytes from `cursor`, capped by the route.
    pub text: String,
    /// Cursor the caller asked to read from.
    pub cursor: u64,
    /// Cursor after `text`.
    pub next_cursor: u64,
    /// Whether the retained stream has ended.
    pub eof: bool,
    /// A hole in retention: bytes `[from, to)` are gone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gap: Option<JobOutputGap>,
}

/// Bytes a cursor read can no longer return.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JobOutputGap {
    /// First missing byte.
    pub from: u64,
    /// First retained byte after the hole.
    pub to: u64,
}

/// Completions the engine attaches to an admitted session turn (§11a.9).
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionBackgroundContext {
    /// Runtime generation whose jobs these deliveries belong to.
    pub generation: String,
    /// Claimed completions. Empty when the turn only needs the generation.
    pub deliveries: Vec<JobDelivery>,
}

/// Whether an admitted revision can run background jobs (§11a.9).
///
/// `supported: true` means observation, output, independent stop, deferred
/// completion, and foreground-only interrupt were observed for every kind in
/// `kinds`. Unknown support is not success.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct BackgroundJobCapability {
    /// Whether the pinned runtime implements the job contract.
    pub supported: bool,
    /// Kinds the runtime implements. Empty when `supported` is false.
    pub kinds: Vec<JobKind>,
}

/// Live jobs by kind, independent of the foreground turn (§11a.9).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct JobCounts {
    /// Live subagent jobs.
    pub subagent: u32,
    /// Live command jobs, including services.
    pub command: u32,
    /// Live background agent calls.
    pub agent_call: u32,
}

/// Provenance of one transcript entry when the turn was started by jobs (§11a.9).
///
/// A human turn omits this. A job-origin turn carries the admitted task and
/// the jobs whose completions it delivered.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct SessionHistoryProvenance {
    /// `job` for an engine-admitted completion turn.
    pub origin: SessionTurnOrigin,
    /// The admitted task that received the completions.
    pub task: String,
    /// Jobs delivered by that task, in claim order.
    pub job_ids: Vec<String>,
}

/// Why a session history turn exists (§11a.9).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum SessionTurnOrigin {
    /// A person or API client queued the turn.
    Human,
    /// The engine admitted pending job completions.
    Job,
}

#[cfg(test)]
mod tests {
    use super::*;
    use chrono::TimeZone;
    use serde_json::json;

    fn at() -> DateTime<Utc> {
        Utc.with_ymd_and_hms(2026, 10, 26, 12, 0, 0).unwrap()
    }

    fn job() -> BackgroundJob {
        BackgroundJob {
            id: "job-1".into(),
            session: SessionId::new("01JA0EXK2CHVARG90P8QW3S7D5").unwrap(),
            generation: "gen-1".into(),
            native_id: "native-1".into(),
            revision: 1,
            kind: JobKind::Command,
            mode: Some(JobMode::Service),
            origin_task: "01JA0EXK2CHVARG90P8QW3S7D6".into(),
            origin_turn: 3,
            parent_tool_call_id: "call-1".into(),
            parent_job_id: None,
            label: "serve".into(),
            state: JobState::Running,
            created_at: at(),
            started_at: Some(at()),
            ended_at: None,
            command: Some("serve".into()),
            cwd: Some("/workspace".into()),
            exit_code: None,
            summary: None,
            result: None,
            output_cursor: Some(0),
            delivery_error: None,
            output_snapshot: Some(JobOutputSnapshot {
                base_cursor: 4,
                text: "tail".into(),
                eof: false,
            }),
            child_task: None,
        }
    }

    #[test]
    fn snapshot_uses_the_plan_wire_names() {
        let value = serde_json::to_value(job()).unwrap();
        assert_eq!(
            value,
            json!({
                "id": "job-1",
                "session": "01JA0EXK2CHVARG90P8QW3S7D5",
                "generation": "gen-1",
                "nativeId": "native-1",
                "revision": 1,
                "kind": "command",
                "mode": "service",
                "originTask": "01JA0EXK2CHVARG90P8QW3S7D6",
                "originTurn": 3,
                "parentToolCallId": "call-1",
                "label": "serve",
                "state": "running",
                "createdAt": "2026-10-26T12:00:00Z",
                "startedAt": "2026-10-26T12:00:00Z",
                "command": "serve",
                "cwd": "/workspace",
                "outputCursor": 0,
                "outputSnapshot": {"baseCursor": 4, "text": "tail", "eof": false},
            })
        );
        let back: BackgroundJob = serde_json::from_value(value).unwrap();
        assert_eq!(back, job());
    }

    #[test]
    fn terminal_states_do_not_include_stopping() {
        assert!(JobState::Stopping.is_live());
        assert!(!JobState::Lost.is_live());
        assert!(JobState::Lost.is_terminal());
        assert!(DeliveryState::Pending.is_runnable());
        assert!(DeliveryState::Claimed.is_runnable());
        assert!(!DeliveryState::Delivered.is_runnable());
        assert!(!DeliveryState::Suppressed.is_runnable());
        assert!(!DeliveryState::Refused.is_runnable());
        assert_eq!(DeliveryState::Refused.as_str(), "refused");
    }

    #[test]
    fn report_and_context_round_trip() {
        let report = JobReport {
            generation: "gen-1".into(),
            event_id: "evt-1".into(),
            job: job(),
            consumed_by: Some("01JA0EXK2CHVARG90P8QW3S7D7".into()),
        };
        let value = serde_json::to_value(&report).unwrap();
        assert_eq!(value["eventId"], "evt-1");
        assert_eq!(value["job"]["outputSnapshot"]["baseCursor"], 4);
        assert_eq!(value["consumedBy"], "01JA0EXK2CHVARG90P8QW3S7D7");
        assert_eq!(serde_json::from_value::<JobReport>(value).unwrap(), report);

        let context = SessionBackgroundContext {
            generation: "gen-1".into(),
            deliveries: vec![JobDelivery {
                id: "del-1".into(),
                job: job(),
            }],
        };
        let value = serde_json::to_value(&context).unwrap();
        assert_eq!(value["deliveries"][0]["id"], "del-1");
        assert_eq!(
            serde_json::from_value::<SessionBackgroundContext>(value).unwrap(),
            context
        );
    }
}
