//! CloudEvents 1.0 envelope, the §12.1 type constants and the §12.2 subjects.

use std::fmt;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::contract::AgentEvent;
use crate::ids::{AgentName, OrgName, ProjectName, SessionId, SwarmId, TaskId};

/// CloudEvent type: a task changed state (§12.1).
pub const TASK_STATE_V1: &str = "daimyo.task.state.v1";
/// CloudEvent type: an agent emitted a progress event (§12.1).
pub const TASK_EVENT_V1: &str = "daimyo.task.event.v1";
/// CloudEvent type: an artifact was stored (§12.1).
pub const TASK_ARTIFACT_V1: &str = "daimyo.task.artifact.v1";
/// CloudEvent type: a durable task was relaunched from its journal (§8.7).
pub const TASK_RESUMED_V1: &str = "daimyo.task.resumed.v1";

/// A grader scored a task's result (§6.4).
pub const TASK_GRADED_V1: &str = "daimyo.task.graded.v1";
/// CloudEvent type: a workflow run changed state (§12.1).
pub const WORKFLOW_RUN_V1: &str = "daimyo.workflow.run.v1";
/// CloudEvent type: a workflow step changed state (§12.1).
pub const WORKFLOW_STEP_V1: &str = "daimyo.workflow.step.v1";
/// CloudEvent type: an approval was created, resolved or expired (§12.1).
pub const APPROVAL_V1: &str = "daimyo.approval.v1";
/// CloudEvent type: a session changed state (§11a, X2).
pub const SESSION_V1: &str = "daimyo.session.v1";
/// CloudEvent type: a session background job snapshot (§11a.9).
pub const SESSION_JOB_V1: &str = "daimyo.session.job.v1";
/// CloudEvent type: a runtime swarm event (SPEC-0005).
pub const SWARM_V1: &str = "daimyo.swarm.v1";
/// CloudEvent type: an app's place in a lease group was granted, continued or
/// ended without its app asking for it.
pub const PLACE_V1: &str = "daimyo.place.v1";
/// CloudEvent type: a sandbox changed state (§12.1).
pub const SANDBOX_V1: &str = "daimyo.sandbox.v1";
/// CloudEvent type: a verified webhook body, published to `daimyo.<org>.ext.<name>` (§12.4).
pub const EXT_EVENT_V1: &str = "daimyo.ext.v1";
/// CloudEvent type: an audit record was written (§12.1).
pub const AUDIT_V1: &str = "daimyo.audit.v1";

/// The `datacontenttype` every Daimyo event carries.
pub const DATACONTENTTYPE_JSON: &str = "application/json";

/// Which per-task subject an event is published on (§12.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum TaskSubjectKind {
    /// `…<task>.state` — task state changes.
    State,
    /// `…<task>.event` — agent progress events.
    Event,
}

impl TaskSubjectKind {
    /// The trailing subject segment for this kind.
    pub fn suffix(self) -> &'static str {
        match self {
            TaskSubjectKind::State => "state",
            TaskSubjectKind::Event => "event",
        }
    }
}

/// The CloudEvents `source` for an org and project (§12.1).
pub fn source(org: &OrgName, project: &ProjectName) -> String {
    format!("/orgs/{org}/projects/{project}")
}

/// Escapes one name into a NATS subject token (§12.2). Bytes NATS cannot carry
/// in a token (control and non-ASCII bytes, space, `.`, `*`, `>`) and the escape
/// character `%` become `%XX`, so a name cannot break a subject's token
/// structure and distinct names stay distinct. Printable names pass unchanged;
/// an empty name becomes `%`, which no escape produces.
pub fn subject_token(name: impl std::fmt::Display) -> String {
    let name = name.to_string();
    if name.is_empty() {
        return "%".to_owned();
    }
    let mut token = String::with_capacity(name.len());
    for byte in name.bytes() {
        if is_token_byte(byte) && !matches!(byte, b'.' | b'*' | b'>' | b'%') {
            token.push(char::from(byte));
        } else {
            token.push_str(&format!("%{byte:02X}"));
        }
    }
    token
}

/// Whether NATS accepts `subject` for publishing: non-empty, dot-separated
/// tokens of printable ASCII, with no wildcard token (§12.2).
pub fn is_valid_subject(subject: &str) -> bool {
    !subject.is_empty()
        && subject.split('.').all(|token| {
            !token.is_empty()
                && token
                    .bytes()
                    .all(|byte| is_token_byte(byte) && !matches!(byte, b'*' | b'>'))
        })
}

/// A printable ASCII byte, the only kind a NATS subject token may carry.
fn is_token_byte(byte: u8) -> bool {
    (b'!'..=b'~').contains(&byte)
}

/// The subject for a task state or event (§12.2).
pub fn task_subject(
    org: &OrgName,
    project: &ProjectName,
    agent: &AgentName,
    task: &TaskId,
    kind: TaskSubjectKind,
) -> String {
    format!(
        "daimyo.{}.tasks.{}.{}.{}.{}",
        subject_token(org),
        subject_token(project),
        subject_token(agent),
        subject_token(task),
        kind.suffix()
    )
}

/// The subject an org's audit records are published on (§12.1, Q6).
pub fn audit_subject(org: &OrgName) -> String {
    format!("daimyo.{}.audit", subject_token(org))
}

/// The subject a sandbox's state events are published on (§12.1).
///
/// The org's `TASKS` stream carries `daimyo.<org>.sandboxes.>` with the other
/// execution events (§12.2).
pub fn sandbox_subject(org: &OrgName, sandbox: &str) -> String {
    format!(
        "daimyo.{}.sandboxes.{}",
        subject_token(org),
        subject_token(sandbox)
    )
}

/// The subject a session's `SESSION_V1` events are published on (§11a, M6).
///
/// A session's turns each keep their own task subjects; the session subject
/// carries the session's own state changes, so one subscription follows a
/// session across all its turns.
pub fn session_subject(
    org: &OrgName,
    project: &ProjectName,
    agent: &AgentName,
    session: &SessionId,
) -> String {
    format!(
        "daimyo.{}.sessions.{}.{}.{}",
        subject_token(org),
        subject_token(project),
        subject_token(agent),
        subject_token(session)
    )
}

/// The NATS subject carrying a session's whole durable log, in log order
/// (§12.2): `daimyo.<org>.sessionlog.<session>`.
///
/// Every `session_events` row is published here once, the session's own
/// `daimyo.session.v1` events and each turn's task events alike, with the
/// CloudEvent `sequence` set to the row's log sequence: gap-free from 1, the
/// same number the session SSE uses as its id. One subject filter therefore
/// replays or follows a session across all its turns. The `SESSIONLOG-<org>`
/// stream retains it; the per-task and `sessions.` subjects are unchanged.
pub fn session_log_subject(org: &OrgName, session: &SessionId) -> String {
    format!(
        "daimyo.{}.{SESSION_LOG_TOKEN}.{}",
        subject_token(org),
        subject_token(session)
    )
}

/// The third subject token of [`session_log_subject`].
pub const SESSION_LOG_TOKEN: &str = "sessionlog";

/// Whether `subject` is a [`session_log_subject`]: one whose messages must
/// reach JetStream in outbox order (§12.2).
pub fn is_session_log_subject(subject: &str) -> bool {
    let mut tokens = subject.split('.');
    matches!(
        (
            tokens.next(),
            tokens.next(),
            tokens.next(),
            tokens.next(),
            tokens.next()
        ),
        (
            Some("daimyo"),
            Some(_),
            Some(SESSION_LOG_TOKEN),
            Some(_),
            None
        )
    )
}

/// Core NATS subject for ephemeral session deltas, outside durable streams.
pub fn session_live_subject(org: &OrgName, session: &SessionId) -> String {
    format!(
        "daimyo.{}.live.sessions.{}",
        subject_token(org),
        subject_token(session)
    )
}

/// A live-only agent delta stamped with its turn by the session supervisor.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct SessionLiveDelta {
    /// Session turn, assigned by the supervisor rather than the agent.
    pub turn: u32,
    /// The `TextDelta` event, flattened into the live wire payload.
    #[serde(flatten)]
    pub event: AgentEvent,
}

/// A session's resource path, the `subject` of its CloudEvents (§12.1).
pub fn session_resource(agent: &AgentName, session: &SessionId) -> String {
    format!("agents/{agent}/sessions/{session}")
}

/// The subject a swarm's events are published on (SPEC-0005).
pub fn swarm_subject(org: &OrgName, project: &ProjectName, swarm: &SwarmId) -> String {
    format!(
        "daimyo.{}.swarms.{}.{}",
        subject_token(org),
        subject_token(project),
        subject_token(swarm)
    )
}

/// The subject the events of an app's place are published on, beside the
/// swarms' so that every org's stream already carries it.
pub fn place_subject(org: &str, project: &str, key: &str) -> String {
    format!(
        "daimyo.{}.swarms.{}.place.{}",
        subject_token(org),
        subject_token(project),
        subject_token(key)
    )
}

/// A swarm's resource path, the `subject` of its CloudEvents (SPEC-0005).
pub fn swarm_resource(swarm: &SwarmId) -> String {
    format!("swarms/{swarm}")
}

/// A workflow run's resource path, the `subject` of its run events (§12.1).
pub fn workflow_run_resource(workflow: &str, run: &str) -> String {
    format!("workflows/{workflow}/runs/{run}")
}

/// A workflow step's resource path, the `subject` of its step events (§12.1).
pub fn workflow_step_resource(workflow: &str, run: &str, step_path: &str) -> String {
    format!("workflows/{workflow}/runs/{run}/steps/{step_path}")
}

/// An approval's resource path, the `subject` of its CloudEvents (§12.1).
pub fn approval_resource(approval: &str) -> String {
    format!("approvals/{approval}")
}

/// A CloudEvents 1.0 envelope with Daimyo's fixed attributes.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct CloudEvent {
    /// ULID identifying this event; also the JetStream `Nats-Msg-Id`.
    pub id: String,
    /// `/orgs/<org>/projects/<project>` (§12.1).
    pub source: String,
    /// One of the `*_V1` constants (§12.1).
    #[serde(rename = "type")]
    pub r#type: String,
    /// The resource path, e.g. `agents/marrow/tasks/01J…` (§12.1).
    pub subject: String,
    /// When the event was produced.
    pub time: DateTime<Utc>,
    /// Per-resource sequence; also the SSE `id` (§12.5).
    pub sequence: i64,
    /// Always `application/json`.
    pub datacontenttype: String,
    /// The event payload.
    pub data: Value,
}

impl CloudEvent {
    /// Builds an event with a fresh ULID id and the current time.
    pub fn new(
        source: impl Into<String>,
        subject: impl Into<String>,
        event_type: impl Into<String>,
        sequence: i64,
        data: Value,
    ) -> Self {
        Self {
            id: ulid::Ulid::generate().to_string(),
            source: source.into(),
            r#type: event_type.into(),
            subject: subject.into(),
            time: Utc::now(),
            sequence,
            datacontenttype: DATACONTENTTYPE_JSON.to_owned(),
            data,
        }
    }
}

impl fmt::Display for CloudEvent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(f, "{} {} {}", self.id, self.r#type, self.subject)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn ids() -> (OrgName, ProjectName, AgentName, TaskId) {
        (
            OrgName::new("seven30").unwrap(),
            ProjectName::new("marrow").unwrap(),
            AgentName::new("marrow").unwrap(),
            TaskId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap(),
        )
    }

    #[test]
    fn live_session_delta_has_a_flat_payload_and_ephemeral_subject() {
        use crate::contract::DeltaKind;
        let (org, _, _, _) = ids();
        let session = SessionId::new("01JA0EXK2CHVARG90P8QW3S7D5").unwrap();
        assert_eq!(
            session_live_subject(&org, &session),
            "daimyo.seven30.live.sessions.01JA0EXK2CHVARG90P8QW3S7D5"
        );
        let envelope = SessionLiveDelta {
            turn: 7,
            event: AgentEvent::TextDelta {
                msg: "m1".into(),
                block: 0,
                kind: DeltaKind::Text,
                offset: 0,
                text: "hello".into(),
            },
        };
        let value = serde_json::to_value(&envelope).unwrap();
        assert_eq!(
            value,
            json!({
                "type": "text_delta", "turn": 7, "msg": "m1", "block": 0,
                "kind": "text", "offset": 0, "text": "hello"
            })
        );
        assert_eq!(
            serde_json::from_value::<SessionLiveDelta>(value).unwrap(),
            envelope
        );
    }

    #[test]
    fn subject_builders_match_the_spec() {
        let (org, project, agent, task) = ids();
        assert_eq!(source(&org, &project), "/orgs/seven30/projects/marrow");
        assert_eq!(
            task_subject(&org, &project, &agent, &task, TaskSubjectKind::State),
            "daimyo.seven30.tasks.marrow.marrow.01J9Z8GYB2M3N4P5Q6R7S8T9V0.state"
        );
        assert_eq!(
            task_subject(&org, &project, &agent, &task, TaskSubjectKind::Event),
            "daimyo.seven30.tasks.marrow.marrow.01J9Z8GYB2M3N4P5Q6R7S8T9V0.event"
        );
    }

    #[test]
    fn event_type_constants_are_the_spec_ones() {
        assert_eq!(TASK_STATE_V1, "daimyo.task.state.v1");
        assert_eq!(TASK_EVENT_V1, "daimyo.task.event.v1");
        assert_eq!(TASK_ARTIFACT_V1, "daimyo.task.artifact.v1");
        assert_eq!(TASK_GRADED_V1, "daimyo.task.graded.v1");
        assert_eq!(WORKFLOW_RUN_V1, "daimyo.workflow.run.v1");
        assert_eq!(WORKFLOW_STEP_V1, "daimyo.workflow.step.v1");
        assert_eq!(APPROVAL_V1, "daimyo.approval.v1");
        assert_eq!(SANDBOX_V1, "daimyo.sandbox.v1");
        assert_eq!(SESSION_V1, "daimyo.session.v1");
        assert_eq!(AUDIT_V1, "daimyo.audit.v1");
    }

    #[test]
    fn session_subject_carries_session_across_turns() {
        let (org, project, agent, _) = ids();
        let session = SessionId::new("01JA0EXK2CHVARG90P8QW3S7D5").unwrap();
        assert_eq!(
            session_subject(&org, &project, &agent, &session),
            "daimyo.seven30.sessions.marrow.marrow.01JA0EXK2CHVARG90P8QW3S7D5"
        );
        // The CloudEvent `subject` is the resource path, not the NATS subject.
        assert_eq!(
            session_resource(&agent, &session),
            "agents/marrow/sessions/01JA0EXK2CHVARG90P8QW3S7D5"
        );
    }

    #[test]
    fn session_log_subject_is_one_subject_per_session() {
        let (org, _, _, _) = ids();
        let session = SessionId::new("01JA0EXK2CHVARG90P8QW3S7D5").unwrap();
        let subject = session_log_subject(&org, &session);
        assert_eq!(
            subject,
            "daimyo.seven30.sessionlog.01JA0EXK2CHVARG90P8QW3S7D5"
        );
        assert!(is_valid_subject(&subject));
        assert!(is_session_log_subject(&subject));
        for other in [
            "daimyo.seven30.sessions.marrow.marrow.01JA0EXK2CHVARG90P8QW3S7D5",
            "daimyo.seven30.live.sessions.01JA0EXK2CHVARG90P8QW3S7D5",
            "daimyo.seven30.sessionlog",
            "daimyo.seven30.sessionlog.a.b",
            "other.seven30.sessionlog.a",
        ] {
            assert!(!is_session_log_subject(other), "{other}");
        }
    }

    #[test]
    fn subject_tokens_escape_what_nats_cannot_carry() {
        assert_eq!(subject_token("Bad Name"), "Bad%20Name");
        assert_eq!(subject_token("a.b*c>d"), "a%2Eb%2Ac%3Ed");
        assert_eq!(subject_token("100%"), "100%25");
        assert_eq!(subject_token("plain-name_1"), "plain-name_1");
        assert_eq!(subject_token("\u{e9}"), "%C3%A9");
        assert_eq!(subject_token(""), "%");
        for name in ["Bad Name", "a.b", "tab\there", "x*", "\u{e9}", "100%", ""] {
            let subject = format!("daimyo.seven30.workflows.p.{}.r.state", subject_token(name));
            assert!(is_valid_subject(&subject), "{subject}");
        }
    }

    #[test]
    fn valid_subjects_have_non_empty_wildcard_free_tokens() {
        assert!(is_valid_subject("daimyo.seven30.audit"));
        assert!(is_valid_subject("daimyo.o.workflows.p.wf.r.step._/0"));
        assert!(!is_valid_subject(""));
        assert!(!is_valid_subject("daimyo..audit"));
        assert!(!is_valid_subject("daimyo.o.audit."));
        assert!(!is_valid_subject("daimyo.Bad Name.audit"));
        assert!(!is_valid_subject("daimyo.*.audit"));
        assert!(!is_valid_subject("daimyo.>"));
    }

    #[test]
    fn workflow_and_approval_resources_are_paths() {
        let run = "01JA0EXK2CHVARG90P8QW3S7D5";
        assert_eq!(
            workflow_run_resource("release", run),
            "workflows/release/runs/01JA0EXK2CHVARG90P8QW3S7D5"
        );
        assert_eq!(
            workflow_step_resource("release", run, "steps.deploy"),
            "workflows/release/runs/01JA0EXK2CHVARG90P8QW3S7D5/steps/steps.deploy"
        );
        assert_eq!(
            approval_resource(run),
            "approvals/01JA0EXK2CHVARG90P8QW3S7D5"
        );
    }

    #[test]
    fn event_serializes_as_a_cloudevent() {
        let event = CloudEvent::new(
            "/orgs/seven30/projects/marrow",
            "agents/marrow/tasks/01J9Z8GYB2M3N4P5Q6R7S8T9V0",
            TASK_STATE_V1,
            7,
            json!({"state": "running"}),
        );
        let json = serde_json::to_value(&event).unwrap();
        assert_eq!(json["type"], "daimyo.task.state.v1");
        assert_eq!(json["datacontenttype"], "application/json");
        assert_eq!(json["sequence"], 7);
        assert_eq!(json["data"]["state"], "running");
        assert_eq!(json["id"].as_str().unwrap().len(), 26);
        let back: CloudEvent = serde_json::from_value(json).unwrap();
        assert_eq!(back, event);
    }
}
