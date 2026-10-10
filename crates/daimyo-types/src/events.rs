//! CloudEvents 1.0 envelope, the §12.1 type constants and the §12.2 subjects.

use std::fmt;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::ids::{AgentName, OrgName, ProjectName, SessionId, TaskId};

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

/// The subject for a task state or event (§12.2).
pub fn task_subject(
    org: &OrgName,
    project: &ProjectName,
    agent: &AgentName,
    task: &TaskId,
    kind: TaskSubjectKind,
) -> String {
    format!(
        "daimyo.{org}.tasks.{project}.{agent}.{task}.{}",
        kind.suffix()
    )
}

/// The subject an org's audit records are published on (§12.1, Q6).
pub fn audit_subject(org: &OrgName) -> String {
    format!("daimyo.{org}.audit")
}

/// The subject a sandbox's state events are published on (§12.1).
///
/// The org's `TASKS` stream carries `daimyo.<org>.sandboxes.>` with the other
/// execution events (§12.2).
pub fn sandbox_subject(org: &OrgName, sandbox: &str) -> String {
    format!("daimyo.{org}.sandboxes.{sandbox}")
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
    format!("daimyo.{org}.sessions.{project}.{agent}.{session}")
}

/// A session's resource path, the `subject` of its CloudEvents (§12.1).
pub fn session_resource(agent: &AgentName, session: &SessionId) -> String {
    format!("agents/{agent}/sessions/{session}")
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
