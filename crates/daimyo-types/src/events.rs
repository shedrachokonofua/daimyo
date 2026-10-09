//! CloudEvents 1.0 envelope, the §12.1 type constants and the §12.2 subjects.

use std::fmt;

use chrono::{DateTime, Utc};
use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::ids::{AgentName, OrgName, ProjectName, RunId, SessionId};

/// CloudEvent type: a run changed state (§12.1).
pub const RUN_STATE_V1: &str = "daimyo.run.state.v1";
/// CloudEvent type: an agent emitted a progress event (§12.1).
pub const RUN_EVENT_V1: &str = "daimyo.run.event.v1";
/// CloudEvent type: an artifact was stored (§12.1).
pub const RUN_ARTIFACT_V1: &str = "daimyo.run.artifact.v1";
/// CloudEvent type: a workflow run changed state (§12.1).
pub const WORKFLOW_RUN_V1: &str = "daimyo.workflow.run.v1";
/// CloudEvent type: a workflow step changed state (§12.1).
pub const WORKFLOW_STEP_V1: &str = "daimyo.workflow.step.v1";
/// CloudEvent type: a human task was created, resolved or expired (§12.1).
pub const HUMANTASK_V1: &str = "daimyo.humantask.v1";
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

/// Which per-run subject an event is published on (§12.2).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub enum RunSubjectKind {
    /// `…<run>.state` — run state changes.
    State,
    /// `…<run>.event` — agent progress events.
    Event,
}

impl RunSubjectKind {
    /// The trailing subject segment for this kind.
    pub fn suffix(self) -> &'static str {
        match self {
            RunSubjectKind::State => "state",
            RunSubjectKind::Event => "event",
        }
    }
}

/// The CloudEvents `source` for an org and project (§12.1).
pub fn source(org: &OrgName, project: &ProjectName) -> String {
    format!("/orgs/{org}/projects/{project}")
}

/// The subject for a run state or event (§12.2).
pub fn run_subject(
    org: &OrgName,
    project: &ProjectName,
    agent: &AgentName,
    run: &RunId,
    kind: RunSubjectKind,
) -> String {
    format!(
        "daimyo.{org}.runs.{project}.{agent}.{run}.{}",
        kind.suffix()
    )
}

/// The subject an org's audit records are published on (§12.1, Q6).
pub fn audit_subject(org: &OrgName) -> String {
    format!("daimyo.{org}.audit")
}

/// The subject a sandbox's state events are published on (§12.1).
///
/// Sandboxes have no stream of their own in §12.2; the subject still follows
/// the `daimyo.<org>.…` shape so an org's account can carry it.
pub fn sandbox_subject(org: &OrgName, sandbox: &str) -> String {
    format!("daimyo.{org}.sandboxes.{sandbox}")
}

/// The subject a session's `SESSION_V1` events are published on (§11a, M6).
///
/// A session's turns each keep their own run subjects; the session subject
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
    /// The resource path, e.g. `agents/marrow/runs/01J…` (§12.1).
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

    fn ids() -> (OrgName, ProjectName, AgentName, RunId) {
        (
            OrgName::new("seven30").unwrap(),
            ProjectName::new("marrow").unwrap(),
            AgentName::new("marrow").unwrap(),
            RunId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap(),
        )
    }

    #[test]
    fn subject_builders_match_the_spec() {
        let (org, project, agent, run) = ids();
        assert_eq!(source(&org, &project), "/orgs/seven30/projects/marrow");
        assert_eq!(
            run_subject(&org, &project, &agent, &run, RunSubjectKind::State),
            "daimyo.seven30.runs.marrow.marrow.01J9Z8GYB2M3N4P5Q6R7S8T9V0.state"
        );
        assert_eq!(
            run_subject(&org, &project, &agent, &run, RunSubjectKind::Event),
            "daimyo.seven30.runs.marrow.marrow.01J9Z8GYB2M3N4P5Q6R7S8T9V0.event"
        );
    }

    #[test]
    fn event_type_constants_are_the_spec_ones() {
        assert_eq!(RUN_STATE_V1, "daimyo.run.state.v1");
        assert_eq!(RUN_EVENT_V1, "daimyo.run.event.v1");
        assert_eq!(RUN_ARTIFACT_V1, "daimyo.run.artifact.v1");
        assert_eq!(WORKFLOW_RUN_V1, "daimyo.workflow.run.v1");
        assert_eq!(WORKFLOW_STEP_V1, "daimyo.workflow.step.v1");
        assert_eq!(HUMANTASK_V1, "daimyo.humantask.v1");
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
    }

    #[test]
    fn event_serializes_as_a_cloudevent() {
        let event = CloudEvent::new(
            "/orgs/seven30/projects/marrow",
            "agents/marrow/runs/01J9Z8GYB2M3N4P5Q6R7S8T9V0",
            RUN_STATE_V1,
            7,
            json!({"state": "running"}),
        );
        let json = serde_json::to_value(&event).unwrap();
        assert_eq!(json["type"], "daimyo.run.state.v1");
        assert_eq!(json["datacontenttype"], "application/json");
        assert_eq!(json["sequence"], 7);
        assert_eq!(json["data"]["state"], "running");
        assert_eq!(json["id"].as_str().unwrap().len(), 26);
        let back: CloudEvent = serde_json::from_value(json).unwrap();
        assert_eq!(back, event);
    }
}
