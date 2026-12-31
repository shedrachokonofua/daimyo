//! The CloudEvents a task emits (§12.1).

use daimyo_types::events::{
    CloudEvent, TASK_ARTIFACT_V1, TASK_EVENT_V1, TASK_RESUMED_V1, TASK_STATE_V1, TaskSubjectKind,
    source, task_subject,
};
use daimyo_types::ids::{AgentName, OrgName, ProjectName, TaskId};
use daimyo_types::interruption::Interruption;
use daimyo_types::task::{FailureReason, TaskState};
use serde_json::{Value, json};

/// The coordinates every event of one task repeats.
#[derive(Clone, Debug)]
pub struct TaskEvents {
    org: OrgName,
    project: ProjectName,
    agent: AgentName,
    task: TaskId,
}

impl TaskEvents {
    /// The task these events belong to.
    pub(crate) fn task(&self) -> &TaskId {
        &self.task
    }

    /// Events for the task at these coordinates.
    pub fn new(org: &OrgName, project: &ProjectName, agent: &AgentName, task: &TaskId) -> Self {
        Self {
            org: org.clone(),
            project: project.clone(),
            agent: agent.clone(),
            task: task.clone(),
        }
    }

    /// A `daimyo.task.state.v1` event with data `{state, reason}` (§8.1).
    ///
    /// The sequence is a placeholder: `tasks::transition` overwrites it with the
    /// one the database assigns.
    pub fn state(&self, state: TaskState, reason: Option<FailureReason>) -> CloudEvent {
        CloudEvent::new(
            source(&self.org, &self.project),
            self.subject(),
            TASK_STATE_V1,
            0,
            json!({ "state": state.to_string(), "reason": reason.map(|r| r.to_string()) }),
        )
    }

    /// A `daimyo.task.event.v1` event carrying one relayed agent event (§8.4).
    pub fn progress(&self, data: &Value) -> CloudEvent {
        CloudEvent::new(
            source(&self.org, &self.project),
            self.subject(),
            TASK_EVENT_V1,
            0,
            data.clone(),
        )
    }

    /// A `daimyo.task.resumed.v1` event: a durable task was relaunched from
    /// its journal (§8.7). `attempt` is the resume's number, from 1.
    /// `interruption` says why the earlier run was lost, when that is known.
    pub fn resumed(&self, attempt: i32, interruption: Option<&Interruption>) -> CloudEvent {
        let mut data = json!({ "attempt": attempt });
        if let Some(interruption) = interruption {
            data["interruption"] = json!(interruption);
        }
        CloudEvent::new(
            source(&self.org, &self.project),
            self.subject(),
            TASK_RESUMED_V1,
            0,
            data,
        )
    }

    /// A `daimyo.task.artifact.v1` event naming a stored artifact (§12.1).
    pub fn artifact(&self, name: &str, size: u64) -> CloudEvent {
        CloudEvent::new(
            source(&self.org, &self.project),
            self.subject(),
            TASK_ARTIFACT_V1,
            0,
            json!({"name": name, "size": size}),
        )
    }

    /// The NATS subject a state transition is published on (§12.2).
    pub fn state_subject(&self) -> String {
        self.subject_for(TaskSubjectKind::State)
    }

    /// The NATS subject a progress event is published on (§12.2).
    pub fn event_subject(&self) -> String {
        self.subject_for(TaskSubjectKind::Event)
    }

    fn subject(&self) -> String {
        format!("agents/{}/tasks/{}", self.agent, self.task)
    }

    fn subject_for(&self, kind: TaskSubjectKind) -> String {
        task_subject(&self.org, &self.project, &self.agent, &self.task, kind)
    }
}
