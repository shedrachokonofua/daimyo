//! The workload identity a pod runs: a one-shot task or a session (§7.2).
//!
//! A session pod's identity is its session id, and a one-shot task's is its
//! task id. Both are ULIDs, so nothing about the string says which one it is;
//! [`Workload`] makes the kind explicit so every consumer decides what a
//! session does instead of guessing.

use std::fmt;

use serde::{Deserialize, Serialize};

use crate::ids::{IdError, SessionId, TaskId};

/// Which kind of workload a [`Workload`] names.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum WorkloadKind {
    /// A one-shot task.
    Task,
    /// A long-lived session whose turns are tasks.
    Session,
}

impl WorkloadKind {
    /// The kind as it renders in a `sub`, a token prefix and the store's
    /// `workload_kind` column: `task` or `session`.
    pub fn as_str(self) -> &'static str {
        match self {
            WorkloadKind::Task => "task",
            WorkloadKind::Session => "session",
        }
    }
}

impl fmt::Display for WorkloadKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

impl std::str::FromStr for WorkloadKind {
    type Err = IdError;

    fn from_str(value: &str) -> Result<Self, Self::Err> {
        match value {
            "task" => Ok(WorkloadKind::Task),
            "session" => Ok(WorkloadKind::Session),
            other => Err(IdError {
                kind: "workload kind",
                value: other.to_owned(),
                reason: "expected `task` or `session`",
            }),
        }
    }
}

/// The workload a pod runs, and so the identity its grants and token carry
/// (§7.2).
///
/// The serialized form names the kind too, so a grants file cannot lose it:
/// `{"kind": "session", "id": "<ulid>"}`.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(tag = "kind", content = "id", rename_all = "snake_case")]
pub enum Workload {
    /// A one-shot task's workload.
    Task(TaskId),
    /// A session pod's workload.
    Session(SessionId),
}

impl Workload {
    /// Parses `id` as the workload `kind` names. The kind is always explicit:
    /// nothing guesses it from the id.
    pub fn from_kind(kind: WorkloadKind, id: &str) -> Result<Self, IdError> {
        match kind {
            WorkloadKind::Task => TaskId::new(id).map(Workload::Task),
            WorkloadKind::Session => SessionId::new(id).map(Workload::Session),
        }
    }

    /// The kind of workload this is.
    pub fn kind(&self) -> WorkloadKind {
        match self {
            Workload::Task(_) => WorkloadKind::Task,
            Workload::Session(_) => WorkloadKind::Session,
        }
    }

    /// The task id, when this workload is a task.
    pub fn task(&self) -> Option<&TaskId> {
        match self {
            Workload::Task(task) => Some(task),
            Workload::Session(_) => None,
        }
    }

    /// The session id, when this workload is a session.
    pub fn session(&self) -> Option<&SessionId> {
        match self {
            Workload::Session(session) => Some(session),
            Workload::Task(_) => None,
        }
    }

    /// The bare id, whichever kind this is.
    pub fn as_str(&self) -> &str {
        match self {
            Workload::Task(task) => task.as_str(),
            Workload::Session(session) => session.as_str(),
        }
    }
}

impl fmt::Display for Workload {
    /// The bare id, as `TaskId` and `SessionId` display themselves.
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.as_str())
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_workload_serializes_with_its_kind_and_round_trips() {
        let task = Workload::Task(TaskId::generate());
        let session = Workload::Session(SessionId::generate());
        for (workload, kind) in [
            (&task, "task"),
            (&session, "session"),
        ] {
            let value = serde_json::to_value(workload).unwrap();
            assert_eq!(value["kind"], kind);
            assert_eq!(value["id"], workload.as_str());
            assert_eq!(
                serde_json::from_value::<Workload>(value).unwrap(),
                *workload
            );
        }
    }

    #[test]
    fn a_workload_answers_only_its_own_accessor() {
        let task_id = TaskId::generate();
        let session_id = SessionId::generate();
        let task = Workload::Task(task_id.clone());
        let session = Workload::Session(session_id.clone());
        assert_eq!(task.task(), Some(&task_id));
        assert!(task.session().is_none());
        assert_eq!(session.session(), Some(&session_id));
        assert!(session.task().is_none());
        assert_eq!(task.kind().as_str(), "task");
        assert_eq!(session.kind().as_str(), "session");
        assert_eq!(task.to_string(), task_id.to_string());
        assert_eq!(session.to_string(), session_id.to_string());
    }

    #[test]
    fn from_kind_never_guesses() {
        let id = TaskId::generate().to_string();
        assert!(Workload::from_kind(WorkloadKind::Task, &id).is_ok());
        let session = SessionId::generate().to_string();
        assert!(Workload::from_kind(WorkloadKind::Session, &session).is_ok());
        assert!(Workload::from_kind(WorkloadKind::Task, "not-a-ulid").is_err());
        assert!(Workload::from_kind(WorkloadKind::Session, "not-a-ulid").is_err());
    }
}
