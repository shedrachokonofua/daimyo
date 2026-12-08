//! Authenticated principals (§7.1) and the RFC 8693 delegation chain (§7.3).

use serde::{Deserialize, Serialize};

use crate::ids::{AgentName, OrgName, ProjectName, RevisionId, TaskId};
use crate::workload::Workload;

/// The authenticated caller of a request.
///
/// `User` and `Service` principals come from inbound OIDC tokens (§7.1, P1);
/// `Workload` principals come from task tokens issued by Daimyo (§7.2), which
/// identify either a one-shot task or a session pod.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum Principal {
    /// A human user; `sub` is `user:<id>`.
    User {
        /// Organization the caller is authenticated into.
        org: OrgName,
        /// Username claim, without the `user:` prefix.
        id: String,
        /// Group claims, used by Cedar policies.
        groups: Vec<String>,
    },
    /// A machine principal; `id` already carries the issuer's prefix, e.g.
    /// `ci:seven30/marrow`, so it is the principal's `sub` verbatim.
    Service {
        /// Organization the caller is authenticated into.
        org: OrgName,
        /// Prefixed principal id, e.g. `ci:seven30/marrow`.
        id: String,
    },
    /// The workload identity of a task or a session, presented through the
    /// sidecar.
    Workload {
        /// Signed trust boundary of the pinned revision; legacy tokens are private.
        #[serde(default)]
        trust: crate::crd::AgentTrust,
        /// Organization that owns the workload.
        org: OrgName,
        /// Project the agent belongs to.
        project: ProjectName,
        /// Agent the workload executes.
        agent: AgentName,
        /// The task or session itself.
        workload: Workload,
        /// Revision the workload pins.
        revision: RevisionId,
        /// Delegation chain, innermost first (§7.3).
        act: Option<Actor>,
        /// Signed swarm membership for sessions belonging to a runtime swarm (SPEC-0005).
        #[serde(default, skip_serializing_if = "Option::is_none")]
        swarm: Option<crate::swarm::SwarmIdentity>,
    },
}

impl Principal {
    /// The organization this principal acts in.
    pub fn org(&self) -> &OrgName {
        match self {
            Principal::User { org, .. }
            | Principal::Service { org, .. }
            | Principal::Workload { org, .. } => org,
        }
    }

    /// The principal's `sub` claim.
    pub fn sub(&self) -> String {
        match self {
            Principal::User { id, .. } => format!("user:{id}"),
            Principal::Service { id, .. } => id.clone(),
            Principal::Workload {
                org,
                project,
                agent,
                workload,
                ..
            } => workload_sub(org, project, agent, workload),
        }
    }

    /// The name under `users/<person>/` for a user or a service (§11c.2): a
    /// user's id without its `user:` prefix, a service's id as it is. A task
    /// has none, so it owns no person prefix.
    pub fn person(&self) -> Option<&str> {
        match self {
            Principal::User { id, .. } | Principal::Service { id, .. } => Some(id),
            Principal::Workload { .. } => None,
        }
    }

    /// The workload this principal runs, when it is a workload principal.
    pub fn workload(&self) -> Option<&Workload> {
        match self {
            Principal::Workload { workload, .. } => Some(workload),
            _ => None,
        }
    }

    /// The task id, when this principal runs a one-shot task. A session
    /// principal has none: its identity is a session, never a task.
    pub fn task_id(&self) -> Option<&TaskId> {
        self.workload().and_then(Workload::task)
    }

    /// Whether the workload runs an external model and has own-task-only API access.
    pub fn is_external(&self) -> bool {
        matches!(
            self,
            Self::Workload {
                trust: crate::crd::AgentTrust::External,
                ..
            }
        )
    }

    /// The signed swarm membership of a swarm member workload, if any (SPEC-0005).
    pub fn swarm(&self) -> Option<&crate::swarm::SwarmIdentity> {
        match self {
            Self::Workload { swarm, .. } => swarm.as_ref(),
            _ => None,
        }
    }
}

/// The `sub` of the `Workload` principal of `workload` (§7.2):
/// `task:<org>/<project>/<agent>/<task>` or
/// `session:<org>/<project>/<agent>/<session>`.
///
/// A task created through a call records it as its `principal`, which is how
/// the tasks a task called are found again (§7.3).
pub fn workload_sub(
    org: impl std::fmt::Display,
    project: impl std::fmt::Display,
    agent: impl std::fmt::Display,
    workload: &Workload,
) -> String {
    match workload {
        Workload::Task(task) => task_sub(org, project, agent, task),
        Workload::Session(session) => session_sub(org, project, agent, session),
    }
}

/// The `sub` of a task principal (§7.2): `task:<org>/<project>/<agent>/<task>`.
pub fn task_sub(
    org: impl std::fmt::Display,
    project: impl std::fmt::Display,
    agent: impl std::fmt::Display,
    task: impl std::fmt::Display,
) -> String {
    format!("task:{org}/{project}/{agent}/{task}")
}

/// The `sub` of a session principal (§7.2):
/// `session:<org>/<project>/<agent>/<session>`.
pub fn session_sub(
    org: impl std::fmt::Display,
    project: impl std::fmt::Display,
    agent: impl std::fmt::Display,
    session: impl std::fmt::Display,
) -> String {
    format!("session:{org}/{project}/{agent}/{session}")
}

/// One link of an RFC 8693 `act` delegation chain.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct Actor {
    /// The `sub` of the acting principal.
    pub sub: String,
    /// The principal that delegated to `sub`, if any.
    pub act: Option<Box<Actor>>,
}

impl Actor {
    /// Builds a chain link for `sub` with an optional upstream actor.
    pub fn new(sub: impl Into<String>, act: Option<Actor>) -> Self {
        Self {
            sub: sub.into(),
            act: act.map(Box::new),
        }
    }

    /// The delegation chain from this actor outwards, innermost first.
    pub fn chain(&self) -> Vec<String> {
        let mut subs = vec![self.sub.clone()];
        let mut cursor = self;
        while let Some(next) = &cursor.act {
            subs.push(next.sub.clone());
            cursor = next;
        }
        subs
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::ids::TaskId;

    fn user() -> Principal {
        Principal::User {
            org: OrgName::new("seven30").unwrap(),
            id: "shdrch".into(),
            groups: vec!["seven30-developer".into()],
        }
    }

    #[test]
    fn user_sub_uses_the_user_prefix() {
        assert_eq!(user().sub(), "user:shdrch");
        assert_eq!(user().org().as_str(), "seven30");
    }

    #[test]
    fn service_sub_keeps_the_issuer_prefix() {
        let principal = Principal::Service {
            org: OrgName::new("seven30").unwrap(),
            id: "ci:seven30/marrow".into(),
        };
        assert_eq!(principal.sub(), "ci:seven30/marrow");
    }

    #[test]
    fn task_sub_is_the_task_path() {
        let principal = Principal::Workload {
            trust: Default::default(),
            org: OrgName::new("seven30").unwrap(),
            project: ProjectName::new("marrow").unwrap(),
            agent: AgentName::new("marrow").unwrap(),
            workload: Workload::Task(TaskId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap()),
            revision: crate::ids::RevisionId::new("r-12").unwrap(),
            act: Some(Actor::new("user:shdrch", None)),
            swarm: None,
        };
        assert_eq!(
            principal.sub(),
            format!(
                "task:seven30/marrow/marrow/{}",
                principal.task_id().unwrap()
            )
        );
        assert_eq!(principal.task_id().map(|r| r.to_string().len()), Some(26));
    }

    #[test]
    fn session_sub_uses_the_session_prefix() {
        let session = crate::ids::SessionId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap();
        let principal = Principal::Workload {
            trust: Default::default(),
            org: OrgName::new("seven30").unwrap(),
            project: ProjectName::new("marrow").unwrap(),
            agent: AgentName::new("marrow").unwrap(),
            workload: Workload::Session(session.clone()),
            revision: crate::ids::RevisionId::new("r-12").unwrap(),
            act: None,
            swarm: None,
        };
        assert_eq!(
            principal.sub(),
            format!("session:seven30/marrow/marrow/{session}")
        );
        assert_eq!(
            principal.workload().and_then(Workload::session),
            Some(&session)
        );
        assert_eq!(principal.task_id(), None);
    }

    #[test]
    fn actor_chain_is_innermost_first() {
        let actor = Actor::new("task:a/b/c/1", Some(Actor::new("ci:seven30/marrow", None)));
        assert_eq!(actor.chain(), vec!["task:a/b/c/1", "ci:seven30/marrow"]);
        let json = serde_json::to_string(&actor).unwrap();
        let back: Actor = serde_json::from_str(&json).unwrap();
        assert_eq!(back, actor);
    }
}
