//! Authenticated principals (§7.1) and the RFC 8693 delegation chain (§7.3).

use serde::{Deserialize, Serialize};

use crate::ids::{AgentName, OrgName, ProjectName, RevisionId, RunId};

/// The authenticated caller of a request.
///
/// `User` and `Service` principals come from inbound OIDC tokens (§7.1, P1);
/// `Run` principals come from run tokens issued by Daimyo (§7.2).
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
    /// The workload identity of a run, presented through the sidecar.
    Run {
        /// Organization that owns the run.
        org: OrgName,
        /// Project the agent belongs to.
        project: ProjectName,
        /// Agent the run executes.
        agent: AgentName,
        /// The run itself.
        run: RunId,
        /// Revision the run pins.
        revision: RevisionId,
        /// Delegation chain, innermost first (§7.3).
        act: Option<Actor>,
    },
}

impl Principal {
    /// The organization this principal acts in.
    pub fn org(&self) -> &OrgName {
        match self {
            Principal::User { org, .. }
            | Principal::Service { org, .. }
            | Principal::Run { org, .. } => org,
        }
    }

    /// The principal's `sub` claim.
    pub fn sub(&self) -> String {
        match self {
            Principal::User { id, .. } => format!("user:{id}"),
            Principal::Service { id, .. } => id.clone(),
            Principal::Run {
                org,
                project,
                agent,
                run,
                ..
            } => format!("run:{org}/{project}/{agent}/{run}"),
        }
    }

    /// The run context, when this principal is a run.
    pub fn run_id(&self) -> Option<&RunId> {
        match self {
            Principal::Run { run, .. } => Some(run),
            _ => None,
        }
    }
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
    use crate::ids::RunId;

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
    fn run_sub_is_the_run_path() {
        let principal = Principal::Run {
            org: OrgName::new("seven30").unwrap(),
            project: ProjectName::new("marrow").unwrap(),
            agent: AgentName::new("marrow").unwrap(),
            run: RunId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap(),
            revision: crate::ids::RevisionId::new("r-12").unwrap(),
            act: Some(Actor::new("user:shdrch", None)),
        };
        assert_eq!(
            principal.sub(),
            format!("run:seven30/marrow/marrow/{}", principal.run_id().unwrap())
        );
        assert_eq!(principal.run_id().map(|r| r.to_string().len()), Some(26));
    }

    #[test]
    fn actor_chain_is_innermost_first() {
        let actor = Actor::new("run:a/b/c/1", Some(Actor::new("ci:seven30/marrow", None)));
        assert_eq!(actor.chain(), vec!["run:a/b/c/1", "ci:seven30/marrow"]);
        let json = serde_json::to_string(&actor).unwrap();
        let back: Actor = serde_json::from_str(&json).unwrap();
        assert_eq!(back, actor);
    }
}
