//! A swarm's hands declaration (roadmap #17): which sandbox class backs
//! the members of which roles. The pod, the bindings and the calls are the
//! sandbox service's (`daimyo_sandbox::SandboxService::hands_call`).

use daimyo_authz::{Action, Resource};
use daimyo_store::swarm_hands;
use daimyo_store::swarms;
use daimyo_types::crd::SandboxClassSpec;
use daimyo_types::ids::SwarmId;
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::swarm::SwarmHands;
use serde_json::{Value, json};
use sqlx::PgConnection;

use super::{Swarms, authorize, authorize_swarm, load_swarm, lock_swarm, unavailable};

fn invalid(detail: impl Into<String>) -> Problem {
    Problem::new(ProblemKind::InvalidInput).with_detail(detail.into())
}

/// What is wrong with a declaration's own fields.
pub fn hands_problems(hands: &SwarmHands) -> Vec<String> {
    let mut out = Vec::new();
    if hands.class.is_empty() {
        out.push("hands.class is required".to_owned());
    }
    if hands.roles.is_empty() {
        out.push("hands.roles names no role".to_owned());
    }
    let mut seen = std::collections::BTreeSet::new();
    for role in &hands.roles {
        if let Err(e) = super::validate_swarm_alias(role) {
            out.push(format!("hands.roles {role:?}: {e}"));
        }
        if !seen.insert(role) {
            out.push(format!("hands.roles {role:?} is repeated"));
        }
    }
    out
}

fn view(swarm: &str, hands: Option<&Value>) -> Value {
    json!({"swarm": swarm, "hands": hands})
}

impl Swarms {
    /// Declares (or replaces) the swarm's hands. Needs `swarm::manage` on
    /// the swarm and `sandbox::create` on the class, which must be
    /// swarm-shared. A new class replaces the running pod; new roles apply
    /// to the next pod.
    pub async fn put_hands(
        &self,
        principal: &Principal,
        id: &SwarmId,
        hands: &SwarmHands,
    ) -> Result<Value, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let caller = crate::admission::caller_context(&mut tx, principal).await;
        let swarm = lock_swarm(&mut tx, id).await?;
        let out = self
            .put_hands_in(&mut tx, principal, &caller, &swarm, hands)
            .await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(out)
    }

    /// [`Swarms::put_hands`] on a locked swarm inside the caller's
    /// transaction.
    pub(crate) async fn put_hands_in(
        &self,
        tx: &mut PgConnection,
        principal: &Principal,
        caller: &daimyo_authz::AuthzContext,
        swarm: &swarms::SwarmRow,
        hands: &SwarmHands,
    ) -> Result<Value, Problem> {
        authorize_swarm(&self.deps, principal, Action::SwarmManage, swarm, caller).await?;
        if swarm.state.is_terminal() {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail(format!("swarm {} is {}", swarm.id, swarm.state)));
        }
        let issues = hands_problems(hands);
        if !issues.is_empty() {
            return Err(invalid("the hands are invalid").with_extra("issues", json!(issues)));
        }
        authorize(
            &self.deps,
            principal,
            Action::SandboxCreate,
            Resource::SandboxClass {
                org: principal.org().clone(),
                class: hands.class.clone(),
            },
            caller,
        )
        .await?;
        let class =
            daimyo_store::sandboxes::get_class(&mut *tx, principal.org().as_str(), &hands.class)
                .await
                .map_err(unavailable)?
                .ok_or_else(|| {
                    Problem::new(ProblemKind::NotFound)
                        .with_detail(format!("sandbox class {} does not exist", hands.class))
                })?;
        if !class.ready {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail(format!("sandbox class {} is not ready", hands.class)));
        }
        let spec: SandboxClassSpec = serde_json::from_value(class.spec)
            .map_err(|e| invalid(format!("sandbox class {} is unreadable: {e}", hands.class)))?;
        if spec.swarm.is_none() {
            return Err(invalid(format!(
                "sandbox class {} is not swarm-shared (it sets no `swarm`)",
                hands.class
            )));
        }
        let value = serde_json::to_value(hands).unwrap_or_default();
        swarm_hands::declare(
            &mut *tx,
            swarm.id.as_str(),
            Some(&value),
            Some(&serde_json::to_value(principal).unwrap_or_default()),
        )
        .await
        .map_err(unavailable)?;
        Ok(view(swarm.id.as_str(), Some(&value)))
    }

    /// The swarm's hands declaration, or `null`.
    pub async fn get_hands(&self, principal: &Principal, id: &SwarmId) -> Result<Value, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let caller = crate::admission::caller_context(&mut tx, principal).await;
        let swarm = load_swarm(&mut tx, id).await?;
        authorize_swarm(&self.deps, principal, Action::SwarmRead, &swarm, &caller).await?;
        let head = swarm_hands::get(&mut tx, swarm.id.as_str())
            .await
            .map_err(unavailable)?;
        let hands = head.as_ref().and_then(|h| h.hands.clone());
        let mut out = view(swarm.id.as_str(), hands.as_ref());
        if let Some(sandbox) = head.and_then(|h| h.sandbox_id) {
            let slots = swarm_hands::slots(&mut tx, &sandbox)
                .await
                .map_err(unavailable)?;
            out["sandbox"] = json!(sandbox);
            out["slots"] = json!(
                slots
                    .iter()
                    .map(|s| json!({"slot": s.slot, "state": s.state, "alias": s.alias}))
                    .collect::<Vec<_>>()
            );
        }
        Ok(out)
    }

    /// Removes the swarm's hands; the sweeper then takes the pod down.
    pub async fn delete_hands(
        &self,
        principal: &Principal,
        id: &SwarmId,
    ) -> Result<Value, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let caller = crate::admission::caller_context(&mut tx, principal).await;
        let swarm = lock_swarm(&mut tx, id).await?;
        authorize_swarm(&self.deps, principal, Action::SwarmManage, &swarm, &caller).await?;
        swarm_hands::declare(&mut tx, swarm.id.as_str(), None, None)
            .await
            .map_err(unavailable)?;
        tx.commit().await.map_err(unavailable)?;
        Ok(view(swarm.id.as_str(), None))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_declaration_names_a_class_and_distinct_valid_roles() {
        let ok = SwarmHands {
            class: "swarm-vm".into(),
            roles: vec!["builder".into(), "reviewer".into()],
        };
        assert!(hands_problems(&ok).is_empty());
        let bad = SwarmHands {
            class: String::new(),
            roles: vec!["builder".into(), "builder".into(), "Bad Role".into()],
        };
        let issues = hands_problems(&bad);
        assert_eq!(issues.len(), 3, "{issues:?}");
        let none = SwarmHands {
            class: "swarm-vm".into(),
            roles: Vec::new(),
        };
        assert_eq!(hands_problems(&none).len(), 1);
    }
}
