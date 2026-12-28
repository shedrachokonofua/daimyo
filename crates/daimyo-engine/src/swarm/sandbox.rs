//! A swarm's sandbox declaration (roadmap #17): which sandbox class backs
//! the members of which roles. The pod, the bindings and the calls are the
//! sandbox service's (`daimyo_sandbox::SandboxService::swarm_sandbox_call`).

use daimyo_authz::{Action, Resource};
use daimyo_store::sandboxes::{self, SandboxRow};
use daimyo_store::swarm_sandbox_slots;
use daimyo_store::swarms;
use daimyo_store::workspace_queue;
use daimyo_types::crd::{Quotas, SandboxClassSpec};
use daimyo_types::ids::{OrgName, SwarmId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::swarm::SwarmSandboxSpec;
use serde_json::{Value, json};
use sqlx::PgConnection;

use super::{Swarms, authorize, authorize_swarm, load_swarm, lock_swarm, unavailable};

fn invalid(detail: impl Into<String>) -> Problem {
    Problem::new(ProblemKind::InvalidInput).with_detail(detail.into())
}

/// What is wrong with a declaration's own fields.
pub fn sandbox_problems(sandbox: &SwarmSandboxSpec) -> Vec<String> {
    let mut out = Vec::new();
    if sandbox.class.is_empty() {
        out.push("sandbox.class is required".to_owned());
    }
    if sandbox.roles.is_empty() {
        out.push("sandbox.roles names no role".to_owned());
    }
    let mut seen = std::collections::BTreeSet::new();
    for role in &sandbox.roles {
        if let Err(e) = super::validate_swarm_alias(role) {
            out.push(format!("sandbox.roles {role:?}: {e}"));
        }
        if !seen.insert(role) {
            out.push(format!("sandbox.roles {role:?} is repeated"));
        }
    }
    out
}

fn view(swarm: &str, sandbox: Option<&Value>) -> Value {
    json!({"swarm": swarm, "sandbox": sandbox})
}

fn apply_pod_status(
    out: &mut Value,
    row: Option<&SandboxRow>,
    waiting: Option<(String, Option<String>)>,
) {
    if let Some(row) = row {
        out["podState"] = json!(row.state.as_str());
        out["podUpdatedAt"] = json!(row.updated_at.to_rfc3339());
        if let Some(msg) = &row.failure_message {
            out["failureMessage"] = json!(msg);
        }
    }
    if let Some((waiting_for, reason)) = waiting {
        out["waitingFor"] = json!(waiting_for);
        if let Some(reason) = reason {
            out["waitingReason"] = json!(reason);
        }
    }
}

fn org_quota_json(active: i64, limit: i64) -> Value {
    json!({
        "active": active,
        "limit": limit,
        "full": active >= limit,
    })
}

impl Swarms {
    /// Declares (or replaces) the swarm's sandbox. Needs `swarm::manage` on
    /// the swarm and `sandbox::create` on the class, which must be
    /// swarm-shared. A new class replaces the running pod; new roles apply
    /// to the next pod.
    pub async fn put_sandbox_declaration(
        &self,
        principal: &Principal,
        id: &SwarmId,
        sandbox: &SwarmSandboxSpec,
    ) -> Result<Value, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let caller = crate::admission::caller_context(&mut tx, principal).await;
        let swarm = lock_swarm(&mut tx, id).await?;
        let out = self
            .put_sandbox_in(&mut tx, principal, &caller, &swarm, sandbox)
            .await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(out)
    }

    /// [`Swarms::put_sandbox`] on a locked swarm inside the caller's
    /// transaction.
    pub(crate) async fn put_sandbox_in(
        &self,
        tx: &mut PgConnection,
        principal: &Principal,
        caller: &daimyo_authz::AuthzContext,
        swarm: &swarms::SwarmRow,
        sandbox: &SwarmSandboxSpec,
    ) -> Result<Value, Problem> {
        authorize_swarm(&self.deps, principal, Action::SwarmManage, swarm, caller).await?;
        if swarm.state.is_terminal() {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail(format!("swarm {} is {}", swarm.id, swarm.state)));
        }
        let issues = sandbox_problems(sandbox);
        if !issues.is_empty() {
            return Err(invalid("the sandbox are invalid").with_extra("issues", json!(issues)));
        }
        authorize(
            &self.deps,
            principal,
            Action::SandboxCreate,
            Resource::SandboxClass {
                org: principal.org().clone(),
                class: sandbox.class.clone(),
            },
            caller,
        )
        .await?;
        let class =
            daimyo_store::sandboxes::get_class(&mut *tx, principal.org().as_str(), &sandbox.class)
                .await
                .map_err(unavailable)?
                .ok_or_else(|| {
                    Problem::new(ProblemKind::NotFound)
                        .with_detail(format!("sandbox class {} does not exist", sandbox.class))
                })?;
        if !class.ready {
            return Err(Problem::new(ProblemKind::Conflict)
                .with_detail(format!("sandbox class {} is not ready", sandbox.class)));
        }
        let spec: SandboxClassSpec = serde_json::from_value(class.spec).map_err(|e| {
            invalid(format!(
                "sandbox class {} is unreadable: {e}",
                sandbox.class
            ))
        })?;
        if spec.swarm.is_none() {
            return Err(invalid(format!(
                "sandbox class {} is not swarm-shared (it sets no `swarm`)",
                sandbox.class
            )));
        }
        let value = serde_json::to_value(sandbox).unwrap_or_default();
        swarm_sandbox_slots::declare(
            &mut *tx,
            swarm.id.as_str(),
            Some(&value),
            Some(&serde_json::to_value(principal).unwrap_or_default()),
        )
        .await
        .map_err(unavailable)?;
        Ok(view(swarm.id.as_str(), Some(&value)))
    }

    /// The swarm's sandbox declaration, or `null`.
    pub async fn get_sandbox_declaration(
        &self,
        principal: &Principal,
        id: &SwarmId,
    ) -> Result<Value, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let caller = crate::admission::caller_context(&mut tx, principal).await;
        let swarm = load_swarm(&mut tx, id).await?;
        authorize_swarm(&self.deps, principal, Action::SwarmRead, &swarm, &caller).await?;
        let head = swarm_sandbox_slots::get(&mut tx, swarm.id.as_str())
            .await
            .map_err(unavailable)?;
        let sandbox = head.as_ref().and_then(|h| h.sandbox.clone());
        let mut out = view(swarm.id.as_str(), sandbox.as_ref());
        if let Some(pod) = head.and_then(|h| h.sandbox_id) {
            let slots = swarm_sandbox_slots::slots(&mut tx, &pod)
                .await
                .map_err(unavailable)?;
            let row = sandboxes::get(&mut tx, &pod).await.map_err(unavailable)?;
            let waiting = workspace_queue::waiting(&mut tx, &pod)
                .await
                .map_err(unavailable)?;
            out["pod"] = json!(pod);
            out["slots"] = json!(
                slots
                    .iter()
                    .map(|s| {
                        let mut slot = json!({"slot": s.slot, "state": s.state, "alias": s.alias});
                        if let Some(error) = &s.save_error {
                            slot["saveFailures"] = json!(s.save_failures);
                            slot["saveError"] = json!(error);
                        }
                        if s.is_quarantined() {
                            slot["quarantined"] = json!(true);
                        }
                        slot
                    })
                    .collect::<Vec<_>>()
            );
            apply_pod_status(&mut out, row.as_ref(), waiting);
        }
        if let Ok(org) = OrgName::new(&swarm.org_id) {
            let active = sandboxes::count_active_by_org(&mut tx, &org)
                .await
                .map_err(unavailable)?;
            let quotas: Quotas = daimyo_store::orgs::get(&mut tx, org.as_str())
                .await
                .map_err(unavailable)?
                .and_then(|row| {
                    row.spec
                        .get("quotas")
                        .and_then(|q| serde_json::from_value(q.clone()).ok())
                })
                .unwrap_or_default();
            out["orgQuota"] = org_quota_json(active, i64::from(quotas.concurrent_sandboxes()));
        }
        let rescues =
            swarm_sandbox_slots::rescues(&mut tx, principal.org().as_str(), swarm.id.as_str())
                .await
                .map_err(unavailable)?;
        if !rescues.is_empty() {
            out["rescues"] = json!(rescues);
        }
        Ok(out)
    }

    /// Removes the swarm's sandbox; the sweeper then takes the pod down.
    pub async fn delete_sandbox_declaration(
        &self,
        principal: &Principal,
        id: &SwarmId,
    ) -> Result<Value, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let caller = crate::admission::caller_context(&mut tx, principal).await;
        let swarm = lock_swarm(&mut tx, id).await?;
        authorize_swarm(&self.deps, principal, Action::SwarmManage, &swarm, &caller).await?;
        swarm_sandbox_slots::declare(&mut tx, swarm.id.as_str(), None, None)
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
        let ok = SwarmSandboxSpec {
            class: "swarm-vm".into(),
            roles: vec!["builder".into(), "reviewer".into()],
            push_fence: Default::default(),
        };
        assert!(sandbox_problems(&ok).is_empty());
        let bad = SwarmSandboxSpec {
            class: String::new(),
            roles: vec!["builder".into(), "builder".into(), "Bad Role".into()],
            push_fence: Default::default(),
        };
        let issues = sandbox_problems(&bad);
        assert_eq!(issues.len(), 3, "{issues:?}");
        let none = SwarmSandboxSpec {
            class: "swarm-vm".into(),
            roles: Vec::new(),
            push_fence: Default::default(),
        };
        assert_eq!(sandbox_problems(&none).len(), 1);
        // Pushes are fenced by lease unless the declaration opts out.
        let parsed: SwarmSandboxSpec =
            serde_json::from_value(json!({"class": "c", "roles": ["builder"]})).unwrap();
        assert_eq!(parsed.push_fence, daimyo_types::swarm::PushFence::Lease);
        assert_eq!(
            serde_json::to_value(&parsed).unwrap(),
            json!({"class": "c", "roles": ["builder"]})
        );
        let open: SwarmSandboxSpec = serde_json::from_value(
            json!({"class": "c", "roles": ["builder"], "pushFence": "none"}),
        )
        .unwrap();
        assert_eq!(open.push_fence, daimyo_types::swarm::PushFence::None);
        assert!(
            serde_json::from_value::<SwarmSandboxSpec>(
                json!({"class": "c", "roles": ["b"], "pushFence": "ref"})
            )
            .is_err()
        );
    }

    #[test]
    fn sandbox_preflight_status_fields_capture_wait_failure_and_quota() {
        let now = chrono::Utc::now();
        let row = SandboxRow {
            id: "01POD".into(),
            org_id: "personal".into(),
            class: "cicada-builder".into(),
            owner_kind: sandboxes::OwnerKind::Principal,
            owner: "svc:cicada".into(),
            state: sandboxes::SandboxState::Failed,
            image: Some("img@sha256:00".into()),
            pod: Some("pod-1".into()),
            failure_message: Some("cannot be scheduled".into()),
            expires_at: now,
            labels: json!({}),
            created_at: now,
            updated_at: now,
        };
        let mut out = view("01SWARM", Some(&json!({"class": "cicada-builder"})));
        apply_pod_status(
            &mut out,
            Some(&row),
            Some(("quota".into(), Some("exceeded quota".into()))),
        );
        assert_eq!(out["podState"], "failed");
        assert_eq!(out["podUpdatedAt"], now.to_rfc3339());
        assert_eq!(out["failureMessage"], "cannot be scheduled");
        assert_eq!(out["waitingFor"], "quota");
        assert_eq!(out["waitingReason"], "exceeded quota");
        assert_eq!(
            org_quota_json(10, 10),
            json!({"active": 10, "limit": 10, "full": true})
        );
        assert_eq!(
            org_quota_json(4, 10),
            json!({"active": 4, "limit": 10, "full": false})
        );
    }
}
