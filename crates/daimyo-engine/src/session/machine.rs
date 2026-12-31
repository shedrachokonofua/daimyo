//! The `Sessions` API over a session's machine: view, inbox delivery,
//! explain (the host itself is [`crate::machine_host`]).

use daimyo_store::machines::InstanceRow;
use daimyo_store::sessions;
use daimyo_types::ids::SessionId;
use daimyo_types::principal::Principal;
use daimyo_types::problem::Problem;
use serde_json::Value;

use crate::session::{load_row, unavailable};

use crate::machine_host::views::*;
use crate::machine_host::*;

impl super::Sessions {
    async fn machine_row(
        &self,
        principal: &Principal,
        id: &SessionId,
        action: daimyo_authz::Action,
    ) -> Result<(sessions::SessionRow, InstanceRow), Problem> {
        let (row, caller, instance) = {
            let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
            let row = load_row(&mut conn, id).await?;
            let caller = crate::admission::caller_context(&mut conn, principal).await;
            let instance = instance_of(&mut conn, &row.id).await?;
            (row, caller, instance)
        };
        crate::session::authorize_session(&self.deps, principal, action, &row, &caller).await?;
        let instance = instance.ok_or_else(|| no_machine(id))?;
        Ok((row, instance))
    }

    /// `GET /v1/sessions/{id}/machine`: the flat read model (#10).
    pub async fn machine(
        &self,
        principal: &Principal,
        id: &SessionId,
    ) -> Result<MachineView, Problem> {
        let (_, instance) = self
            .machine_row(principal, id, daimyo_authz::Action::SessionRead)
            .await?;
        let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
        view_of(&mut conn, &instance).await
    }

    /// `POST /v1/sessions/{id}/inbox`: delivers a message or signal with the
    /// caller's verified provenance, then settles the machine (#5).
    pub async fn deliver(
        &self,
        principal: &Principal,
        id: &SessionId,
        item: &DeliverItem,
    ) -> Result<Delivered, Problem> {
        self.deliver_with_policy(principal, id, item, false).await
    }

    /// Strict signals must settle in the delivery transaction.
    pub async fn deliver_with_policy(
        &self,
        principal: &Principal,
        id: &SessionId,
        item: &DeliverItem,
        strict: bool,
    ) -> Result<Delivered, Problem> {
        let (row, instance) = self
            .machine_row(principal, id, daimyo_authz::Action::SessionUse)
            .await?;
        if row.state.is_terminal() {
            return Err(crate::session::closed(id));
        }
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let delivered =
            deliver_item(&self.deps, &mut tx, principal, &instance, strict, item).await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(delivered)
    }

    /// `POST /v1/sessions/{id}/machine/explain`: what the machine would do
    /// with its pending inbox plus `probe`, decided by the same kernel and
    /// written nowhere (#10).
    pub async fn explain_machine(
        &self,
        principal: &Principal,
        id: &SessionId,
        probe: Option<&DeliverItem>,
    ) -> Result<Value, Problem> {
        let (_, instance) = self
            .machine_row(principal, id, daimyo_authz::Action::SessionRead)
            .await?;
        let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
        crate::machine_host::triggers::explain_probe(
            &self.deps, &mut conn, &instance, principal, probe,
        )
        .await
    }

    /// `PUT /v1/sessions/{id}/machine/triggers/{name}`: the session's
    /// machine hears matching external events (INV-TRIG-1).
    pub async fn put_trigger(
        &self,
        principal: &Principal,
        id: &SessionId,
        name: &str,
        req: &crate::machine_host::triggers::TriggerSubscription,
    ) -> Result<daimyo_store::machine_triggers::Subscription, Problem> {
        let (sess_row, instance) = self
            .machine_row(principal, id, daimyo_authz::Action::SessionUse)
            .await?;
        if let Some(src) = &req.source
            && matches!(
                src,
                daimyo_types::trigger_source::TriggerSource::McpEvent(_)
                    | daimyo_types::trigger_source::TriggerSource::ObservedRead(_)
            )
        {
            let org: daimyo_types::ids::OrgName = sess_row.org_id.parse().map_err(|_| {
                Problem::new(daimyo_types::problem::ProblemKind::Internal).with_detail("bad org")
            })?;
            let project: daimyo_types::ids::ProjectName =
                sess_row.project.parse().map_err(|_| {
                    Problem::new(daimyo_types::problem::ProblemKind::Internal)
                        .with_detail("bad project")
                })?;
            let agent: daimyo_types::ids::AgentName = sess_row.agent.parse().map_err(|_| {
                Problem::new(daimyo_types::problem::ProblemKind::Internal).with_detail("bad agent")
            })?;
            let is_own_workload = matches!(
                principal,
                Principal::Workload {
                    project: wp,
                    agent: wa,
                    ..
                } if wp == &project && wa == &agent
            );
            if !is_own_workload {
                let authorizer = self.deps.authz.authorizer(&org).await?;
                let decision = authorizer.evaluate(&daimyo_authz::AuthzRequest {
                    principal: principal.clone(),
                    action: daimyo_authz::Action::AgentUseGrants,
                    resource: daimyo_authz::Resource::Agent {
                        org,
                        project,
                        agent,
                    },
                    context: daimyo_authz::AuthzContext::default(),
                });
                if !decision.allowed {
                    return Err(
                        Problem::new(daimyo_types::problem::ProblemKind::PolicyDenied).with_detail(
                            format!(
                                "caller is not authorized for agent::use_grants on {:?}",
                                sess_row.agent
                            ),
                        ),
                    );
                }
            }
        }
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        let sub =
            crate::machine_host::triggers::put_trigger_in(&mut tx, &instance, principal, name, req)
                .await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(sub)
    }

    /// `DELETE /v1/sessions/{id}/machine/triggers/{name}`.
    pub async fn delete_trigger(
        &self,
        principal: &Principal,
        id: &SessionId,
        name: &str,
    ) -> Result<(), Problem> {
        let (_, instance) = self
            .machine_row(principal, id, daimyo_authz::Action::SessionUse)
            .await?;
        let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
        crate::machine_host::triggers::delete_trigger(&mut conn, &instance, name).await
    }
}

impl super::Sessions {
    /// Execution history on the existing host, under its management permission.
    pub async fn execution(
        &self,
        principal: &Principal,
        id: &SessionId,
        request: crate::machine_host::history::Request,
    ) -> Result<Value, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        sessions::lock_state(&mut tx, id)
            .await
            .map_err(unavailable)?
            .ok_or_else(|| super::not_found(id))?;
        let row = load_row(&mut tx, id).await?;
        let caller = crate::admission::caller_context(&mut tx, principal).await;
        super::authorize_session(
            &self.deps,
            principal,
            daimyo_authz::Action::SessionRewind,
            &row,
            &caller,
        )
        .await?;
        if row.state.is_terminal()
            && !matches!(
                request,
                crate::machine_host::history::Request::History { .. }
                    | crate::machine_host::history::Request::Reconcile { .. }
            )
        {
            return Err(super::closed(id));
        }
        let instance = instance_of(&mut tx, &row.id)
            .await?
            .ok_or_else(|| no_machine(id))?;
        daimyo_store::vfs::lock_table(&mut tx, &row.org_id, &row.id)
            .await
            .map_err(unavailable)?;
        let result = crate::machine_host::history::execute(
            &self.deps,
            &mut tx,
            &instance.id,
            principal,
            request,
        )
        .await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(result)
    }

    /// `POST /v1/sessions/{id}/machine/continue`: explicitly transfers ownership
    /// to an authorized successor session machine without renewing expired
    /// authority or resetting budgets (P2).
    pub async fn continue_machine(
        &self,
        principal: &Principal,
        id: &SessionId,
        req: &crate::machine_host::continuation::ContinueMachineRequest,
    ) -> Result<crate::machine_host::continuation::ContinueMachineReport, Problem> {
        let target_id: SessionId = req.target_host_id.parse().map_err(|_| {
            Problem::new(daimyo_types::problem::ProblemKind::InvalidInput)
                .with_detail("targetHostId must be a valid session id")
        })?;
        let (_, predecessor) = self
            .machine_row(principal, id, daimyo_authz::Action::SessionUse)
            .await?;
        let (target_row, target_caller) = {
            let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
            let row = load_row(&mut conn, &target_id).await?;
            let caller = crate::admission::caller_context(&mut conn, principal).await;
            (row, caller)
        };
        crate::session::authorize_session(
            &self.deps,
            principal,
            daimyo_authz::Action::SessionUse,
            &target_row,
            &target_caller,
        )
        .await?;
        if target_row.state == daimyo_types::session::SessionState::Closed {
            return Err(Problem::new(daimyo_types::problem::ProblemKind::Conflict)
                .with_detail("successor session is closed"));
        }
        if target_row.project != predecessor.project {
            return Err(
                Problem::new(daimyo_types::problem::ProblemKind::PolicyDenied)
                    .with_detail("successor session must belong to the same project"),
            );
        }
        let pred_session: daimyo_store::sessions::SessionRow = {
            let mut conn = self.deps.store.engine_conn().await.map_err(unavailable)?;
            load_row(&mut conn, id).await?
        };
        if target_row.agent != pred_session.agent {
            return Err(
                Problem::new(daimyo_types::problem::ProblemKind::PolicyDenied)
                    .with_detail("successor session must run the same agent as the predecessor"),
            );
        }
        let mut tx = self.deps.store.engine_tx().await.map_err(unavailable)?;
        // Revalidate target session grant state before carrying forward machine ceiling.
        let mut revalidated_ceiling = predecessor.ceiling.clone();
        if let Some(gs) = daimyo_store::grant_state::get_session(&mut tx, &target_id)
            .await
            .map_err(unavailable)?
        {
            if gs.drain_state != daimyo_store::grant_state::GrantDrainState::Active {
                return Err(
                    Problem::new(daimyo_types::problem::ProblemKind::PolicyDenied)
                        .with_detail("successor session grants are revoked or draining"),
                );
            }
            if let Some(effective) = gs.effective_grants
                && let Some(obj) = revalidated_ceiling.as_object_mut()
            {
                let allowed_set: std::collections::HashSet<&str> =
                    effective.iter().map(|g| g.name.as_str()).collect();
                // Intersect `Capabilities.grants` (actually enforced by the machine host, N-9).
                let narrowed_names: Vec<Value> = match obj.get("grants").and_then(Value::as_array) {
                    Some(existing) => existing
                        .iter()
                        .filter_map(Value::as_str)
                        .filter(|n| allowed_set.contains(*n))
                        .map(|n| Value::String(n.to_owned()))
                        .collect(),
                    None => effective
                        .iter()
                        .map(|g| Value::String(g.name.clone()))
                        .collect(),
                };
                obj.insert("grants".into(), Value::Array(narrowed_names));
                // Narrow `Capabilities.grantScope` against the successor's effective grants.
                let narrowed_scope = match obj.get("grantScope") {
                    Some(raw_scope) if !raw_scope.is_null() => {
                        let existing_scope: Vec<daimyo_types::crd::GrantSpec> =
                            serde_json::from_value(raw_scope.clone()).map_err(|e| {
                                Problem::new(daimyo_types::problem::ProblemKind::Internal)
                                    .with_detail(format!(
                                        "predecessor ceiling grantScope unreadable: {e}"
                                    ))
                            })?;
                        daimyo_types::grant_scope::narrow_grants(&effective, &existing_scope)
                            .map_err(|detail| {
                                Problem::new(daimyo_types::problem::ProblemKind::PolicyDenied)
                                    .with_detail(format!(
                                        "predecessor grantScope exceeds successor session grants: {detail}"
                                    ))
                            })?
                    }
                    _ => effective,
                };
                obj.insert(
                    "grantScope".into(),
                    serde_json::to_value(narrowed_scope).map_err(|e| {
                        Problem::new(daimyo_types::problem::ProblemKind::Internal)
                            .with_detail(format!("failed encoding narrowed grantScope: {e}"))
                    })?,
                );
                obj.remove("effectiveGrants");
            }
        }
        let report = crate::machine_host::continuation::continue_machine(
            &mut tx,
            &predecessor,
            target_id.as_str(),
            principal,
            &revalidated_ceiling,
            req.lifetime_at,
            chrono::Utc::now(),
        )
        .await?;
        tx.commit().await.map_err(unavailable)?;
        Ok(report)
    }
}
