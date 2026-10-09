//! Listing and resolving approvals (§11.4).
//!
//! Resolution requires `approval::resolve`, a decision from the approval's
//! allowed list, and form `values` that validate against the approval's JSON
//! Schema. An approval past `expires_at` becomes `expired` and its step fails
//! unless the workflow handles the failure.

use std::sync::Arc;

use daimyo_authz::{Action, AuthzRequest, Resource};
use daimyo_store::approvals::{self, ApprovalRow, ApprovalState};
use daimyo_store::workflow_runs;
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use serde_json::Value;

use crate::admission::AuthzSource;
use crate::engine::WorkflowDeps;
use crate::error::{conflict, denied, into_problem, invalid_input, not_found};
use crate::events::emit_approval;
use crate::view::{ApprovalQuery, ApprovalView, Page, Resolution};

/// Lists and resolves approvals.
pub struct Approvals {
    deps: Arc<WorkflowDeps>,
    authz: Arc<dyn AuthzSource>,
}

impl Approvals {
    /// Approvals over `deps`, authorizing through `authz`.
    pub fn new(deps: Arc<WorkflowDeps>, authz: Arc<dyn AuthzSource>) -> Self {
        Self { deps, authz }
    }

    /// Lists open approvals visible to `principal`.
    ///
    /// `assignee = me` (or an absent assignee) lists the approvals assigned to
    /// the principal's own `sub` and, for users, to each of their groups
    /// (§11.4: assignees are users or groups). An explicit assignee lists
    /// only that `sub` or group. Listing still requires `approval::read`.
    pub async fn list(
        &self,
        principal: &Principal,
        query: ApprovalQuery,
    ) -> Result<Page<ApprovalView>, Problem> {
        let org = query.org.unwrap_or_else(|| principal.org().clone());
        self.authorize(
            principal,
            Action::ApprovalRead,
            Resource::Approval {
                org: org.clone(),
                workflow_run: None,
                id: "*".to_owned(),
                assignees: Vec::new(),
            },
        )
        .await?;
        let assignees: Vec<String> = match query.assignee.as_deref() {
            None | Some("me") => {
                let mut all = vec![principal.sub()];
                if let Principal::User { groups, .. } = principal {
                    all.extend(groups.iter().cloned());
                }
                all
            }
            Some(other) => vec![other.to_owned()],
        };
        let limit = i64::from(query.limit.clamp(1, 100));
        let mut tx = self.deps.store.engine_tx().await.map_err(into_problem)?;
        // One query per assignee (the store filters a single assignee);
        // merged by approval id, newest first. The shared keyset cursor works
        // across assignees because approval ids are global ULIDs.
        let mut merged: std::collections::BTreeMap<String, ApprovalRow> =
            std::collections::BTreeMap::new();
        let mut overflow = false;
        for assignee in &assignees {
            let rows = approvals::list_open(
                &mut tx,
                org.as_str(),
                Some(assignee),
                query.cursor.as_deref(),
                limit + 1,
            )
            .await
            .map_err(into_problem)?;
            overflow = overflow || rows.len() as i64 > limit;
            for row in rows.into_iter().take(limit as usize) {
                merged.entry(row.id.clone()).or_insert(row);
            }
        }
        let mut rows: Vec<ApprovalRow> = merged.into_values().collect();
        rows.sort_by_key(|row| std::cmp::Reverse(row.created_at));
        let mut items = Vec::new();
        for row in rows.iter().take(limit as usize) {
            items.push(ApprovalView::from_row(row)?);
        }
        let next_cursor = (overflow || rows.len() as i64 > limit)
            .then(|| items.last().map(|item| item.id.clone()))
            .flatten();
        Ok(Page { items, next_cursor })
    }

    /// Resolves an open approval with `resolution`.
    ///
    /// The approval must still be open, the decision must be allowed, `values`
    /// must match the form schema, and Cedar must permit `approval::resolve`
    /// for this principal against the approval's assignees. The workflow run is
    /// flagged for advance in the same transaction.
    pub async fn resolve(
        &self,
        principal: &Principal,
        id: &str,
        resolution: Resolution,
    ) -> Result<ApprovalView, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(into_problem)?;
        let Some(approval) = approvals::claim_open(&mut tx, id)
            .await
            .map_err(into_problem)?
        else {
            let existing = approvals::get(&mut tx, id)
                .await
                .map_err(into_problem)?
                .ok_or_else(|| not_found("approval", id))?;
            if existing.state != ApprovalState::Open {
                return Err(conflict(format!(
                    "approval {id} is {}, which is terminal",
                    existing.state
                )));
            }
            return Err(conflict(format!("approval {id} is being resolved")));
        };
        let org = approval.org_id.parse().map_err(into_problem)?;
        let project = approval.project.parse().map_err(into_problem)?;
        let authorizer = self.authz.authorizer(principal.org()).await?;
        let decision = authorizer.authorize(&AuthzRequest {
            principal: principal.clone(),
            action: Action::ApprovalResolve,
            resource: Resource::Approval {
                org,
                workflow_run: Some(approval.workflow_run_id.clone()),
                id: approval.id.clone(),
                assignees: approval.assignees.clone(),
            },
            context: daimyo_authz::AuthzContext::default(),
        });
        if !decision.allowed {
            return Err(denied(&decision.policy_ids));
        }
        if !approval
            .decisions
            .iter()
            .any(|allowed| allowed == &resolution.decision)
        {
            return Err(invalid_input(
                format!("decision {:?} is not allowed", resolution.decision),
                vec![format!("allowed: {}", approval.decisions.join(", "))],
            ));
        }
        validate_values(&approval.form, &resolution.values)?;
        if approval
            .expires_at
            .is_some_and(|at| chrono::Utc::now() >= at)
        {
            approvals::expire(&mut tx, id).await.map_err(into_problem)?;
            emit_approval(
                &mut tx,
                &approval.org_id.parse().map_err(into_problem)?,
                &project,
                &approval.id,
                &approval.workflow_run_id,
                &approval.step_path,
                "expired",
                None,
            )
            .await?;
            workflow_runs::flag_for_advance(&mut tx, &approval.workflow_run_id)
                .await
                .map_err(into_problem)?;
            tx.commit().await.map_err(into_problem)?;
            return Err(conflict(format!("approval {id} has expired")));
        }
        if !approvals::resolve(
            &mut tx,
            id,
            &resolution.decision,
            &resolution.values,
            &principal.sub(),
        )
        .await
        .map_err(into_problem)?
        {
            return Err(conflict(format!("approval {id} is no longer open")));
        }
        emit_approval(
            &mut tx,
            &approval.org_id.parse().map_err(into_problem)?,
            &project,
            &approval.id,
            &approval.workflow_run_id,
            &approval.step_path,
            "resolved",
            Some(&resolution.decision),
        )
        .await?;
        workflow_runs::flag_for_advance(&mut tx, &approval.workflow_run_id)
            .await
            .map_err(into_problem)?;
        let updated = approvals::get(&mut tx, id)
            .await
            .map_err(into_problem)?
            .ok_or_else(|| not_found("approval", id))?;
        let view = ApprovalView::from_row(&updated)?;
        tx.commit().await.map_err(into_problem)?;
        Ok(view)
    }

    async fn authorize(
        &self,
        principal: &Principal,
        action: Action,
        resource: Resource,
    ) -> Result<(), Problem> {
        let authorizer = self.authz.authorizer(principal.org()).await?;
        let decision = authorizer.authorize(&AuthzRequest {
            principal: principal.clone(),
            action,
            resource,
            context: daimyo_authz::AuthzContext::default(),
        });
        if decision.allowed {
            Ok(())
        } else {
            Err(denied(&decision.policy_ids))
        }
    }
}

fn validate_values(schema: &Value, values: &Value) -> Result<(), Problem> {
    let validator = jsonschema::validator_for(schema).map_err(|err| {
        Problem::new(ProblemKind::Unavailable)
            .with_detail(format!("approval form schema failed to compile: {err}"))
    })?;
    let errors: Vec<String> = validator
        .iter_errors(values)
        .map(|err| err.to_string())
        .collect();
    if errors.is_empty() {
        Ok(())
    } else {
        Err(invalid_input(
            "values do not match the approval form",
            errors,
        ))
    }
}
