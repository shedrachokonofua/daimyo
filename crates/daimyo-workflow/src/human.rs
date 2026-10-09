//! Listing and resolving human tasks (§11.4).
//!
//! Resolution requires `humantask::resolve`, a decision from the task's
//! allowed list, and form `values` that validate against the task's JSON
//! Schema. A task past `expires_at` becomes `expired` and its step fails
//! unless the workflow handles the failure.

use std::sync::Arc;

use daimyo_authz::{Action, AuthzRequest, Resource};
use daimyo_store::human_tasks::{self, HumanTaskState};
use daimyo_store::workflow_runs;
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use serde_json::Value;

use crate::admission::AuthzSource;
use crate::engine::WorkflowDeps;
use crate::error::{conflict, denied, into_problem, invalid_input, not_found};
use crate::events::emit_human_task;
use crate::view::{HumanTaskQuery, HumanTaskView, Page, Resolution};

/// Lists and resolves human tasks.
pub struct HumanTasks {
    deps: Arc<WorkflowDeps>,
    authz: Arc<dyn AuthzSource>,
}

impl HumanTasks {
    /// Human tasks over `deps`, authorizing through `authz`.
    pub fn new(deps: Arc<WorkflowDeps>, authz: Arc<dyn AuthzSource>) -> Self {
        Self { deps, authz }
    }

    /// Lists open tasks visible to `principal`.
    ///
    /// `assignee = me` (or an absent assignee) restricts the page to the
    /// principal's own `sub`. Listing still requires `humantask::read`.
    pub async fn list(
        &self,
        principal: &Principal,
        query: HumanTaskQuery,
    ) -> Result<Page<HumanTaskView>, Problem> {
        let org = query.org.unwrap_or_else(|| principal.org().clone());
        self.authorize(
            principal,
            Action::HumanTaskRead,
            Resource::HumanTask {
                org: org.clone(),
                workflow_run: None,
                id: "*".to_owned(),
                assignees: Vec::new(),
            },
        )
        .await?;
        let assignee = match query.assignee.as_deref() {
            None | Some("me") => Some(principal.sub()),
            Some(other) => Some(other.to_owned()),
        };
        let limit = i64::from(query.limit.clamp(1, 100));
        let mut tx = self.deps.store.engine_tx().await.map_err(into_problem)?;
        let rows = human_tasks::list_open(
            &mut tx,
            org.as_str(),
            assignee.as_deref(),
            query.cursor.as_deref(),
            limit + 1,
        )
        .await
        .map_err(into_problem)?;
        let mut items = Vec::new();
        for row in rows.iter().take(limit as usize) {
            items.push(HumanTaskView::from_row(row)?);
        }
        let next_cursor = (rows.len() as i64 > limit).then(|| rows[limit as usize - 1].id.clone());
        Ok(Page { items, next_cursor })
    }

    /// Resolves an open task with `resolution`.
    ///
    /// The task must still be open, the decision must be allowed, `values`
    /// must match the form schema, and Cedar must permit `humantask::resolve`
    /// for this principal against the task's assignees. The workflow run is
    /// flagged for advance in the same transaction.
    pub async fn resolve(
        &self,
        principal: &Principal,
        id: &str,
        resolution: Resolution,
    ) -> Result<HumanTaskView, Problem> {
        let mut tx = self.deps.store.engine_tx().await.map_err(into_problem)?;
        let Some(task) = human_tasks::claim_open(&mut tx, id)
            .await
            .map_err(into_problem)?
        else {
            let existing = human_tasks::get(&mut tx, id)
                .await
                .map_err(into_problem)?
                .ok_or_else(|| not_found("human task", id))?;
            if existing.state != HumanTaskState::Open {
                return Err(conflict(format!(
                    "human task {id} is {}, which is terminal",
                    existing.state
                )));
            }
            return Err(conflict(format!("human task {id} is being resolved")));
        };
        let org = task.org_id.parse().map_err(into_problem)?;
        let project = task.project.parse().map_err(into_problem)?;
        let authorizer = self.authz.authorizer(principal.org()).await?;
        let decision = authorizer.authorize(&AuthzRequest {
            principal: principal.clone(),
            action: Action::HumanTaskResolve,
            resource: Resource::HumanTask {
                org,
                workflow_run: Some(task.workflow_run_id.clone()),
                id: task.id.clone(),
                assignees: task.assignees.clone(),
            },
            context: daimyo_authz::AuthzContext::default(),
        });
        if !decision.allowed {
            return Err(denied(&decision.policy_ids));
        }
        if !task
            .decisions
            .iter()
            .any(|allowed| allowed == &resolution.decision)
        {
            return Err(invalid_input(
                format!("decision {:?} is not allowed", resolution.decision),
                vec![format!("allowed: {}", task.decisions.join(", "))],
            ));
        }
        validate_values(&task.form, &resolution.values)?;
        if task.expires_at.is_some_and(|at| chrono::Utc::now() >= at) {
            human_tasks::expire(&mut tx, id)
                .await
                .map_err(into_problem)?;
            emit_human_task(
                &mut tx,
                &task.org_id.parse().map_err(into_problem)?,
                &project,
                &task.id,
                &task.workflow_run_id,
                &task.step_path,
                "expired",
                None,
            )
            .await?;
            workflow_runs::flag_for_advance(&mut tx, &task.workflow_run_id)
                .await
                .map_err(into_problem)?;
            tx.commit().await.map_err(into_problem)?;
            return Err(conflict(format!("human task {id} has expired")));
        }
        if !human_tasks::resolve(
            &mut tx,
            id,
            &resolution.decision,
            &resolution.values,
            &principal.sub(),
        )
        .await
        .map_err(into_problem)?
        {
            return Err(conflict(format!("human task {id} is no longer open")));
        }
        emit_human_task(
            &mut tx,
            &task.org_id.parse().map_err(into_problem)?,
            &project,
            &task.id,
            &task.workflow_run_id,
            &task.step_path,
            "resolved",
            Some(&resolution.decision),
        )
        .await?;
        workflow_runs::flag_for_advance(&mut tx, &task.workflow_run_id)
            .await
            .map_err(into_problem)?;
        let updated = human_tasks::get(&mut tx, id)
            .await
            .map_err(into_problem)?
            .ok_or_else(|| not_found("human task", id))?;
        let view = HumanTaskView::from_row(&updated)?;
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
            .with_detail(format!("human task form schema failed to compile: {err}"))
    })?;
    let errors: Vec<String> = validator
        .iter_errors(values)
        .map(|err| err.to_string())
        .collect();
    if errors.is_empty() {
        Ok(())
    } else {
        Err(invalid_input(
            "values do not match the human task form",
            errors,
        ))
    }
}
