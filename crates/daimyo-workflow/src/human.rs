//! Listing and resolving human tasks (§11.4).
//!
//! Resolution requires `humantask::resolve`, a decision from the task's
//! allowed list, and form `values` that validate against the task's JSON
//! Schema. A task past `expires_at` becomes `expired` and its step fails
//! unless the workflow handles the failure.

use std::sync::Arc;

use daimyo_authz::{Action, AuthzRequest, Resource};
use daimyo_store::human_tasks::{self, HumanTaskRow, HumanTaskState};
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
    /// `assignee = me` (or an absent assignee) lists the tasks assigned to
    /// the principal's own `sub` and, for users, to each of their groups
    /// (§11.4: assignees are users or groups). An explicit assignee lists
    /// only that `sub` or group. Listing still requires `humantask::read`.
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
        // merged by task id, newest first. The shared keyset cursor works
        // across assignees because task ids are global ULIDs.
        let mut merged: std::collections::BTreeMap<String, HumanTaskRow> =
            std::collections::BTreeMap::new();
        let mut overflow = false;
        for assignee in &assignees {
            let rows = human_tasks::list_open(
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
        let mut rows: Vec<HumanTaskRow> = merged.into_values().collect();
        rows.sort_by_key(|row| std::cmp::Reverse(row.created_at));
        let mut items = Vec::new();
        for row in rows.iter().take(limit as usize) {
            items.push(HumanTaskView::from_row(row)?);
        }
        let next_cursor = (overflow || rows.len() as i64 > limit)
            .then(|| items.last().map(|item| item.id.clone()))
            .flatten();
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
