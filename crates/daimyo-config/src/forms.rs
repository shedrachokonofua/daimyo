//! Inline `configmap://` approval forms at workflow mirror time (P3, §11.4).
//!
//! An `approval` step's `form` may be `{"$ref": "configmap://<name>/<key>"}`.
//! The workflow engine has no kube access, so the controller resolves those
//! references when it mirrors the `Workflow`: the stored row carries the
//! schema, and resolution values validate against it at approval creation. A
//! reference that does not resolve becomes a `Ready=False` condition with
//! reason `SchemaRefMissing` (the revision compiler's reason,
//! [`crate::compile::reason::SCHEMA_REF_MISSING`]) while the row is still
//! mirrored — generation tracking keeps working and the error is visible on
//! the CR.

use daimyo_types::crd::{Condition, StepKind, WorkflowSpec, WorkflowStep};

use crate::compile::{SchemaResolver, reason};

/// Resolves every `configmap://` approval form in `spec` against `schemas`.
///
/// Returns the stored spec and the `SchemaRefMissing` conditions for the
/// references that did not resolve. Forms that are already inline pass through
/// unchanged.
pub async fn resolve_workflow_forms(
    spec: &WorkflowSpec,
    schemas: &dyn SchemaResolver,
) -> (WorkflowSpec, Vec<Condition>) {
    let mut stored = spec.clone();
    let mut conditions = Vec::new();
    resolve_step_list(&mut stored.steps, schemas, &mut conditions).await;
    (stored, conditions)
}

/// Resolves the forms of a step list, including `onFailure` steps.
fn resolve_step_list<'a>(
    steps: &'a mut [WorkflowStep],
    schemas: &'a dyn SchemaResolver,
    conditions: &'a mut Vec<Condition>,
) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
    Box::pin(async move {
        resolve_step_list_inner(steps, schemas, conditions).await;
    })
}

/// The body of [`resolve_step_list`]: recursion goes through the boxed
/// wrapper above, so the future has a fixed size.
async fn resolve_step_list_inner(
    steps: &mut [WorkflowStep],
    schemas: &dyn SchemaResolver,
    conditions: &mut Vec<Condition>,
) {
    for step in steps {
        if let Some(compensation) = step.on_failure.as_mut() {
            // `onFailure` is one boxed step; resolve it by swapping in a clone
            // so the borrow of `step` never overlaps the recursive call.
            let mut one = vec![compensation.as_ref().clone()];
            resolve_step_list(&mut one, schemas, conditions).await;
            if let Some(resolved) = one.into_iter().next() {
                let _ = std::mem::replace(compensation.as_mut(), resolved);
            }
        }
        resolve_kind(&mut step.kind, schemas, conditions).await;
    }
}

/// Resolves the forms of one step kind, recursing into nested graphs.
fn resolve_kind<'a>(
    kind: &'a mut StepKind,
    schemas: &'a dyn SchemaResolver,
    conditions: &'a mut Vec<Condition>,
) -> std::pin::Pin<Box<dyn Future<Output = ()> + Send + 'a>> {
    Box::pin(resolve_kind_inner(kind, schemas, conditions))
}

/// The body of [`resolve_kind`].
async fn resolve_kind_inner(
    kind: &mut StepKind,
    schemas: &dyn SchemaResolver,
    conditions: &mut Vec<Condition>,
) {
    match kind {
        StepKind::Approval(approval) => {
            let Some((name, key)) = form_reference(&approval.form.0) else {
                return;
            };
            match schemas.resolve(name, key).await {
                Ok(Some(schema)) => approval.form = schema.into(),
                Ok(None) | Err(_) => conditions.push(Condition::new(
                    "Ready",
                    "False",
                    reason::SCHEMA_REF_MISSING,
                    format!("approval form configmap://{name}/{key} does not exist"),
                )),
            }
        }
        StepKind::Parallel(step) => {
            for branch in &mut step.branches {
                resolve_step_list(branch, schemas, conditions).await;
            }
        }
        StepKind::Map(step) => resolve_step_list(&mut step.steps, schemas, conditions).await,
        StepKind::Machine(m) => {
            for state in m.states.values_mut() {
                resolve_step_list(&mut state.enter, schemas, conditions).await;
            }
        }
        StepKind::Loop(step) => resolve_step_list(&mut step.steps, schemas, conditions).await,
        StepKind::Condition { then, r#else, .. } => {
            resolve_step_list(then, schemas, conditions).await;
            resolve_step_list(r#else, schemas, conditions).await;
        }
        StepKind::Board(_)
        | StepKind::Await(_)
        | StepKind::Agent(_)
        | StepKind::WaitEvent(_)
        | StepKind::AcquireLease(_)
        | StepKind::Timer(_)
        | StepKind::Workflow(_)
        | StepKind::Call(_)
        | StepKind::Swarm(_) => {}
    }
}

/// The `(name, key)` of a `{"$ref": "configmap://<name>/<key>"}` form.
fn form_reference(form: &serde_json::Value) -> Option<(&str, &str)> {
    form.get("$ref")?
        .as_str()?
        .strip_prefix("configmap://")
        .and_then(|rest| rest.split_once('/'))
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::compile::InMemorySchemas;
    use serde_json::json;

    /// A spec with one `approval` step carrying `form`.
    fn spec_with_form(form: serde_json::Value) -> WorkflowSpec {
        serde_json::from_value(json!({
            "project": "siege",
            "input": {"schema": {"type": "object"}},
            "steps": [{
                "id": "review",
                "approval": {
                    "title": "\"t\"",
                    "assignees": ["user:shdrch"],
                    "form": form,
                    "decisions": ["accept", "reject"]
                }
            }]
        }))
        .expect("spec")
    }

    /// The form of the first step of `stored`, which the tests keep an approval.
    fn first_form(stored: &WorkflowSpec) -> serde_json::Value {
        let StepKind::Approval(approval) = &stored.steps[0].kind else {
            panic!("the first step is an approval");
        };
        approval.form.0.clone()
    }

    #[tokio::test]
    async fn configmap_forms_inline_at_mirror_time() {
        let mut schemas = InMemorySchemas::new();
        schemas.insert(
            "siege-schemas",
            "triage.form.json",
            json!({"type": "object"}),
        );
        let (stored, conditions) = resolve_workflow_forms(
            &spec_with_form(json!({"$ref": "configmap://siege-schemas/triage.form.json"})),
            &schemas,
        )
        .await;
        assert!(conditions.is_empty());
        assert_eq!(first_form(&stored), json!({"type": "object"}));
    }

    #[tokio::test]
    async fn missing_forms_become_schema_ref_missing() {
        let schemas = InMemorySchemas::new();
        let (stored, conditions) = resolve_workflow_forms(
            &spec_with_form(json!({"$ref": "configmap://siege-schemas/nope.json"})),
            &schemas,
        )
        .await;
        assert_eq!(conditions.len(), 1);
        assert_eq!(conditions[0].reason, "SchemaRefMissing");
        assert_eq!(
            first_form(&stored),
            json!({"$ref": "configmap://siege-schemas/nope.json"})
        );
    }

    #[tokio::test]
    async fn inline_forms_pass_through() {
        let schemas = InMemorySchemas::new();
        let (stored, conditions) =
            resolve_workflow_forms(&spec_with_form(json!({"type": "object"})), &schemas).await;
        assert!(conditions.is_empty());
        assert_eq!(first_form(&stored), json!({"type": "object"}));
    }
}
