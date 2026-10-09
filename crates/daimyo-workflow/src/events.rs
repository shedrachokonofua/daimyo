//! Outbox events for workflow runs, steps and human tasks (§12.1, §12.2).
//!
//! Every state change inserts one CloudEvent into `outbox` in the same
//! transaction. Subjects follow §12.2: workflow events live under
//! `daimyo.<org>.workflows.<project>.<workflow>.<run>.>` and human tasks
//! under `daimyo.<org>.humantasks.>`.

use daimyo_store::outbox;
use daimyo_types::events::{CloudEvent, HUMANTASK_V1, WORKFLOW_RUN_V1, WORKFLOW_STEP_V1};
use daimyo_types::ids::{OrgName, ProjectName};
use serde_json::{Value, json};
use sqlx::PgConnection;

use crate::error::into_problem;
use daimyo_types::problem::Problem;

/// Inserts one workflow or human-task event into the outbox.
pub async fn emit(
    conn: &mut PgConnection,
    org: &OrgName,
    project: &ProjectName,
    subject: &str,
    event_type: &str,
    data: Value,
) -> Result<(), Problem> {
    let event = CloudEvent::new(
        daimyo_types::events::source(org, project),
        subject,
        event_type,
        0,
        data,
    );
    let payload = serde_json::to_value(&event).map_err(into_problem)?;
    outbox::insert(conn, org.as_str(), subject, &payload)
        .await
        .map_err(into_problem)?;
    Ok(())
}

/// Subject of a workflow run state event (§12.2).
pub fn run_subject(org: &str, project: &str, workflow: &str, run: &str) -> String {
    format!("daimyo.{org}.workflows.{project}.{workflow}.{run}.state")
}

/// Subject of a workflow step state event (§12.2).
pub fn step_subject(
    org: &str,
    project: &str,
    workflow: &str,
    run: &str,
    step_path: &str,
) -> String {
    format!("daimyo.{org}.workflows.{project}.{workflow}.{run}.step.{step_path}")
}

/// Subject of a human task event (§12.2).
pub fn human_task_subject(org: &str, task: &str) -> String {
    format!("daimyo.{org}.humantasks.{task}")
}

/// Payload of a `daimyo.workflow.run.v1` event.
pub fn run_data(id: &str, workflow: &str, state: &str, failure: Option<&str>) -> Value {
    json!({
        "id": id,
        "workflow": workflow,
        "state": state,
        "failure": failure,
    })
}

/// Payload of a `daimyo.workflow.step.v1` event.
pub fn step_data(
    workflow_run_id: &str,
    step_path: &str,
    step_type: &str,
    state: &str,
    attempt: i32,
    output: Option<&Value>,
    error: Option<&str>,
) -> Value {
    json!({
        "workflowRunId": workflow_run_id,
        "stepPath": step_path,
        "type": step_type,
        "state": state,
        "attempt": attempt,
        "output": output,
        "error": error,
    })
}

/// Payload of a `daimyo.humantask.v1` event.
pub fn human_task_data(
    id: &str,
    workflow_run_id: &str,
    step_path: &str,
    state: &str,
    decision: Option<&str>,
) -> Value {
    json!({
        "id": id,
        "workflowRunId": workflow_run_id,
        "stepPath": step_path,
        "state": state,
        "decision": decision,
    })
}

pub(crate) async fn emit_run(
    conn: &mut PgConnection,
    org: &OrgName,
    project: &ProjectName,
    workflow: &str,
    run: &str,
    state: &str,
    failure: Option<&str>,
) -> Result<(), Problem> {
    emit(
        conn,
        org,
        project,
        &run_subject(org.as_str(), project.as_str(), workflow, run),
        WORKFLOW_RUN_V1,
        run_data(run, workflow, state, failure),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn emit_step(
    conn: &mut PgConnection,
    org: &OrgName,
    project: &ProjectName,
    workflow: &str,
    run: &str,
    step_path: &str,
    step_type: &str,
    state: &str,
    attempt: i32,
    output: Option<&Value>,
    error: Option<&str>,
) -> Result<(), Problem> {
    emit(
        conn,
        org,
        project,
        &step_subject(org.as_str(), project.as_str(), workflow, run, step_path),
        WORKFLOW_STEP_V1,
        step_data(run, step_path, step_type, state, attempt, output, error),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn emit_human_task(
    conn: &mut PgConnection,
    org: &OrgName,
    project: &ProjectName,
    id: &str,
    workflow_run_id: &str,
    step_path: &str,
    state: &str,
    decision: Option<&str>,
) -> Result<(), Problem> {
    emit(
        conn,
        org,
        project,
        &human_task_subject(org.as_str(), id),
        HUMANTASK_V1,
        human_task_data(id, workflow_run_id, step_path, state, decision),
    )
    .await
}
