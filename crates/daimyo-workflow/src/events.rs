//! Outbox events for workflow runs, steps and approvals (§12.1, §12.2).
//!
//! Every state change inserts one CloudEvent into `outbox` in the same
//! transaction. Subjects follow §12.2: workflow events live under
//! `daimyo.<org>.workflows.<project>.<workflow>.<run>.>` and approvals
//! under `daimyo.<org>.approvals.>`. Each event's `sequence` is its
//! resource's next one (§12.1): a run's state and step events share the
//! run's counter, an approval has its own.

use daimyo_store::{approvals, outbox, workflow_runs};
use daimyo_types::events::{
    APPROVAL_V1, CloudEvent, WORKFLOW_RUN_V1, WORKFLOW_STEP_V1, approval_resource, subject_token,
    workflow_run_resource, workflow_step_resource,
};
use daimyo_types::ids::{OrgName, ProjectName};
use serde_json::{Value, json};
use sqlx::PgConnection;

use crate::error::into_problem;
use crate::script::ROOT_PHASE;
use daimyo_types::problem::Problem;

/// Inserts one workflow or approval event into the outbox: published on the
/// NATS `subject`, with the resource path as the envelope `subject` (§12.1).
#[allow(clippy::too_many_arguments)]
async fn emit(
    conn: &mut PgConnection,
    org: &OrgName,
    project: &ProjectName,
    subject: &str,
    resource: &str,
    event_type: &str,
    sequence: i64,
    data: Value,
) -> Result<(), Problem> {
    let event = CloudEvent::new(
        daimyo_types::events::source(org, project),
        resource,
        event_type,
        sequence,
        data,
    );
    let payload = serde_json::to_value(&event).map_err(into_problem)?;
    outbox::insert(conn, org.as_str(), subject, &payload)
        .await
        .map_err(into_problem)?;
    Ok(())
}

/// Subject of a workflow run state event (§12.2). Every name is escaped into a
/// valid token, so no workflow name can produce an invalid subject.
pub fn run_subject(org: &str, project: &str, workflow: &str, run: &str) -> String {
    format!(
        "daimyo.{}.workflows.{}.{}.{}.state",
        subject_token(org),
        subject_token(project),
        subject_token(workflow),
        subject_token(run)
    )
}

/// Subject of a workflow step state event (§12.2).
///
/// A script call outside any phase has the step path `./<index>` (§11.5);
/// the root phase's `.` would leave an empty token in the NATS subject, which
/// no stream can match, so it travels as `_`. The event payload keeps the
/// real step path. Step path separators stay token separators; each token is
/// escaped like every other name.
pub fn step_subject(
    org: &str,
    project: &str,
    workflow: &str,
    run: &str,
    step_path: &str,
) -> String {
    let path = if step_path == ROOT_PHASE {
        "_".to_owned()
    } else {
        match step_path.strip_prefix(&format!("{ROOT_PHASE}/")) {
            Some(rest) => format!("_/{rest}"),
            None => step_path.to_owned(),
        }
    };
    let path = path
        .split('.')
        .map(subject_token)
        .collect::<Vec<_>>()
        .join(".");
    format!(
        "daimyo.{}.workflows.{}.{}.{}.step.{path}",
        subject_token(org),
        subject_token(project),
        subject_token(workflow),
        subject_token(run)
    )
}

/// Subject of an approval event (§12.2).
pub fn approval_subject(org: &str, approval: &str) -> String {
    format!(
        "daimyo.{}.approvals.{}",
        subject_token(org),
        subject_token(approval)
    )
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

/// Payload of a `daimyo.approval.v1` event for a workflow approval.
pub fn approval_data(
    id: &str,
    workflow_run_id: &str,
    step_path: &str,
    state: &str,
    decision: Option<&str>,
) -> Value {
    json!({
        "id": id,
        "kind": "workflow",
        "workflowRunId": workflow_run_id,
        "stepPath": step_path,
        "state": state,
        "decision": decision,
    })
}

/// Payload of a `daimyo.approval.v1` event for a tool approval (§9.4): the
/// parked call it waits on, so a listener can tell it from a workflow step.
pub fn tool_approval_data(
    id: &str,
    task: &str,
    server: Option<&str>,
    tool: &str,
    state: &str,
    decision: Option<&str>,
) -> Value {
    json!({
        "id": id,
        "kind": "tool",
        "taskId": task,
        "server": server,
        "tool": tool,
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
    let sequence = workflow_runs::next_sequence(conn, run)
        .await
        .map_err(into_problem)?;
    emit(
        conn,
        org,
        project,
        &run_subject(org.as_str(), project.as_str(), workflow, run),
        &workflow_run_resource(workflow, run),
        WORKFLOW_RUN_V1,
        sequence,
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
    // Step events share their run's sequence, so one counter orders a run's
    // whole history across its state and step subjects.
    let sequence = workflow_runs::next_sequence(conn, run)
        .await
        .map_err(into_problem)?;
    emit(
        conn,
        org,
        project,
        &step_subject(org.as_str(), project.as_str(), workflow, run, step_path),
        &workflow_step_resource(workflow, run, step_path),
        WORKFLOW_STEP_V1,
        sequence,
        step_data(run, step_path, step_type, state, attempt, output, error),
    )
    .await
}

#[allow(clippy::too_many_arguments)]
pub(crate) async fn emit_approval(
    conn: &mut PgConnection,
    org: &OrgName,
    project: &ProjectName,
    id: &str,
    workflow_run_id: &str,
    step_path: &str,
    state: &str,
    decision: Option<&str>,
) -> Result<(), Problem> {
    let sequence = approvals::next_sequence(conn, id)
        .await
        .map_err(into_problem)?;
    emit(
        conn,
        org,
        project,
        &approval_subject(org.as_str(), id),
        &approval_resource(id),
        APPROVAL_V1,
        sequence,
        approval_data(id, workflow_run_id, step_path, state, decision),
    )
    .await
}

/// Emits one tool approval's `daimyo.approval.v1` event (§9.4).
#[allow(clippy::too_many_arguments)]
pub(crate) async fn emit_tool_approval(
    conn: &mut PgConnection,
    org: &OrgName,
    project: &ProjectName,
    id: &str,
    task: &str,
    server: Option<&str>,
    tool: &str,
    state: &str,
    decision: Option<&str>,
) -> Result<(), Problem> {
    let sequence = approvals::next_sequence(conn, id)
        .await
        .map_err(into_problem)?;
    emit(
        conn,
        org,
        project,
        &approval_subject(org.as_str(), id),
        &approval_resource(id),
        APPROVAL_V1,
        sequence,
        tool_approval_data(id, task, server, tool, state, decision),
    )
    .await
}

#[cfg(test)]
mod tests {
    use super::{approval_subject, run_subject, step_subject};

    /// Every subject token must be non-empty and free of the NATS wildcards,
    /// or no stream matches and the event never publishes (§12.2).
    fn assert_valid_subject(subject: &str) {
        for token in subject.split('.') {
            assert!(!token.is_empty(), "empty token in {subject}");
            assert!(
                !token.contains('*') && !token.contains('>'),
                "wildcard in {subject}"
            );
        }
    }

    #[test]
    fn a_root_phase_script_path_makes_a_valid_subject() {
        let subject = step_subject("org", "proj", "wf", "run", "./0");
        assert_eq!(subject, "daimyo.org.workflows.proj.wf.run.step._/0");
        assert_valid_subject(&subject);
    }

    #[test]
    fn a_named_key_and_phase_paths_stay_valid() {
        assert_valid_subject(&step_subject("org", "proj", "wf", "run", "./fetch"));
        assert_valid_subject(&step_subject("org", "proj", "wf", "run", "review/2"));
        assert_valid_subject(&step_subject("org", "proj", "wf", "run", "review.sub/0"));
        // A graph step path keeps its dots: they are token separators.
        assert_eq!(
            step_subject("org", "proj", "wf", "run", "evaluate.map[0].taskA"),
            "daimyo.org.workflows.proj.wf.run.step.evaluate.map[0].taskA"
        );
    }

    #[test]
    fn a_name_nats_cannot_carry_still_makes_a_valid_subject() {
        let run = run_subject("org", "proj", "Bad Name", "run");
        assert_eq!(run, "daimyo.org.workflows.proj.Bad%20Name.run.state");
        assert!(daimyo_types::events::is_valid_subject(&run));
        let step = step_subject("org", "proj", "wf.x", "run", "./bad key");
        assert_eq!(
            step,
            "daimyo.org.workflows.proj.wf%2Ex.run.step._/bad%20key"
        );
        assert!(daimyo_types::events::is_valid_subject(&step));
        let approval = approval_subject("org", "a b");
        assert_eq!(approval, "daimyo.org.approvals.a%20b");
    }
}

/// Signal history shares the run sequence, so SSE replay observes the same
/// order as the inbox and the winning step.
pub(crate) async fn signal_event(
    c: &mut PgConnection,
    run: &workflow_runs::WorkflowRunRow,
    id: &str,
    status: &str,
    detail: Value,
) -> Result<(), Problem> {
    let seq = workflow_runs::next_sequence(c, &run.id)
        .await
        .map_err(into_problem)?;
    let subject = run_subject(&run.org_id, &run.project, &run.workflow, &run.id);
    emit(
        c,
        &run.org_id.parse().map_err(into_problem)?,
        &run.project.parse().map_err(into_problem)?,
        &format!("{}.signal", subject.trim_end_matches(".state")),
        &workflow_run_resource(&run.workflow, &run.id),
        "daimyo.workflow.signal.v1",
        seq,
        json!({"workflowRunId":run.id,"signalId":id,"status":status,"detail":detail}),
    )
    .await
}
