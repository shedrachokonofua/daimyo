//! Outbox events for workflow runs, steps and approvals (§12.1, §12.2).
//!
//! Every state change inserts one CloudEvent into `outbox` in the same
//! transaction. Subjects follow §12.2: workflow events live under
//! `daimyo.<org>.workflows.<project>.<workflow>.<run>.>` and approvals
//! under `daimyo.<org>.approvals.>`. Each event's `sequence` is its
//! resource's next one (§12.1): a run's state and step events share the
//! run's counter, an approval has its own.
//!
//! An event is one broker message, so large step results travel as a
//! reference and long errors as a prefix
//! (`docs/specs/workflow-event-output.md`). The database keeps both whole.

use std::borrow::Cow;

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

/// The largest step output, in bytes of compact JSON, that a step event
/// carries inline. It leaves 64 KiB of the broker's 1 MiB message limit for
/// the rest of the event.
const OUTPUT_INLINE_LIMIT: usize = 983_040;

/// The longest error or failure, in UTF-8 bytes, that an event carries,
/// [`TRUNCATION_MARKER`] included.
const ERROR_LIMIT: usize = 8_192;

const TRUNCATION_MARKER: &str = "...[truncated]";

/// The value a step event reports as its output. The kind decides which read
/// returns it when it is too large to travel inline.
#[derive(Clone, Copy)]
pub(crate) enum StepOutput<'a> {
    /// The stored output of the step attempt.
    Result(&'a Value),
    /// A visit just appended to a machine step attempt's `input.visits`.
    MachineVisit(&'a Value),
}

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
fn run_data(id: &str, workflow: &str, state: &str, failure: Option<&str>) -> Value {
    json!({
        "id": id,
        "workflow": workflow,
        "state": state,
        "failure": failure.map(bounded_error),
    })
}

/// Payload of a `daimyo.workflow.step.v1` event.
fn step_data(
    workflow_run_id: &str,
    step_path: &str,
    step_type: &str,
    state: &str,
    attempt: i32,
    output: Option<StepOutput<'_>>,
    error: Option<&str>,
) -> Result<Value, serde_json::Error> {
    let mut inline = None;
    let mut reference = None;
    if let Some(output) = output {
        let (StepOutput::Result(value) | StepOutput::MachineVisit(value)) = output;
        let bytes = json_len(value)?;
        if bytes <= OUTPUT_INLINE_LIMIT {
            inline = Some(value);
        } else {
            reference = Some(match output {
                StepOutput::Result(_) => json!({
                    "path": step_output_path(workflow_run_id, step_path, attempt),
                    "bytes": bytes,
                }),
                // Visits are only readable as part of the run.
                StepOutput::MachineVisit(visit) => json!({
                    "path": format!("/v1/workflow-runs/{workflow_run_id}"),
                    "bytes": bytes,
                    "visit": visit["state"]["visit"],
                }),
            });
        }
    }
    let mut data = json!({
        "workflowRunId": workflow_run_id,
        "stepPath": step_path,
        "type": step_type,
        "state": state,
        "attempt": attempt,
        "output": inline,
        "error": error.map(bounded_error),
    });
    if let Some(reference) = reference {
        data["outputRef"] = reference;
    }
    Ok(data)
}

/// The API path that returns the stored output of one step attempt.
fn step_output_path(run: &str, step_path: &str, attempt: i32) -> String {
    let query = url::form_urlencoded::Serializer::new(String::new())
        .append_pair("stepPath", step_path)
        .append_pair("attempt", &attempt.to_string())
        .finish();
    format!("/v1/workflow-runs/{run}/steps/output?{query}")
}

/// The length of `value` as compact JSON, without building the text.
fn json_len(value: &Value) -> Result<usize, serde_json::Error> {
    struct Count(usize);
    impl std::io::Write for Count {
        fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
            self.0 += buf.len();
            Ok(buf.len())
        }

        fn flush(&mut self) -> std::io::Result<()> {
            Ok(())
        }
    }
    let mut count = Count(0);
    serde_json::to_writer(&mut count, value)?;
    Ok(count.0)
}

/// `error` within [`ERROR_LIMIT`] bytes, cut between characters.
fn bounded_error(error: &str) -> Cow<'_, str> {
    if error.len() <= ERROR_LIMIT {
        return Cow::Borrowed(error);
    }
    let end = error.floor_char_boundary(ERROR_LIMIT - TRUNCATION_MARKER.len());
    Cow::Owned(format!("{}{TRUNCATION_MARKER}", &error[..end]))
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
    output: Option<StepOutput<'_>>,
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
        step_data(run, step_path, step_type, state, attempt, output, error)
            .map_err(into_problem)?,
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

#[cfg(test)]
mod tests {
    use serde_json::{Value, json};

    use super::{
        ERROR_LIMIT, StepOutput, TRUNCATION_MARKER, approval_subject, run_data, run_subject,
        step_data, step_subject,
    };

    fn step(output: Option<StepOutput<'_>>, error: Option<&str>) -> Value {
        step_data(
            "run123",
            "map/item[2]",
            "call",
            "succeeded",
            2,
            output,
            error,
        )
        .expect("event data")
    }

    /// The limit counts the bytes of the JSON text: quotes, escapes and every
    /// byte of a multibyte character.
    #[test]
    fn an_output_travels_inline_up_to_983040_bytes_of_json() {
        // Two quotes, one two-byte escape and one two-byte character.
        for (filler, fits) in [(983_034, true), (983_035, false)] {
            let value = Value::String(format!("\n\u{e9}{}", "a".repeat(filler)));
            let data = step(Some(StepOutput::Result(&value)), None);
            if fits {
                assert!(data["output"] == value, "the value is inline");
                assert!(data.get("outputRef").is_none());
            } else {
                assert!(data["output"].is_null());
                assert_eq!(data["outputRef"]["bytes"], 983_041);
                assert_eq!(
                    data["outputRef"]["path"],
                    "/v1/workflow-runs/run123/steps/output?stepPath=map%2Fitem%5B2%5D&attempt=2"
                );
                assert!(data["outputRef"].get("visit").is_none());
            }
        }
    }

    #[test]
    fn a_missing_or_null_output_has_no_reference() {
        for output in [None, Some(StepOutput::Result(&Value::Null))] {
            let data = step(output, None);
            assert!(data["output"].is_null());
            assert!(data.get("outputRef").is_none());
        }
    }

    #[test]
    fn a_large_machine_visit_refers_to_the_run_and_its_stored_visit_number() {
        let visit = json!({"state": {"visit": 3, "input": "a".repeat(1_100_000)}});
        let data = step(Some(StepOutput::MachineVisit(&visit)), None);
        assert!(data["output"].is_null());
        assert_eq!(data["outputRef"]["path"], "/v1/workflow-runs/run123");
        assert_eq!(data["outputRef"]["visit"], 3);
    }

    #[test]
    fn step_errors_and_run_failures_are_cut_between_characters_at_8192_bytes() {
        let exact = "a".repeat(ERROR_LIMIT);
        // A two-byte character straddles the last byte the prefix may use.
        let cut = ERROR_LIMIT - TRUNCATION_MARKER.len();
        let long = format!("{}\u{e9}{}", "a".repeat(cut - 1), "b".repeat(100));
        let bounded = format!("{}{TRUNCATION_MARKER}", "a".repeat(cut - 1));
        for (error, expected) in [
            (None, None),
            (Some("boom"), Some("boom")),
            (Some(exact.as_str()), Some(exact.as_str())),
            (Some(long.as_str()), Some(bounded.as_str())),
        ] {
            assert!(step(None, error)["error"].as_str() == expected);
            assert!(run_data("run123", "wf", "failed", error)["failure"].as_str() == expected);
        }
    }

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
