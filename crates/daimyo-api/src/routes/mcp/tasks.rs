//! MCP Tasks extension (SEP-2663, `io.modelcontextprotocol/tasks`), backed by
//! Daimyo's Postgres tasks, workflow runs, and approvals tables.
//!
//! Completely stateless across API replicas: task IDs encode the backing
//! Daimyo entity (`task:<task_id>` or `wf:<workflow_run_id>`), and every
//! `tasks/get`, `tasks/update`, and `tasks/cancel` call authorizes through
//! Daimyo's Cedar policies before touching state.

use std::borrow::Cow;
use std::collections::BTreeMap;

use chrono::{DateTime, Utc};
use daimyo_engine::TaskView;
use daimyo_store::approvals::{ApprovalKind, ApprovalRow};
use daimyo_types::events::{CloudEvent, TASK_STATE_V1, WORKFLOW_RUN_V1, WORKFLOW_STEP_V1};
use daimyo_types::ids::TaskId;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::task::TaskState;
use daimyo_workflow::{Resolution, WorkflowRunView};
use rmcp::RoleServer;
use rmcp::model::{
    BooleanSchema, CallToolResult, CancelTaskParams, CreateTaskResult, DetailedTask, ElicitRequest,
    ElicitRequestParams, ElicitResult, ElicitationAction, ElicitationSchema, EnumSchema, ErrorCode,
    ErrorData, GetTaskParams, GetTaskResult, InputRequest, InputRequests, IntegerSchema,
    JsonObject, NumberSchema, PrimitiveSchemaDefinition, StringSchema, Task, TaskPayload,
    TaskStatus, UpdateTaskParams,
};
use rmcp::service::RequestContext;
use serde_json::{Value, json};

use super::DaimyoMcp;
use super::events::{ERR_FORBIDDEN, workflow_subject_prefix};

/// Suggested polling interval for non-terminal tasks (2 seconds).
const DEFAULT_POLL_INTERVAL_MS: u64 = 2_000;

/// Parsed SEP-2663 task handle pointing at a Daimyo task or workflow run.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum McpTaskRef {
    Task(TaskId),
    Workflow(String),
}

impl McpTaskRef {
    /// Parses a `task:<task_id>` or `wf:<workflow_run_id>` MCP task identifier.
    pub(super) fn parse(raw: &str) -> Result<Self, ErrorData> {
        if let Some(id) = raw.strip_prefix("task:") {
            let task_id = id.parse::<TaskId>().map_err(|err| {
                ErrorData::invalid_params(format!("invalid task id in {raw:?}: {err}"), None)
            })?;
            return Ok(Self::Task(task_id));
        }
        if let Some(id) = raw.strip_prefix("wf:") {
            if id.is_empty() {
                return Err(ErrorData::invalid_params(
                    format!("empty workflow run id in {raw:?}"),
                    None,
                ));
            }
            return Ok(Self::Workflow(id.to_owned()));
        }
        Err(ErrorData::invalid_params(
            format!("unknown taskId {raw:?}: expected 'task:<id>' or 'wf:<id>'"),
            None,
        ))
    }
}

/// Builds a SEP-2663 `CreateTaskResult` handle for a Daimyo task view.
pub(super) fn create_task_handle_for_task(view: &TaskView) -> CreateTaskResult {
    let status = map_task_state_without_approvals(view.state);
    let mut task = Task::new(
        format!("task:{}", view.id),
        status,
        view.created_at.to_rfc3339(),
        view.updated_at.to_rfc3339(),
    )
    .with_status_message(format!("task {} is {}", view.id, view.state));
    if !status.is_terminal() {
        task = task.with_poll_interval_ms(DEFAULT_POLL_INTERVAL_MS);
    }
    CreateTaskResult::new(task)
}

/// Builds a SEP-2663 `CreateTaskResult` handle from a raw `TaskId` (used by `memory_dream`).
pub(super) fn create_task_handle_for_task_id(
    task_id: &TaskId,
    created_at: DateTime<Utc>,
    status_message: Option<String>,
) -> CreateTaskResult {
    let ts = created_at.to_rfc3339();
    let mut task = Task::new(
        format!("task:{task_id}"),
        TaskStatus::Working,
        ts.clone(),
        ts,
    )
    .with_poll_interval_ms(DEFAULT_POLL_INTERVAL_MS);
    if let Some(msg) = status_message {
        task = task.with_status_message(msg);
    }
    CreateTaskResult::new(task)
}

/// Builds a SEP-2663 `CreateTaskResult` handle for a Daimyo workflow run view.
pub(super) fn create_task_handle_for_workflow(view: &WorkflowRunView) -> CreateTaskResult {
    let status = map_workflow_state_without_approvals(&view.state);
    let mut task = Task::new(
        format!("wf:{}", view.id),
        status,
        view.created_at.to_rfc3339(),
        view.updated_at.to_rfc3339(),
    )
    .with_status_message(format!("workflow run {} is {}", view.id, view.state));
    if !status.is_terminal() {
        task = task.with_poll_interval_ms(DEFAULT_POLL_INTERVAL_MS);
    }
    CreateTaskResult::new(task)
}

/// Produces a concise human-readable summary of a Daimyo CloudEvent for
/// `statusMessage` and `notifications/progress`.
pub(super) fn summarize_cloud_event(event: &CloudEvent) -> String {
    match event.r#type.as_str() {
        TASK_STATE_V1 => {
            let state = event
                .data
                .get("state")
                .and_then(Value::as_str)
                .unwrap_or("unknown");
            if let Some(msg) = event.data.get("failureMessage").and_then(Value::as_str) {
                format!("task state: {state} ({msg})")
            } else {
                format!("task state: {state}")
            }
        }
        WORKFLOW_RUN_V1 => {
            let state = event
                .data
                .get("state")
                .and_then(Value::as_str)
                .unwrap_or("unknown");
            format!("workflow run state: {state}")
        }
        WORKFLOW_STEP_V1 => {
            let step = event
                .data
                .get("stepPath")
                .and_then(Value::as_str)
                .unwrap_or("step");
            let state = event
                .data
                .get("state")
                .and_then(Value::as_str)
                .unwrap_or("unknown");
            format!("workflow step {step}: {state}")
        }
        other => {
            if let Some(msg) = event
                .data
                .get("message")
                .or_else(|| event.data.get("text"))
                .or_else(|| event.data.get("status"))
                .and_then(Value::as_str)
            {
                msg.to_owned()
            } else {
                format!("{other} (#{})", event.sequence)
            }
        }
    }
}

/// SEP-2663 `tasks/get`.
pub(super) async fn get_task(
    mcp: &DaimyoMcp,
    request: GetTaskParams,
    _context: RequestContext<RoleServer>,
) -> Result<GetTaskResult, ErrorData> {
    match McpTaskRef::parse(&request.task_id)? {
        McpTaskRef::Task(task_id) => get_daimyo_task(mcp, &task_id).await,
        McpTaskRef::Workflow(run_id) => get_daimyo_workflow(mcp, &run_id).await,
    }
}

/// SEP-2663 `tasks/update`.
pub(super) async fn update_task(
    mcp: &DaimyoMcp,
    request: UpdateTaskParams,
    _context: RequestContext<RoleServer>,
) -> Result<(), ErrorData> {
    if request.input_responses.is_empty() {
        return Err(ErrorData::invalid_params(
            "inputResponses must contain at least one response",
            None,
        ));
    }
    let (state, principal) = mcp.parts();
    let approvals_svc = state.approvals().ok_or_else(|| {
        ErrorData::internal_error("approval service is unavailable on this server", None)
    })?;

    let open_approvals = match McpTaskRef::parse(&request.task_id)? {
        McpTaskRef::Task(task_id) => {
            state
                .admission()
                .get(principal, &task_id)
                .await
                .map_err(problem_to_task_error)?;
            let mut tx =
                state.store().engine_tx().await.map_err(|err| {
                    ErrorData::internal_error(format!("database error: {err}"), None)
                })?;
            daimyo_store::approvals::list_open_by_task(&mut tx, task_id.as_str())
                .await
                .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?
        }
        McpTaskRef::Workflow(run_id) => {
            let wf = state.workflow_admission().ok_or_else(|| {
                ErrorData::internal_error("workflow admission is unavailable on this server", None)
            })?;
            wf.get(principal, &run_id)
                .await
                .map_err(problem_to_task_error)?;
            let mut tx =
                state.store().engine_tx().await.map_err(|err| {
                    ErrorData::internal_error(format!("database error: {err}"), None)
                })?;
            daimyo_store::approvals::list_open_by_run(&mut tx, &run_id)
                .await
                .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?
        }
    };

    let open_by_id: BTreeMap<&str, &ApprovalRow> = open_approvals
        .iter()
        .map(|row| (row.id.as_str(), row))
        .collect();

    // Validate all responses before resolving any, so a malformed response fails cleanly.
    let mut parsed_resolutions = Vec::with_capacity(request.input_responses.len());
    for (approval_id, raw_response) in &request.input_responses {
        let Some(approval) = open_by_id.get(approval_id.as_str()) else {
            return Err(ErrorData::invalid_params(
                format!(
                    "approval {approval_id:?} is not an open input request of task {}",
                    request.task_id
                ),
                None,
            ));
        };
        let (decision, values, note) = parse_elicit_response(approval, raw_response)?;
        parsed_resolutions.push((approval_id.clone(), decision, values, note));
    }

    for (approval_id, decision, values, note) in parsed_resolutions {
        approvals_svc
            .resolve_with_note(
                principal,
                &approval_id,
                Resolution { decision, values },
                note,
            )
            .await
            .map_err(problem_to_task_error)?;
    }

    Ok(())
}

/// SEP-2663 `tasks/cancel`.
pub(super) async fn cancel_task(
    mcp: &DaimyoMcp,
    request: CancelTaskParams,
    _context: RequestContext<RoleServer>,
) -> Result<(), ErrorData> {
    let (state, principal) = mcp.parts();
    match McpTaskRef::parse(&request.task_id)? {
        McpTaskRef::Task(task_id) => {
            state
                .admission()
                .cancel(principal, &task_id, None)
                .await
                .map_err(problem_to_task_error)?;
            Ok(())
        }
        McpTaskRef::Workflow(run_id) => {
            let wf = state.workflow_admission().ok_or_else(|| {
                ErrorData::internal_error("workflow admission is unavailable on this server", None)
            })?;
            wf.cancel(principal, &run_id)
                .await
                .map_err(problem_to_task_error)?;
            Ok(())
        }
    }
}

async fn get_daimyo_task(mcp: &DaimyoMcp, task_id: &TaskId) -> Result<GetTaskResult, ErrorData> {
    let (state, principal) = mcp.parts();
    let view = state
        .admission()
        .get(principal, task_id)
        .await
        .map_err(problem_to_task_error)?;

    let mut tx = state
        .store()
        .engine_tx()
        .await
        .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?;
    let open_approvals = daimyo_store::approvals::list_open_by_task(&mut tx, task_id.as_str())
        .await
        .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?;
    let latest_event = daimyo_store::task_events::latest_for_task(&mut tx, task_id)
        .await
        .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?;
    drop(tx);

    let (payload, status_message) = if !open_approvals.is_empty()
        && (!view.state.is_terminal() || view.state == TaskState::NeedsReview)
    {
        let input_requests = approvals_to_input_requests(&open_approvals);
        let msg = if open_approvals.len() == 1 {
            format!("awaiting approval: {}", open_approvals[0].title)
        } else {
            format!("awaiting {} approvals", open_approvals.len())
        };
        (TaskPayload::InputRequired { input_requests }, Some(msg))
    } else {
        match view.state {
            TaskState::Pending
            | TaskState::Admitted
            | TaskState::Starting
            | TaskState::Running
            | TaskState::Canceling => {
                let msg = latest_event
                    .as_ref()
                    .map(|row| summarize_cloud_event(&row.event))
                    .unwrap_or_else(|| format!("task {} is {}", view.id, view.state));
                (TaskPayload::Working, Some(msg))
            }
            TaskState::Succeeded => {
                let structured = serde_json::to_value(&view).unwrap_or(Value::Null);
                let result = call_tool_result_object(CallToolResult::structured(structured));
                (
                    TaskPayload::Completed { result },
                    Some(format!("task {} succeeded", view.id)),
                )
            }
            TaskState::Canceled => (
                TaskPayload::Cancelled,
                Some(format!("task {} was canceled", view.id)),
            ),
            TaskState::Failed
            | TaskState::TimedOut
            | TaskState::Lost
            | TaskState::Rejected
            | TaskState::NeedsReview => {
                let message = view
                    .failure_message
                    .clone()
                    .or_else(|| view.blocked.as_ref().map(|b| b.reason.clone()))
                    .or_else(|| view.failure_reason.map(|r| r.default_message().to_owned()))
                    .unwrap_or_else(|| format!("task {} ended in state {}", view.id, view.state));
                let error_val = json!({
                    "code": -32000,
                    "message": message,
                    "data": {
                        "taskId": view.id,
                        "state": view.state,
                        "failureReason": view.failure_reason,
                        "failureMessage": view.failure_message,
                        "blocked": view.blocked,
                    }
                });
                let error = serde_json::from_value::<JsonObject>(error_val).unwrap_or_default();
                (TaskPayload::Failed { error }, Some(message))
            }
        }
    };

    let status = payload.status();
    let mut task = Task::new(
        format!("task:{}", view.id),
        status,
        view.created_at.to_rfc3339(),
        view.updated_at.to_rfc3339(),
    );
    if let Some(msg) = status_message {
        task = task.with_status_message(msg);
    }
    if !status.is_terminal() {
        task = task.with_poll_interval_ms(DEFAULT_POLL_INTERVAL_MS);
    }
    Ok(GetTaskResult::new(DetailedTask::new(task, payload)))
}

async fn get_daimyo_workflow(mcp: &DaimyoMcp, run_id: &str) -> Result<GetTaskResult, ErrorData> {
    let (state, principal) = mcp.parts();
    let wf = state.workflow_admission().ok_or_else(|| {
        ErrorData::internal_error("workflow admission is unavailable on this server", None)
    })?;
    let view = wf
        .get(principal, run_id)
        .await
        .map_err(problem_to_task_error)?;

    let prefix = workflow_subject_prefix(
        view.org.as_str(),
        view.project.as_str(),
        &view.workflow,
        &view.id,
    );
    let mut tx = state
        .store()
        .engine_tx()
        .await
        .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?;
    let open_approvals = daimyo_store::approvals::list_open_by_run(&mut tx, run_id)
        .await
        .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?;
    let latest_event =
        daimyo_store::outbox::latest_workflow_event(&mut tx, view.org.as_str(), &prefix)
            .await
            .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?;
    drop(tx);

    let is_running = matches!(view.state.as_str(), "pending" | "running");
    let (payload, status_message) = if !open_approvals.is_empty() && is_running {
        let input_requests = approvals_to_input_requests(&open_approvals);
        let msg = if open_approvals.len() == 1 {
            format!("awaiting approval: {}", open_approvals[0].title)
        } else {
            format!("awaiting {} approvals", open_approvals.len())
        };
        (TaskPayload::InputRequired { input_requests }, Some(msg))
    } else {
        match view.state.as_str() {
            "pending" | "running" => {
                let msg = latest_event
                    .as_ref()
                    .and_then(|ev| serde_json::from_value::<CloudEvent>(ev.event.clone()).ok())
                    .map(|ce| summarize_cloud_event(&ce))
                    .unwrap_or_else(|| format!("workflow run {} is {}", view.id, view.state));
                (TaskPayload::Working, Some(msg))
            }
            "succeeded" => {
                let structured = serde_json::to_value(&view).unwrap_or(Value::Null);
                let result = call_tool_result_object(CallToolResult::structured(structured));
                (
                    TaskPayload::Completed { result },
                    Some(format!("workflow run {} succeeded", view.id)),
                )
            }
            "canceled" => (
                TaskPayload::Cancelled,
                Some(format!("workflow run {} was canceled", view.id)),
            ),
            _ => {
                let message = view.failure.clone().unwrap_or_else(|| {
                    format!("workflow run {} ended in state {}", view.id, view.state)
                });
                let error_val = json!({
                    "code": -32000,
                    "message": message,
                    "data": {
                        "workflowRunId": view.id,
                        "workflow": view.workflow,
                        "state": view.state,
                        "failure": view.failure,
                    }
                });
                let error = serde_json::from_value::<JsonObject>(error_val).unwrap_or_default();
                (TaskPayload::Failed { error }, Some(message))
            }
        }
    };

    let status = payload.status();
    let mut task = Task::new(
        format!("wf:{}", view.id),
        status,
        view.created_at.to_rfc3339(),
        view.updated_at.to_rfc3339(),
    );
    if let Some(msg) = status_message {
        task = task.with_status_message(msg);
    }
    if !status.is_terminal() {
        task = task.with_poll_interval_ms(DEFAULT_POLL_INTERVAL_MS);
    }
    Ok(GetTaskResult::new(DetailedTask::new(task, payload)))
}

fn map_task_state_without_approvals(state: TaskState) -> TaskStatus {
    match state {
        TaskState::Pending
        | TaskState::Admitted
        | TaskState::Starting
        | TaskState::Running
        | TaskState::Canceling => TaskStatus::Working,
        TaskState::Succeeded => TaskStatus::Completed,
        TaskState::Canceled => TaskStatus::Cancelled,
        TaskState::Failed
        | TaskState::TimedOut
        | TaskState::Lost
        | TaskState::Rejected
        | TaskState::NeedsReview => TaskStatus::Failed,
    }
}

fn map_workflow_state_without_approvals(state: &str) -> TaskStatus {
    match state {
        "pending" | "running" => TaskStatus::Working,
        "succeeded" => TaskStatus::Completed,
        "canceled" => TaskStatus::Cancelled,
        _ => TaskStatus::Failed,
    }
}

fn call_tool_result_object(result: CallToolResult) -> JsonObject {
    serde_json::to_value(result)
        .ok()
        .and_then(|v| v.as_object().cloned())
        .unwrap_or_default()
}

/// Converts open Daimyo approvals into SEP-2663 `InputRequests` keyed by `approval_id`.
fn approvals_to_input_requests(approvals: &[ApprovalRow]) -> InputRequests {
    let mut map = InputRequests::new();
    for approval in approvals {
        map.insert(
            approval.id.clone(),
            InputRequest::Elicitation(approval_to_elicit_request(approval)),
        );
    }
    map
}

/// Builds a form `ElicitRequest` describing one open tool or workflow approval.
pub(super) fn approval_to_elicit_request(approval: &ApprovalRow) -> ElicitRequest {
    let mut message = approval.title.clone();
    if let Some(desc) = approval.description.as_deref().filter(|d| !d.is_empty()) {
        message.push_str("\n\n");
        message.push_str(desc);
    }
    match approval.kind {
        ApprovalKind::Tool => {
            let tool_name = match (&approval.server, &approval.tool) {
                (Some(server), Some(tool)) => format!("{server}/{tool}"),
                (None, Some(tool)) => tool.clone(),
                _ => "unknown".to_owned(),
            };
            message.push_str(&format!("\nTool: {tool_name}"));
            if let Some(args) = &approval.arguments
                && let Ok(pretty) = serde_json::to_string(args)
            {
                message.push_str(&format!("\nArguments: {pretty}"));
            }
        }
        ApprovalKind::Workflow => {
            if !approval.step_path.is_empty() {
                message.push_str(&format!("\nStep: {}", approval.step_path));
            }
        } // A machine's approval says what it asks in its title and message.
        ApprovalKind::Machine => {}
    }

    let decisions = if approval.decisions.is_empty() {
        vec!["approve".to_owned(), "deny".to_owned()]
    } else {
        approval.decisions.clone()
    };

    let mut properties: BTreeMap<String, PrimitiveSchemaDefinition> = BTreeMap::new();
    let mut required = vec!["decision".to_owned()];

    let decision_enum = EnumSchema::builder(decisions.clone())
        .description(Cow::Owned(format!(
            "Allowed decisions: {}",
            decisions.join(", ")
        )))
        .build();
    properties.insert(
        "decision".to_owned(),
        PrimitiveSchemaDefinition::Enum(decision_enum),
    );

    properties.insert(
        "note".to_owned(),
        PrimitiveSchemaDefinition::String(StringSchema::new().description(Cow::Borrowed(
            "Optional note or reason (returned to the agent on deny)",
        ))),
    );

    // Include workflow approval form fields (primitive fields directly; complex fields as JSON text).
    if let Some(form_props) = approval.form.get("properties").and_then(Value::as_object) {
        let form_required: Vec<&str> = approval
            .form
            .get("required")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .collect();
        for (prop_name, prop_schema) in form_props {
            if prop_name == "decision" || prop_name == "note" {
                continue;
            }
            let def = json_schema_to_primitive(prop_schema);
            properties.insert(prop_name.clone(), def);
            if form_required.contains(&prop_name.as_str()) {
                required.push(prop_name.clone());
            }
        }
    }

    let requested_schema = ElicitationSchema::new(properties)
        .with_required(required)
        .with_title(Cow::Owned(approval.title.clone()));

    ElicitRequest::new(ElicitRequestParams::FormElicitationParams {
        meta: None,
        message,
        requested_schema,
    })
}

fn json_schema_to_primitive(schema: &Value) -> PrimitiveSchemaDefinition {
    let description = schema
        .get("description")
        .and_then(Value::as_str)
        .map(|s| Cow::Owned(s.to_owned()));
    if let Some(values) = schema.get("enum").and_then(Value::as_array) {
        let strs: Vec<String> = values
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect();
        if !strs.is_empty() {
            let mut builder = EnumSchema::builder(strs);
            if let Some(desc) = description {
                builder = builder.description(desc);
            }
            return PrimitiveSchemaDefinition::Enum(builder.build());
        }
    }
    match schema.get("type").and_then(Value::as_str) {
        Some("boolean") => {
            let mut s = BooleanSchema::new();
            if let Some(desc) = description {
                s = s.description(desc);
            }
            PrimitiveSchemaDefinition::Boolean(s)
        }
        Some("integer") => {
            let mut s = IntegerSchema::new();
            if let Some(desc) = description {
                s = s.description(desc);
            }
            PrimitiveSchemaDefinition::Integer(s)
        }
        Some("number") => {
            let mut s = NumberSchema::new();
            if let Some(desc) = description {
                s = s.description(desc);
            }
            PrimitiveSchemaDefinition::Number(s)
        }
        _ => {
            let mut s = StringSchema::new();
            if let Some(desc) = description {
                s = s.description(desc);
            }
            PrimitiveSchemaDefinition::String(s)
        }
    }
}

/// Parses one SEP-2663 `inputResponses[approval_id]` (`ElicitResult`) into
/// `(decision, values, note)` suitable for `Approvals::resolve_with_note`.
pub(super) fn parse_elicit_response(
    approval: &ApprovalRow,
    raw: &Value,
) -> Result<(String, Value, Option<String>), ErrorData> {
    let elicit: ElicitResult = serde_json::from_value(raw.clone()).map_err(|err| {
        ErrorData::invalid_params(
            format!(
                "input response for approval {} is not a valid ElicitResult: {err}",
                approval.id
            ),
            None,
        )
    })?;

    match elicit.action {
        ElicitationAction::Decline | ElicitationAction::Cancel => {
            let decision = pick_deny_decision(&approval.decisions);
            let note = elicit
                .content
                .as_ref()
                .and_then(|c| c.get("note"))
                .and_then(Value::as_str)
                .map(str::to_owned);
            Ok((decision, json!({}), note))
        }
        ElicitationAction::Accept => {
            let mut content = match elicit.content {
                Some(Value::Object(map)) => map,
                None => serde_json::Map::new(),
                Some(_) => {
                    return Err(ErrorData::invalid_params(
                        "elicitation accept content must be a JSON object",
                        None,
                    ));
                }
            };

            let raw_decision = content
                .remove("decision")
                .and_then(|v| v.as_str().map(str::to_owned));
            let decision = match raw_decision {
                Some(d) => normalize_decision(&d, &approval.decisions),
                None => default_accept_decision(&approval.decisions).ok_or_else(|| {
                    ErrorData::invalid_params(
                        format!(
                            "elicitation accept content for approval {} must include 'decision' (allowed: {})",
                            approval.id,
                            approval.decisions.join(", ")
                        ),
                        None,
                    )
                })?,
            };

            let note = match content.remove("note") {
                None | Some(Value::Null) => None,
                Some(Value::String(s)) => Some(s),
                Some(_) => {
                    return Err(ErrorData::invalid_params(
                        "elicitation 'note' field must be a string",
                        None,
                    ));
                }
            };

            let values = if let Some(nested) = content.remove("values") {
                if !nested.is_object() {
                    return Err(ErrorData::invalid_params(
                        "elicitation 'values' field must be a JSON object",
                        None,
                    ));
                }
                nested
            } else {
                // Convert any remaining top-level fields into form values, decoding
                // JSON strings when the approval form schema expects object/array.
                let form_props = approval.form.get("properties").and_then(Value::as_object);
                let mut out = serde_json::Map::new();
                for (k, v) in content {
                    let coerced = match (
                        form_props
                            .and_then(|p| p.get(&k))
                            .and_then(|s| s.get("type"))
                            .and_then(Value::as_str),
                        &v,
                    ) {
                        (Some("object" | "array"), Value::String(text)) => {
                            serde_json::from_str::<Value>(text).unwrap_or(v)
                        }
                        _ => v,
                    };
                    out.insert(k, coerced);
                }
                Value::Object(out)
            };

            Ok((decision, values, note))
        }
        _ => Err(ErrorData::invalid_params(
            "unsupported elicitation action",
            None,
        )),
    }
}

fn pick_deny_decision(allowed: &[String]) -> String {
    if allowed.iter().any(|d| d == "deny") {
        return "deny".to_owned();
    }
    if allowed.iter().any(|d| d == "reject") {
        return "reject".to_owned();
    }
    allowed.last().cloned().unwrap_or_else(|| "deny".to_owned())
}

fn normalize_decision(decision: &str, allowed: &[String]) -> String {
    if allowed.iter().any(|d| d == decision) {
        return decision.to_owned();
    }
    // Map generic "approve" onto tool approval's "allow_once", and "deny" onto "reject".
    if decision == "approve" && allowed.iter().any(|d| d == "allow_once") {
        return "allow_once".to_owned();
    }
    if decision == "deny" && allowed.iter().any(|d| d == "reject") {
        return "reject".to_owned();
    }
    decision.to_owned()
}

fn default_accept_decision(allowed: &[String]) -> Option<String> {
    if allowed.len() == 1 {
        return Some(allowed[0].clone());
    }
    for preferred in ["allow_once", "approve"] {
        if allowed.iter().any(|d| d == preferred) {
            return Some(preferred.to_owned());
        }
    }
    None
}

/// Maps a Daimyo [`Problem`] from task/workflow/approval APIs into an MCP JSON-RPC [`ErrorData`].
fn problem_to_task_error(problem: Problem) -> ErrorData {
    let message = problem
        .detail
        .clone()
        .unwrap_or_else(|| problem.title.clone());
    let data = Some(problem.to_json());
    match problem.kind {
        ProblemKind::PolicyDenied => ErrorData::new(ErrorCode(ERR_FORBIDDEN), message, data),
        ProblemKind::NotFound | ProblemKind::InvalidInput | ProblemKind::Conflict => {
            ErrorData::invalid_params(message, data)
        }
        _ => ErrorData::internal_error(message, data),
    }
}

#[cfg(test)]
mod tests {
    use chrono::Utc;
    use daimyo_store::approvals::ApprovalState;

    use super::*;

    fn sample_tool_approval() -> ApprovalRow {
        ApprovalRow {
            id: "01JABCDEFGHJKMNPQRSTVWXYZ0".to_owned(),
            org_id: "seven30".to_owned(),
            project: "marrow".to_owned(),
            kind: ApprovalKind::Tool,
            workflow_run_id: String::new(),
            step_path: String::new(),
            title: "Tool approval: github/create_issue".to_owned(),
            description: None,
            assignees: vec!["user:alice".to_owned()],
            form: json!({}),
            decisions: vec![
                "allow_once".to_owned(),
                "allow_session".to_owned(),
                "deny".to_owned(),
            ],
            state: ApprovalState::Open,
            decision: None,
            values: None,
            resolved_by: None,
            note: None,
            scope: None,
            task_id: Some("01JABCDEFGHJKMNPQRSTVWXYZ1".to_owned()),
            session_id: None,
            server: Some("github".to_owned()),
            tool: Some("create_issue".to_owned()),
            arguments: Some(json!({"repo": "acme/web"})),
            job_id: None,
            job_generation: None,
            expires_at: None,
            created_at: Utc::now(),
            updated_at: Utc::now(),
            resolved_at: None,
        }
    }

    fn sample_workflow_approval() -> ApprovalRow {
        let mut row = sample_tool_approval();
        row.kind = ApprovalKind::Workflow;
        row.workflow_run_id = "01JABCDEFGHJKMNPQRSTVWXYZ9".to_owned();
        row.step_path = "deploy.review".to_owned();
        row.title = "Approve production deploy".to_owned();
        row.description = Some("Verify changelog before rollout.".to_owned());
        row.task_id = None;
        row.server = None;
        row.tool = None;
        row.arguments = None;
        row.decisions = vec!["approve".to_owned(), "reject".to_owned()];
        row.form = json!({
            "type": "object",
            "required": ["ticket"],
            "properties": {
                "ticket": { "type": "string", "description": "Change ticket ID" },
                "dryRun": { "type": "boolean" }
            }
        });
        row
    }

    #[test]
    fn task_ref_parses_task_and_workflow_prefixes() {
        let ulid = ulid::Ulid::nil().to_string();
        let parsed = McpTaskRef::parse(&format!("task:{ulid}")).unwrap();
        assert_eq!(parsed, McpTaskRef::Task(ulid.parse().unwrap()));

        let wf = McpTaskRef::parse("wf:run-123").unwrap();
        assert_eq!(wf, McpTaskRef::Workflow("run-123".to_owned()));

        assert!(McpTaskRef::parse("bad:123").is_err());
        assert!(McpTaskRef::parse("task:not-a-ulid").is_err());
        assert!(McpTaskRef::parse("wf:").is_err());
    }

    #[test]
    fn tool_approval_builds_valid_elicit_request_and_parses_responses() {
        let approval = sample_tool_approval();
        let req = approval_to_elicit_request(&approval);
        let serialized = serde_json::to_value(&req).unwrap();
        assert_eq!(serialized["method"], "elicitation/create");
        let msg = serialized["params"]["message"].as_str().unwrap();
        assert!(msg.contains("github/create_issue"), "{msg}");
        assert!(msg.contains("acme/web"), "{msg}");
        let props = &serialized["params"]["requestedSchema"]["properties"];
        assert_eq!(
            props["decision"]["enum"],
            json!(["allow_once", "allow_session", "deny"])
        );
        assert_eq!(props["note"]["type"], "string");

        // Accept with explicit decision
        let (dec, vals, note) = parse_elicit_response(
            &approval,
            &json!({"action": "accept", "content": {"decision": "allow_session"}}),
        )
        .unwrap();
        assert_eq!(dec, "allow_session");
        assert_eq!(vals, json!({}));
        assert_eq!(note, None);

        // Accept with generic "approve" alias maps to "allow_once"
        let (dec, _, _) = parse_elicit_response(
            &approval,
            &json!({"action": "accept", "content": {"decision": "approve"}}),
        )
        .unwrap();
        assert_eq!(dec, "allow_once");

        // Accept with deny + note
        let (dec, _, note) = parse_elicit_response(
            &approval,
            &json!({"action": "accept", "content": {"decision": "deny", "note": "wrong repo"}}),
        )
        .unwrap();
        assert_eq!(dec, "deny");
        assert_eq!(note.as_deref(), Some("wrong repo"));

        // Decline and cancel map to deny
        let (dec, _, _) = parse_elicit_response(&approval, &json!({"action": "decline"})).unwrap();
        assert_eq!(dec, "deny");
        let (dec, _, _) = parse_elicit_response(&approval, &json!({"action": "cancel"})).unwrap();
        assert_eq!(dec, "deny");
    }

    #[test]
    fn workflow_approval_includes_form_fields_and_parses_values() {
        let approval = sample_workflow_approval();
        let req = approval_to_elicit_request(&approval);
        let serialized = serde_json::to_value(&req).unwrap();
        let schema = &serialized["params"]["requestedSchema"];
        assert_eq!(schema["properties"]["ticket"]["type"], "string");
        assert_eq!(schema["properties"]["dryRun"]["type"], "boolean");
        let required: Vec<&str> = schema["required"]
            .as_array()
            .unwrap()
            .iter()
            .filter_map(Value::as_str)
            .collect();
        assert!(required.contains(&"decision"));
        assert!(required.contains(&"ticket"));

        let (dec, vals, _) = parse_elicit_response(
            &approval,
            &json!({
                "action": "accept",
                "content": {
                    "decision": "approve",
                    "ticket": "CHG-42",
                    "dryRun": false
                }
            }),
        )
        .unwrap();
        assert_eq!(dec, "approve");
        assert_eq!(vals, json!({"ticket": "CHG-42", "dryRun": false}));

        // Decline maps to "reject" when workflow decisions are ["approve", "reject"]
        let (dec, _, _) = parse_elicit_response(&approval, &json!({"action": "decline"})).unwrap();
        assert_eq!(dec, "reject");
    }
}
