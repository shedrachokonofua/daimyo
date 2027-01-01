//! MCP Events extension (SEP-3415 Beta, `io.modelcontextprotocol/events`).
//!
//! Implements the shared event catalog (`events/list`), cursor codec, Cedar
//! authorization checks, `events/poll` (stateless polling), and `events/stream`
//! (stateless push streaming over SSE), and dispatches `events/subscribe` /
//! `events/unsubscribe` to [`super::webhooks`].

use std::collections::HashMap;
use std::pin::Pin;
use std::time::Duration;

use base64::Engine;
use chrono::{DateTime, Utc};
use daimyo_authz::{Action, AuthzRequest, Resource};
use daimyo_store::approvals::ApprovalRow;
use daimyo_store::log_wake::LogWake;
use daimyo_types::events::{CloudEvent, subject_token};
use daimyo_types::ids::{OrgName, ProjectName, SessionId, TaskId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use futures::StreamExt;
use rmcp::RoleServer;
use rmcp::model::{
    CustomNotification, CustomRequest, CustomResult, ErrorCode, ErrorData, RequestId,
    ServerNotification,
};
use rmcp::service::RequestContext;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

use super::DaimyoMcp;
use super::webhooks;
use crate::state::ApiState;

/// SEP-3415 extension identifier.
pub(super) const EVENTS_EXTENSION_ID: &str = "io.modelcontextprotocol/events";
/// SEP-3415 / SEP-2663 subscription correlation metadata key.
const SUBSCRIPTION_ID_META_KEY: &str = "io.modelcontextprotocol/subscriptionId";
/// Base64 sentinel prefix for SEP-2243 headers.
const BASE64_HEADER_PREFIX: &str = "=?base64?";
/// Base64 sentinel suffix for SEP-2243 headers.
const BASE64_HEADER_SUFFIX: &str = "?=";

/// SEP-3415 error code: `NotFound` (`-32023`).
pub(super) const ERR_NOT_FOUND: i32 = -32023;
/// SEP-3415 error code: `Forbidden` (`-32024`).
pub(super) const ERR_FORBIDDEN: i32 = -32024;
/// SEP-3415 error code: `ResourceExhausted` (`-32025`).
pub(super) const ERR_RESOURCE_EXHAUSTED: i32 = -32025;
/// SEP-3415 error code: `Unsupported` (`-32026`).
pub(super) const ERR_UNSUPPORTED: i32 = -32026;
/// SEP-3415 error code: `CallbackEndpointError` (`-32027`).
pub(super) const ERR_CALLBACK_ENDPOINT_ERROR: i32 = -32027;

/// Default poll page limit when `maxEvents` is omitted.
const DEFAULT_MAX_EVENTS: usize = 100;
/// Hard ceiling on `maxEvents` per poll response.
const MAX_POLL_EVENTS: usize = 500;
/// Suggested `nextPollMs` when caught up.
const POLL_IDLE_MS: u64 = 2_000;
/// Suggested `nextPollMs` when `hasMore` is `true`.
const POLL_MORE_MS: u64 = 200;
/// Backstop wake interval inside `events/stream` in case a NATS wake was missed.
const STREAM_BACKSTOP: Duration = Duration::from_secs(2);

/// Catalog event names.
pub(super) const EVENT_TASK: &str = "task.events";
pub(super) const EVENT_SESSION: &str = "session.events";
pub(super) const EVENT_WORKFLOW: &str = "workflow.events";
pub(super) const EVENT_APPROVAL: &str = "approval.events";
pub(super) const EVENT_MACHINE: &str = "machine.events";

/// Builds a SEP-3415 `NotFound` (`-32023`) error.
pub(super) fn err_not_found(message: impl Into<String>, kind: &str) -> ErrorData {
    ErrorData::new(
        ErrorCode(ERR_NOT_FOUND),
        message.into(),
        Some(json!({ "kind": kind })),
    )
}

/// Builds a SEP-3415 `Forbidden` (`-32024`) error.
pub(super) fn err_forbidden(message: impl Into<String>, data: Option<Value>) -> ErrorData {
    ErrorData::new(ErrorCode(ERR_FORBIDDEN), message.into(), data)
}

/// Builds a SEP-3415 `ResourceExhausted` (`-32025`) error.
pub(super) fn err_resource_exhausted(limit: &str, max: usize) -> ErrorData {
    ErrorData::new(
        ErrorCode(ERR_RESOURCE_EXHAUSTED),
        format!("resource limit reached for {limit} (max {max})"),
        Some(json!({ "limit": limit, "max": max })),
    )
}

/// Builds a SEP-3415 `Unsupported` (`-32026`) error.
pub(super) fn err_unsupported(feature: &str, value: Value) -> ErrorData {
    ErrorData::new(
        ErrorCode(ERR_UNSUPPORTED),
        format!("unsupported {feature}"),
        Some(json!({ "feature": feature, "value": value })),
    )
}

/// Builds a SEP-3415 `CallbackEndpointError` (`-32027`) error carrying only a
/// safe category string in `data.reason`.
pub(super) fn err_callback_endpoint(reason: &str) -> ErrorData {
    ErrorData::new(
        ErrorCode(ERR_CALLBACK_ENDPOINT_ERROR),
        format!("callback endpoint verification failed: {reason}"),
        Some(json!({ "reason": reason })),
    )
}

/// Dispatches `events/*` custom JSON-RPC methods from [`ServerHandler::on_custom_request`].
pub(super) async fn handle_custom_request(
    mcp: &DaimyoMcp,
    request: CustomRequest,
    context: RequestContext<RoleServer>,
) -> Result<CustomResult, ErrorData> {
    match request.method.as_str() {
        "events/list" => handle_list(request.params).await,
        "events/poll" => handle_poll(mcp, request.params, context).await,
        "events/stream" => handle_stream(mcp, request.params, context).await,
        "events/subscribe" => webhooks::handle_subscribe(mcp, request.params, context).await,
        "events/unsubscribe" => webhooks::handle_unsubscribe(mcp, request.params, context).await,
        method => Err(ErrorData::new(
            ErrorCode::METHOD_NOT_FOUND,
            format!("method not found: {method}"),
            None,
        )),
    }
}

/// Validates the SEP-2243 `Mcp-Name` HTTP header against `expected_name` for
/// `events/poll`, `events/stream`, `events/subscribe`, and `events/unsubscribe`.
///
/// - On `2026-07-28`+ requests (`MCP-Protocol-Version >= "2026-07-28"` or
///   negotiated version `>= "2026-07-28"`), `Mcp-Name` is required.
/// - Whenever `Mcp-Name` is present (even on older protocol versions),
///   duplicates, invalid Base64 sentinels, or mismatches fail with
///   `HeaderMismatch` (`-32020`, HTTP 400).
pub(super) fn validate_mcp_name_header(
    context: &RequestContext<RoleServer>,
    method: &str,
    expected_name: &str,
) -> Result<(), ErrorData> {
    let Some(parts) = context.extensions.get::<http::request::Parts>() else {
        return Ok(());
    };
    let require_header = parts
        .headers
        .get("mcp-protocol-version")
        .and_then(|v| v.to_str().ok())
        .is_some_and(|v| v >= "2026-07-28")
        || context
            .protocol_version()
            .is_some_and(|v| v.as_str() >= "2026-07-28");
    validate_mcp_name_from_headers(&parts.headers, method, expected_name, require_header)
}

fn validate_mcp_name_from_headers(
    headers: &http::HeaderMap,
    method: &str,
    expected_name: &str,
    require_header: bool,
) -> Result<(), ErrorData> {
    let mut values = headers.get_all("mcp-name").iter();
    let Some(first) = values.next() else {
        if require_header {
            return Err(ErrorData::header_mismatch(
                format!("missing required Mcp-Name header for `{method}`"),
                None,
            ));
        }
        return Ok(());
    };
    if values.next().is_some() {
        return Err(ErrorData::header_mismatch(
            "duplicate Mcp-Name header",
            None,
        ));
    }
    let raw = first
        .to_str()
        .map_err(|_| ErrorData::header_mismatch("Mcp-Name header is not valid UTF-8", None))?;
    let decoded = decode_mcp_header_value(raw)
        .ok_or_else(|| ErrorData::header_mismatch("Mcp-Name header is not valid Base64", None))?;
    if decoded != expected_name {
        return Err(ErrorData::header_mismatch(
            format!("Mcp-Name header `{decoded}` does not match body name `{expected_name}`"),
            None,
        ));
    }
    Ok(())
}

fn decode_mcp_header_value(value: &str) -> Option<String> {
    match value
        .strip_prefix(BASE64_HEADER_PREFIX)
        .and_then(|inner| inner.strip_suffix(BASE64_HEADER_SUFFIX))
    {
        Some(inner) => {
            let bytes = base64::engine::general_purpose::STANDARD
                .decode(inner)
                .ok()?;
            String::from_utf8(bytes).ok()
        }
        None => Some(value.to_owned()),
    }
}

/// Builds the NATS/outbox subject prefix for one workflow run.
pub(super) fn workflow_subject_prefix(
    org: &str,
    project: &str,
    workflow: &str,
    run_id: &str,
) -> String {
    format!(
        "daimyo.{}.workflows.{}.{}.{}.",
        subject_token(org),
        subject_token(project),
        subject_token(workflow),
        subject_token(run_id)
    )
}

/// Builds the NATS/outbox subject prefix for all approval events in `org`.
pub(super) fn approval_subject_prefix(org: &str) -> String {
    format!("daimyo.{}.approvals.", subject_token(org))
}

/// The SEP-3415 event catalog returned by `events/list`.
pub(super) fn event_catalog() -> Vec<Value> {
    let cloud_event_payload = json!({
        "type": "object",
        "required": ["eventType", "source", "subject", "sequence", "data"],
        "properties": {
            "eventType": { "type": "string", "description": "Daimyo CloudEvent type identifier." },
            "source": { "type": "string", "description": "Daimyo CloudEvent source URI." },
            "subject": { "type": "string", "description": "Resource path subject of the event." },
            "sequence": { "type": "integer", "description": "Resource-local event sequence number." },
            "data": { "description": "Structured event payload." }
        }
    });
    let delivery = json!(["poll", "push", "webhook"]);
    vec![
        json!({
            "name": EVENT_TASK,
            "description": "Lifecycle state transitions and progress events for a Daimyo task.",
            "delivery": delivery,
            "inputSchema": {
                "type": "object",
                "required": ["taskId"],
                "properties": {
                    "taskId": {
                        "type": "string",
                        "description": "ULID of the task to observe."
                    }
                },
                "additionalProperties": false
            },
            "payloadSchema": cloud_event_payload
        }),
        json!({
            "name": EVENT_SESSION,
            "description": "Session lifecycle and turn events for a Daimyo session.",
            "delivery": delivery,
            "inputSchema": {
                "type": "object",
                "required": ["sessionId"],
                "properties": {
                    "sessionId": {
                        "type": "string",
                        "description": "ULID of the session to observe."
                    }
                },
                "additionalProperties": false
            },
            "payloadSchema": cloud_event_payload
        }),
        json!({
            "name": EVENT_WORKFLOW,
            "description": "Workflow run and step state transition events for a Daimyo workflow run.",
            "delivery": delivery,
            "inputSchema": {
                "type": "object",
                "required": ["workflowRunId"],
                "properties": {
                    "workflowRunId": {
                        "type": "string",
                        "description": "ULID of the workflow run to observe."
                    }
                },
                "additionalProperties": false
            },
            "payloadSchema": cloud_event_payload
        }),
        json!({
            "name": EVENT_APPROVAL,
            "description": "Approval lifecycle events (open, resolved, expired, canceled) in an organization.",
            "delivery": delivery,
            "inputSchema": {
                "type": "object",
                "required": ["org"],
                "properties": {
                    "org": {
                        "type": "string",
                        "description": "Organization name to observe approvals in."
                    },
                    "assignee": {
                        "type": "string",
                        "description": "Optional assignee filter ('me', user sub, or group id)."
                    }
                },
                "additionalProperties": false
            },
            "payloadSchema": cloud_event_payload
        }),
        json!({
            "name": EVENT_MACHINE,
            "description": "Authorized emitted machine events and findings for a session or swarm machine.",
            "delivery": delivery,
            "inputSchema": {
                "type": "object",
                "properties": {
                    "sessionId": {
                        "type": "string",
                        "description": "ULID of the session running the machine (mutually exclusive with swarmId)."
                    },
                    "swarmId": {
                        "type": "string",
                        "description": "ULID of the swarm running the machine (mutually exclusive with sessionId)."
                    },
                    "name": {
                        "type": "string",
                        "description": "Optional emitted event name filter."
                    },
                    "findingKey": {
                        "type": "string",
                        "description": "Optional finding key filter."
                    }
                },
                "additionalProperties": false
            },
            "payloadSchema": cloud_event_payload
        }),
    ]
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct ListEventsParams {
    #[serde(default)]
    cursor: Option<String>,
}

async fn handle_list(params: Option<Value>) -> Result<CustomResult, ErrorData> {
    if let Some(raw) = params {
        let parsed: ListEventsParams = serde_json::from_value(raw).map_err(|err| {
            ErrorData::invalid_params(format!("invalid events/list params: {err}"), None)
        })?;
        if parsed.cursor.is_some() {
            return Err(ErrorData::invalid_params(
                "invalid pagination cursor for events/list",
                None,
            ));
        }
    }
    Ok(CustomResult::new(json!({
        "resultType": "complete",
        "events": event_catalog(),
    })))
}

/// Validated event name + typed arguments.
#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) enum EventSpec {
    Task {
        task_id: TaskId,
    },
    Session {
        session_id: SessionId,
    },
    Workflow {
        workflow_run_id: String,
    },
    Approval {
        org: OrgName,
        assignee: Option<String>,
    },
    Machine {
        session_id: Option<SessionId>,
        swarm_id: Option<daimyo_types::ids::SwarmId>,
        name: Option<String>,
        finding_key: Option<String>,
    },
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TaskEventArgs {
    task_id: TaskId,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct SessionEventArgs {
    session_id: SessionId,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct WorkflowEventArgs {
    workflow_run_id: String,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ApprovalEventArgs {
    org: OrgName,
    #[serde(default)]
    assignee: Option<String>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct MachineEventArgs {
    #[serde(default)]
    session_id: Option<SessionId>,
    #[serde(default)]
    swarm_id: Option<daimyo_types::ids::SwarmId>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default)]
    finding_key: Option<String>,
}

/// Validates event name against the catalog and deserializes its typed `arguments`.
pub(super) fn parse_event_spec(name: &str, arguments: Value) -> Result<EventSpec, ErrorData> {
    if !arguments.is_object() {
        return Err(ErrorData::invalid_params(
            "arguments must be a JSON object",
            None,
        ));
    }
    match name {
        EVENT_TASK => {
            let args: TaskEventArgs = serde_json::from_value(arguments).map_err(|err| {
                ErrorData::invalid_params(
                    format!("invalid arguments for {EVENT_TASK}: {err}"),
                    None,
                )
            })?;
            Ok(EventSpec::Task {
                task_id: args.task_id,
            })
        }
        EVENT_SESSION => {
            let args: SessionEventArgs = serde_json::from_value(arguments).map_err(|err| {
                ErrorData::invalid_params(
                    format!("invalid arguments for {EVENT_SESSION}: {err}"),
                    None,
                )
            })?;
            Ok(EventSpec::Session {
                session_id: args.session_id,
            })
        }
        EVENT_WORKFLOW => {
            let args: WorkflowEventArgs = serde_json::from_value(arguments).map_err(|err| {
                ErrorData::invalid_params(
                    format!("invalid arguments for {EVENT_WORKFLOW}: {err}"),
                    None,
                )
            })?;
            if args.workflow_run_id.trim().is_empty() {
                return Err(ErrorData::invalid_params(
                    "workflowRunId must not be empty",
                    None,
                ));
            }
            Ok(EventSpec::Workflow {
                workflow_run_id: args.workflow_run_id,
            })
        }
        EVENT_APPROVAL => {
            let args: ApprovalEventArgs = serde_json::from_value(arguments).map_err(|err| {
                ErrorData::invalid_params(
                    format!("invalid arguments for {EVENT_APPROVAL}: {err}"),
                    None,
                )
            })?;
            Ok(EventSpec::Approval {
                org: args.org,
                assignee: args.assignee,
            })
        }
        EVENT_MACHINE => {
            let args: MachineEventArgs = serde_json::from_value(arguments).map_err(|err| {
                ErrorData::invalid_params(
                    format!("invalid arguments for {EVENT_MACHINE}: {err}"),
                    None,
                )
            })?;
            if args.session_id.is_some() == args.swarm_id.is_some() {
                return Err(ErrorData::invalid_params(
                    "machine.events requires exactly one of sessionId or swarmId",
                    None,
                ));
            }
            Ok(EventSpec::Machine {
                session_id: args.session_id,
                swarm_id: args.swarm_id,
                name: args.name,
                finding_key: args.finding_key,
            })
        }
        _ => Err(err_not_found(format!("unknown event {name:?}"), "event")),
    }
}

/// Authorized, resolved event source ready for polling, streaming, or webhook delivery.
#[derive(Clone, Debug)]
pub(super) enum ResolvedEventSource {
    Task {
        org: OrgName,
        task_id: TaskId,
    },
    Session {
        session_id: SessionId,
    },
    Workflow {
        org: OrgName,
        project: ProjectName,
        workflow: String,
        run_id: String,
        subject_prefix: String,
        ended: bool,
    },
    Approval {
        org: OrgName,
        subject_prefix: String,
        assignees: Option<Vec<String>>,
    },
    Machine {
        resolved: daimyo_workflow::native_events::ResolvedNativeSource,
        target_id: String,
    },
}

impl ResolvedEventSource {
    pub(super) fn cursor_kind(&self) -> &'static str {
        match self {
            Self::Task { .. } => "task",
            Self::Session { .. } => "session",
            Self::Workflow { .. } => "workflow",
            Self::Approval { .. } => "approval",
            Self::Machine { .. } => "machine",
        }
    }

    pub(super) fn cursor_target(&self) -> String {
        match self {
            Self::Task { task_id, .. } => task_id.to_string(),
            Self::Session { session_id } => session_id.to_string(),
            Self::Workflow { run_id, .. } => run_id.clone(),
            Self::Approval { org, .. } => org.to_string(),
            Self::Machine { target_id, .. } => target_id.clone(),
        }
    }
}

/// Authorizes `principal` for `spec` through Daimyo's Cedar policies and resolves
/// backing metadata.
pub(super) async fn authorize_and_resolve(
    state: &ApiState,
    principal: &Principal,
    spec: &EventSpec,
) -> Result<ResolvedEventSource, ErrorData> {
    match spec {
        EventSpec::Task { task_id } => {
            let view = state
                .admission()
                .get(principal, task_id)
                .await
                .map_err(problem_to_event_error)?;
            Ok(ResolvedEventSource::Task {
                org: view.org,
                task_id: view.id,
            })
        }
        EventSpec::Session { session_id } => {
            state
                .sessions()
                .get(principal, session_id)
                .await
                .map_err(problem_to_event_error)?;
            Ok(ResolvedEventSource::Session {
                session_id: session_id.clone(),
            })
        }
        EventSpec::Workflow { workflow_run_id } => {
            let wf = state.workflow_admission().ok_or_else(|| {
                ErrorData::internal_error("workflow admission is unavailable", None)
            })?;
            let view = wf
                .get(principal, workflow_run_id)
                .await
                .map_err(problem_to_event_error)?;
            let subject_prefix = workflow_subject_prefix(
                view.org.as_str(),
                view.project.as_str(),
                &view.workflow,
                &view.id,
            );
            let ended = daimyo_events::workflow_state_is_terminal(&view.state);
            Ok(ResolvedEventSource::Workflow {
                org: view.org,
                project: view.project,
                workflow: view.workflow,
                run_id: view.id,
                subject_prefix,
                ended,
            })
        }
        EventSpec::Approval { org, assignee } => {
            let authorizer = state
                .engine
                .authz
                .authorizer(principal.org())
                .await
                .map_err(problem_to_event_error)?;
            daimyo_authz::admit_list(
                &authorizer,
                state.store(),
                principal,
                Action::ApprovalRead,
                org,
            )
            .await
            .map_err(problem_to_event_error)?;
            let assignees = assignee.as_deref().map(|filter| {
                if filter == "me" {
                    let mut all = vec![principal.sub()];
                    if let Principal::User { groups, .. } = principal {
                        all.extend(groups.iter().cloned());
                    }
                    all
                } else {
                    vec![filter.to_owned()]
                }
            });
            Ok(ResolvedEventSource::Approval {
                org: org.clone(),
                subject_prefix: approval_subject_prefix(org.as_str()),
                assignees,
            })
        }
        EventSpec::Machine {
            session_id,
            swarm_id,
            name,
            finding_key,
        } => {
            let authorizer = state
                .engine
                .authz
                .authorizer(principal.org())
                .await
                .map_err(problem_to_event_error)?;
            let src = daimyo_types::trigger_source::NativeEventSource {
                event: daimyo_types::trigger_source::NativeEventKind::MachineEvents,
                task_id: None,
                session_id: session_id.as_ref().map(ToString::to_string),
                workflow_run_id: None,
                swarm_id: swarm_id.as_ref().map(ToString::to_string),
                org: None,
                assignee: None,
                name: name.clone(),
                finding_key: finding_key.clone(),
            };
            let resolved = daimyo_workflow::native_events::authorize_native_source(
                state.store(),
                &authorizer,
                principal,
                &src,
            )
            .await
            .map_err(|err| match err {
                daimyo_workflow::native_events::NativeEventError::Forbidden(m) => {
                    err_forbidden(m, None)
                }
                daimyo_workflow::native_events::NativeEventError::NotFound(m) => {
                    err_not_found(m, "machine")
                }
                daimyo_workflow::native_events::NativeEventError::Invalid(m)
                | daimyo_workflow::native_events::NativeEventError::InvalidCursor(m) => {
                    ErrorData::invalid_params(m, None)
                }
                daimyo_workflow::native_events::NativeEventError::Unavailable(m) => {
                    ErrorData::internal_error(m, None)
                }
            })?;
            let target_id = resolved.cursor_target();
            Ok(ResolvedEventSource::Machine {
                resolved,
                target_id,
            })
        }
    }
}

fn problem_to_event_error(problem: Problem) -> ErrorData {
    let message = problem
        .detail
        .clone()
        .unwrap_or_else(|| problem.title.clone());
    let data = Some(problem.to_json());
    match problem.kind {
        ProblemKind::PolicyDenied => err_forbidden(message, data),
        ProblemKind::NotFound => err_not_found(message, "event"),
        ProblemKind::InvalidInput => ErrorData::invalid_params(message, data),
        _ => ErrorData::internal_error(message, data),
    }
}

/// Wire payload inside an opaque base64url cursor shared across poll, push, and webhook.
#[derive(Serialize, Deserialize)]
struct CursorPayload {
    v: u8,
    k: String,
    t: String,
    s: i64,
}

/// Encodes a portable opaque cursor for `(kind, target, seq)`.
pub(super) fn encode_cursor(kind: &str, target: &str, seq: i64) -> String {
    let payload = CursorPayload {
        v: 1,
        k: kind.to_owned(),
        t: target.to_owned(),
        s: seq,
    };
    let bytes = serde_json::to_vec(&payload).expect("cursor serializes");
    base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(bytes)
}

/// Decodes and validates a cursor against the expected `(kind, target)`.
pub(super) fn decode_cursor(
    raw: &str,
    expected_kind: &str,
    expected_target: &str,
) -> Result<i64, ErrorData> {
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(raw)
        .map_err(|_| ErrorData::invalid_params("malformed event cursor", None))?;
    let payload: CursorPayload = serde_json::from_slice(&bytes)
        .map_err(|_| ErrorData::invalid_params("malformed event cursor", None))?;
    if payload.v != 1 || payload.k != expected_kind || payload.t != expected_target || payload.s < 0
    {
        return Err(ErrorData::invalid_params(
            "event cursor does not match this event stream",
            None,
        ));
    }
    Ok(payload.s)
}

/// One normalized event occurrence ready to render for poll, push, or webhook.
#[derive(Clone, Debug)]
pub(super) struct EventOccurrence {
    pub event_id: String,
    pub name: &'static str,
    pub timestamp: DateTime<Utc>,
    pub data: Value,
    pub seq: i64,
}

impl EventOccurrence {
    /// Renders an `EventOccurrence` for `events/poll` (without per-item cursor).
    pub(super) fn to_poll_json(&self) -> Value {
        json!({
            "eventId": self.event_id,
            "name": self.name,
            "timestamp": self.timestamp.to_rfc3339(),
            "data": self.data,
        })
    }

    /// Renders an `EventOccurrence` for `events/stream` and webhook delivery (with per-item cursor).
    pub(super) fn to_delivered_json(&self, cursor: &str) -> Value {
        json!({
            "eventId": self.event_id,
            "name": self.name,
            "timestamp": self.timestamp.to_rfc3339(),
            "data": self.data,
            "cursor": cursor,
        })
    }
}

/// One page returned by [`fetch_page`].
#[derive(Clone, Debug)]
pub(super) struct EventPage {
    pub events: Vec<EventOccurrence>,
    /// New cursor sequence after this page (monotonically `>= after_seq`).
    pub cursor_seq: i64,
    /// `true` when `maxAgeMs` caused at least one event after `after_seq` to be skipped.
    pub truncated: bool,
    /// `true` when additional events exist beyond `max_events`.
    pub has_more: bool,
}

fn cloud_event_to_occurrence(
    event_name: &'static str,
    seq: i64,
    ce: CloudEvent,
) -> EventOccurrence {
    EventOccurrence {
        event_id: ce.id,
        name: event_name,
        timestamp: ce.time,
        data: json!({
            "eventType": ce.r#type,
            "source": ce.source,
            "subject": ce.subject,
            "sequence": ce.sequence,
            "data": ce.data,
        }),
        seq,
    }
}

/// Reads the current head sequence for `source` (used when `cursor` is omitted or `null`).
pub(super) async fn head_sequence(
    state: &ApiState,
    source: &ResolvedEventSource,
) -> Result<i64, ErrorData> {
    let mut tx = state
        .store()
        .engine_tx()
        .await
        .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?;
    let seq = match source {
        ResolvedEventSource::Task { task_id, .. } => {
            daimyo_store::task_events::head_sequence(&mut tx, task_id)
                .await
                .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?
        }
        ResolvedEventSource::Session { session_id } => {
            daimyo_store::sessions::sync_log(&mut tx, session_id)
                .await
                .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?;
            let head = daimyo_store::sessions::head_log_sequence(&mut tx, session_id)
                .await
                .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?;
            tx.commit()
                .await
                .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?;
            return Ok(head);
        }
        ResolvedEventSource::Workflow {
            org,
            subject_prefix,
            ..
        } => daimyo_store::outbox::head_workflow_sequence(&mut tx, org.as_str(), subject_prefix)
            .await
            .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?,
        ResolvedEventSource::Approval {
            org,
            subject_prefix,
            ..
        } => daimyo_store::outbox::head_id_by_subject_prefix(&mut tx, org.as_str(), subject_prefix)
            .await
            .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?,
        ResolvedEventSource::Machine { resolved, .. } => {
            drop(tx);
            let (_, seq) = daimyo_workflow::native_events::head_native_cursor(
                state.store(),
                Some(&state.nats),
                resolved,
            )
            .await
            .map_err(|err| ErrorData::internal_error(err.to_string(), None))?;
            return Ok(seq);
        }
    };
    Ok(seq)
}

/// Advances a cursor past any events older than `max_age_ms` without delivering them,
/// returning `(effective_seq, truncated)`. Used by `events/stream` and `events/subscribe`
/// before emitting `active` / saving the subscription watermark.
pub(super) async fn advance_cursor_for_max_age(
    state: &ApiState,
    principal: &Principal,
    source: &ResolvedEventSource,
    after_seq: i64,
    max_age_ms: Option<u64>,
) -> Result<(i64, bool), ErrorData> {
    let Some(ms) = max_age_ms else {
        return Ok((after_seq, false));
    };
    let floor = Utc::now() - chrono::Duration::milliseconds(i64::try_from(ms).unwrap_or(i64::MAX));
    let mut cursor = after_seq;
    let mut truncated = false;
    loop {
        let raw = fetch_raw_batch(state, principal, source, cursor, 200).await?;
        if raw.events.is_empty() && raw.scanned_seq <= cursor {
            break;
        }
        let mut saw_recent = false;
        for occ in raw.events {
            if occ.timestamp < floor {
                cursor = occ.seq;
                truncated = true;
            } else {
                saw_recent = true;
                break;
            }
        }
        if !saw_recent && raw.scanned_seq > cursor {
            cursor = raw.scanned_seq;
        }
        if saw_recent {
            break;
        }
    }
    Ok((cursor, truncated))
}

/// Fetches up to `max_events` occurrences strictly after `after_seq`, applying
/// optional `max_age_ms` truncation and per-event Cedar/assignee filtering.
pub(super) async fn fetch_page(
    state: &ApiState,
    principal: &Principal,
    source: &ResolvedEventSource,
    after_seq: i64,
    max_age_ms: Option<u64>,
    max_events: usize,
) -> Result<EventPage, ErrorData> {
    let floor = max_age_ms.map(|ms| {
        Utc::now() - chrono::Duration::milliseconds(i64::try_from(ms).unwrap_or(i64::MAX))
    });
    let mut events = Vec::with_capacity(max_events.min(64));
    let mut scan_seq = after_seq;
    let mut cursor_seq = after_seq;
    let mut truncated = false;
    let mut has_more = false;

    loop {
        let batch_limit = ((max_events - events.len()) + 1).clamp(16, 256) as i64;
        let raw = fetch_raw_batch(state, principal, source, scan_seq, batch_limit).await?;
        if raw.truncated {
            truncated = true;
        }
        let progressed = raw.scanned_seq > scan_seq;
        if raw.scanned_seq > scan_seq {
            scan_seq = raw.scanned_seq;
        }
        if raw.events.is_empty() {
            if !progressed || !raw.has_more {
                break;
            }
            continue;
        }
        let full_batch = raw.has_more || raw.events.len() as i64 >= batch_limit;
        for occ in raw.events {
            if occ.seq > scan_seq {
                scan_seq = occ.seq;
            }
            if let Some(floor_ts) = floor
                && occ.timestamp < floor_ts
            {
                truncated = true;
                cursor_seq = occ.seq;
                continue;
            }
            if events.len() >= max_events {
                has_more = true;
                break;
            }
            cursor_seq = occ.seq;
            events.push(occ);
        }
        if has_more || !full_batch {
            break;
        }
    }

    // If approval filtering skipped trailing rows in the database, cursor_seq
    // may trail scan_seq when no matching rows were emitted — advance cursor_seq
    // to scan_seq when has_more is false so future polls do not re-scan skipped rows.
    if !has_more && scan_seq > cursor_seq {
        cursor_seq = scan_seq;
    }

    Ok(EventPage {
        events,
        cursor_seq,
        truncated,
        has_more,
    })
}

struct RawEventBatch {
    events: Vec<EventOccurrence>,
    scanned_seq: i64,
    truncated: bool,
    has_more: bool,
}

impl RawEventBatch {
    fn from_events(events: Vec<EventOccurrence>, after_seq: i64) -> Self {
        let scanned_seq = events.last().map(|e| e.seq).unwrap_or(after_seq);
        Self {
            events,
            scanned_seq,
            truncated: false,
            has_more: false,
        }
    }
}

async fn fetch_raw_batch(
    state: &ApiState,
    principal: &Principal,
    source: &ResolvedEventSource,
    after_seq: i64,
    limit: i64,
) -> Result<RawEventBatch, ErrorData> {
    match source {
        ResolvedEventSource::Task { task_id, .. } => {
            let mut tx =
                state.store().engine_tx().await.map_err(|err| {
                    ErrorData::internal_error(format!("database error: {err}"), None)
                })?;
            let rows =
                daimyo_store::task_events::list_after(&mut tx, task_id, Some(after_seq), limit)
                    .await
                    .map_err(|err| {
                        ErrorData::internal_error(format!("database error: {err}"), None)
                    })?;
            Ok(RawEventBatch::from_events(
                rows.into_iter()
                    .map(|row| cloud_event_to_occurrence(EVENT_TASK, row.sequence, row.event))
                    .collect(),
                after_seq,
            ))
        }
        ResolvedEventSource::Session { session_id } => {
            let (_, rows) = daimyo_engine::session::session_log_page(
                state.store(),
                session_id,
                after_seq,
                limit,
            )
            .await
            .map_err(problem_to_event_error)?;
            Ok(RawEventBatch::from_events(
                rows.into_iter()
                    .map(|ce| {
                        let seq = ce.sequence;
                        cloud_event_to_occurrence(EVENT_SESSION, seq, ce)
                    })
                    .collect(),
                after_seq,
            ))
        }
        ResolvedEventSource::Workflow {
            org,
            subject_prefix,
            ..
        } => {
            let mut tx =
                state.store().engine_tx().await.map_err(|err| {
                    ErrorData::internal_error(format!("database error: {err}"), None)
                })?;
            let rows = daimyo_store::outbox::list_workflow_events_after(
                &mut tx,
                org.as_str(),
                subject_prefix,
                after_seq,
                limit,
            )
            .await
            .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?;
            let mut out = Vec::with_capacity(rows.len());
            for row in rows {
                if let Ok(ce) = serde_json::from_value::<CloudEvent>(row.event) {
                    out.push(cloud_event_to_occurrence(EVENT_WORKFLOW, row.sequence, ce));
                }
            }
            Ok(RawEventBatch::from_events(out, after_seq))
        }
        ResolvedEventSource::Approval {
            org,
            subject_prefix,
            assignees,
        } => {
            let mut tx =
                state.store().engine_tx().await.map_err(|err| {
                    ErrorData::internal_error(format!("database error: {err}"), None)
                })?;
            let rows = daimyo_store::outbox::list_by_subject_prefix_after(
                &mut tx,
                org.as_str(),
                subject_prefix,
                after_seq,
                limit,
            )
            .await
            .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?;
            let mut parsed: Vec<(i64, CloudEvent, Option<String>)> = Vec::with_capacity(rows.len());
            let mut approval_ids = Vec::new();
            let mut scanned_seq = after_seq;
            for row in rows {
                if row.id > scanned_seq {
                    scanned_seq = row.id;
                }
                if let Ok(ce) = serde_json::from_value::<CloudEvent>(row.event) {
                    let approval_id = ce.data.get("id").and_then(Value::as_str).map(str::to_owned);
                    if let Some(ref id) = approval_id {
                        approval_ids.push(id.clone());
                    }
                    parsed.push((row.id, ce, approval_id));
                }
            }
            let approval_rows = daimyo_store::approvals::get_many(&mut tx, &approval_ids)
                .await
                .map_err(|err| ErrorData::internal_error(format!("database error: {err}"), None))?;
            drop(tx);
            let by_id: HashMap<String, ApprovalRow> = approval_rows
                .into_iter()
                .map(|r| (r.id.clone(), r))
                .collect();
            let authorizer = state
                .engine
                .authz
                .authorizer(principal.org())
                .await
                .map_err(problem_to_event_error)?;

            let mut out = Vec::new();
            for (outbox_id, ce, approval_id) in parsed {
                let Some(approval_id) = approval_id else {
                    continue;
                };
                let Some(row) = by_id.get(&approval_id) else {
                    continue;
                };
                if let Some(filter) = assignees
                    && !row.assignees.iter().any(|a| filter.contains(a))
                {
                    continue;
                }
                let readable = authorizer
                    .evaluate(&AuthzRequest {
                        principal: principal.clone(),
                        action: Action::ApprovalRead,
                        resource: Resource::Approval {
                            org: org.clone(),
                            workflow_run: (!row.workflow_run_id.is_empty())
                                .then(|| row.workflow_run_id.clone()),
                            id: row.id.clone(),
                            assignees: row.assignees.clone(),
                        },
                        context: daimyo_authz::AuthzContext::default(),
                    })
                    .allowed;
                if readable {
                    out.push(cloud_event_to_occurrence(EVENT_APPROVAL, outbox_id, ce));
                }
            }
            Ok(RawEventBatch {
                events: out,
                scanned_seq,
                truncated: false,
                has_more: false,
            })
        }
        ResolvedEventSource::Machine { resolved, .. } => {
            let cursor = daimyo_workflow::native_events::encode_cursor(
                resolved.cursor_kind(),
                &resolved.cursor_target(),
                after_seq,
            );
            let authorizer = state
                .engine
                .authz
                .authorizer(principal.org())
                .await
                .map_err(problem_to_event_error)?;
            let page = daimyo_workflow::native_events::read_native_page(
                state.store(),
                Some(&state.nats),
                &authorizer,
                principal,
                resolved,
                Some(&cursor),
                limit.clamp(1, MAX_POLL_EVENTS as i64) as usize,
            )
            .await
            .map_err(|err| ErrorData::internal_error(err.to_string(), None))?;
            Ok(RawEventBatch {
                events: page
                    .events
                    .into_iter()
                    .map(|occ| cloud_event_to_occurrence(EVENT_MACHINE, occ.sequence, occ.event))
                    .collect(),
                scanned_seq: page.cursor_seq,
                truncated: page.cursor_expired || page.truncated,
                has_more: page.has_more,
            })
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct PollEventsParams {
    name: String,
    #[serde(default = "empty_object")]
    arguments: Value,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    max_age_ms: Option<u64>,
    #[serde(default)]
    max_events: Option<usize>,
}

fn empty_object() -> Value {
    json!({})
}

/// SEP-3415 `events/poll`.
async fn handle_poll(
    mcp: &DaimyoMcp,
    params: Option<Value>,
    context: RequestContext<RoleServer>,
) -> Result<CustomResult, ErrorData> {
    let raw =
        params.ok_or_else(|| ErrorData::invalid_params("missing events/poll params", None))?;
    let parsed: PollEventsParams = serde_json::from_value(raw).map_err(|err| {
        ErrorData::invalid_params(format!("invalid events/poll params: {err}"), None)
    })?;
    validate_mcp_name_header(&context, "events/poll", &parsed.name)?;
    if parsed.max_events == Some(0) {
        return Err(ErrorData::invalid_params(
            "maxEvents must be a positive integer",
            None,
        ));
    }

    let spec = parse_event_spec(&parsed.name, parsed.arguments)?;
    let (state, principal) = mcp.parts();
    let source = authorize_and_resolve(state, principal, &spec).await?;
    let kind = source.cursor_kind();
    let target = source.cursor_target();

    // Absent or null cursor: start from now (return empty list + current head cursor).
    let Some(cursor_str) = parsed.cursor else {
        let head = head_sequence(state, &source).await?;
        let cursor = encode_cursor(kind, &target, head);
        return Ok(CustomResult::new(json!({
            "resultType": "complete",
            "events": [],
            "cursor": cursor,
            "truncated": false,
            "hasMore": false,
            "nextPollMs": POLL_IDLE_MS,
        })));
    };

    let after_seq = decode_cursor(&cursor_str, kind, &target)?;
    let max_events = parsed
        .max_events
        .unwrap_or(DEFAULT_MAX_EVENTS)
        .clamp(1, MAX_POLL_EVENTS);
    let page = fetch_page(
        state,
        principal,
        &source,
        after_seq,
        parsed.max_age_ms,
        max_events,
    )
    .await?;
    let next_cursor = encode_cursor(kind, &target, page.cursor_seq);
    let next_poll_ms = if page.has_more {
        POLL_MORE_MS
    } else {
        POLL_IDLE_MS
    };
    let events: Vec<Value> = page
        .events
        .iter()
        .map(EventOccurrence::to_poll_json)
        .collect();

    Ok(CustomResult::new(json!({
        "resultType": "complete",
        "events": events,
        "cursor": next_cursor,
        "truncated": page.truncated,
        "hasMore": page.has_more,
        "nextPollMs": next_poll_ms,
    })))
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct StreamEventsParams {
    name: String,
    #[serde(default = "empty_object")]
    arguments: Value,
    #[serde(default)]
    cursor: Option<String>,
    #[serde(default)]
    max_age_ms: Option<u64>,
    #[serde(default)]
    heartbeat_ms: Option<u64>,
}

/// SEP-3415 `events/stream` (stateless SSE push mode).
async fn handle_stream(
    mcp: &DaimyoMcp,
    params: Option<Value>,
    context: RequestContext<RoleServer>,
) -> Result<CustomResult, ErrorData> {
    let raw =
        params.ok_or_else(|| ErrorData::invalid_params("missing events/stream params", None))?;
    let parsed: StreamEventsParams = serde_json::from_value(raw).map_err(|err| {
        ErrorData::invalid_params(format!("invalid events/stream params: {err}"), None)
    })?;
    validate_mcp_name_header(&context, "events/stream", &parsed.name)?;
    if parsed.heartbeat_ms == Some(0) {
        return Err(ErrorData::invalid_params(
            "heartbeatMs must be a positive integer",
            None,
        ));
    }

    let spec = parse_event_spec(&parsed.name, parsed.arguments)?;
    let (state, principal) = mcp.parts();
    // Authorize and validate everything BEFORE emitting any notification so
    // failures return a clean JSON-RPC error without opening an SSE stream.
    let source = authorize_and_resolve(state, principal, &spec).await?;
    let kind = source.cursor_kind();
    let target = source.cursor_target();

    let requested_after = match parsed.cursor.as_deref() {
        Some(raw_cursor) => Some(decode_cursor(raw_cursor, kind, &target)?),
        None => None,
    };

    let cfg = state.mcp_webhooks();
    let min_hb = cfg.stream_min_heartbeat.as_millis() as u64;
    let default_hb = cfg.stream_default_heartbeat.as_millis() as u64;
    let max_hb = cfg.stream_max_heartbeat.as_millis() as u64;
    let heartbeat_ms = parsed
        .heartbeat_ms
        .unwrap_or(default_hb)
        .clamp(min_hb.max(1), max_hb.max(min_hb.max(1)));
    let heartbeat_dur = Duration::from_millis(heartbeat_ms);

    // Subscribe to wakes BEFORE reading head/replay so no concurrent commit is lost.
    let mut wake = match &source {
        ResolvedEventSource::Task { task_id, .. } => LogWake::task(state.store(), task_id.as_str()),
        ResolvedEventSource::Session { session_id } => {
            LogWake::session(state.store(), session_id.as_str())
        }
        ResolvedEventSource::Workflow { .. }
        | ResolvedEventSource::Approval { .. }
        | ResolvedEventSource::Machine { .. } => LogWake::work(state.store(), "outbox"),
    };

    let (mut current_seq, truncated) = match requested_after {
        None => (head_sequence(state, &source).await?, false),
        Some(after_seq) => {
            advance_cursor_for_max_age(state, principal, &source, after_seq, parsed.max_age_ms)
                .await?
        }
    };

    // Open live JetStream tail for task / workflow streams (in addition to Postgres + LogWake).
    let mut live_jetstream: Option<Pin<Box<dyn futures::Stream<Item = ()> + Send>>> = match &source
    {
        ResolvedEventSource::Task { org, task_id } => {
            let s = daimyo_events::task_event_stream(
                state.store().share(),
                state.nats.clone(),
                org.clone(),
                task_id.clone(),
                Some(current_seq),
            );
            Some(Box::pin(s.map(|_| ())))
        }
        ResolvedEventSource::Workflow {
            org,
            project,
            workflow,
            run_id,
            ended,
            ..
        } if !ended => {
            let s = daimyo_events::workflow_event_stream(
                state.nats.clone(),
                org.clone(),
                project.clone(),
                workflow.clone(),
                run_id.clone(),
                None,
                *ended,
            );
            Some(Box::pin(s.map(|_| ())))
        }
        _ => None,
    };

    let subscription_id = context.id.clone();

    // 1. Send `notifications/events/active`.
    let initial_cursor = encode_cursor(kind, &target, current_seq);
    if send_event_notification(
        &context,
        "notifications/events/active",
        json!({
            "cursor": initial_cursor,
            "truncated": truncated,
            "heartbeatMs": heartbeat_ms,
        }),
    )
    .await
    .is_err()
    {
        return Ok(stream_complete_result(&subscription_id));
    }

    // 2. Immediately drain any backlog events after `current_seq`.
    if !drain_stream_events(
        state,
        principal,
        &source,
        &context,
        kind,
        &target,
        &mut current_seq,
    )
    .await?
    {
        return Ok(stream_complete_result(&subscription_id));
    }

    // 3. Stream live events interleaved with heartbeats until client disconnect or revocation.
    let mut next_heartbeat = tokio::time::Instant::now() + heartbeat_dur;
    loop {
        let now = tokio::time::Instant::now();
        let until_hb = next_heartbeat.saturating_duration_since(now);
        let backstop_wait = until_hb.min(STREAM_BACKSTOP);
        let mut should_heartbeat = false;

        tokio::select! {
            biased;
            () = context.ct.cancelled() => {
                return Ok(stream_complete_result(&subscription_id));
            }
            () = wake.changed() => {
                wake.drain();
            }
            js_item = next_optional_stream(&mut live_jetstream) => {
                if js_item.is_none() {
                    // Underlying JetStream tail ended (e.g. terminal task); keep stream open for heartbeats/disconnect.
                    live_jetstream = None;
                }
            }
            () = tokio::time::sleep(backstop_wait) => {
                if tokio::time::Instant::now() >= next_heartbeat {
                    should_heartbeat = true;
                }
            }
        }

        if context.ct.is_cancelled() {
            return Ok(stream_complete_result(&subscription_id));
        }

        let prev_seq = current_seq;
        if !drain_stream_events(
            state,
            principal,
            &source,
            &context,
            kind,
            &target,
            &mut current_seq,
        )
        .await?
        {
            return Ok(stream_complete_result(&subscription_id));
        }

        if current_seq > prev_seq {
            next_heartbeat = tokio::time::Instant::now() + heartbeat_dur;
            continue;
        }

        if should_heartbeat || tokio::time::Instant::now() >= next_heartbeat {
            // Re-verify Cedar authorization periodically; emit `terminated` if revoked.
            if let Err(err) = authorize_and_resolve(state, principal, &spec).await {
                let _ = send_event_notification(
                    &context,
                    "notifications/events/terminated",
                    json!({
                        "error": {
                            "code": err.code.0,
                            "message": err.message,
                            "data": err.data,
                        }
                    }),
                )
                .await;
                return Ok(stream_complete_result(&subscription_id));
            }
            let cursor = encode_cursor(kind, &target, current_seq);
            if send_event_notification(
                &context,
                "notifications/events/heartbeat",
                json!({ "cursor": cursor }),
            )
            .await
            .is_err()
            {
                return Ok(stream_complete_result(&subscription_id));
            }
            next_heartbeat = tokio::time::Instant::now() + heartbeat_dur;
        }
    }
}

async fn next_optional_stream(
    stream: &mut Option<Pin<Box<dyn futures::Stream<Item = ()> + Send>>>,
) -> Option<()> {
    match stream.as_mut() {
        Some(s) => s.next().await,
        None => std::future::pending().await,
    }
}

/// Drains newly committed events after `*current_seq` and sends them as
/// `notifications/events/event`. Returns `Ok(false)` if the transport closed.
async fn drain_stream_events(
    state: &ApiState,
    principal: &Principal,
    source: &ResolvedEventSource,
    context: &RequestContext<RoleServer>,
    kind: &str,
    target: &str,
    current_seq: &mut i64,
) -> Result<bool, ErrorData> {
    loop {
        let page = fetch_page(state, principal, source, *current_seq, None, 100).await?;
        let had_events = !page.events.is_empty();
        for occ in page.events {
            let cursor = encode_cursor(kind, target, occ.seq);
            if send_event_notification(
                context,
                "notifications/events/event",
                occ.to_delivered_json(&cursor),
            )
            .await
            .is_err()
            {
                return Ok(false);
            }
            *current_seq = occ.seq;
        }
        if page.cursor_seq > *current_seq {
            *current_seq = page.cursor_seq;
        }
        if !page.has_more || !had_events {
            return Ok(true);
        }
    }
}

async fn send_event_notification(
    context: &RequestContext<RoleServer>,
    method: &str,
    mut payload: Value,
) -> Result<(), rmcp::ServiceError> {
    if let Some(obj) = payload.as_object_mut() {
        obj.insert(
            "_meta".to_owned(),
            json!({ SUBSCRIPTION_ID_META_KEY: context.id }),
        );
    }
    let notif = CustomNotification::new(method, Some(payload));
    context
        .peer
        .send_notification(ServerNotification::CustomNotification(notif))
        .await
}

fn stream_complete_result(subscription_id: &RequestId) -> CustomResult {
    CustomResult::new(json!({
        "resultType": "complete",
        "_meta": {
            SUBSCRIPTION_ID_META_KEY: subscription_id,
        }
    }))
}

#[cfg(test)]
mod tests {
    use http::{HeaderMap, HeaderName, HeaderValue};

    use super::*;

    fn headers(pairs: &[(&str, &str)]) -> HeaderMap {
        let mut map = HeaderMap::new();
        for (k, v) in pairs {
            map.append(
                HeaderName::from_bytes(k.as_bytes()).unwrap(),
                HeaderValue::from_str(v).unwrap(),
            );
        }
        map
    }

    #[test]
    fn mcp_name_header_validation_matches_sep_2243() {
        // Matching plain header passes.
        let h = headers(&[("Mcp-Name", "task.events")]);
        assert!(validate_mcp_name_from_headers(&h, "events/poll", "task.events", true).is_ok());

        // Missing header fails on 2026-07-28+, passes when optional (legacy).
        let empty = HeaderMap::new();
        let err =
            validate_mcp_name_from_headers(&empty, "events/poll", "task.events", true).unwrap_err();
        assert_eq!(err.code, ErrorCode::HEADER_MISMATCH);
        assert!(
            validate_mcp_name_from_headers(&empty, "events/poll", "task.events", false).is_ok()
        );

        // Mismatch fails even on legacy.
        let mismatch = headers(&[("Mcp-Name", "session.events")]);
        let err = validate_mcp_name_from_headers(&mismatch, "events/poll", "task.events", false)
            .unwrap_err();
        assert_eq!(err.code, ErrorCode::HEADER_MISMATCH);

        // Duplicate header fails.
        let dup = headers(&[("Mcp-Name", "task.events"), ("Mcp-Name", "task.events")]);
        let err =
            validate_mcp_name_from_headers(&dup, "events/poll", "task.events", true).unwrap_err();
        assert_eq!(err.code, ErrorCode::HEADER_MISMATCH);

        // Base64 sentinel decodes properly.
        let b64 = base64::engine::general_purpose::STANDARD.encode("task.events");
        let encoded = format!("=?base64?{b64}?=");
        let h_b64 = headers(&[("Mcp-Name", &encoded)]);
        assert!(validate_mcp_name_from_headers(&h_b64, "events/poll", "task.events", true).is_ok());

        // Invalid base64 sentinel fails.
        let h_bad = headers(&[("Mcp-Name", "=?base64?!!!not-base64!!!?=")]);
        let err =
            validate_mcp_name_from_headers(&h_bad, "events/poll", "task.events", true).unwrap_err();
        assert_eq!(err.code, ErrorCode::HEADER_MISMATCH);
    }

    #[test]
    fn event_cursors_round_trip_and_reject_mismatched_streams() {
        let cursor = encode_cursor("task", "01JABCDEFGHJKMNPQRSTVWXYZ0", 42);
        assert_eq!(
            decode_cursor(&cursor, "task", "01JABCDEFGHJKMNPQRSTVWXYZ0").unwrap(),
            42
        );
        // Wrong kind or target rejected.
        assert!(decode_cursor(&cursor, "session", "01JABCDEFGHJKMNPQRSTVWXYZ0").is_err());
        assert!(decode_cursor(&cursor, "task", "01JABCDEFGHJKMNPQRSTVWXYZ1").is_err());
        assert!(decode_cursor("not-valid-base64!!!", "task", "x").is_err());
    }

    #[test]
    fn catalog_exposes_all_five_events_with_all_three_delivery_modes() {
        let catalog = event_catalog();
        let names: Vec<&str> = catalog
            .iter()
            .filter_map(|e| e.get("name").and_then(Value::as_str))
            .collect();
        assert_eq!(
            names,
            vec![
                EVENT_TASK,
                EVENT_SESSION,
                EVENT_WORKFLOW,
                EVENT_APPROVAL,
                EVENT_MACHINE
            ]
        );
        for item in &catalog {
            assert_eq!(item["delivery"], json!(["poll", "push", "webhook"]));
            assert_eq!(item["inputSchema"]["type"], "object");
            assert_eq!(item["payloadSchema"]["type"], "object");
        }
    }

    #[test]
    fn parse_event_spec_validates_known_events_and_arguments() {
        let ulid = ulid::Ulid::nil().to_string();
        assert!(parse_event_spec(EVENT_TASK, json!({ "taskId": ulid })).is_ok());
        assert!(parse_event_spec(EVENT_SESSION, json!({ "sessionId": ulid })).is_ok());
        assert!(parse_event_spec(EVENT_WORKFLOW, json!({ "workflowRunId": "run1" })).is_ok());
        assert!(
            parse_event_spec(
                EVENT_APPROVAL,
                json!({ "org": "seven30", "assignee": "me" })
            )
            .is_ok()
        );

        // Unknown event -> -32023 NotFound with kind: "event"
        let err = parse_event_spec("nope.events", json!({})).unwrap_err();
        assert_eq!(err.code, ErrorCode(ERR_NOT_FOUND));
        assert_eq!(err.data, Some(json!({ "kind": "event" })));

        // Missing required arg -> -32602 InvalidParams
        let err = parse_event_spec(EVENT_TASK, json!({})).unwrap_err();
        assert_eq!(err.code, ErrorCode::INVALID_PARAMS);

        // Unknown extra arg -> -32602 InvalidParams
        let err =
            parse_event_spec(EVENT_APPROVAL, json!({ "org": "seven30", "extra": 1 })).unwrap_err();
        assert_eq!(err.code, ErrorCode::INVALID_PARAMS);
    }
}
