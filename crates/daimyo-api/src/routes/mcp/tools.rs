//! MCP tool definitions, argument schemas, and handlers (§14.3).

use std::collections::BTreeMap;
use std::sync::Arc;
use std::time::Duration;

use daimyo_types::ids::{AgentName, OrgName, ProjectName, TaskId};
use daimyo_types::problem::{Problem, ProblemKind};
use futures::StreamExt;
use rmcp::handler::server::router::tool::{ToolRoute, ToolRouter};
use rmcp::handler::server::tool::{ToolCallContext, parse_json_object};
use rmcp::model::{
    CallToolResponse, CallToolResult, CreateTaskResult, ProgressNotificationParam, Tool,
};
use serde_json::{Value, json};

use super::DaimyoMcp;
use super::tasks;

/// Tools the MCP server exposes (§14.3).
pub const TOOL_NAMES: &[&str] = &[
    "agents_list",
    "agent_get",
    "agent_create",
    "agent_update",
    "agent_delete",
    "project_create",
    "task_create",
    "task_get",
    "task_cancel",
    "task_events_tail",
    "session_create",
    "session_send",
    "session_events_tail",
    "sessions_list",
    "session_close",
    "session_warm",
    "session_rewind",
    "session_fork",
    "session_machine",
    "session_inbox",
    "swarm_create",
    "swarm_get",
    "swarm_post",
    "swarm_read",
    "swarm_items",
    "swarm_close",
    "workflow_start",
    "workflow_run_get",
    "workflow_run_explain",
    "workflow_run_script",
    "workflow_save",
    "approvals_list",
    "approval_resolve",
    "attestation_revoke",
    "sandbox_create",
    "sandbox_exec",
    "sandbox_read_file",
    "sandbox_write_file",
    "sandbox_delete",
    "schedules_list",
    "files_upload",
    "files_list",
    "files_get",
    "memory_list_stores",
    "memory_list",
    "memory_read",
    "memory_write",
    "memory_patch",
    "memory_delete",
    "memory_versions",
    "memory_restore",
    "memory_search",
    "memory_dream",
    "memory_dream_get",
    "memory_dream_resolve",
    "recall_search",
    "recall_list",
    "recall_read",
    "recall_query",
    "data_stores_list",
    "state_read",
    "state_write",
    "state_history",
    "state_query",
    "doc_get",
    "doc_patch",
];

/// Longest `task_events_tail`/`session_events_tail`/`session_send(wait)` wait (§14.3).
const MAX_WAIT_SECONDS: u64 = 30;
/// Page size of one `task_events_tail`/`session_events_tail` answer.
const TAIL_LIMIT: i64 = 200;

/// Output of an MCP tool handler: either an immediate structured result or a
/// SEP-2663 task handle when the client declared task support.
enum ToolOutput {
    Complete(Value),
    Task(CreateTaskResult),
}

/// A tool handler: parsed JSON arguments in, [`ToolOutput`] out.
type Handler = Arc<
    dyn for<'a> Fn(
            &'a mut ToolCallContext<'a, DaimyoMcp>,
        ) -> futures::future::BoxFuture<'a, Result<ToolOutput, Problem>>
        + Send
        + Sync,
>;

/// Whether the calling MCP client advertised SEP-2663 `io.modelcontextprotocol/tasks`.
fn client_supports_tasks(ctx: &ToolCallContext<'_, DaimyoMcp>) -> bool {
    ctx.request_context
        .client_capabilities()
        .is_some_and(|caps| caps.supports_tasks())
}

/// The tool router: exactly the §14.3 tools, advertised for a caller of
/// `org` (see [`advertised_shape`]).
pub(super) fn build_router(org: &OrgName) -> ToolRouter<DaimyoMcp> {
    let mut router = ToolRouter::new();
    for name in TOOL_NAMES {
        let handler = handler_for(name);
        let (description, schema) = advertised_shape(name, org);
        let schema: rmcp::model::JsonObject = serde_json::from_value(schema).unwrap_or_default();
        let route = ToolRoute::new_dyn(
            Tool::new(name.to_string(), description, std::sync::Arc::new(schema)),
            move |ctx: ToolCallContext<'_, DaimyoMcp>| {
                let handler = handler.clone();
                Box::pin(async move {
                    let mut ctx = ctx;
                    match handler(&mut ctx).await {
                        Ok(ToolOutput::Complete(value)) => Ok(CallToolResponse::Complete(
                            CallToolResult::structured(value),
                        )),
                        Ok(ToolOutput::Task(task)) => Ok(CallToolResponse::Task(task)),
                        Err(problem) => Ok(CallToolResponse::Complete(problem_result(&problem))),
                    }
                })
            },
        );
        router.add_route(route);
    }
    router
}

/// Wraps a handler returning a plain JSON `Value` into a [`Handler`].
fn wrap_complete<F>(f: F) -> Handler
where
    F: for<'a> Fn(
            &'a mut ToolCallContext<'a, DaimyoMcp>,
        ) -> futures::future::BoxFuture<'a, Result<Value, Problem>>
        + Send
        + Sync
        + 'static,
{
    Arc::new(move |ctx: &mut ToolCallContext<'_, DaimyoMcp>| {
        let fut = f(ctx);
        Box::pin(async move { fut.await.map(ToolOutput::Complete) })
    })
}

/// The shape a connection of `org` advertises for tool `name`: the handler's
/// own ([`tool_shape`]), except that `org` is optional and says it defaults
/// to `org`. A token is verified against exactly one org, so a client never
/// has to guess it; [`parse_args`] fills it in.
fn advertised_shape(name: &str, org: &OrgName) -> (&'static str, Value) {
    let (description, mut schema) = tool_shape(name);
    if let Some(property) = schema.pointer_mut("/properties/org") {
        *property = json!({
            "type": "string",
            "description": format!(
                "the org; defaults to `{org}`, the org this connection is signed in to and the only one it can act in"
            ),
        });
        if let Some(required) = schema.get_mut("required").and_then(Value::as_array_mut) {
            required.retain(|property| property != "org");
        }
    }
    (description, schema)
}

/// Parses tool arguments from the context, or a caller-visible problem.
/// A tool that takes an `org` gets the caller's own when it names none (or
/// an empty one); arguments are then coerced to the tool's schema (see
/// [`coerce_args`]).
fn parse_args<T: serde::de::DeserializeOwned>(
    ctx: &mut ToolCallContext<'_, DaimyoMcp>,
) -> Result<T, Problem> {
    let mut args = ctx.arguments.take().unwrap_or_default();
    let (_, schema) = tool_shape(&ctx.name);
    default_org(&schema, ctx.service.parts().1.org(), &mut args);
    coerce_args(&schema, &mut args);
    parse_json_object(args).map_err(|err| {
        Problem::new(ProblemKind::InvalidInput)
            .with_detail(format!("the tool arguments do not match the schema: {err}"))
    })
}

/// Names `org` in `args` when the tool takes an org and the caller left it
/// out, null or empty. A named org is kept as sent, so a foreign one is still
/// refused at the org boundary.
fn default_org(schema: &Value, org: &OrgName, args: &mut serde_json::Map<String, Value>) {
    if schema.pointer("/properties/org").is_none() {
        return;
    }
    let named = match args.get("org") {
        None | Some(Value::Null) => false,
        Some(Value::String(named)) => !named.trim().is_empty(),
        // Any other type is left for the schema check to refuse.
        Some(_) => true,
    };
    if !named {
        args.insert("org".to_owned(), Value::String(org.to_string()));
    }
}

/// Repairs top-level arguments some MCP clients send in the wrong JSON type.
/// An `object` argument sent as a JSON-encoded string (Open WebUI does this)
/// is parsed, and an integral float sent for an `integer` argument (`10.0`)
/// becomes that integer. Anything else is left as sent, for the schema check
/// to refuse.
fn coerce_args(schema: &Value, args: &mut serde_json::Map<String, Value>) {
    let Some(properties) = schema.get("properties").and_then(Value::as_object) else {
        return;
    };
    for (name, value) in args.iter_mut() {
        let Some(kind) = properties
            .get(name)
            .and_then(|property| property.get("type"))
            .and_then(Value::as_str)
        else {
            continue;
        };
        match (kind, &*value) {
            ("object", Value::String(text)) => {
                if let Ok(parsed @ Value::Object(_)) = serde_json::from_str::<Value>(text) {
                    *value = parsed;
                }
            }
            ("integer", Value::Number(number)) if number.is_f64() => {
                if let Some(float) = number.as_f64()
                    && float.fract() == 0.0
                    && float.abs() <= 9_007_199_254_740_992.0
                {
                    // Exact: an integral float within 2^53 converts losslessly.
                    *value = json!(float as i64);
                }
            }
            _ => {}
        }
    }
}

/// Dispatches a tool name to its handler.
fn handler_for(name: &str) -> Handler {
    match name {
        "agents_list" => wrap_complete(|ctx| Box::pin(agents_list(ctx))),
        "agent_get" => wrap_complete(|ctx| Box::pin(agent_get(ctx))),
        "agent_create" => wrap_complete(|ctx| Box::pin(agent_create(ctx))),
        "agent_update" => wrap_complete(|ctx| Box::pin(agent_update(ctx))),
        "agent_delete" => wrap_complete(|ctx| Box::pin(agent_delete(ctx))),
        "project_create" => wrap_complete(|ctx| Box::pin(project_create(ctx))),
        "task_create" => {
            Arc::new(|ctx: &mut ToolCallContext<'_, DaimyoMcp>| Box::pin(task_create(ctx)) as _)
        }
        "task_get" => wrap_complete(|ctx| Box::pin(task_get(ctx))),
        "task_cancel" => wrap_complete(|ctx| Box::pin(task_cancel(ctx))),
        "task_events_tail" => wrap_complete(|ctx| Box::pin(task_events_tail(ctx))),
        "session_create" => wrap_complete(|ctx| Box::pin(session_create(ctx))),
        "session_send" => {
            Arc::new(|ctx: &mut ToolCallContext<'_, DaimyoMcp>| Box::pin(session_send(ctx)) as _)
        }
        "session_events_tail" => wrap_complete(|ctx| Box::pin(session_events_tail(ctx))),
        "sessions_list" => wrap_complete(|ctx| Box::pin(sessions_list(ctx))),
        "session_close" => wrap_complete(|ctx| Box::pin(session_close(ctx))),
        "session_warm" => wrap_complete(|ctx| Box::pin(session_warm(ctx))),
        "session_rewind" => wrap_complete(|ctx| Box::pin(session_rewind(ctx))),
        "session_fork" => wrap_complete(|ctx| Box::pin(session_fork(ctx))),
        "session_machine" => wrap_complete(|ctx| Box::pin(session_machine(ctx))),
        "session_inbox" => wrap_complete(|ctx| Box::pin(session_inbox(ctx))),
        "swarm_create" => wrap_complete(|ctx| Box::pin(swarm_create(ctx))),
        "swarm_get" => wrap_complete(|ctx| Box::pin(swarm_get(ctx))),
        "swarm_post" => wrap_complete(|ctx| Box::pin(swarm_post(ctx))),
        "swarm_read" => wrap_complete(|ctx| Box::pin(swarm_read(ctx))),
        "swarm_items" => wrap_complete(|ctx| Box::pin(swarm_items(ctx))),
        "swarm_close" => wrap_complete(|ctx| Box::pin(swarm_close(ctx))),
        "workflow_start" => {
            Arc::new(|ctx: &mut ToolCallContext<'_, DaimyoMcp>| Box::pin(workflow_start(ctx)) as _)
        }
        "workflow_run_get" => wrap_complete(|ctx| Box::pin(workflow_run_get(ctx))),
        "workflow_run_explain" => wrap_complete(|ctx| Box::pin(workflow_run_explain(ctx))),
        "workflow_run_script" => Arc::new(|ctx: &mut ToolCallContext<'_, DaimyoMcp>| {
            Box::pin(workflow_run_script(ctx)) as _
        }),
        "workflow_save" => wrap_complete(|ctx| Box::pin(workflow_save(ctx))),
        "approvals_list" => wrap_complete(|ctx| Box::pin(approvals_list(ctx))),
        "approval_resolve" => wrap_complete(|ctx| Box::pin(approval_resolve(ctx))),
        "attestation_revoke" => wrap_complete(|ctx| Box::pin(attestation_revoke(ctx))),
        "sandbox_create" => wrap_complete(|ctx| Box::pin(sandbox_create(ctx))),
        "sandbox_exec" => wrap_complete(|ctx| Box::pin(sandbox_exec(ctx))),
        "sandbox_read_file" => wrap_complete(|ctx| Box::pin(sandbox_read_file(ctx))),
        "sandbox_write_file" => wrap_complete(|ctx| Box::pin(sandbox_write_file(ctx))),
        "schedules_list" => wrap_complete(|ctx| Box::pin(schedules_list(ctx))),
        "files_upload" => wrap_complete(|ctx| Box::pin(files_upload(ctx))),
        "files_list" => wrap_complete(|ctx| Box::pin(files_list(ctx))),
        "files_get" => wrap_complete(|ctx| Box::pin(files_get(ctx))),
        "memory_list_stores" => wrap_complete(|ctx| Box::pin(memory_list_stores(ctx))),
        "memory_list" => wrap_complete(|ctx| Box::pin(memory_list(ctx))),
        "memory_read" => wrap_complete(|ctx| Box::pin(memory_read(ctx))),
        "memory_write" => wrap_complete(|ctx| Box::pin(memory_write(ctx))),
        "memory_patch" => wrap_complete(|ctx| Box::pin(memory_patch(ctx))),
        "memory_delete" => wrap_complete(|ctx| Box::pin(memory_delete(ctx))),
        "memory_versions" => wrap_complete(|ctx| Box::pin(memory_versions(ctx))),
        "memory_restore" => wrap_complete(|ctx| Box::pin(memory_restore(ctx))),
        "memory_search" => wrap_complete(|ctx| Box::pin(memory_search(ctx))),
        "memory_dream" => {
            Arc::new(|ctx: &mut ToolCallContext<'_, DaimyoMcp>| Box::pin(memory_dream(ctx)) as _)
        }
        "memory_dream_get" => wrap_complete(|ctx| Box::pin(memory_dream_get(ctx))),
        "memory_dream_resolve" => wrap_complete(|ctx| Box::pin(memory_dream_resolve(ctx))),
        "recall_search" => wrap_complete(|ctx| Box::pin(recall_search(ctx))),
        "recall_list" => wrap_complete(|ctx| Box::pin(recall_list(ctx))),
        "recall_read" => wrap_complete(|ctx| Box::pin(recall_read(ctx))),
        "recall_query" => wrap_complete(|ctx| Box::pin(recall_query(ctx))),
        "sandbox_delete" => wrap_complete(|ctx| Box::pin(sandbox_delete(ctx))),
        "data_stores_list" => wrap_complete(|ctx| Box::pin(data_stores_list(ctx))),
        "state_read" => wrap_complete(|ctx| Box::pin(state_read(ctx))),
        "state_write" => wrap_complete(|ctx| Box::pin(state_write(ctx))),
        "state_history" => wrap_complete(|ctx| Box::pin(state_history(ctx))),
        "state_query" => wrap_complete(|ctx| Box::pin(state_query(ctx))),
        "doc_get" => wrap_complete(|ctx| Box::pin(doc_get(ctx))),
        "doc_patch" => wrap_complete(|ctx| Box::pin(doc_patch(ctx))),
        other => {
            let name = other.to_owned();
            Arc::new(move |_ctx: &mut ToolCallContext<'_, DaimyoMcp>| {
                let name = name.clone();
                Box::pin(async move {
                    Err::<ToolOutput, Problem>(
                        Problem::new(ProblemKind::NotFound)
                            .with_detail(format!("unknown tool {name:?}")),
                    )
                }) as futures::future::BoxFuture<'_, Result<ToolOutput, Problem>>
            })
        }
    }
}

/// Decodes a tool's `outcome` argument (§6.4).
///
/// The argument is raw JSON so the advertised shape stays the documentation:
/// a bad object is the caller's `invalid-input`, named by its field.
fn parse_outcome(
    value: Option<Value>,
) -> Result<Option<daimyo_types::outcome::OutcomeRequest>, Problem> {
    value
        .map(|value| {
            serde_json::from_value(value).map_err(|err| {
                Problem::new(ProblemKind::InvalidInput).with_detail(format!("outcome: {err}"))
            })
        })
        .transpose()
}
/// The description and JSON input schema of a tool.
fn tool_shape(name: &str) -> (&'static str, Value) {
    match name {
        "files_upload" => (
            "Stores an inline base64 body of at most 10 MiB, or with no body returns a presigned PUT for a larger upload of exactly sizeBytes.",
            json!({
                "type": "object",
                "properties": {
                    "org": { "type": "string" },
                    "key": { "type": "string", "description": "object key under a writable prefix; defaults to users/<person>/<ulid>" },
                    "project": { "type": "string" },
                    "contentType": { "type": "string" },
                    "sizeBytes": { "type": "integer", "description": "exact size in bytes; required without body" },
                    "expiresAt": { "type": "string", "format": "date-time" },
                    "body": { "type": "string", "description": "base64 bytes, at most 10 MiB" },
                },
                "required": ["org"],
            }),
        ),
        "files_list" => (
            "Lists the org files under a prefix the caller may read.",
            json!({
                "type": "object",
                "properties": {
                    "org": { "type": "string" },
                    "prefix": { "type": "string" },
                    "cursor": { "type": "string" },
                    "limit": { "type": "integer" },
                },
                "required": ["org"],
            }),
        ),
        "files_get" => (
            "Returns a presigned GET for one org file the caller may read.",
            json!({
                "type": "object",
                "properties": {
                    "org": { "type": "string" },
                    "key": { "type": "string" },
                },
                "required": ["org", "key"],
            }),
        ),
        "schedules_list" => (
            "Lists one page of the cron schedules of an org the caller may read; `nextCursor` pages on.",
            json!({
                "type": "object",
                "properties": {
                    "org": { "type": "string" },
                    "cursor": { "type": "string" },
                    "limit": { "type": "integer" },
                },
                "required": ["org"],
            }),
        ),
        "agents_list" => (
            "Lists one page of the agents of an org the caller may read; `nextCursor` pages on.",
            json!({
                "type": "object",
                "properties": {
                    "org": { "type": "string" },
                    "cursor": { "type": "string" },
                    "limit": { "type": "integer" },
                },
                "required": ["org"],
            }),
        ),
        "agent_get" => (
            "Reads one agent with its revisions, endpoints and operations (each with its input and output schemas).",
            json!({
                "type": "object",
                "properties": {
                    "org": { "type": "string" },
                    "project": { "type": "string" },
                    "agent": { "type": "string" },
                },
                "required": ["org", "project", "agent"],
            }),
        ),
        "agent_create" => (
            "Creates or replaces an API-managed agent from its native Agent spec; compilation is asynchronous. GitOps agents cannot be adopted.",
            json!({
                "type": "object",
                "properties": {
                    "org": { "type": "string" },
                    "project": { "type": "string" },
                    "agent": { "type": "string" },
                    "spec": { "type": "object" },
                },
                "required": ["org", "project", "agent", "spec"],
                "additionalProperties": false,
            }),
        ),
        "agent_update" => (
            "Replaces an API-managed agent spec; use patch=true for JSON merge patch. Compilation is asynchronous. GitOps agents cannot be adopted.",
            json!({
                "type": "object",
                "properties": {
                    "org": { "type": "string" },
                    "project": { "type": "string" },
                    "agent": { "type": "string" },
                    "spec": { "type": "object" },
                    "patch": { "type": "boolean" },
                },
                "required": ["org", "project", "agent", "spec"],
                "additionalProperties": false,
            }),
        ),
        "agent_delete" => (
            "Deletes an API-managed agent. GitOps agents cannot be deleted through the API.",
            json!({
                "type": "object",
                "properties": {
                    "org": { "type": "string" },
                    "project": { "type": "string" },
                    "agent": { "type": "string" },
                },
                "required": ["org", "project", "agent"],
                "additionalProperties": false,
            }),
        ),
        "project_create" => (
            "Creates an API-managed project in the organization's configuration namespace.",
            json!({
                "type": "object",
                "properties": {
                    "org": { "type": "string" },
                    "name": { "type": "string" },
                    "description": { "type": "string" },
                    "idempotencyKey": { "type": "string" },
                },
                "required": ["org", "name"],
                "additionalProperties": false,
            }),
        ),
        "task_create" => (
            "Creates a task of an operation; a repeated idempotency key returns the existing task.",
            json!({
                "type": "object",
                "properties": {
                    "org": { "type": "string" },
                    "project": { "type": "string" },
                    "agent": { "type": "string" },
                    "operation": { "type": "string" },
                    "input": { "type": "object", "description": "the operation's input object, matching its inputSchema (agent_get lists it)" },
                    "endpoint": { "type": "string" },
                    "idempotencyKey": { "type": "string" },
                    "model": { "type": "string", "description": "bounded per-task model override (must be in the pinned revision's model grants)" },
                    "reasoningEffort": { "type": "string", "description": "bounded per-task reasoning effort override (supported harness kinds only)" },
                    "memory": {
                        "type": "array",
                        "description": "Memory stores to attach, added to the ones the agent's spec lists. A store must exist and be yours to attach. A name alone gets write access where you may write it.",
                        "items": {
                            "anyOf": [
                                { "type": "string", "description": "the store's name" },
                                {
                                    "type": "object",
                                    "properties": {
                                        "store": { "type": "string" },
                                        "access": { "type": "string", "enum": ["read", "write"] },
                                        "instructions": { "type": "string", "description": "how to use the store in this session or task" }
                                    },
                                    "required": ["store"]
                                }
                            ]
                        }
                    },
                    "outcome": {
                        "type": "object",
                        "description": "Grade the result against a rubric and iterate on the feedback (§6.4).",
                        "properties": {
                            "rubric": {},
                            "grader": { "type": "string" },
                            "maxIterations": { "type": "integer" },
                        },
                        "required": ["rubric"],
                    },
                    "files": {
                        "type": "array",
                        "description": "objects copied into /workspace/inputs before the agent starts",
                        "items": {
                            "type": "object",
                            "properties": {
                                "key": { "type": "string" },
                                "prefix": { "type": "string" },
                                "path": { "type": "string" },
                            },
                            "required": ["path"],
                        },
                    },
                },
                "required": ["org", "project", "agent", "operation", "input"],
            }),
        ),
        "task_get" => (
            "Reads one task.",
            json!({
                "type": "object",
                "properties": { "taskId": { "type": "string" } },
                "required": ["taskId"],
            }),
        ),
        "task_cancel" => (
            "Cancels a running task.",
            json!({
                "type": "object",
                "properties": { "taskId": { "type": "string" } },
                "required": ["taskId"],
            }),
        ),
        "task_events_tail" => (
            "Returns the task's events after a sequence, long-polling up to waitSeconds.",
            json!({
                "type": "object",
                "properties": {
                    "taskId": { "type": "string" },
                    "after": { "type": "integer" },
                    "waitSeconds": { "type": "integer" },
                },
                "required": ["taskId"],
            }),
        ),
        "session_create" => (
            "Creates a session against an agent's turn operation.",
            json!({
                "type": "object",
                "properties": {
                    "org": { "type": "string" },
                    "project": { "type": "string" },
                    "agent": { "type": "string" },
                    "operation": { "type": "string" },
                    "endpoint": { "type": "string" },
                    "idleTtl": { "type": "string" },
                    "maxLifetime": { "type": "string" },
                    "message": { "type": "object", "description": "the first turn's input object, matching the operation's inputSchema" },
                    "idempotencyKey": { "type": "string" },
                    "memory": {
                        "type": "array",
                        "description": "Memory stores to attach, added to the ones the agent's spec lists. A store must exist and be yours to attach. A name alone gets write access where you may write it.",
                        "items": {
                            "anyOf": [
                                { "type": "string", "description": "the store's name" },
                                {
                                    "type": "object",
                                    "properties": {
                                        "store": { "type": "string" },
                                        "access": { "type": "string", "enum": ["read", "write"] },
                                        "instructions": { "type": "string", "description": "how to use the store in this session or task" }
                                    },
                                    "required": ["store"]
                                }
                            ]
                        }
                    },
                    "outcome": {
                        "type": "object",
                        "description": "Grade the first turn's result against a rubric (§6.4).",
                        "properties": {
                            "rubric": {},
                            "grader": { "type": "string" },
                            "maxIterations": { "type": "integer" },
                        },
                        "required": ["rubric"],
                    },
                    "key": { "type": "string", "description": "optional stable lookup key scoped to (org, project, agent, owner)" },
                    "onClosed": { "type": "string", "enum": ["recreate", "drop", "reject"] },
                },
                "required": ["org", "project", "agent", "operation"],
            }),
        ),
        "session_send" => (
            "Sends a message to a session; with wait, blocks until the turn ends or 30s pass (then timedOut is true).",
            json!({
                "type": "object",
                "properties": {
                    "sessionId": { "type": "string" },
                    "input": { "type": "object", "description": "the turn's input object, matching the session operation's inputSchema" },
                    "interrupt": { "type": "boolean" },
                    "wait": { "type": "boolean" },
                    "idempotencyKey": { "type": "string" },
                    "outcome": {
                        "type": "object",
                        "description": "Grade this turn's result against a rubric (§6.4).",
                        "properties": {
                            "rubric": {},
                            "grader": { "type": "string" },
                            "maxIterations": { "type": "integer" },
                        },
                        "required": ["rubric"],
                    },
                    "files": {
                        "type": "array",
                        "description": "objects copied into /workspace/inputs before the turn runs",
                        "items": {
                            "type": "object",
                            "properties": {
                                "key": { "type": "string" },
                                "prefix": { "type": "string" },
                                "path": { "type": "string" },
                            },
                            "required": ["path"],
                        },
                    },
                },
                "required": ["sessionId", "input"],
            }),
        ),
        "session_events_tail" => (
            "Returns the session's events after a session-wide sequence, long-polling up to waitSeconds.",
            json!({
                "type": "object",
                "properties": {
                    "sessionId": { "type": "string" },
                    "after": { "type": "integer" },
                    "waitSeconds": { "type": "integer" },
                },
                "required": ["sessionId"],
            }),
        ),
        "sessions_list" => (
            "Lists the caller's sessions.",
            json!({
                "type": "object",
                "properties": {
                    "org": { "type": "string" },
                    "agent": { "type": "string" },
                    "state": { "type": "string", "enum": ["hot", "cold", "closed", "open"] },
                    "forkedFrom": { "type": "string" },
                    "swarm": { "type": "string", "description": "restrict to member sessions of one swarm" },
                    "key": { "type": "string", "description": "restrict to sessions with this lookup key" },
                    "limit": { "type": "integer" },
                    "cursor": { "type": "string" },
                },
            }),
        ),
        "session_close" => (
            "Closes a session.",
            json!({
                "type": "object",
                "properties": { "sessionId": { "type": "string" } },
                "required": ["sessionId"],
            }),
        ),
        "swarm_create" => (
            "Creates a runtime swarm in a project with optional cold-born initial members, spend ceiling, TTL, and human approvers.",
            json!({
                "type": "object",
                "properties": {
                    "org": { "type": "string" },
                    "project": { "type": "string" },
                    "ttl": { "type": "string", "description": "lifetime such as 4h or 7d (default 4h, max 30d)" },
                    "budgetUsd": { "type": "number", "description": "optional hard total spend cap in USD" },
                    "memberTurnBudgetUsd": { "type": "number", "description": "optional default per-turn spend cap in USD" },
                    "maxHops": { "type": "integer", "description": "max causal hops for peer wakes (default 6)" },
                    "maxMembers": { "type": "integer", "description": "max active members (default 32)" },
                    "maxConcurrentSessions": { "type": "integer", "description": "optional per-swarm hot session concurrency cap" },
                    "approvers": { "type": "array", "items": { "type": "string" }, "description": "human/group principals assigned to member tool approvals" },
                    "metadata": { "type": "object" },
                    "members": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "agent": { "type": "string" },
                                "operation": { "type": "string" },
                                "endpoint": { "type": "string" },
                                "alias": { "type": "string" },
                                "idleTtl": { "type": "string" },
                                "turnBudgetUsd": { "type": "number" },
                                "warm": { "type": "boolean" },
                                "replyTo": { "type": "string" },
                            },
                            "required": ["agent", "operation"],
                        },
                    },
                    "idempotencyKey": { "type": "string" },
                    "key": { "type": "string", "description": "optional stable lookup key scoped to (org, project, owner)" },
                    "onClosed": { "type": "string", "enum": ["recreate", "drop", "reject"] },
                },
                "required": ["org", "project"],
            }),
        ),
        "swarm_get" => (
            "Reads a runtime swarm, its spend accounting, and its member roster.",
            json!({
                "type": "object",
                "properties": { "swarmId": { "type": "string" } },
                "required": ["swarmId"],
            }),
        ),
        "swarm_post" => (
            "Posts a message to a swarm (to member aliases, [\"owner\"], or [] for log-only).",
            json!({
                "type": "object",
                "properties": {
                    "swarmId": { "type": "string" },
                    "to": { "type": "array", "items": { "type": "string" } },
                    "body": { "type": "string" },
                    "correlationId": { "type": "string" },
                    "metadata": { "type": "object" },
                    "steer": { "type": "boolean" },
                    "idempotencyKey": { "type": "string" },
                },
                "required": ["swarmId", "to", "body"],
            }),
        ),
        "swarm_read" => (
            "Reads recorded messages from a swarm's event log after an optional sequence number.",
            json!({
                "type": "object",
                "properties": {
                    "swarmId": { "type": "string" },
                    "after": { "type": "integer" },
                    "from": { "type": "string" },
                    "limit": { "type": "integer" },
                },
                "required": ["swarmId"],
            }),
        ),
        "swarm_items" => (
            "Lists work items in a swarm's shared task ledger, optionally filtered by status or assignee. With group, keyPrefix, limit or cursor it answers one page of summaries, newest first; pass its nextCursor as cursor for the next.",
            json!({
                "type": "object",
                "properties": {
                    "swarmId": { "type": "string" },
                    "status": { "type": "string", "enum": ["open", "in_progress", "cancel_requested", "blocked", "done", "failed", "canceled"] },
                    "assignee": { "type": "string" },
                    "group": { "type": "string", "description": "only items of this group" },
                    "keyPrefix": { "type": "string", "description": "only items whose key starts with this text" },
                    "limit": { "type": "integer", "description": "page size, 1 to 200 (default 50)" },
                    "cursor": { "type": "string", "description": "the previous page's nextCursor" },
                },
                "required": ["swarmId"],
            }),
        ),
        "swarm_close" => (
            "Atomically closes a swarm and all of its member sessions.",
            json!({
                "type": "object",
                "properties": { "swarmId": { "type": "string" } },
                "required": ["swarmId"],
            }),
        ),
        "session_warm" => (
            "Warms a cold session without sending a message: its pod launches (restoring the workspace) so a later session_send overlaps no cold start. Already hot is a no-op. A warmed session with no message goes cold again after its idle TTL.",
            json!({
                "type": "object",
                "properties": { "sessionId": { "type": "string" } },
                "required": ["sessionId"],
            }),
        ),
        "session_rewind" => (
            "Rewinds a session so a turn is its last active one: later turns are superseded and hidden, the workspace is restored to that turn unless restore is conversation, and an optional message is queued as the next turn. Refused while a turn is running or the session is closed.",
            json!({
                "type": "object",
                "properties": {
                    "sessionId": { "type": "string" },
                    "toTurn": { "type": "integer" },
                    "restore": { "type": "string", "enum": ["both", "conversation"] },
                    "message": { "type": "object" },
                    "files": { "type": "array", "items": { "type": "object" } },
                    "idempotencyKey": { "type": "string" },
                },
                "required": ["sessionId", "toTurn"],
            }),
        ),
        "session_machine" => (
            "Reads a session machine: its state, typed data, what the state accepts, pending and recent inbox items with provenance and settlement, the latest journal decisions with traces, timers and unapplied effects. With probeKind (message or signal), it instead dry-runs the machine on its pending inbox plus that probe and says whether it would wake it and what it would do; nothing is written.",
            json!({
                "type": "object",
                "properties": {
                    "sessionId": { "type": "string" },
                    "probeKind": { "type": "string", "enum": ["message", "signal"] },
                    "name": { "type": "string", "description": "probeKind=signal: the signal name" },
                    "input": { "description": "the probe payload" },
                },
                "required": ["sessionId"],
            }),
        ),
        "session_inbox" => (
            "Delivers a message or a named signal into a session machine's durable inbox with your verified provenance, then lets the machine decide: it may start or steer a turn, transition, defer the item or reject it. Returns the inbox item and any turn it started.",
            json!({
                "type": "object",
                "properties": {
                    "sessionId": { "type": "string" },
                    "kind": { "type": "string", "enum": ["message", "signal"] },
                    "name": { "type": "string" },
                    "strict": {"type":"boolean","description":"Reject a new signal if it would remain pending."},
                    "input": {},
                    "idempotencyKey": { "type": "string" },
                },
                "required": ["sessionId"],
            }),
        ),
        "session_fork" => (
            "Forks a session into a new independent session at a turn, optionally queuing a message as the fork's first turn.",
            json!({
                "type": "object",
                "properties": {
                    "sessionId": { "type": "string" },
                    "atTurn": { "type": "integer" },
                    "message": { "type": "object" },
                    "files": { "type": "array", "items": { "type": "object" } },
                    "idempotencyKey": { "type": "string" },
                },
                "required": ["sessionId"],
            }),
        ),
        "workflow_start" => (
            "Starts a workflow run.",
            json!({
                "type": "object",
                "properties": {
                    "org": { "type": "string" },
                    "project": { "type": "string" },
                    "workflow": { "type": "string" },
                    "input": { "type": "object" },
                    "idempotencyKey": { "type": "string" },
                },
                "required": ["org", "project", "workflow", "input"],
            }),
        ),
        "workflow_run_script" => (
            "Runs an ad-hoc script workflow and returns the workflow run.",
            json!({
                "type": "object",
                "properties": {
                    "org": { "type": "string" },
                    "project": { "type": "string" },
                    "source": { "type": "string" },
                    "language": { "type": "string", "enum": ["typescript", "python"] },
                    "name": { "type": "string" },
                    "input": { "type": "object" },
                    "idempotencyKey": { "type": "string" },
                },
                "required": ["org", "project", "source"],
            }),
        ),
        "workflow_save" => (
            "Stores a workflow run's script as a named workflow.",
            json!({
                "type": "object",
                "properties": {
                    "org": { "type": "string" },
                    "project": { "type": "string" },
                    "workflowRunId": { "type": "string" },
                    "name": { "type": "string" },
                },
                "required": ["org", "project", "workflowRunId", "name"],
            }),
        ),
        "workflow_run_get" => (
            "Reads one workflow run.",
            json!({
                "type": "object",
                "properties": { "workflowRunId": { "type": "string" } },
                "required": ["workflowRunId"],
            }),
        ),
        "workflow_run_explain" => (
            "Explains whether an event or signal would wake a workflow run's waits, and which check fails if not. A dry run: nothing is delivered or consumed. kind=event needs subject and event (a CloudEvent); kind=signal needs name (input optional) for a signal not yet sent; kind=signalId needs signalId for one already in the inbox.",
            json!({
                "type": "object",
                "properties": {
                    "workflowRunId": { "type": "string" },
                    "kind": { "type": "string", "enum": ["event", "signal", "signalId"] },
                    "subject": { "type": "string", "description": "kind=event: the NATS subject the event arrives on" },
                    "event": { "type": "object", "description": "kind=event: the CloudEvent" },
                    "name": { "type": "string", "description": "kind=signal: the signal name" },
                    "input": { "description": "kind=signal: the signal input" },
                    "signalId": { "type": "string", "description": "kind=signalId: a signal id from its receipt" },
                },
                "required": ["workflowRunId", "kind"],
            }),
        ),
        "approvals_list" => (
            "Lists open approvals visible to the caller.",
            json!({
                "type": "object",
                "properties": {
                    "assignee": { "type": "string" },
                    "limit": { "type": "integer" },
                    "cursor": { "type": "string" },
                },
            }),
        ),
        "attestation_revoke" => (
            "Revokes a conformance attestation of the org (attestationId from GET /v1/orgs/{org}/attestations). A revoked attestation no longer opens the gate: agents whose revisions relied on it turn not ready with reason AttestationRevoked unless another passing attestation stands. Requires attestation::write; reason is recorded.",
            json!({
                "type": "object",
                "properties": {
                    "org": { "type": "string" },
                    "attestationId": { "type": "string" },
                    "reason": { "type": "string" },
                },
                "required": ["org", "attestationId", "reason"],
            }),
        ),
        "approval_resolve" => (
            "Resolves an open approval (by approvalId from approvals_list) with a decision and values. A tool approval takes no values; its decisions are allow_once, allow_session or deny, and `note` is the reason a deny returns to the agent.",
            json!({
                "type": "object",
                "properties": {
                    "approvalId": { "type": "string" },
                    "decision": { "type": "string" },
                    "values": { "type": "object" },
                    "note": { "type": "string" },
                },
                "required": ["approvalId", "decision"],
            }),
        ),
        "sandbox_create" => (
            "Creates a sandbox of a class.",
            json!({
                "type": "object",
                "properties": {
                    "org": { "type": "string" },
                    "class": { "type": "string" },
                    "image": { "type": "string" },
                    "ttl": { "type": "string" },
                    "labels": { "type": "object" },
                    "idempotencyKey": { "type": "string" },
                },
                "required": ["org", "class"],
            }),
        ),
        "sandbox_exec" => (
            "Runs a command in a sandbox and returns its output.",
            json!({
                "type": "object",
                "properties": {
                    "sandboxId": { "type": "string" },
                    "command": { "type": "array", "items": { "type": "string" } },
                    "cwd": { "type": "string" },
                    "env": { "type": "object" },
                    "timeoutSeconds": { "type": "integer" },
                },
                "required": ["sandboxId", "command"],
            }),
        ),
        "sandbox_read_file" => (
            "Reads one file relative to the sandbox workspace.",
            json!({
                "type": "object",
                "properties": {
                    "sandboxId": { "type": "string" },
                    "path": { "type": "string" },
                },
                "required": ["sandboxId", "path"],
            }),
        ),
        "sandbox_write_file" => (
            "Writes one file relative to the sandbox workspace.",
            json!({
                "type": "object",
                "properties": {
                    "sandboxId": { "type": "string" },
                    "path": { "type": "string" },
                    "contents": { "type": "string" },
                },
                "required": ["sandboxId", "path", "contents"],
            }),
        ),
        "memory_list_stores" => (
            "Lists the memory stores of an org the caller may read (§11c.3).",
            json!({
                "type": "object",
                "properties": {
                    "org": { "type": "string" },
                    "project": { "type": "string" },
                    "cursor": { "type": "string" },
                    "limit": { "type": "integer" },
                },
                "required": ["org"],
            }),
        ),
        "memory_list" => (
            "Lists one page of a memory store's documents, folded to depth when given (§11c.3).",
            json!({
                "type": "object",
                "properties": {
                    "store": { "type": "string" },
                    "pathPrefix": {
                        "type": "string",
                        "description": "only paths under this prefix",
                    },
                    "depth": {
                        "type": "integer",
                        "description": "fold deeper paths into their directory at this many segments",
                    },
                    "user": {
                        "type": "string",
                        "description": "the per-user namespace to address, as the caller's sub",
                    },
                    "cursor": { "type": "string" },
                    "limit": { "type": "integer" },
                },
                "required": ["store"],
            }),
        ),
        "memory_read" => (
            "Reads one memory document's body as text, at its current version or at version (§11c.3).",
            json!({
                "type": "object",
                "properties": {
                    "store": { "type": "string" },
                    "path": { "type": "string" },
                    "version": { "type": "integer" },
                    "user": {
                        "type": "string",
                        "description": "the per-user namespace to address, as the caller's sub",
                    },
                },
                "required": ["store", "path"],
            }),
        ),
        "memory_write" => (
            "Writes one memory document as a new version (§11c.3).",
            json!({
                "type": "object",
                "properties": {
                    "store": { "type": "string" },
                    "path": { "type": "string" },
                    "content": { "type": "string", "description": "the document's text" },
                    "expectedVersion": {
                        "type": "integer",
                        "description": "optional optimistic-concurrency version guard (0 for a new/deleted document)",
                    },
                    "user": {
                        "type": "string",
                        "description": "the per-user namespace to address, as the caller's sub",
                    },
                },
                "required": ["store", "path", "content"],
            }),
        ),
        "memory_patch" => (
            "Applies one exact substring replacement (oldStr -> newStr) to a UTF-8 memory document (§11c.3).",
            json!({
                "type": "object",
                "properties": {
                    "store": { "type": "string" },
                    "path": { "type": "string" },
                    "oldStr": {
                        "type": "string",
                        "description": "exact text to replace (must match once)",
                    },
                    "newStr": {
                        "type": "string",
                        "description": "replacement text (empty string deletes oldStr)",
                    },
                    "expectedVersion": {
                        "type": "integer",
                        "description": "optional optimistic-concurrency version guard",
                    },
                    "user": {
                        "type": "string",
                        "description": "the per-user namespace to address, as the caller's sub",
                    },
                },
                "required": ["store", "path", "oldStr", "newStr"],
            }),
        ),
        "memory_delete" => (
            "Deletes one memory document, recording a tombstone version (§11c.3).",
            json!({
                "type": "object",
                "properties": {
                    "store": { "type": "string" },
                    "path": { "type": "string" },
                    "user": {
                        "type": "string",
                        "description": "the per-user namespace to address, as the caller's sub",
                    },
                },
                "required": ["store", "path"],
            }),
        ),
        "memory_versions" => (
            "Lists one page of a memory store's versions (§11c.3).",
            json!({
                "type": "object",
                "properties": {
                    "store": { "type": "string" },
                    "path": { "type": "string", "description": "only this document's versions" },
                    "pathPrefix": {
                        "type": "string",
                        "description": "only versions of paths under this prefix",
                    },
                    "user": {
                        "type": "string",
                        "description": "the per-user namespace to address, as the caller's sub",
                    },
                    "cursor": { "type": "string" },
                    "limit": { "type": "integer" },
                },
                "required": ["store"],
            }),
        ),
        "memory_restore" => (
            "Restores one version as the new current version (§11c.3).",
            json!({
                "type": "object",
                "properties": {
                    "store": { "type": "string" },
                    "path": { "type": "string" },
                    "version": { "type": "integer" },
                    "user": {
                        "type": "string",
                        "description": "the per-user namespace to address, as the caller's sub",
                    },
                },
                "required": ["store", "path", "version"],
            }),
        ),
        "memory_search" => (
            "Hybrid-searches a memory store the caller may read (§11c.3).",
            json!({
                "type": "object",
                "properties": {
                    "store": { "type": "string" },
                    "query": { "type": "string" },
                    "limit": { "type": "integer" },
                    "pathPrefix": {
                        "type": "string",
                        "description": "only paths under this prefix",
                    },
                    "user": {
                        "type": "string",
                        "description": "the per-user namespace to address, as the caller's sub",
                    },
                },
                "required": ["store", "query"],
            }),
        ),
        "memory_dream" => (
            "Dreams a memory store: consolidates the documents of its shared namespace, or of one person's when `user` is given, and recent transcripts into a candidate version set (§11c.3).",
            json!({
                "type": "object",
                "properties": {
                    "store": { "type": "string" },
                    "user": {
                        "type": "string",
                        "description": "dream over this person's namespace of the store instead of the shared one: their `sub` or bare name. Only their own sessions and tasks are read.",
                    },
                    "since": {
                        "type": "string",
                        "description": "how far back to read transcripts: one unit like 7d, 24h, 30m",
                    },
                    "instructions": {
                        "type": "string",
                        "description": "what the dream should focus on",
                    },
                    "autoApply": {
                        "type": "boolean",
                        "description": "apply the candidate set as the caller as soon as the dreamer records it",
                    },
                    "agent": {
                        "type": "string",
                        "description": "the dreamer to run as <project>/<agent>.<operation>; absent runs the built-in dreamer",
                    },
                },
                "required": ["store"],
            }),
        ),
        "memory_dream_get" => (
            "Reads one dream with its candidate set: for each document it would change, the path, the action (write or delete), the whole new content and why. Review it against the current documents before resolving it (§11c.3).",
            json!({
                "type": "object",
                "properties": {
                    "dreamId": { "type": "string" },
                },
                "required": ["dreamId"],
            }),
        ),
        "memory_dream_resolve" => (
            "Approves or denies a dream's candidate set, or reverts an applied one. Approving writes the candidate versions as new memory versions; only the first approval applies a set. Reverting puts each document the apply wrote back to the version it had before, and leaves a document that changed again since (§11c.3).",
            json!({
                "type": "object",
                "properties": {
                    "dreamId": { "type": "string" },
                    "decision": { "type": "string", "enum": ["approve", "deny", "revert"] },
                },
                "required": ["dreamId", "decision"],
            }),
        ),
        "data_stores_list" => (
            "Lists a project's StateStores and DocStores the caller may read (#21-#23).",
            json!({
                "type": "object",
                "properties": {
                    "org": { "type": "string" },
                    "project": { "type": "string" },
                },
                "required": ["org", "project"],
            }),
        ),
        "state_read" => (
            "Reads one StateStore record (its disclosed fields only) with its version (#22).",
            json!({
                "type": "object",
                "properties": {
                    "store": { "type": "string" },
                    "collection": { "type": "string" },
                    "id": { "type": "string" },
                },
                "required": ["store", "collection", "id"],
            }),
        ),
        "state_write" => (
            "Writes one StateStore record: put, patch (JSON merge patch), delete, restore, or an atomic bounded inc/dec of a numeric field. A put with expectedVersion 0 creates; a stale expectedVersion is refused (#22).",
            json!({
                "type": "object",
                "properties": {
                    "store": { "type": "string" },
                    "collection": { "type": "string" },
                    "id": { "type": "string" },
                    "op": { "type": "string", "enum": ["put", "patch", "delete", "restore", "inc", "dec"] },
                    "data": { "type": "object", "description": "the record (put) or merge patch (patch)" },
                    "expectedVersion": { "type": "integer", "description": "optimistic-concurrency guard; 0 creates" },
                    "restoreVersion": { "type": "integer", "description": "restore: the version to bring back" },
                    "field": { "type": "string", "description": "inc/dec: the dotted counter field" },
                    "by": { "type": "integer", "description": "inc/dec: the positive amount (default 1)" },
                    "min": { "type": "integer", "description": "inc/dec: the floor" },
                    "max": { "type": "integer", "description": "inc/dec: the ceiling" },
                    "requestId": { "type": "string", "description": "retry identity: a repeat answers from its receipt" },
                    "ttlSecs": { "type": "integer", "description": "put: expire after this many seconds" },
                    "reason": { "type": "string" },
                    "fence": {
                        "type": "object",
                        "description": "a held lease's fencing token: the write is refused (fenced) once that lease is no longer held",
                        "properties": {
                            "resource": { "type": "string" },
                            "fencingToken": { "type": "integer" },
                        },
                        "required": ["resource", "fencingToken"],
                    },
                },
                "required": ["store", "collection", "id"],
            }),
        ),
        "state_history" => (
            "Lists one StateStore record's versions, newest first (#22).",
            json!({
                "type": "object",
                "properties": {
                    "store": { "type": "string" },
                    "collection": { "type": "string" },
                    "id": { "type": "string" },
                },
                "required": ["store", "collection", "id"],
            }),
        ),
        "state_query" => (
            "Queries a StateStore through one of its declared projections: typed filters on projected fields, a sort, and keyset pages (#22).",
            json!({
                "type": "object",
                "properties": {
                    "store": { "type": "string" },
                    "projection": { "type": "string" },
                    "filter": {
                        "type": "array",
                        "items": {
                            "type": "object",
                            "properties": {
                                "field": { "type": "string", "description": "a projected field alias" },
                                "op": { "type": "string", "enum": ["eq", "ne", "gt", "gte", "lt", "lte", "exists"] },
                                "value": { "description": "the comparand" },
                            },
                            "required": ["field"],
                        },
                    },
                    "sort": { "type": "string" },
                    "desc": { "type": "boolean" },
                    "limit": { "type": "integer" },
                    "cursor": { "type": "string" },
                },
                "required": ["store", "projection"],
            }),
        ),
        "doc_get" => (
            "Reads one DocStore document as JSON with its version; pass the version as readVersion to doc_patch (#23).",
            json!({
                "type": "object",
                "properties": {
                    "store": { "type": "string" },
                    "doc": { "type": "string" },
                },
                "required": ["store", "doc"],
            }),
        ),
        "doc_patch" => (
            "Applies one change to a DocStore document: ops such as set, merge, delete, insert, push, move, text_insert, text_delete, inc and dec. With readVersion, edits to paths changed since are refused (stale_read) unless onStale is merge (#23).",
            json!({
                "type": "object",
                "properties": {
                    "store": { "type": "string" },
                    "doc": { "type": "string" },
                    "ops": { "type": "array", "items": { "type": "object" } },
                    "readVersion": { "type": "string" },
                    "onStale": { "type": "string", "enum": ["error", "merge"] },
                    "message": { "type": "string" },
                },
                "required": ["store", "doc", "ops"],
            }),
        ),
        "recall_search" => (
            "Hybrid-searches past conversations and tool summaries within the caller's authorized recall circle (§11c.3). Returns ranked passages with timestamps, turn numbers, and compact `conv:<id>#t<n>` refs.",
            json!({
                "type": "object",
                "properties": {
                    "query": { "type": "string", "description": "What to look for, as a question or keywords." },
                    "limit": { "type": "integer", "description": "Most passages to return (default 8, at most 20)." },
                    "since": { "type": "string", "description": "Only turns ending on or after this date (YYYY-MM-DD) or RFC 3339 time." },
                    "until": { "type": "string", "description": "Only turns ending before this date or time." },
                    "agent": { "type": "string", "description": "Optional agent name filter within the caller's authorized circle." },
                    "conversation": { "type": "string", "description": "Optional conversation id (or conv:<id>) to search within." },
                    "tool": { "type": "string", "description": "Optional tool name filter (only turns that invoked this tool)." },
                },
                "required": ["query"],
            }),
        ),
        "recall_list" => (
            "Lists past conversations within the caller's authorized recall circle (newest first), or returns grouped rollup counts when `groupBy` is set (`agent`, `day`, or `tool`).",
            json!({
                "type": "object",
                "properties": {
                    "since": { "type": "string", "description": "Only conversations ending on or after this date (YYYY-MM-DD) or RFC 3339 time." },
                    "until": { "type": "string", "description": "Only conversations ending before this date or time." },
                    "agent": { "type": "string", "description": "Optional agent name filter within the caller's authorized circle." },
                    "tool": { "type": "string", "description": "Optional tool name filter (only conversations that invoked this tool)." },
                    "status": { "type": "string", "enum": ["ok", "error"], "description": "Optional status filter (`ok` or `error`)." },
                    "limit": { "type": "integer", "description": "Maximum conversations or groups to return (default 20, max 100)." },
                    "groupBy": { "type": "string", "enum": ["agent", "day", "tool"], "description": "Optional rollup grouping dimension instead of listing conversations." },
                },
            }),
        ),
        "recall_read" => (
            "Reads verbatim turns of one authorized past conversation (accepts a bare conversation id or `conv:<id>#t<n>` ref), including scrubbed & fenced historical tool calls/results when `includeTools` is true.",
            json!({
                "type": "object",
                "properties": {
                    "conversation": { "type": "string", "description": "Conversation id (session id, standalone task id, or `conv:<id>`)." },
                    "fromTurn": { "type": "integer", "minimum": 1, "description": "1-based starting turn number (inclusive). Default 1." },
                    "toTurn": { "type": "integer", "minimum": 1, "description": "1-based ending turn number (inclusive)." },
                    "includeTools": { "type": "boolean", "description": "Whether to include scrubbed & fenced tool calls/results (default true)." },
                },
                "required": ["conversation"],
            }),
        ),
        "recall_query" => (
            "Runs a single read-only Postgres SELECT query directly across the caller's full authorized recall history (`conversations`, `turns`, `tool_calls`). Supports GIN `fts([col,] 'q')`, `fts_rank()`, `snippet(col, 'q')`, `pg_trgm` `ILIKE`/`fuzzy(col, 'term')`, `pgvector` `semantic_score([task_id,] 'q')`, window functions, CTEs, JOINs, `GROUP BY`, `FILTER`, `DISTINCT ON`, `DATE_TRUNC`, `INTERVAL`, and regex (`~*`). Output capped at 2000 rows, 240 KiB, and 2s timeout.",
            json!({
                "type": "object",
                "properties": {
                    "sql": { "type": "string", "description": "A single read-only Postgres SELECT statement." },
                    "since": { "type": "string", "description": "Optional start of time window (YYYY-MM-DD or RFC 3339)." },
                    "until": { "type": "string", "description": "Optional end of time window (YYYY-MM-DD or RFC 3339)." },
                },
                "required": ["sql"],
            }),
        ),
        _ => (
            "Deletes a sandbox.",
            json!({
                "type": "object",
                "properties": { "sandboxId": { "type": "string" } },
                "required": ["sandboxId"],
            }),
        ),
    }
}

/// Arguments of `agents_list` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
struct AgentsListArgs {
    /// The organization.
    org: OrgName,
    /// Opaque cursor from the previous page.
    cursor: Option<String>,
    /// Page size, at most 100.
    limit: Option<i64>,
}

/// Arguments of `schedules_list`.
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
struct SchedulesListArgs {
    /// The organization.
    org: OrgName,
    /// Opaque cursor from the previous page.
    cursor: Option<String>,
    /// Page size, at most 100.
    limit: Option<i64>,
}

/// `schedules_list {org, cursor?, limit?}`: one page of the org's schedules the
/// caller may read, as REST's `GET /v1/orgs/{org}/schedules` (§12.6).
async fn schedules_list(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: SchedulesListArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let cursor = crate::dto::decode_cursor(args.cursor)?;
    let (items, next) = crate::routes::schedules::schedules_page(
        state,
        principal,
        &args.org,
        cursor.as_deref(),
        args.limit.unwrap_or(100),
    )
    .await?;
    Ok(json!({ "items": items, "nextCursor": crate::dto::encode_cursor(next) }))
}

/// `agents_list {org, cursor?, limit?}`: one page of the agents the caller may
/// read, as REST's `GET /v1/orgs/{org}/agents` (§14.1).
async fn agents_list(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: AgentsListArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let cursor = crate::dto::decode_cursor(args.cursor)?;
    let path = crate::routes::agents::AgentPath {
        org: args.org,
        agent: None,
    };
    let (items, next) = crate::routes::agents::agents_page(
        state,
        principal,
        &path,
        cursor.as_deref(),
        args.limit.unwrap_or(100),
    )
    .await?;
    Ok(json!({ "items": items, "nextCursor": crate::dto::encode_cursor(next) }))
}

/// Arguments of `agent_get` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
struct AgentGetArgs {
    org: OrgName,
    project: ProjectName,
    agent: AgentName,
}

/// Arguments of managed agent creation.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
struct AgentCreateArgs {
    org: OrgName,
    project: ProjectName,
    agent: AgentName,
    spec: Value,
}

/// Arguments of managed agent replacement or patching.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
struct AgentWriteArgs {
    org: OrgName,
    project: ProjectName,
    agent: AgentName,
    spec: Value,
    patch: Option<bool>,
}

/// Arguments of the managed agent deletion tool.
#[derive(serde::Deserialize)]
#[serde(deny_unknown_fields)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
struct AgentDeleteArgs {
    org: OrgName,
    project: ProjectName,
    agent: AgentName,
}

/// Arguments of project creation, matching the REST create body.
#[derive(serde::Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
struct ProjectCreateArgs {
    org: OrgName,
    name: ProjectName,
    description: Option<String>,
    idempotency_key: Option<String>,
}

/// Creates or replaces an agent through the same admission path as REST PUT.
async fn agent_create(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: AgentCreateArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    crate::routes::managed::write_agent(
        state,
        principal,
        args.org,
        args.project,
        args.agent,
        args.spec,
        false,
    )
    .await
}

/// Updates an API-managed agent with replacement or JSON merge-patch semantics.
async fn agent_update(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: AgentWriteArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    crate::routes::managed::write_agent(
        state,
        principal,
        args.org,
        args.project,
        args.agent,
        args.spec,
        args.patch.unwrap_or(false),
    )
    .await
}

/// Deletes an API-managed agent through REST's ownership and authorization gate.
async fn agent_delete(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: AgentDeleteArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    crate::routes::managed::delete_agent(state, principal, args.org, args.project, args.agent).await
}

/// Creates a project with the same idempotency behavior as REST POST.
async fn project_create(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: ProjectCreateArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    crate::routes::managed::create_project(
        state,
        principal,
        args.org,
        args.name,
        args.description,
        args.idempotency_key,
    )
    .await
}

/// `agent_get {org, project, agent}`: one agent with revisions and endpoints.
async fn agent_get(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: AgentGetArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    use daimyo_authz::{Action, AuthzContext, AuthzRequest, Resource};
    let authorizer = state
        .engine
        .authz
        .authorizer(&args.org)
        .await
        .map_err(|problem| {
            Problem::new(ProblemKind::Unavailable).with_detail(format!("{problem:?}"))
        })?;
    let decision = authorizer
        .authorize(
            state.store(),
            &AuthzRequest {
                principal: principal.clone(),
                action: Action::AgentRead,
                resource: Resource::Agent {
                    org: args.org.clone(),
                    project: args.project.clone(),
                    agent: args.agent.clone(),
                },
                context: AuthzContext::default(),
            },
            None,
        )
        .await
        .map_err(store_unavailable)?;
    if !decision.allowed {
        return Err(Problem::new(ProblemKind::PolicyDenied).with_detail(format!(
            "agent {}/{}/{} may not be read",
            args.org, args.project, args.agent
        )));
    }
    let mut tx = state
        .store()
        .org_tx(&args.org)
        .await
        .map_err(store_unavailable)?;
    let row = daimyo_store::agents::get(&mut tx, args.org.as_str(), args.agent.as_str())
        .await
        .map_err(store_unavailable)?;
    drop(tx);
    let Some(row) = row else {
        return Err(Problem::new(ProblemKind::NotFound).with_detail(format!(
            "agent {}/{}/{} does not exist",
            args.org, args.project, args.agent
        )));
    };
    if row.project != args.project.as_str() {
        return Err(Problem::new(ProblemKind::NotFound).with_detail(format!(
            "agent {}/{}/{} does not exist",
            args.org, args.project, args.agent
        )));
    }
    let revisions = crate::state::agent_revisions(state.store(), &args.org, &row.name).await?;
    let endpoints = crate::state::agent_endpoints(state.store(), &args.org, &row.name).await?;
    let operations =
        crate::state::agent_operations(state.store(), &args.org, &row.name, &endpoints).await?;
    let mut summary: crate::dto::AgentSpecSummary = serde::Deserialize::deserialize(&row.spec)
        .map_err(|err| crate::state::unavailable(format!("invalid stored agent summary: {err}")))?;
    serde_json::to_value(crate::dto::AgentView {
        name: args.agent,
        project: args.project,
        model: summary.take_model(),
        trust: summary.trust,
        calls: summary.calls,
        grants: summary.grants,
        description: summary.description,
        labels: row.labels,
        sessions: summary.sessions,
        revisions,
        endpoints,
        operations,
        compiled_revision_hash: None,
    })
    .map_err(|err| crate::state::unavailable(format!("invalid agent view: {err}")))
}

/// Arguments of `task_create` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct TaskCreateArgs {
    org: OrgName,
    project: ProjectName,
    agent: AgentName,
    operation: daimyo_types::ids::OperationName,
    input: Value,
    endpoint: Option<String>,
    idempotency_key: Option<String>,
    outcome: Option<Value>,
    #[serde(default)]
    files: Vec<daimyo_types::files::FileInput>,
    #[serde(default)]
    memory: Vec<daimyo_types::memory::MemoryAttachment>,
    #[serde(default)]
    model: Option<String>,
    #[serde(default)]
    reasoning_effort: Option<String>,
}

/// `task_create {org, project, agent, operation, input, endpoint?, files?, memory?}`.
async fn task_create(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<ToolOutput, Problem> {
    let supports_tasks = client_supports_tasks(ctx);
    let args: TaskCreateArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let outcome = parse_outcome(args.outcome)?;
    let outcome =
        crate::outcome::resolve_for(state, &args.org, &args.project, outcome.as_ref()).await?;
    let request = daimyo_engine::CreateTask {
        memory: args.memory,
        org: args.org,
        project: args.project,
        agent: args.agent,
        operation: args.operation,
        input: args.input,
        endpoint: args.endpoint,
        idempotency_key: args
            .idempotency_key
            .unwrap_or_else(|| format!("mcp:{}", ulid::Ulid::generate())),
        trigger: daimyo_types::task::TriggerInfo::new(
            daimyo_types::task::TriggerKind::Mcp,
            principal.sub(),
        ),
        deadline: None,
        request_id: None,
        files: args.files,
        outcome,
        background: false,
        parent_tool_call_id: None,
        model: args.model,
        reasoning_effort: args.reasoning_effort,
        ..Default::default()
    };
    let view = state.admission().create_task(principal, &request).await?;
    if supports_tasks {
        return Ok(ToolOutput::Task(tasks::create_task_handle_for_task(&view)));
    }
    Ok(ToolOutput::Complete(
        serde_json::to_value(&view).unwrap_or(Value::Null),
    ))
}

/// Arguments of `task_get` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct TaskGetArgs {
    task_id: TaskId,
}

/// `task_get {task_id}`.
async fn task_get(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: TaskGetArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let view = state.admission().get(principal, &args.task_id).await?;
    Ok(serde_json::to_value(&view).unwrap_or(Value::Null))
}

/// Arguments of `task_cancel` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct TaskCancelArgs {
    task_id: TaskId,
}

/// `task_cancel {task_id}`.
async fn task_cancel(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: TaskCancelArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let view = state
        .admission()
        .cancel(principal, &args.task_id, None)
        .await?;
    Ok(serde_json::to_value(&view).unwrap_or(Value::Null))
}

/// Arguments of `task_events_tail` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct TaskEventsTailArgs {
    task_id: TaskId,
    after: Option<i64>,
    wait_seconds: Option<u64>,
}

/// `task_events_tail {task_id, after?, wait_seconds≤30}`.
///
/// Returns the task's events after `after` (exclusive), oldest first. When no
/// event is available and `wait_seconds > 0`, long-polls the store until one
/// arrives or the wait expires. Authorization goes through the engine's read,
/// so the tool sees exactly what `GET /v1/tasks/{id}/events` would show.
async fn task_events_tail(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: TaskEventsTailArgs = parse_args(ctx)?;
    if args
        .wait_seconds
        .is_some_and(|wait| wait > MAX_WAIT_SECONDS)
    {
        return Err(Problem::new(ProblemKind::InvalidInput)
            .with_detail(format!("waitSeconds must be at most {MAX_WAIT_SECONDS}")));
    }
    let (state, principal) = ctx.service.parts();
    state.admission().get(principal, &args.task_id).await?;
    let wait = Duration::from_secs(args.wait_seconds.unwrap_or(0).min(MAX_WAIT_SECONDS));
    let deadline = tokio::time::Instant::now() + wait;
    loop {
        let mut tx = state.store().engine_tx().await.map_err(store_unavailable)?;
        let rows =
            daimyo_store::task_events::list_after(&mut tx, &args.task_id, args.after, TAIL_LIMIT)
                .await
                .map_err(store_unavailable)?;
        drop(tx);
        if !rows.is_empty() || tokio::time::Instant::now() >= deadline {
            return Ok(json!({
                "events": rows.iter().map(|row| &row.event).collect::<Vec<_>>(),
                "nextAfter": rows.last().map(|row| row.sequence),
            }));
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Arguments of `session_create` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct SessionCreateArgs {
    org: OrgName,
    project: ProjectName,
    agent: AgentName,
    operation: daimyo_types::ids::OperationName,
    endpoint: Option<String>,
    idle_ttl: Option<String>,
    max_lifetime: Option<String>,
    message: Option<Value>,
    idempotency_key: Option<String>,
    outcome: Option<Value>,
    #[serde(default)]
    memory: Vec<daimyo_types::memory::MemoryAttachment>,
    key: Option<String>,
    #[cfg_attr(test, schemars(with = "Option<String>"))]
    on_closed: Option<daimyo_types::session::SessionClosedPolicy>,
}

/// `session_create {org, project, agent, operation, message?, outcome?, …}`.
async fn session_create(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: SessionCreateArgs = parse_args(ctx)?;
    let idle_ttl = parse_tool_duration(args.idle_ttl.as_deref(), "idleTtl")?;
    let max_lifetime = parse_tool_duration(args.max_lifetime.as_deref(), "maxLifetime")?;
    let (state, principal) = ctx.service.parts();
    let outcome = parse_outcome(args.outcome)?;
    let outcome =
        crate::outcome::resolve_for(state, &args.org, &args.project, outcome.as_ref()).await?;
    let view = state
        .sessions()
        .create(
            principal,
            &daimyo_engine::session::CreateSession {
                memory: args.memory,
                org: args.org,
                project: args.project,
                agent: args.agent,
                operation: args.operation,
                endpoint: args.endpoint,
                idle_ttl,
                max_lifetime,
                message: args.message,
                idempotency_key: args
                    .idempotency_key
                    .unwrap_or_else(|| format!("mcp:{}", ulid::Ulid::generate())),
                trigger: daimyo_types::task::TriggerKind::Mcp,
                outcome,
                key: args.key,
                on_closed: args
                    .on_closed
                    .unwrap_or(daimyo_types::session::SessionClosedPolicy::Recreate),
                ..Default::default()
            },
        )
        .await?;
    Ok(serde_json::to_value(&view).unwrap_or(Value::Null))
}

/// Arguments of `session_send` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct SessionSendArgs {
    session_id: daimyo_types::ids::SessionId,
    input: Value,
    interrupt: Option<bool>,
    wait: Option<bool>,
    idempotency_key: Option<String>,
    outcome: Option<Value>,
    #[serde(default)]
    files: Vec<daimyo_types::files::FileInput>,
}

/// `session_send {sessionId, input, interrupt?, wait?, idempotencyKey?}`.
///
/// `wait` blocks until the turn's task reaches a terminal state, at most
/// [`MAX_WAIT_SECONDS`], and returns that task alongside the turn (§14.3).
/// When the client provides a `progressToken` alongside `wait: true`, live
/// turn events stream as `notifications/progress`. When `wait` is omitted or
/// `false` and the client supports MCP Tasks (SEP-2663), returns a
/// `CreateTaskResult` referencing `task:<turn_task_id>`.
async fn session_send(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<ToolOutput, Problem> {
    let supports_tasks = client_supports_tasks(ctx);
    let progress_token = ctx.request_context.meta.get_progress_token();
    let peer = ctx.request_context.peer.clone();
    let ct = ctx.request_context.ct.clone();
    let args: SessionSendArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    // A turn's outcome covers that turn only (§6.4); its scope is the
    // session's org and project.
    let outcome = parse_outcome(args.outcome)?;
    let outcome = match outcome.as_ref() {
        None => None,
        Some(request) => {
            let view = state.sessions().get(principal, &args.session_id).await?;
            crate::outcome::resolve_for(state, &view.org, &view.project, Some(request)).await?
        }
    };
    let mut turn = state
        .sessions()
        .send(
            principal,
            &args.session_id,
            &daimyo_engine::session::SendMessage {
                input: args.input,
                interrupt: args.interrupt.unwrap_or(false),
                steer: None,
                idempotency_key: args
                    .idempotency_key
                    .unwrap_or_else(|| format!("mcp:{}", ulid::Ulid::generate())),
                trigger: daimyo_types::task::TriggerKind::Mcp,
                files: args.files,
                outcome,
                ..Default::default()
            },
        )
        .await?;
    let waited = args.wait.unwrap_or(false);
    if !waited && supports_tasks {
        return Ok(ToolOutput::Task(tasks::create_task_handle_for_task(
            &turn.task,
        )));
    }
    if waited {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(MAX_WAIT_SECONDS);
        let mut wake = daimyo_store::log_wake::LogWake::task(state.store(), turn.task.id.as_str());
        let mut last_seq: Option<i64> = None;
        let mut progress = 0.0_f64;
        loop {
            if let Some(ref token) = progress_token
                && let Ok(mut tx) = state.store().engine_tx().await
                && let Ok(rows) =
                    daimyo_store::task_events::list_after(&mut tx, &turn.task.id, last_seq, 50)
                        .await
            {
                drop(tx);
                for row in rows {
                    last_seq = Some(row.sequence);
                    progress += 1.0;
                    let msg = tasks::summarize_cloud_event(&row.event);
                    let _ = peer
                        .notify_progress(
                            ProgressNotificationParam::new(token.clone(), progress)
                                .with_message(msg),
                        )
                        .await;
                }
            }
            if turn.task.state.is_terminal() || tokio::time::Instant::now() >= deadline {
                break;
            }
            let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
            let step = remaining.min(Duration::from_millis(100));
            tokio::select! {
                biased;
                () = ct.cancelled() => break,
                () = wake.changed() => {}
                () = tokio::time::sleep(step) => {}
            }
            if ct.is_cancelled() {
                break;
            }
            turn.task = state.admission().get(principal, &turn.task.id).await?;
        }
    }
    let timed_out = waited && !turn.task.state.is_terminal();
    Ok(ToolOutput::Complete(json!({
        "session": turn.session,
        "task": turn.task,
        "turn": turn.turn,
        "waited": waited,
        "timedOut": timed_out,
    })))
}

/// Arguments of `session_events_tail` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct SessionEventsTailArgs {
    session_id: daimyo_types::ids::SessionId,
    after: Option<i64>,
    wait_seconds: Option<u64>,
}

/// `session_events_tail {sessionId, after?, waitSeconds≤30}`.
///
/// Returns the session's events after `after` (exclusive), oldest first, each
/// carrying the session-wide sequence (§14.1). Like `task_events_tail`, the
/// stored events come back at once; only when there are none and
/// `waitSeconds > 0` (default 0) does it long-poll the log until one arrives
/// or the wait expires.
async fn session_events_tail(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: SessionEventsTailArgs = parse_args(ctx)?;
    if args
        .wait_seconds
        .is_some_and(|wait| wait > MAX_WAIT_SECONDS)
    {
        return Err(Problem::new(ProblemKind::InvalidInput)
            .with_detail(format!("waitSeconds must be at most {MAX_WAIT_SECONDS}")));
    }
    let (state, principal) = ctx.service.parts();
    // Reading the session authorizes the stream.
    state.sessions().get(principal, &args.session_id).await?;
    let wait = Duration::from_secs(args.wait_seconds.unwrap_or(0).min(MAX_WAIT_SECONDS));
    let deadline = tokio::time::Instant::now() + wait;
    let after = args.after.unwrap_or(0).max(0);
    loop {
        let (closed, events) = daimyo_engine::session::session_log_page(
            state.store(),
            &args.session_id,
            after,
            TAIL_LIMIT,
        )
        .await?;
        if !events.is_empty() || closed || tokio::time::Instant::now() >= deadline {
            return Ok(json!({
                "events": events,
                "nextAfter": events.last().map(|event| event.sequence),
            }));
        }
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
}

/// Arguments of `sessions_list` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct SessionsListArgs {
    org: Option<OrgName>,
    agent: Option<AgentName>,
    state: Option<String>,
    forked_from: Option<daimyo_types::ids::SessionId>,
    swarm: Option<daimyo_types::ids::SwarmId>,
    key: Option<String>,
    limit: Option<u32>,
    cursor: Option<String>,
}

/// `sessions_list {org?, agent?, state?, forkedFrom?, swarm?, key?, limit?, cursor?}`.
async fn sessions_list(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: SessionsListArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let cursor = crate::dto::decode_cursor(args.cursor)?;
    let (state_filter, open_only) = match args.state.as_deref() {
        None => (None, false),
        Some("hot") => (Some(daimyo_types::session::SessionState::Hot), false),
        Some("cold") => (Some(daimyo_types::session::SessionState::Cold), false),
        Some("closed") => (Some(daimyo_types::session::SessionState::Closed), false),
        Some("open") => (None, true),
        Some(other) => {
            return Err(Problem::new(ProblemKind::InvalidInput).with_detail(format!(
                "state must be one of hot, cold, closed, or open (got {other:?})"
            )));
        }
    };
    let mut page = state
        .sessions()
        .list(
            principal,
            &daimyo_engine::session::ListSessions {
                org: args.org,
                agent: args.agent,
                state: state_filter,
                forked_from: args.forked_from,
                swarm: args.swarm,
                key: args.key,
                open_only,
                ids: None,
                limit: args.limit.unwrap_or(50).clamp(1, 200),
                cursor,
            },
        )
        .await?;
    page.next_cursor = crate::dto::encode_cursor(page.next_cursor.take());
    Ok(serde_json::to_value(&page).unwrap_or(Value::Null))
}

/// Arguments of `session_close` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct SessionCloseArgs {
    session_id: daimyo_types::ids::SessionId,
}

/// `session_close {sessionId}`.
async fn session_close(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: SessionCloseArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let view = state.sessions().close(principal, &args.session_id).await?;
    Ok(serde_json::to_value(&view).unwrap_or(Value::Null))
}

/// One member specification inside `swarm_create`.
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct SwarmMemberArg {
    agent: String,
    operation: String,
    endpoint: Option<String>,
    alias: Option<String>,
    idle_ttl: Option<String>,
    turn_budget_usd: Option<f64>,
    warm: Option<bool>,
    reply_to: Option<String>,
}

/// Arguments of `swarm_create` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct SwarmCreateArgs {
    org: OrgName,
    project: ProjectName,
    ttl: Option<String>,
    budget_usd: Option<f64>,
    member_turn_budget_usd: Option<f64>,
    max_hops: Option<u32>,
    max_members: Option<u32>,
    max_concurrent_sessions: Option<u32>,
    approvers: Option<Vec<String>>,
    metadata: Option<Value>,
    members: Option<Vec<SwarmMemberArg>>,
    idempotency_key: Option<String>,
    key: Option<String>,
    #[cfg_attr(test, schemars(with = "Option<String>"))]
    on_closed: Option<daimyo_types::session::SessionClosedPolicy>,
}

/// `swarm_create {org?, project, ...}`.
async fn swarm_create(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: SwarmCreateArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let ttl = match args.ttl.as_deref() {
        None => None,
        Some(raw) => Some(Duration::from_secs(
            daimyo_types::crd::Duration::parse(raw)
                .map_err(|_| {
                    Problem::new(ProblemKind::InvalidInput)
                        .with_detail(format!("ttl must be a duration such as 4h: {raw:?}"))
                })?
                .as_secs(),
        )),
    };
    let mut members = Vec::new();
    for m in args.members.unwrap_or_default() {
        let agent = AgentName::new(&m.agent).map_err(|e| {
            Problem::new(ProblemKind::InvalidInput).with_detail(format!("member agent: {e}"))
        })?;
        let operation = daimyo_types::ids::OperationName::new(&m.operation).map_err(|e| {
            Problem::new(ProblemKind::InvalidInput).with_detail(format!("member operation: {e}"))
        })?;
        let idle_ttl = match m.idle_ttl.as_deref() {
            None => None,
            Some(raw) => Some(Duration::from_secs(
                daimyo_types::crd::Duration::parse(raw)
                    .map_err(|_| {
                        Problem::new(ProblemKind::InvalidInput)
                            .with_detail(format!("idleTtl must be a duration: {raw:?}"))
                    })?
                    .as_secs(),
            )),
        };
        members.push(daimyo_engine::swarm::CreateSwarmMember {
            agent,
            operation,
            endpoint: m.endpoint,
            alias: m.alias,
            idle_ttl,
            turn_budget_usd: m.turn_budget_usd,
            warm: m.warm.unwrap_or(false),
            reply_to: m.reply_to,
            memory: Vec::new(),
            declared_memory: Vec::new(),
            idempotency_key: None,
        });
    }
    let req = daimyo_engine::swarm::CreateSwarm {
        org: args.org,
        project: args.project,
        ttl,
        budget_usd: args.budget_usd,
        member_turn_budget_usd: args.member_turn_budget_usd,
        max_hops: args.max_hops,
        max_members: args.max_members,
        max_concurrent_sessions: args.max_concurrent_sessions,
        approvers: args.approvers.unwrap_or_default(),
        metadata: args.metadata,
        members,
        idempotency_key: args
            .idempotency_key
            .unwrap_or_else(|| format!("mcp-swarm-{}", TaskId::generate())),
        key: args.key,
        on_closed: args
            .on_closed
            .unwrap_or(daimyo_types::session::SessionClosedPolicy::Recreate),
        accounting: None,
        ..Default::default()
    };
    let view = state.swarms().create(principal, &req).await?;
    Ok(serde_json::to_value(crate::routes::swarms::swarm_doc(&view)).unwrap_or(Value::Null))
}

/// Arguments of `swarm_get` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct SwarmGetArgs {
    swarm_id: daimyo_types::ids::SwarmId,
}

/// `swarm_get {swarmId}`.
async fn swarm_get(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: SwarmGetArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let view = state.swarms().get(principal, &args.swarm_id).await?;
    Ok(serde_json::to_value(crate::routes::swarms::swarm_doc(&view)).unwrap_or(Value::Null))
}

/// Arguments of `swarm_post` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct SwarmPostArgs {
    swarm_id: daimyo_types::ids::SwarmId,
    to: Vec<String>,
    body: String,
    correlation_id: Option<String>,
    metadata: Option<Value>,
    steer: Option<bool>,
    idempotency_key: Option<String>,
}

/// `swarm_post {swarmId, to, body, ...}`.
async fn swarm_post(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: SwarmPostArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let req = daimyo_engine::swarm::PostSwarmMessage {
        to: args.to,
        body: args.body,
        files: Vec::new(),
        correlation_id: args.correlation_id,
        metadata: args.metadata,
        steer: args.steer,
        idempotency_key: args
            .idempotency_key
            .unwrap_or_else(|| format!("mcp-swarm-msg-{}", TaskId::generate())),
    };
    let res = state
        .swarms()
        .post_message(principal, &args.swarm_id, &req)
        .await?;
    Ok(serde_json::to_value(crate::routes::swarms::message_doc(&res)).unwrap_or(Value::Null))
}

/// Arguments of `swarm_read` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct SwarmReadArgs {
    swarm_id: daimyo_types::ids::SwarmId,
    after: Option<i64>,
    from: Option<String>,
    limit: Option<u32>,
}

/// `swarm_read {swarmId, after?, from?, limit?}`.
async fn swarm_read(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: SwarmReadArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let events = state
        .swarms()
        .list_messages(
            principal,
            &args.swarm_id,
            args.after.unwrap_or(0).max(0),
            args.from.as_deref(),
            args.limit.unwrap_or(50),
        )
        .await?;
    let docs: Vec<_> = events
        .iter()
        .map(crate::routes::swarms::event_doc)
        .collect();
    Ok(json!({ "messages": docs }))
}

/// Arguments of `swarm_items` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct SwarmItemsArgs {
    swarm_id: daimyo_types::ids::SwarmId,
    #[cfg_attr(test, schemars(with = "Option<String>"))]
    status: Option<daimyo_types::swarm::SwarmItemStatus>,
    assignee: Option<String>,
    group: Option<String>,
    key_prefix: Option<String>,
    limit: Option<u32>,
    cursor: Option<String>,
}

/// `swarm_items {swarmId, status?, assignee?, group?, keyPrefix?, limit?, cursor?}`.
async fn swarm_items(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: SwarmItemsArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let query = crate::routes::swarms::ListSwarmItemsQuery {
        status: args.status,
        assignee: args.assignee,
        group: args.group,
        key_prefix: args.key_prefix,
        limit: args.limit,
        cursor: args.cursor,
    };
    if query.paged() {
        return to_value(
            crate::routes::swarms::items_page(state, principal, &args.swarm_id, query).await?,
        );
    }
    let items = state
        .swarms()
        .list_items(
            principal,
            &args.swarm_id,
            query.status,
            query.assignee.as_deref(),
        )
        .await?;
    let docs: Vec<_> = items.iter().map(crate::routes::swarms::item_doc).collect();
    Ok(json!({ "items": docs }))
}

/// Arguments of `swarm_close` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct SwarmCloseArgs {
    swarm_id: daimyo_types::ids::SwarmId,
}

/// `swarm_close {swarmId}`.
async fn swarm_close(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: SwarmCloseArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let view = state.swarms().close(principal, &args.swarm_id).await?;
    Ok(serde_json::to_value(crate::routes::swarms::swarm_doc(&view)).unwrap_or(Value::Null))
}

/// Arguments of `session_warm` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct SessionWarmArgs {
    session_id: daimyo_types::ids::SessionId,
}

/// `session_warm {sessionId}`.
///
/// Wakes a cold session without queuing a turn, exactly as
/// `POST /v1/sessions/{id}:warm`: the pod launches with the workspace
/// restore and no message is sent, so the transcript is untouched.
async fn session_warm(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: SessionWarmArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let warmed = state
        .sessions()
        .warm_session(principal, &args.session_id)
        .await?;
    Ok(serde_json::to_value(&warmed.view).unwrap_or(Value::Null))
}

/// Arguments of `session_machine` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct SessionMachineArgs {
    session_id: daimyo_types::ids::SessionId,
    probe_kind: Option<String>,
    name: Option<String>,
    input: Option<Value>,
}

/// `session_machine {sessionId, probeKind?, name?, input?}`.
async fn session_machine(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: SessionMachineArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let Some(kind) = args.probe_kind else {
        let view = state
            .sessions()
            .machine(principal, &args.session_id)
            .await?;
        return Ok(serde_json::to_value(&view).unwrap_or(Value::Null));
    };
    let probe = daimyo_engine::machine_host::DeliverItem {
        kind,
        name: args.name,
        input: args.input.unwrap_or(Value::Null),
        idempotency_key: String::new(),
    };
    state
        .sessions()
        .explain_machine(principal, &args.session_id, Some(&probe))
        .await
}

/// Arguments of `session_inbox` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct SessionInboxArgs {
    #[serde(default)]
    strict: bool,
    session_id: daimyo_types::ids::SessionId,
    kind: Option<String>,
    name: Option<String>,
    input: Option<Value>,
    idempotency_key: Option<String>,
}

/// `session_inbox {sessionId, strict?, kind?, name?, input?, idempotencyKey?}`.
async fn session_inbox(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: SessionInboxArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let item = daimyo_engine::machine_host::DeliverItem {
        kind: args.kind.unwrap_or_else(|| "message".to_owned()),
        name: args.name,
        input: args.input.unwrap_or(Value::Null),
        idempotency_key: args
            .idempotency_key
            .unwrap_or_else(|| format!("mcp:{}", ulid::Ulid::generate())),
    };
    let delivered = state
        .sessions()
        .deliver_with_policy(principal, &args.session_id, &item, args.strict)
        .await?;
    Ok(json!({
        "item": delivered.item,
        "duplicate": delivered.duplicate,
        "turn": delivered.turn.map(|t| json!({"taskId": t.task.id, "turn": t.turn})),
    }))
}

/// Arguments of `session_rewind` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct SessionRewindArgs {
    session_id: daimyo_types::ids::SessionId,
    to_turn: u32,
    #[serde(default)]
    restore: Option<String>,
    message: Option<Value>,
    #[serde(default)]
    files: Vec<daimyo_types::files::FileInput>,
    idempotency_key: Option<String>,
}
/// `session_rewind {sessionId, toTurn, restore?, message?, files?, idempotencyKey?}`.
///
/// The same operation as `POST /v1/sessions/{id}:rewind` (§11a.7): `toTurn`
/// becomes the last active turn, and `message` is queued as the next one.
async fn session_rewind(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: SessionRewindArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let restore = match args.restore.as_deref() {
        None | Some("both") => daimyo_engine::session::Restore::Both,
        Some("conversation") => daimyo_engine::session::Restore::Conversation,
        Some(other) => {
            return Err(Problem::new(ProblemKind::InvalidInput)
                .with_detail(format!("restore must be both or conversation, not {other}")));
        }
    };
    let rewound = state
        .sessions()
        .rewind(
            principal,
            &args.session_id,
            &daimyo_engine::session::RewindSession {
                to_turn: args.to_turn,
                restore,
                message: args
                    .message
                    .map(|input| daimyo_engine::session::RewindMessage {
                        input,
                        files: args.files,
                    }),
                idempotency_key: args
                    .idempotency_key
                    .unwrap_or_else(|| format!("mcp:{}", ulid::Ulid::generate())),
            },
        )
        .await?;
    Ok(json!({ "session": rewound.session, "turn": rewound.turn }))
}
/// Arguments of `session_fork` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct SessionForkArgs {
    session_id: daimyo_types::ids::SessionId,
    at_turn: Option<u32>,
    message: Option<Value>,
    #[serde(default)]
    files: Vec<daimyo_types::files::FileInput>,
    idempotency_key: Option<String>,
}
/// `session_fork {sessionId, atTurn?, message?, files?, idempotencyKey?}`.
///
/// The same operation as `POST /v1/sessions/{id}:fork` (§8.7, §11a.7): the
/// fork is a new session, and `message` is queued as its first turn.
async fn session_fork(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: SessionForkArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let forked = state
        .sessions()
        .fork(
            principal,
            &args.session_id,
            &daimyo_engine::session::ForkSession {
                at_turn: args.at_turn,
                message: args
                    .message
                    .map(|input| daimyo_engine::session::RewindMessage {
                        input,
                        files: args.files,
                    }),
                idempotency_key: args
                    .idempotency_key
                    .unwrap_or_else(|| format!("mcp:{}", ulid::Ulid::generate())),
            },
        )
        .await?;
    Ok(serde_json::to_value(&forked).unwrap_or(Value::Null))
}
/// Parses an optional Kubernetes-style duration from a tool argument.
fn parse_tool_duration(value: Option<&str>, field: &str) -> Result<Option<Duration>, Problem> {
    match value {
        None => Ok(None),
        Some(value) => daimyo_types::crd::Duration::parse(value)
            .map(|duration| Some(Duration::from_secs(duration.as_secs())))
            .map_err(|_| {
                Problem::new(ProblemKind::InvalidInput)
                    .with_detail(format!("{field} must be a duration such as 10m, 24h or 7d"))
            }),
    }
}

/// Arguments of `workflow_start` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct WorkflowStartArgs {
    org: OrgName,
    project: ProjectName,
    workflow: String,
    input: Value,
    idempotency_key: Option<String>,
}

/// `workflow_start {org, project, workflow, input, idempotency_key?}`.
///
/// Calls through the workflow admission the REST layer uses when M4 wires it
/// into [`ApiState`]; until then the tool answers `unavailable`.
async fn workflow_start(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<ToolOutput, Problem> {
    let supports_tasks = client_supports_tasks(ctx);
    let args: WorkflowStartArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    match state.workflow_admission() {
        Some(admission) => {
            let view = admission
                .start(
                    principal,
                    daimyo_workflow::StartWorkflow {
                        org: args.org,
                        project: args.project,
                        workflow: args.workflow,
                        input: args.input,
                        idempotency_key: args.idempotency_key,
                        trigger: daimyo_types::task::TriggerInfo::new(
                            daimyo_types::task::TriggerKind::Mcp,
                            principal.sub(),
                        ),
                    },
                )
                .await?;
            if supports_tasks {
                return Ok(ToolOutput::Task(tasks::create_task_handle_for_workflow(
                    &view,
                )));
            }
            Ok(ToolOutput::Complete(
                serde_json::to_value(&view).unwrap_or(Value::Null),
            ))
        }
        None => Err(unavailable_tool(
            "workflow_start",
            "the workflow admission APIs are not on this server yet (M4)",
        )),
    }
}

/// Arguments of `workflow_run_script` (§11.5).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct WorkflowRunScriptArgs {
    org: daimyo_types::ids::OrgName,
    project: daimyo_types::ids::ProjectName,
    source: String,
    #[serde(default)]
    language: Option<String>,
    #[serde(default)]
    name: Option<String>,
    #[serde(default = "crate::routes::scripts::empty_object")]
    input: Value,
    #[serde(default)]
    idempotency_key: Option<String>,
}

/// `workflow_run_script {org, project, source, language?, name?, input?}` (§11.5).
async fn workflow_run_script(
    ctx: &mut ToolCallContext<'_, DaimyoMcp>,
) -> Result<ToolOutput, Problem> {
    let supports_tasks = client_supports_tasks(ctx);
    let args: WorkflowRunScriptArgs = parse_args(ctx)?;
    let language = match args.language.as_deref() {
        None => None,
        Some("typescript") => Some(daimyo_types::crd::ScriptLanguage::Typescript),
        Some("python") => Some(daimyo_types::crd::ScriptLanguage::Python),
        Some(other) => {
            return Err(Problem::new(ProblemKind::InvalidInput)
                .with_detail(format!("language {other:?} is not typescript or python")));
        }
    };
    let (state, principal) = ctx.service.parts();
    match state.workflow_admission() {
        Some(admission) => {
            let view = admission
                .run_script(
                    principal,
                    daimyo_workflow::RunScript {
                        org: args.org,
                        project: args.project,
                        name: args.name,
                        source: args.source,
                        language,
                        input: args.input,
                        idempotency_key: args.idempotency_key,
                        trigger: daimyo_types::task::TriggerInfo::new(
                            daimyo_types::task::TriggerKind::Mcp,
                            principal.sub(),
                        ),
                    },
                )
                .await?;
            if supports_tasks {
                return Ok(ToolOutput::Task(tasks::create_task_handle_for_workflow(
                    &view,
                )));
            }
            Ok(ToolOutput::Complete(
                serde_json::to_value(&view).unwrap_or(Value::Null),
            ))
        }
        None => Err(unavailable_tool(
            "workflow_run_script",
            "the workflow admission APIs are not on this server yet (M4)",
        )),
    }
}

/// Arguments of `workflow_save` (§11.5).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct WorkflowSaveArgs {
    org: daimyo_types::ids::OrgName,
    project: daimyo_types::ids::ProjectName,
    workflow_run_id: String,
    name: String,
}

/// `workflow_save {org, project, workflowRunId, name}` (§11.5).
async fn workflow_save(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: WorkflowSaveArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    match state.workflow_admission() {
        Some(admission) => {
            let view = admission
                .save_script(
                    principal,
                    &args.org,
                    &args.project,
                    &args.workflow_run_id,
                    &args.name,
                )
                .await?;
            Ok(serde_json::to_value(&view).unwrap_or(Value::Null))
        }
        None => Err(unavailable_tool(
            "workflow_save",
            "the workflow admission APIs are not on this server yet (M4)",
        )),
    }
}

/// Arguments of `workflow_run_get` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct WorkflowRunGetArgs {
    workflow_run_id: String,
}

/// `workflow_run_get {workflow_run_id}`.
///
/// Reads through the workflow admission when present, else `unavailable`.
async fn workflow_run_get(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: WorkflowRunGetArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    match state.workflow_admission() {
        Some(admission) => {
            let view = admission.get(principal, &args.workflow_run_id).await?;
            Ok(serde_json::to_value(&view).unwrap_or(Value::Null))
        }
        None => Err(unavailable_tool(
            "workflow_run_get",
            "the workflow admission APIs are not on this server yet (M4)",
        )),
    }
}

/// Arguments of `workflow_run_explain` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct WorkflowRunExplainArgs {
    workflow_run_id: String,
    kind: String,
    subject: Option<String>,
    event: Option<serde_json::Map<String, Value>>,
    name: Option<String>,
    input: Option<Value>,
    signal_id: Option<String>,
}

impl WorkflowRunExplainArgs {
    fn probe(self) -> Result<daimyo_workflow::ExplainProbe, Problem> {
        use daimyo_workflow::ExplainProbe;
        let missing = |field: &str| {
            Problem::new(ProblemKind::InvalidInput)
                .with_detail(format!("kind={} needs {field}", self.kind))
        };
        Ok(match self.kind.as_str() {
            "event" => ExplainProbe::Event {
                subject: self.subject.clone().ok_or_else(|| missing("subject"))?,
                event: Value::Object(self.event.clone().ok_or_else(|| missing("event"))?),
            },
            "signal" => ExplainProbe::Signal {
                name: self.name.clone().ok_or_else(|| missing("name"))?,
                input: self.input.clone().unwrap_or(Value::Null),
            },
            "signalId" => ExplainProbe::SignalId {
                id: self.signal_id.clone().ok_or_else(|| missing("signalId"))?,
            },
            other => {
                return Err(Problem::new(ProblemKind::InvalidInput).with_detail(format!(
                    "kind must be event, signal or signalId, not {other}"
                )));
            }
        })
    }
}

/// `workflow_run_explain {workflow_run_id, kind, ...}`.
async fn workflow_run_explain(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: WorkflowRunExplainArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    match state.workflow_admission() {
        Some(admission) => {
            let id = args.workflow_run_id.clone();
            let report = admission.explain(principal, &id, args.probe()?).await?;
            Ok(serde_json::to_value(&report).unwrap_or(Value::Null))
        }
        None => Err(unavailable_tool(
            "workflow_run_explain",
            "the workflow admission APIs are not on this server yet (M4)",
        )),
    }
}

/// Arguments of `approvals_list` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct ApprovalsListArgs {
    assignee: Option<String>,
    limit: Option<u32>,
    cursor: Option<String>,
}

/// `approvals_list {assignee?, limit?, cursor?}`.
///
/// Lists through the approval service when present, else `unavailable`.
async fn approvals_list(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: ApprovalsListArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    match state.approvals() {
        Some(approvals) => {
            let page = approvals
                .list(
                    principal,
                    daimyo_workflow::ApprovalQuery {
                        org: None,
                        assignee: args.assignee,
                        limit: args.limit.unwrap_or(50),
                        cursor: crate::dto::decode_cursor(args.cursor)?,
                    },
                )
                .await?;
            Ok(
                json!({"items": page.items, "nextCursor": crate::dto::encode_cursor(page.next_cursor)}),
            )
        }
        None => Err(unavailable_tool(
            "approvals_list",
            "the workflow admission APIs are not on this server yet (M4)",
        )),
    }
}

/// Arguments of `approval_resolve` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct ApprovalResolveArgs {
    approval_id: String,
    decision: String,
    values: Option<Value>,
    /// The note a tool approval's `deny` returns to the agent (§9.4).
    note: Option<String>,
}

/// `approval_resolve {approvalId, decision, values?, note?}`.
///
/// Resolves through the approval service when present, else `unavailable`.
async fn approval_resolve(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: ApprovalResolveArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    match state.approvals() {
        Some(approvals) => {
            let view = approvals
                .resolve_with_note(
                    principal,
                    &args.approval_id,
                    daimyo_workflow::Resolution {
                        decision: args.decision,
                        // Absent values are `{}`, like the REST body default.
                        values: args.values.unwrap_or_else(|| json!({})),
                    },
                    args.note,
                )
                .await?;
            Ok(serde_json::to_value(&view).unwrap_or(Value::Null))
        }
        None => Err(unavailable_tool(
            "approval_resolve",
            "the workflow admission APIs are not on this server yet (M4)",
        )),
    }
}

/// Arguments of `attestation_revoke` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct AttestationRevokeArgs {
    org: OrgName,
    attestation_id: String,
    reason: String,
}

/// `attestation_revoke {org, attestationId, reason}`.
async fn attestation_revoke(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: AttestationRevokeArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let doc = crate::routes::attestations::revoke(
        state,
        principal,
        &args.org,
        &args.attestation_id,
        &args.reason,
        None,
    )
    .await?;
    Ok(serde_json::to_value(&doc).unwrap_or(Value::Null))
}

/// Arguments of `sandbox_create` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct SandboxCreateArgs {
    org: OrgName,
    class: String,
    image: Option<String>,
    ttl: Option<String>,
    labels: Option<Value>,
    idempotency_key: Option<String>,
}

/// `sandbox_create {org, class, ttl?, labels?, idempotency_key?}`.
async fn sandbox_create(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: SandboxCreateArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    if principal.org() != &args.org {
        // The service creates in the caller's own org, so another org is
        // refused here, through the audited org boundary.
        return Err(state
            .refuse_cross_org(
                principal,
                daimyo_authz::Action::SandboxCreate,
                daimyo_authz::Resource::SandboxClass {
                    org: args.org.clone(),
                    class: args.class.clone(),
                },
            )
            .await);
    }
    let ttl = match args.ttl {
        None => None,
        Some(raw) => Some(
            daimyo_types::crd::Duration::parse(&raw)
                .map(|duration| {
                    chrono::TimeDelta::from_std(Duration::from_secs(duration.as_secs()))
                        .unwrap_or(chrono::TimeDelta::zero())
                })
                .map_err(|_| {
                    Problem::new(ProblemKind::InvalidInput)
                        .with_detail(format!("ttl {raw:?} is not a duration such as 30m"))
                })?,
        ),
    };
    let view = state
        .sandbox()
        .create(
            principal,
            daimyo_sandbox::CreateSandbox {
                class: args.class,
                image: args.image,
                ttl,
                labels: args.labels.unwrap_or(Value::Null),
                idempotency_key: args.idempotency_key,
            },
        )
        .await?;
    Ok(json!({
        "id": view.id,
        "state": view.state,
        "class": view.class,
        "image": view.image,
        "owner": view.owner,
        "expiresAt": view.expires_at,
        "labels": view.labels,
    }))
}

/// Arguments of `sandbox_exec` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct SandboxExecArgs {
    sandbox_id: String,
    command: Vec<String>,
    cwd: Option<String>,
    env: Option<BTreeMap<String, String>>,
    timeout_seconds: Option<u64>,
}

/// `sandbox_exec {sandbox_id, command, cwd?, env?, timeout_seconds?}`.
///
/// Collects the exec stream into `{stdout, stderr, exitCode, timedOut}` and
/// streams live stdout/stderr chunks via `notifications/progress` when the
/// client provides a `progressToken`. Cancels the exec stream if the client
/// disconnects.
async fn sandbox_exec(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let progress_token = ctx.request_context.meta.get_progress_token();
    let peer = ctx.request_context.peer.clone();
    let ct = ctx.request_context.ct.clone();
    let args: SandboxExecArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let stream = state
        .sandbox()
        .exec(
            principal,
            &args.sandbox_id,
            daimyo_sandbox::ExecRequest {
                command: args.command,
                cwd: args.cwd,
                env: args.env.unwrap_or_default().into_iter().collect(),
                timeout_seconds: args.timeout_seconds,
                git_fence: None,
            },
            None,
        )
        .await?;
    futures::pin_mut!(stream);
    let mut stdout = String::new();
    let mut stderr = String::new();
    let mut exit_code = None;
    let mut timed_out = false;
    let mut progress = 0.0_f64;
    loop {
        let next = tokio::select! {
            biased;
            () = ct.cancelled() => {
                return Err(Problem::new(ProblemKind::Conflict)
                    .with_detail("sandbox_exec canceled by client"));
            }
            event = stream.next() => event,
        };
        let Some(event) = next else {
            break;
        };
        let event = event
            .map_err(|err| Problem::new(ProblemKind::Unavailable).with_detail(err.to_string()))?;
        match event {
            daimyo_sandbox::ExecEvent::Stdout { data, .. } => {
                stdout.push_str(&data);
                if let Some(ref token) = progress_token {
                    progress += 1.0;
                    let _ = peer
                        .notify_progress(
                            ProgressNotificationParam::new(token.clone(), progress)
                                .with_message(format!("stdout: {data}")),
                        )
                        .await;
                }
            }
            daimyo_sandbox::ExecEvent::Stderr { data, .. } => {
                stderr.push_str(&data);
                if let Some(ref token) = progress_token {
                    progress += 1.0;
                    let _ = peer
                        .notify_progress(
                            ProgressNotificationParam::new(token.clone(), progress)
                                .with_message(format!("stderr: {data}")),
                        )
                        .await;
                }
            }
            daimyo_sandbox::ExecEvent::Exit {
                exit_code: code,
                timed_out: timed,
            } => {
                exit_code = code;
                timed_out = timed;
                if let Some(ref token) = progress_token {
                    progress += 1.0;
                    let _ = peer
                        .notify_progress(
                            ProgressNotificationParam::new(token.clone(), progress)
                                .with_message(format!("exit: code={code:?} timedOut={timed}")),
                        )
                        .await;
                }
            }
        }
    }
    Ok(json!({
        "stdout": stdout,
        "stderr": stderr,
        "exitCode": exit_code,
        "timedOut": timed_out,
    }))
}

/// Arguments of `sandbox_read_file` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct SandboxReadFileArgs {
    sandbox_id: String,
    path: String,
}

/// `sandbox_read_file {sandbox_id, path}`: the file bytes as text.
async fn sandbox_read_file(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: SandboxReadFileArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let stream = state
        .sandbox()
        .read_file(principal, &args.sandbox_id, &args.path)
        .await?;
    futures::pin_mut!(stream);
    let mut bytes = Vec::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk
            .map_err(|err| Problem::new(ProblemKind::Unavailable).with_detail(err.to_string()))?;
        bytes.extend_from_slice(&chunk);
    }
    let contents = String::from_utf8(bytes).map_err(|_| {
        Problem::new(ProblemKind::Unavailable).with_detail("the file is not UTF-8 text")
    })?;
    Ok(json!({"path": args.path, "contents": contents}))
}

/// Arguments of `sandbox_write_file` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct SandboxWriteFileArgs {
    sandbox_id: String,
    path: String,
    contents: String,
}

/// `sandbox_write_file {sandbox_id, path, contents}`.
async fn sandbox_write_file(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: SandboxWriteFileArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let bytes: bytes::Bytes = args.contents.into_bytes().into();
    let stream: daimyo_sandbox::BoxStream<Result<bytes::Bytes, daimyo_sandbox::SandboxError>> =
        Box::pin(futures::stream::once(async move { Ok(bytes) }));
    state
        .sandbox()
        .write_file(principal, &args.sandbox_id, &args.path, stream)
        .await?;
    Ok(json!({"path": args.path}))
}

/// Arguments of `sandbox_delete` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct SandboxDeleteArgs {
    sandbox_id: String,
}

/// `sandbox_delete {sandbox_id}`.
async fn sandbox_delete(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: SandboxDeleteArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    state.sandbox().delete(principal, &args.sandbox_id).await?;
    Ok(json!({"deleted": args.sandbox_id}))
}

/// The `unavailable` problem for a tool whose backing APIs have not landed.
fn unavailable_tool(tool: &str, detail: &str) -> Problem {
    Problem::new(ProblemKind::Unavailable)
        .with_detail(format!("tool {tool} is unavailable: {detail}"))
        .with_extra("tool", json!(tool))
}

/// A store failure as a 503 problem.
fn store_unavailable(err: daimyo_store::StoreError) -> Problem {
    Problem::new(ProblemKind::Unavailable).with_detail(format!("database error: {err}"))
}

/// A problem as a caller-visible tool error (MCP has no problem documents).
fn problem_result(problem: &Problem) -> CallToolResult {
    use rmcp::model::ContentBlock;
    let mut result = CallToolResult::error(vec![ContentBlock::text(
        problem
            .detail
            .clone()
            .unwrap_or_else(|| problem.title.clone()),
    )]);
    result.structured_content = Some(problem.to_json());
    result
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use super::*;

    /// Deserializes a value into one tool's arguments struct.
    type Fit = fn(Value) -> Result<(), String>;

    /// The generated JSON schema of `tool`'s arguments struct and a check
    /// that deserializes a value into it. Every tool must be registered here,
    /// so a new tool cannot skip the schema test below.
    fn args_of(tool: &str) -> (Value, Fit) {
        fn fit<T: serde::de::DeserializeOwned>(value: Value) -> Result<(), String> {
            serde_json::from_value::<T>(value)
                .map(drop)
                .map_err(|err| err.to_string())
        }
        fn schema<T: schemars::JsonSchema>() -> Value {
            serde_json::to_value(schemars::schema_for!(T)).expect("a schema serializes")
        }
        macro_rules! args {
            ($($name:literal => $ty:ty),* $(,)?) => {
                match tool {
                    $($name => (schema::<$ty>(), fit::<$ty> as Fit),)*
                    other => panic!("tool {other:?} has no arguments struct registered"),
                }
            };
        }
        args!(
            "agents_list" => AgentsListArgs,
            "agent_get" => AgentGetArgs,
            "agent_create" => AgentCreateArgs,
            "agent_update" => AgentWriteArgs,
            "agent_delete" => AgentDeleteArgs,
            "project_create" => ProjectCreateArgs,
            "task_create" => TaskCreateArgs,
            "task_get" => TaskGetArgs,
            "task_cancel" => TaskCancelArgs,
            "task_events_tail" => TaskEventsTailArgs,
            "session_create" => SessionCreateArgs,
            "session_send" => SessionSendArgs,
            "session_events_tail" => SessionEventsTailArgs,
            "sessions_list" => SessionsListArgs,
            "session_close" => SessionCloseArgs,
            "session_warm" => SessionWarmArgs,
            "session_rewind" => SessionRewindArgs,
            "session_fork" => SessionForkArgs,
            "session_machine" => SessionMachineArgs,
            "session_inbox" => SessionInboxArgs,
            "swarm_create" => SwarmCreateArgs,
            "swarm_get" => SwarmGetArgs,
            "swarm_post" => SwarmPostArgs,
            "swarm_read" => SwarmReadArgs,
            "swarm_items" => SwarmItemsArgs,
            "swarm_close" => SwarmCloseArgs,
            "workflow_start" => WorkflowStartArgs,
            "workflow_run_get" => WorkflowRunGetArgs,
            "workflow_run_explain" => WorkflowRunExplainArgs,
            "workflow_run_script" => WorkflowRunScriptArgs,
            "workflow_save" => WorkflowSaveArgs,
            "approvals_list" => ApprovalsListArgs,
            "schedules_list" => SchedulesListArgs,
            "files_upload" => FilesUploadArgs,
            "files_list" => FilesListArgs,
            "files_get" => FilesGetArgs,
            "approval_resolve" => ApprovalResolveArgs,
            "attestation_revoke" => AttestationRevokeArgs,
            "sandbox_create" => SandboxCreateArgs,
            "sandbox_exec" => SandboxExecArgs,
            "sandbox_read_file" => SandboxReadFileArgs,
            "sandbox_write_file" => SandboxWriteFileArgs,
            "sandbox_delete" => SandboxDeleteArgs,
            "memory_list_stores" => MemoryListStoresArgs,
            "memory_list" => MemoryListArgs,
            "memory_read" => MemoryReadArgs,
            "memory_write" => MemoryWriteArgs,
            "memory_patch" => MemoryPatchArgs,
            "memory_delete" => MemoryDeleteArgs,
            "memory_versions" => MemoryVersionsArgs,
            "memory_restore" => MemoryRestoreArgs,
            "memory_search" => MemorySearchArgs,
            "memory_dream" => MemoryDreamArgs,
            "memory_dream_get" => MemoryDreamGetArgs,
            "memory_dream_resolve" => MemoryDreamResolveArgs,
            "recall_search" => RecallSearchArgs,
            "recall_list" => RecallListArgs,
            "recall_read" => RecallReadArgs,
            "recall_query" => RecallQueryArgs,
            "data_stores_list" => DataStoresListArgs,
            "state_read" => StateRecordArgs,
            "state_write" => StateWriteArgs,
            "state_history" => StateRecordArgs,
            "state_query" => StateQueryArgs,
            "doc_get" => DocGetArgs,
            "doc_patch" => DocPatchArgs,
        )
    }

    /// Follows a local `#/$defs/…` reference.
    fn resolve<'a>(root: &'a Value, schema: &'a Value) -> &'a Value {
        match schema
            .get("$ref")
            .and_then(Value::as_str)
            .and_then(|reference| reference.strip_prefix("#/$defs/"))
        {
            Some(name) => &root["$defs"][name],
            None => schema,
        }
    }

    /// The string pattern a generated property schema demands, if any.
    fn pattern(root: &Value, schema: &Value) -> Option<String> {
        let schema = resolve(root, schema);
        if let Some(pattern) = schema.get("pattern").and_then(Value::as_str) {
            return Some(pattern.to_owned());
        }
        schema
            .get("anyOf")
            .or_else(|| schema.get("oneOf"))
            .and_then(Value::as_array)?
            .iter()
            .find_map(|branch| pattern(root, branch))
    }

    /// A valid value for an advertised property schema.
    fn sample(advertised: &Value, pattern: Option<&str>) -> Value {
        if let Some(first) = advertised
            .get("enum")
            .and_then(Value::as_array)
            .and_then(|values| values.first())
        {
            return first.clone();
        }
        // A value that may take several shapes is sampled as the first.
        if let Some(first) = advertised
            .get("anyOf")
            .and_then(Value::as_array)
            .and_then(|shapes| shapes.first())
        {
            return sample(first, pattern);
        }
        match advertised.get("type").and_then(Value::as_str) {
            Some("string") => match pattern {
                // Task and session ids are ULIDs; names are slugs.
                Some(pattern) if pattern.contains("0-9A-HJKMNP") => {
                    json!(ulid::Ulid::nil().to_string())
                }
                Some(_) => json!("qa"),
                None => json!("x"),
            },
            Some("number" | "integer") => json!(1),
            Some("boolean") => json!(true),
            Some("array") => json!([sample(&advertised["items"], None)]),
            // An object is sampled with what it requires, so a shape with a
            // required member is a value its handler can read.
            Some("object") => Value::Object(
                required(advertised)
                    .into_iter()
                    .map(|name| {
                        let value = sample(&advertised["properties"][&name], None);
                        (name, value)
                    })
                    .collect(),
            ),
            _ => json!({"any": "value"}),
        }
    }

    /// The `required` names of a schema.
    fn required(schema: &Value) -> BTreeSet<String> {
        schema
            .get("required")
            .and_then(Value::as_array)
            .into_iter()
            .flatten()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect()
    }

    /// The property names of a schema.
    fn properties(schema: &Value) -> BTreeSet<String> {
        schema
            .get("properties")
            .and_then(Value::as_object)
            .into_iter()
            .flat_map(|properties| properties.keys().cloned())
            .collect()
    }

    #[test]
    fn advertised_schemas_match_the_handler_arguments() {
        for tool in TOOL_NAMES {
            let (_, advertised) = tool_shape(tool);
            let (generated, fit) = args_of(tool);
            assert_eq!(
                properties(&advertised),
                properties(&generated),
                "{tool}: the advertised properties are the handler's fields"
            );
            assert_eq!(
                required(&advertised),
                required(&generated),
                "{tool}: the advertised required list is the handler's"
            );
            let full: serde_json::Map<String, Value> = advertised["properties"]
                .as_object()
                .into_iter()
                .flatten()
                .map(|(name, schema)| {
                    let pattern = pattern(&generated, &generated["properties"][name]);
                    (name.clone(), sample(schema, pattern.as_deref()))
                })
                .collect();
            let required = required(&advertised);
            let minimal: serde_json::Map<String, Value> = full
                .iter()
                .filter(|(name, _)| required.contains(*name))
                .map(|(name, value)| (name.clone(), value.clone()))
                .collect();
            fit(Value::Object(full))
                .unwrap_or_else(|err| panic!("{tool}: every advertised argument fits: {err}"));
            fit(Value::Object(minimal))
                .unwrap_or_else(|err| panic!("{tool}: the required arguments suffice: {err}"));
        }
    }
    #[test]
    fn managed_write_arguments_reject_unknown_fields() {
        let valid = json!({
            "org": "qa", "project": "qa", "agent": "qa", "spec": {}
        });
        assert!(serde_json::from_value::<AgentWriteArgs>(valid.clone()).is_ok());
        let mut invalid = valid;
        invalid["unexpected"] = json!(true);
        assert!(serde_json::from_value::<AgentWriteArgs>(invalid).is_err());
        assert!(
            serde_json::from_value::<ProjectCreateArgs>(json!({
                "org": "qa", "name": "qa", "unknown": "field"
            }))
            .is_err()
        );
        assert!(
            serde_json::from_value::<AgentDeleteArgs>(json!({
                "org": "qa", "project": "qa", "agent": "qa", "force": true
            }))
            .is_err()
        );
    }

    /// Open WebUI sends object arguments as JSON-encoded strings and integers
    /// as `10.0`: both reach the handler as the schema's type. A string that
    /// is not a JSON object, a fractional float and an untyped or unknown
    /// argument are left as sent, so the schema check still refuses them.
    #[test]
    fn arguments_are_coerced_to_the_advertised_types_only_when_lossless() {
        let (_, schema) = tool_shape("task_create");
        let mut args = serde_json::Map::new();
        args.insert("input".into(), json!("{\"prompt\": \"hi\"}"));
        args.insert("operation".into(), json!("{\"not\": \"an operation\"}"));
        coerce_args(&schema, &mut args);
        assert_eq!(args["input"], json!({"prompt": "hi"}));
        assert_eq!(args["operation"], json!("{\"not\": \"an operation\"}"));
        for unchanged in [json!("not json"), json!("[1, 2]"), json!(7)] {
            let mut args = serde_json::Map::from_iter([("input".to_owned(), unchanged.clone())]);
            coerce_args(&schema, &mut args);
            assert_eq!(args["input"], unchanged);
        }
        let (_, schema) = tool_shape("sessions_list");
        let mut args = serde_json::Map::from_iter([("limit".to_owned(), json!(10.0))]);
        coerce_args(&schema, &mut args);
        assert_eq!(args["limit"], json!(10));
        assert!(args["limit"].is_u64());
        let mut args = serde_json::Map::from_iter([("limit".to_owned(), json!(10.5))]);
        coerce_args(&schema, &mut args);
        assert_eq!(args["limit"], json!(10.5));
    }
}

/// Arguments of `files_upload`.
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct FilesUploadArgs {
    org: OrgName,
    key: Option<String>,
    project: Option<String>,
    content_type: Option<String>,
    /// RFC 3339 expiry, at most 30 days out (§11c.2).
    expires_at: Option<String>,
    /// The exact size; a presigned upload requires it (§11c.2).
    size_bytes: Option<i64>,
    body: Option<String>,
}

/// Arguments of `files_list`.
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct FilesListArgs {
    org: OrgName,
    prefix: Option<String>,
    cursor: Option<String>,
    limit: Option<i64>,
}

/// Arguments of `files_get`.
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct FilesGetArgs {
    org: OrgName,
    key: String,
}

/// `files_upload {org, key?, project?, contentType?, expiresAt?, body?}`.
///
/// With `body` (base64, at most the §17 10 MiB inline cap) the bytes are
/// stored directly; without it the tool answers with a presigned PUT the
/// caller uploads to, exactly as the REST route does (§11c.2).
async fn files_upload(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: FilesUploadArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let expires_at = match &args.expires_at {
        Some(at) => Some(
            chrono::DateTime::parse_from_rfc3339(at)
                .map_err(|_| {
                    Problem::new(ProblemKind::InvalidInput)
                        .with_detail("expiresAt must be an RFC 3339 timestamp")
                })?
                .with_timezone(&chrono::Utc),
        ),
        None => None,
    };
    let request = daimyo_engine::files::UploadRequest {
        key: args.key,
        project: args.project,
        content_type: args.content_type,
        expires_at,
        size_bytes: args.size_bytes,
    };
    match args.body {
        Some(body) => {
            let key = daimyo_engine::files::upload_inline(
                &state.engine,
                principal,
                &args.org,
                request,
                &body,
                None,
            )
            .await?;
            Ok(json!({ "key": key, "stored": true }))
        }
        None => {
            let upload = daimyo_engine::files::presign_upload(
                &state.engine,
                principal,
                &args.org,
                request,
                None,
            )
            .await?;
            Ok(json!({
                "key": upload.key,
                "url": upload.url.to_string(),
                "expiresAt": upload.expires_at,
                "stored": false,
            }))
        }
    }
}

/// `files_list {org, prefix?, cursor?, limit?}` — the files the caller may read.
async fn files_list(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: FilesListArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let (entries, next) = daimyo_engine::files::list_files(
        &state.engine,
        principal,
        &args.org,
        args.prefix.as_deref().unwrap_or(""),
        args.cursor.as_deref(),
        args.limit.unwrap_or(100).clamp(1, 500),
    )
    .await?;
    let files: Vec<Value> = entries
        .into_iter()
        .map(|entry| {
            json!({
                "key": entry.key,
                "owner": entry.owner,
                "project": entry.project,
                "contentType": entry.content_type,
                "sizeBytes": entry.size_bytes,
                "expiresAt": entry.expires_at,
                "createdAt": entry.created_at,
            })
        })
        .collect();
    Ok(json!({ "items": files, "nextCursor": next }))
}

/// `files_get {org, key}` — a presigned GET for one file.
async fn files_get(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: FilesGetArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let download =
        daimyo_engine::files::presign_download(&state.engine, principal, &args.org, &args.key)
            .await?;
    Ok(json!({ "key": args.key, "url": download.url.to_string() }))
}

/// Arguments of `memory_list_stores` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct MemoryListStoresArgs {
    org: OrgName,
    project: Option<String>,
    cursor: Option<String>,
    limit: Option<i64>,
}
/// Arguments of `memory_list` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct MemoryListArgs {
    store: String,
    path_prefix: Option<String>,
    depth: Option<u32>,
    user: Option<String>,
    cursor: Option<String>,
    limit: Option<i64>,
}
/// Arguments of `memory_read` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct MemoryReadArgs {
    store: String,
    path: String,
    version: Option<i64>,
    user: Option<String>,
}
/// Arguments of `memory_write` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct MemoryWriteArgs {
    store: String,
    path: String,
    content: String,
    expected_version: Option<i64>,
    user: Option<String>,
}
/// Arguments of `memory_patch` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct MemoryPatchArgs {
    store: String,
    path: String,
    old_str: String,
    new_str: String,
    expected_version: Option<i64>,
    user: Option<String>,
}
/// Arguments of `memory_delete` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct MemoryDeleteArgs {
    store: String,
    path: String,
    user: Option<String>,
}
/// Arguments of `memory_versions` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct MemoryVersionsArgs {
    store: String,
    path: Option<String>,
    path_prefix: Option<String>,
    user: Option<String>,
    cursor: Option<String>,
    limit: Option<i64>,
}
/// Arguments of `memory_restore` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct MemoryRestoreArgs {
    store: String,
    path: String,
    version: i64,
    user: Option<String>,
}
/// Arguments of `memory_search` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct MemorySearchArgs {
    store: String,
    query: String,
    limit: Option<i64>,
    path_prefix: Option<String>,
    user: Option<String>,
}
/// Arguments of `memory_dream` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct MemoryDreamArgs {
    store: String,
    user: Option<String>,
    since: Option<String>,
    instructions: Option<String>,
    auto_apply: Option<bool>,
    agent: Option<String>,
}
/// `memory_list_stores {org, project?, cursor?, limit?}` — the stores the
/// caller may read (§11c.3).
async fn memory_list_stores(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: MemoryListStoresArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let (stores, next) = daimyo_engine::memory::list_stores(
        &state.engine,
        principal,
        &args.org,
        args.project.as_deref(),
        args.cursor.as_deref(),
        args.limit.unwrap_or(100).clamp(1, 100),
    )
    .await?;
    let stores: Vec<Value> = stores.into_iter().map(store_doc).collect();
    Ok(json!({ "items": stores, "nextCursor": next }))
}
/// `memory_list {store, pathPrefix?, depth?, user?, cursor?, limit?}` — one
/// page of a store's documents (§11c.3).
async fn memory_list(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: MemoryListArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let query = daimyo_engine::memory::ListMemories {
        path_prefix: args.path_prefix,
        depth: args.depth,
        user: args.user,
        cursor: args.cursor,
        limit: args.limit.unwrap_or(100).clamp(1, 500),
    };
    let (memories, next) =
        daimyo_engine::memory::list_memories(&state.engine, principal, &args.store, &query).await?;
    let memories: Vec<Value> = memories.into_iter().map(memory_doc).collect();
    Ok(json!({ "items": memories, "nextCursor": next }))
}
/// `memory_read {store, path, version?, user?}` — one document's body as
/// text (§11c.3).
async fn memory_read(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: MemoryReadArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let body = daimyo_engine::memory::read_memory(
        &state.engine,
        principal,
        &args.store,
        &args.path,
        args.version,
        args.user.as_deref(),
    )
    .await?;
    let contents = String::from_utf8(body.content).map_err(|_| {
        Problem::new(ProblemKind::Unavailable).with_detail("the memory document is not UTF-8 text")
    })?;
    let mut doc = memory_doc(body.view);
    doc["contents"] = json!(contents);
    Ok(doc)
}
/// `memory_write {store, path, content, expectedVersion?, user?}` — writes one
/// document as a new version (§11c.3).
async fn memory_write(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: MemoryWriteArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let view = daimyo_engine::memory::write_memory_checked(
        &state.engine,
        principal,
        &args.store,
        &args.path,
        args.content.as_bytes(),
        args.user.as_deref(),
        args.expected_version,
        None,
    )
    .await?;
    Ok(memory_doc(view))
}
/// `memory_patch {store, path, oldStr, newStr, expectedVersion?, user?}` —
/// replaces one exact substring in a UTF-8 memory document (§11c.3).
async fn memory_patch(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: MemoryPatchArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let view = daimyo_engine::memory::patch_memory(
        &state.engine,
        principal,
        &args.store,
        &args.path,
        &args.old_str,
        &args.new_str,
        args.user.as_deref(),
        args.expected_version,
        None,
    )
    .await?;
    Ok(memory_doc(view))
}
/// `memory_delete {store, path, user?}` — deletes a document, recording a
/// tombstone version (§11c.3).
async fn memory_delete(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: MemoryDeleteArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let view = daimyo_engine::memory::delete_memory(
        &state.engine,
        principal,
        &args.store,
        &args.path,
        args.user.as_deref(),
        None,
    )
    .await?;
    Ok(memory_doc(view))
}
/// `memory_versions {store, path?, pathPrefix?, user?, cursor?, limit?}` —
/// one page of a store's versions (§11c.3).
async fn memory_versions(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: MemoryVersionsArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let query = daimyo_engine::memory::ListVersions {
        path: args.path,
        path_prefix: args.path_prefix,
        user: args.user,
        cursor: args.cursor,
        limit: args.limit.unwrap_or(100).clamp(1, 500),
    };
    let (versions, next) =
        daimyo_engine::memory::list_versions(&state.engine, principal, &args.store, &query).await?;
    let versions: Vec<Value> = versions.into_iter().map(memory_doc).collect();
    Ok(json!({ "items": versions, "nextCursor": next }))
}
/// `memory_restore {store, path, version, user?}` — restores one version as
/// the new current version (§11c.3).
async fn memory_restore(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: MemoryRestoreArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let view = daimyo_engine::memory::restore_memory(
        &state.engine,
        principal,
        &args.store,
        &args.path,
        args.version,
        args.user.as_deref(),
        None,
    )
    .await?;
    Ok(memory_doc(view))
}
/// `memory_search {store, query, limit?, pathPrefix?, user?}` — searches a
/// store the caller may read (§11c.3).
async fn memory_search(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: MemorySearchArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let query = daimyo_engine::memory::SearchQuery {
        query: args.query,
        limit: args.limit.unwrap_or(10).clamp(1, 50),
        path_prefix: args.path_prefix,
        user: args.user,
    };
    let hits = daimyo_engine::memory::search(&state.engine, principal, &args.store, &query).await?;
    let hits: Vec<Value> = hits
        .into_iter()
        .map(|hit| {
            let matched = match hit.matched {
                daimyo_engine::memory::Matched::Text => "text",
                daimyo_engine::memory::Matched::Vector => "vector",
                daimyo_engine::memory::Matched::Both => "both",
            };
            json!({
                "path": hit.path,
                "score": hit.score,
                "snippet": hit.snippet,
                "version": hit.version,
                "matched": matched,
            })
        })
        .collect();
    Ok(json!({ "items": hits }))
}
/// `memory_dream {store, since?, instructions?}` — dreams a store: runs the
/// dreamer over its documents and transcripts and records a candidate
/// version set (§11c.3).
async fn memory_dream(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<ToolOutput, Problem> {
    let supports_tasks = client_supports_tasks(ctx);
    let args: MemoryDreamArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let since = args.since.as_deref().map(parse_duration).transpose()?;
    let dream = daimyo_engine::memory_dream::start(
        &state.engine,
        principal,
        &args.store,
        args.user.as_deref(),
        since,
        args.instructions.as_deref(),
        args.auto_apply.unwrap_or(false),
        args.agent.as_deref(),
    )
    .await?;
    if supports_tasks && let Some(ref task_id) = dream.task {
        return Ok(ToolOutput::Task(tasks::create_task_handle_for_task_id(
            task_id,
            dream.created_at,
            Some(format!("memory dream {} is {}", dream.id, dream.state)),
        )));
    }
    Ok(ToolOutput::Complete(json!({
        "id": dream.id,
        "store": dream.store,
        "namespace": dream.namespace,
        "state": dream.state,
        "createdAt": dream.created_at,
        "task": dream.task.map(|task| task.to_string()),
    })))
}
/// Arguments of `memory_dream_get` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct MemoryDreamGetArgs {
    dream_id: String,
}
/// `memory_dream_get {dreamId}` — one dream with its candidate set, so a
/// reviewer can see what approving it would write (§11c.3).
async fn memory_dream_get(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: MemoryDreamGetArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let dream = daimyo_engine::memory_dream::read(&state.engine, principal, &args.dream_id).await?;
    serde_json::to_value(&dream).map_err(|error| {
        Problem::new(ProblemKind::Internal)
            .with_detail(format!("the dream could not be rendered: {error}"))
    })
}
/// Arguments of `memory_dream_resolve` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct MemoryDreamResolveArgs {
    dream_id: String,
    decision: String,
}
/// `memory_dream_resolve {dreamId, decision}` — approves or denies a dream's
/// candidate set (§11c.3). Approving writes the candidate versions; only the
/// first approval of a set applies it.
async fn memory_dream_resolve(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: MemoryDreamResolveArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let dream = match args.decision.as_str() {
        "approve" => {
            daimyo_engine::memory_dream::approve(&state.engine, principal, &args.dream_id).await?
        }
        "deny" => {
            daimyo_engine::memory_dream::deny(&state.engine, principal, &args.dream_id).await?
        }
        "revert" => {
            daimyo_engine::memory_dream::revert(&state.engine, principal, &args.dream_id).await?
        }
        other => {
            return Err(Problem::new(ProblemKind::InvalidInput).with_detail(format!(
                "decision must be approve, deny or revert, not {other:?}"
            )));
        }
    };
    Ok(json!({
        "id": dream.id,
        "store": dream.store,
        "state": dream.state,
        "applied": dream.applied,
        "error": dream.error,
    }))
}

/// Arguments of `recall_search` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct RecallSearchArgs {
    query: String,
    limit: Option<i64>,
    since: Option<String>,
    until: Option<String>,
    agent: Option<String>,
    conversation: Option<String>,
    tool: Option<String>,
}

/// `recall_search` — hybrid-searches past conversations and tool summaries.
async fn recall_search(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: RecallSearchArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let since = crate::routes::memory::parse_when("since", args.since.as_deref())?;
    let until = crate::routes::memory::parse_when("until", args.until.as_deref())?;
    let query = daimyo_engine::recall::RecallQuery {
        query: args.query,
        limit: args
            .limit
            .unwrap_or(8)
            .clamp(1, daimyo_engine::recall::MAX_HITS),
        since,
        until,
        agent: args.agent,
        conversation: args.conversation,
        tool: args.tool,
    };
    let hits = daimyo_engine::recall::search(&state.engine, principal, &query).await?;
    Ok(json!({ "items": hits }))
}

/// Arguments of `recall_list` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct RecallListArgs {
    since: Option<String>,
    until: Option<String>,
    agent: Option<String>,
    tool: Option<String>,
    status: Option<String>,
    limit: Option<i64>,
    group_by: Option<String>,
}

/// `recall_list` — lists authorized past conversations or grouped rollups.
async fn recall_list(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: RecallListArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let since = crate::routes::memory::parse_when("since", args.since.as_deref())?;
    let until = crate::routes::memory::parse_when("until", args.until.as_deref())?;
    let query = daimyo_engine::recall::RecallListQuery {
        since,
        until,
        agent: args.agent,
        tool: args.tool,
        status: args.status,
        limit: args.limit,
        group_by: args.group_by,
    };
    let result = daimyo_engine::recall::list(&state.engine, principal, &query).await?;
    serde_json::to_value(result).map_err(|error| {
        Problem::new(ProblemKind::Internal)
            .with_detail(format!("the recall list could not be rendered: {error}"))
    })
}

/// Arguments of `recall_read` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct RecallReadArgs {
    conversation: String,
    from_turn: Option<usize>,
    to_turn: Option<usize>,
    include_tools: Option<bool>,
}

/// `recall_read` — reads verbatim turns and scrubbed tool outputs of a conversation.
async fn recall_read(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: RecallReadArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let query = daimyo_engine::recall::RecallReadQuery {
        conversation: args.conversation,
        from_turn: args.from_turn,
        to_turn: args.to_turn,
        include_tools: args.include_tools.unwrap_or(true),
    };
    let result = daimyo_engine::recall::read(&state.engine, principal, &query).await?;
    serde_json::to_value(result).map_err(|error| {
        Problem::new(ProblemKind::Internal).with_detail(format!(
            "the recall transcript could not be rendered: {error}"
        ))
    })
}

/// Arguments of `recall_query` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct RecallQueryArgs {
    sql: String,
    since: Option<String>,
    until: Option<String>,
}

/// `recall_query` — compiles and runs a safe read-only Postgres SELECT over recall.
async fn recall_query(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: RecallQueryArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let since = crate::routes::memory::parse_when("since", args.since.as_deref())?;
    let until = crate::routes::memory::parse_when("until", args.until.as_deref())?;
    let query = daimyo_engine::recall::RecallSqlQuery {
        sql: args.sql,
        since,
        until,
    };
    let result = daimyo_engine::recall::query(&state.engine, principal, &query).await?;
    serde_json::to_value(result).map_err(|error| {
        Problem::new(ProblemKind::Internal).with_detail(format!(
            "the recall query result could not be rendered: {error}"
        ))
    })
}
/// One memory entry as the tools show it (§11c.3).
fn memory_doc(view: daimyo_engine::memory::MemoryView) -> Value {
    json!({
        "path": view.path,
        "namespace": view.namespace,
        "dir": view.dir,
        "version": view.version,
        "sha256": view.sha256,
        "sizeBytes": view.size_bytes,
        "deleted": view.deleted,
        "author": view.author,
        "taskId": view.task_id,
        "sessionId": view.session_id,
        "updatedAt": view.updated_at,
        "createdAt": view.created_at,
    })
}
/// One memory store as the tools show it (§11c.3).
fn store_doc(view: daimyo_engine::memory::StoreView) -> Value {
    json!({
        "name": view.name,
        "org": view.org.as_str(),
        "project": view.project.as_str(),
        "description": view.description,
        "search": view.search,
        "documents": view.documents,
        "createdBy": view.created_by,
        "createdAt": view.created_at,
    })
}
/// Parses a dream's `since` window: one unit like `7d`, `24h`, `30m`, at
/// most a year back.
fn parse_duration(text: &str) -> Result<chrono::Duration, Problem> {
    let invalid = || {
        Problem::new(ProblemKind::InvalidInput).with_detail(format!(
            "since must be a duration like 7d, 24h or 30m: {text:?}"
        ))
    };
    let unit = text.chars().last().ok_or_else(invalid)?;
    let number: i64 = text[..text.len() - unit.len_utf8()]
        .parse()
        .map_err(|_| invalid())?;
    if number < 1 {
        return Err(invalid());
    }
    let scale = match unit {
        's' => 1,
        'm' => 60,
        'h' => 3_600,
        'd' => 86_400,
        'w' => 604_800,
        _ => return Err(invalid()),
    };
    let seconds = number
        .checked_mul(scale)
        .filter(|seconds| *seconds <= 366 * 86_400)
        .ok_or_else(invalid)?;
    Ok(chrono::Duration::seconds(seconds))
}

/// Arguments of `data_stores_list` (advertised by [`tool_shape`]).
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct DataStoresListArgs {
    org: OrgName,
    project: String,
}
/// Arguments of `state_read` and `state_history`.
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct StateRecordArgs {
    store: String,
    collection: String,
    id: String,
}
/// Arguments of `state_write`: the record address and the API's write.
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct StateWriteArgs {
    store: String,
    collection: String,
    id: String,
    op: Option<String>,
    data: Option<serde_json::Map<String, Value>>,
    expected_version: Option<i64>,
    restore_version: Option<i64>,
    field: Option<String>,
    by: Option<i64>,
    min: Option<i64>,
    max: Option<i64>,
    request_id: Option<String>,
    ttl_secs: Option<u64>,
    reason: Option<String>,
    fence: Option<FenceArg>,
}
/// A `state_write` fence.
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct FenceArg {
    resource: String,
    fencing_token: i64,
}
/// Arguments of `state_query`.
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct StateQueryArgs {
    store: String,
    projection: String,
    filter: Option<Vec<StateQueryFilterArg>>,
    sort: Option<String>,
    desc: Option<bool>,
    limit: Option<i64>,
    cursor: Option<String>,
}
/// One `state_query` filter.
#[derive(serde::Deserialize, serde::Serialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct StateQueryFilterArg {
    field: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    op: Option<String>,
    #[serde(default)]
    value: Value,
}
/// Arguments of `doc_get`.
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct DocGetArgs {
    store: String,
    doc: String,
}
/// Arguments of `doc_patch`.
#[derive(serde::Deserialize)]
#[cfg_attr(test, derive(schemars::JsonSchema))]
#[serde(rename_all = "camelCase")]
struct DocPatchArgs {
    store: String,
    doc: String,
    ops: Vec<serde_json::Map<String, Value>>,
    read_version: Option<String>,
    on_stale: Option<String>,
    message: Option<String>,
}

fn to_value<T: serde::Serialize>(value: T) -> Result<Value, Problem> {
    serde_json::to_value(value).map_err(|err| {
        Problem::new(ProblemKind::Unavailable).with_detail(format!("unserializable answer: {err}"))
    })
}

/// `data_stores_list {org, project}`.
async fn data_stores_list(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: DataStoresListArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let project = ProjectName::new(&args.project)
        .map_err(|_| Problem::new(ProblemKind::InvalidInput).with_detail("invalid project name"))?;
    let items = state
        .data_stores()
        .list(principal, &args.org, &project)
        .await?;
    Ok(json!({ "items": to_value(items)? }))
}

/// `state_read {store, collection, id}`.
async fn state_read(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: StateRecordArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    state
        .data_stores()
        .read(principal, &args.store, &args.collection, &args.id)
        .await
}

/// `state_write {store, collection, id, op?, data?, ...}`.
async fn state_write(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: StateWriteArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let req = daimyo_engine::stores::StateWrite {
        op: args.op,
        data: args.data.map(Value::Object).unwrap_or(Value::Null),
        expected_version: args.expected_version,
        restore_version: args.restore_version,
        field: args.field,
        by: args.by,
        min: args.min,
        max: args.max,
        request_id: args.request_id,
        ttl_secs: args.ttl_secs,
        reason: args.reason,
        fence: args.fence.map(|f| daimyo_engine::stores::Fence {
            resource: f.resource,
            fencing_token: f.fencing_token,
        }),
    };
    let committed = state
        .data_stores()
        .write(principal, &args.store, &args.collection, &args.id, &req)
        .await?;
    to_value(committed)
}

/// `state_history {store, collection, id}`.
async fn state_history(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: StateRecordArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let items = state
        .data_stores()
        .history(principal, &args.store, &args.collection, &args.id)
        .await?;
    Ok(json!({ "items": items }))
}

/// `state_query {store, projection, filter?, sort?, desc?, limit?, cursor?}`.
async fn state_query(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: StateQueryArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let req: daimyo_engine::stores::StateQuery = serde_json::from_value(json!({
        "filter": args.filter.unwrap_or_default(),
        "sort": args.sort,
        "desc": args.desc.unwrap_or(false),
        "limit": args.limit,
        "cursor": args.cursor,
    }))
    .map_err(|err| Problem::new(ProblemKind::InvalidInput).with_detail(err.to_string()))?;
    state
        .data_stores()
        .query(principal, &args.store, &args.projection, &req)
        .await
}

/// `doc_get {store, doc}`.
async fn doc_get(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: DocGetArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    state
        .data_stores()
        .doc_get(principal, &args.store, &args.doc)
        .await
}

/// `doc_patch {store, doc, ops, readVersion?, onStale?, message?}`.
async fn doc_patch(ctx: &mut ToolCallContext<'_, DaimyoMcp>) -> Result<Value, Problem> {
    let args: DocPatchArgs = parse_args(ctx)?;
    let (state, principal) = ctx.service.parts();
    let req = daimyo_engine::stores::doc::DocPatch {
        ops: args.ops.into_iter().map(Value::Object).collect(),
        read_version: args.read_version,
        on_stale: args.on_stale,
        message: args.message,
    };
    state
        .data_stores()
        .doc_patch(principal, &args.store, &args.doc, &req)
        .await
}
