//! The sidecar's tool-decision endpoint (§9.4).
//!
//! The harness runner points each CLI's native permission hook here, and the
//! same policy engine that decides MCP `tools/call`s decides the built-in
//! ones:
//!
//! - `POST /permission` answers `{tool, args}` with `{decision, reason?}`.
//!   omp's `tool_call` extension handler calls it and blocks the tool on a
//!   `deny`; an `ask` holds the request open until a person resolves the
//!   approval, so the CLI's own tool call waits with it.
//! - `POST /mcp` is a minimal Streamable-HTTP MCP server exposing one tool,
//!   `permission_prompt`, in the shape Claude Code's
//!   `--permission-prompt-tool` speaks: it is called with
//!   `{tool_name, input, tool_use_id}` and must answer one text block whose
//!   text is `{"behavior":"allow","updatedInput":{}}` or
//!   `{"behavior":"deny","message":"…"}`.
//!
//! The endpoint binds loopback only, like every other sidecar port, and
//! carries no credential: the policy block in the grants file is what it
//! enforces, and the task token stays inside the sidecar.

use std::convert::Infallible;
use std::sync::Arc;

use bytes::{Bytes, BytesMut};
use http::{Request, Response, StatusCode, header};
use http_body_util::{BodyExt, Full};
use hyper::body::{Body, Incoming};
use serde_json::{Value, json};

use crate::grants::GrantsWatch;
use crate::mcp::{Parked, audit, park};
use crate::policy::PolicyWatch;
use daimyo_types::tool_policy::ToolDecision;

/// How large a decision request body may be.
const BODY_LIMIT: usize = 4 * 1024 * 1024;

/// The MCP tool Claude Code's `--permission-prompt-tool` names.
const PERMISSION_TOOL: &str = "permission_prompt";

/// The MCP server name the runner registers this endpoint under, so the
/// prompt tool's full name is `mcp__daimyo_permission__permission_prompt`.
/// `daimyo` names the separate built-in MCP server on the MCP port.
pub const MCP_SERVER_NAME: &str = "daimyo_permission";

/// Answers one request on the decision port (§9.4).
pub async fn handle(
    watch: Arc<PolicyWatch>,
    grants: Arc<GrantsWatch>,
    request: Request<Incoming>,
) -> Result<Response<Full<Bytes>>, Infallible> {
    let path = request.uri().path().to_owned();
    let method = request.method().clone();
    let policy = watch.current(&grants);
    let body = match read_bounded(request.into_body()).await {
        Some(body) => body,
        None => return Ok(text(StatusCode::PAYLOAD_TOO_LARGE, "request too large")),
    };
    let response = match (method, path.as_str()) {
        (http::Method::POST, "/permission") => permission(policy, &body).await,
        (http::Method::POST, "/mcp") | (http::Method::POST, "/mcp/") => mcp(policy, &body).await,
        (http::Method::GET, "/readyz") => text(StatusCode::OK, "ok"),
        _ => text(StatusCode::NOT_FOUND, "not found"),
    };
    Ok(response)
}

/// Reads a whole request body, or `None` past [`BODY_LIMIT`].
async fn read_bounded(body: Incoming) -> Option<Bytes> {
    collect_bounded(body, BODY_LIMIT).await
}

async fn collect_bounded<B: Body<Data = Bytes> + Unpin>(
    mut body: B,
    limit: usize,
) -> Option<Bytes> {
    let mut bytes = BytesMut::new();
    while let Some(frame) = body.frame().await {
        let frame = frame.ok()?;
        if let Ok(chunk) = frame.into_data() {
            if chunk.len() > limit - bytes.len() {
                return None;
            }
            bytes.extend_from_slice(&chunk);
        }
    }
    Some(bytes.freeze())
}

/// `POST /permission`: one built-in tool call, decided (§9.4).
async fn permission(
    policy: Option<Arc<crate::policy::PolicyState>>,
    body: &[u8],
) -> Response<Full<Bytes>> {
    let Ok(request) = serde_json::from_slice::<Value>(body) else {
        return json_response(
            StatusCode::BAD_REQUEST,
            &json!({"error": "body is not JSON"}),
        );
    };
    let Some(tool) = request.get("tool").and_then(Value::as_str) else {
        return json_response(
            StatusCode::BAD_REQUEST,
            &json!({"error": "tool is required"}),
        );
    };
    let args = request
        .get("args")
        .cloned()
        .unwrap_or_else(|| Value::Object(Default::default()));
    let background = match background_job(&request) {
        Ok(job) => job,
        Err(reason) => {
            return json_response(StatusCode::BAD_REQUEST, &json!({"error": reason}));
        }
    };
    let Some(policy) = policy else {
        // No policy block: the runner has no hook to point here, so this is
        // a stray call. Allow it, as an agent without policies does.
        return json_response(StatusCode::OK, &json!({"decision": "allow"}));
    };
    let decision = policy.gate.decide_builtin(tool, &args);
    match decision.decision {
        ToolDecision::Allow => {
            if !audit(
                &policy,
                None,
                tool,
                &decision.policy,
                ToolDecision::Allow,
                background.as_ref(),
            )
            .await
            {
                // An allow the audit did not record is refused: no decision escapes the audit (§9.4).
                return json_response(
                    StatusCode::OK,
                    &json!({"decision": "deny", "reason": "the decision could not be audited"}),
                );
            }
            json_response(StatusCode::OK, &json!({"decision": "allow"}))
        }
        ToolDecision::Deny => {
            audit(
                &policy,
                None,
                tool,
                &decision.policy,
                ToolDecision::Deny,
                background.as_ref(),
            )
            .await;
            json_response(
                StatusCode::OK,
                &json!({
                    "decision": "deny",
                    "reason": format!("denied by policy ({})", decision.policy),
                }),
            )
        }
        ToolDecision::Ask => match park(
            &policy,
            None,
            tool,
            &args,
            &decision.policy,
            background.as_ref(),
        )
        .await
        {
            Parked::Allow => json_response(StatusCode::OK, &json!({"decision": "allow"})),
            Parked::Deny(note) | Parked::Expired(note) => {
                json_response(StatusCode::OK, &json!({"decision": "deny", "reason": note}))
            }
            Parked::Unavailable(reason) => json_response(
                StatusCode::OK,
                &json!({"decision": "deny", "reason": reason}),
            ),
        },
    }
}

/// `{id, generation}` from `backgroundJob`. `id` is the native child id.
/// A foreground call omits the object. A partial object is refused.
fn background_job(request: &Value) -> Result<Option<(String, String)>, &'static str> {
    let Some(job) = request.get("backgroundJob") else {
        return Ok(None);
    };
    let id = job.get("id").and_then(Value::as_str).unwrap_or("");
    let generation = job.get("generation").and_then(Value::as_str).unwrap_or("");
    if [id, generation].into_iter().any(|part| {
        part.is_empty()
            || part
                .bytes()
                .any(|byte| byte.is_ascii_whitespace() || byte.is_ascii_control())
    }) {
        return Err(
            "backgroundJob requires id and generation without whitespace or control characters",
        );
    }
    Ok(Some((generation.to_owned(), id.to_owned())))
}

/// `POST /mcp`: the minimal MCP server Claude Code's permission prompt tool
/// is served from (§9.4).
async fn mcp(
    policy: Option<Arc<crate::policy::PolicyState>>,
    body: &[u8],
) -> Response<Full<Bytes>> {
    let Ok(message) = serde_json::from_slice::<Value>(body) else {
        return json_response(
            StatusCode::BAD_REQUEST,
            &json!({"error": "body is not JSON"}),
        );
    };
    let id = message.get("id").cloned();
    let method = message.get("method").and_then(Value::as_str).unwrap_or("");
    match method {
        "initialize" => rpc_result(
            id,
            &json!({
                "protocolVersion": "2025-06-18",
                "capabilities": { "tools": {} },
                "serverInfo": { "name": "daimyo-sidecar", "version": "1.0.0" },
            }),
        ),
        // A notification carries no id and takes no answer.
        "notifications/initialized" => text(StatusCode::ACCEPTED, ""),
        "tools/list" => rpc_result(
            id,
            &json!({
                "tools": [{
                    "name": PERMISSION_TOOL,
                    "description": "Decides whether a tool call may run, parking it on a human approval when its policy is `ask`.",
                    "inputSchema": {
                        "type": "object",
                        "properties": {
                            "tool_name": { "type": "string" },
                            "input": { "type": "object" },
                            "tool_use_id": { "type": "string" },
                        },
                        "required": ["tool_name", "input"],
                    },
                }],
            }),
        ),
        "tools/call" => {
            let params = message.get("params").cloned().unwrap_or(Value::Null);
            let name = params.get("name").and_then(Value::as_str).unwrap_or("");
            if name != PERMISSION_TOOL {
                return rpc_error(id, -32601, &format!("unknown tool '{name}'"));
            }
            let arguments = params.get("arguments").cloned().unwrap_or(Value::Null);
            let tool_name = arguments
                .get("tool_name")
                .and_then(Value::as_str)
                .unwrap_or("")
                .to_owned();
            let input = arguments
                .get("input")
                .cloned()
                .unwrap_or_else(|| Value::Object(Default::default()));
            let behavior = decide_claude(policy, &tool_name, &input).await;
            rpc_result(
                id,
                &json!({
                    "content": [{ "type": "text", "text": serde_json::to_string(&behavior).expect("behavior serializes") }],
                    "isError": false,
                }),
            )
        }
        other => rpc_error(id, -32601, &format!("method '{other}' is not served")),
    }
}

/// Decides one Claude Code permission prompt (§9.4).
///
/// Claude Code names its own tools (`Bash`, `Edit`, `WebFetch`); the policy
/// engine decides the three built-in groups, so the name is mapped to its
/// group first. A tool outside the groups is not policy-controlled — the
/// runner only enables the groups the agent declared, and pre-approves the
/// harness's own tools — so it is allowed.
async fn decide_claude(
    policy: Option<Arc<crate::policy::PolicyState>>,
    tool_name: &str,
    input: &Value,
) -> Value {
    let allow = || json!({"behavior": "allow", "updatedInput": {}, "updatedPermissions": [], "interrupt": false});
    let deny =
        |message: String| json!({"behavior": "deny", "message": message, "interrupt": false});
    let Some(group) = claude_group(tool_name) else {
        return allow();
    };
    let Some(policy) = policy else {
        return allow();
    };
    let decision = policy.gate.decide_builtin(group, input);
    match decision.decision {
        ToolDecision::Allow => {
            if !audit(
                &policy,
                None,
                group,
                &decision.policy,
                ToolDecision::Allow,
                None,
            )
            .await
            {
                return deny(format!("{tool_name} could not be audited"));
            }
            allow()
        }
        ToolDecision::Deny => {
            audit(
                &policy,
                None,
                group,
                &decision.policy,
                ToolDecision::Deny,
                None,
            )
            .await;
            deny(format!(
                "{tool_name} is denied by policy ({})",
                decision.policy
            ))
        }
        ToolDecision::Ask => {
            match park(&policy, None, group, input, &decision.policy, None).await {
                Parked::Allow => allow(),
                Parked::Deny(note) | Parked::Expired(note) => {
                    deny(format!("{tool_name} was denied: {note}"))
                }
                Parked::Unavailable(reason) => deny(format!(
                    "{tool_name} could not be parked for approval: {reason}"
                )),
            }
        }
    }
}

/// The built-in group a Claude Code tool name belongs to (§6.3).
fn claude_group(tool_name: &str) -> Option<&'static str> {
    match tool_name {
        "Bash" | "BashOutput" | "KillShell" | "TaskOutput" | "TaskStop" => Some("bash"),
        "Read" | "Write" | "Edit" | "MultiEdit" | "Glob" | "Grep" | "NotebookEdit" => Some("files"),
        "WebFetch" | "WebSearch" => Some("web"),
        _ => None,
    }
}

/// One JSON-RPC result response.
fn rpc_result(id: Option<Value>, result: &Value) -> Response<Full<Bytes>> {
    json_response(
        StatusCode::OK,
        &json!({ "jsonrpc": "2.0", "id": id.unwrap_or(Value::Null), "result": result }),
    )
}

/// One JSON-RPC error response.
fn rpc_error(id: Option<Value>, code: i64, message: &str) -> Response<Full<Bytes>> {
    json_response(
        StatusCode::OK,
        &json!({
            "jsonrpc": "2.0",
            "id": id.unwrap_or(Value::Null),
            "error": { "code": code, "message": message },
        }),
    )
}

/// A JSON response body.
fn json_response(status: StatusCode, body: &Value) -> Response<Full<Bytes>> {
    let bytes = serde_json::to_vec(body).expect("response serializes");
    Response::builder()
        .status(status)
        .header(header::CONTENT_TYPE, "application/json")
        .body(Full::new(Bytes::from(bytes)))
        .expect("static response is valid")
}

/// A tiny plaintext response.
fn text(status: StatusCode, body: &str) -> Response<Full<Bytes>> {
    Response::builder()
        .status(status)
        .body(Full::new(Bytes::from(body.to_owned())))
        .expect("static response is valid")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn malformed_background_permission_identity_is_not_foreground() {
        for identity in [
            Value::Null,
            json!({}),
            json!([]),
            json!({"id":"child", "generation":""}),
            json!({"id":"child\tid", "generation":"generation"}),
            json!({"id":"child", "generation":" generation"}),
        ] {
            let request = serde_json::to_vec(&json!({
                "tool":"bash", "args":{}, "backgroundJob":identity,
            }))
            .unwrap();
            let response = permission(None, &request).await;
            assert_eq!(
                response.status(),
                StatusCode::BAD_REQUEST,
                "identity {identity:?}"
            );
        }
    }

    #[tokio::test]
    async fn request_cap_accepts_exact_limit_and_rejects_overflow() {
        assert_eq!(
            collect_bounded(Full::new(Bytes::from_static(b"1234")), 4).await,
            Some(Bytes::from_static(b"1234")),
        );
        assert!(
            collect_bounded(Full::new(Bytes::from_static(b"12345")), 4)
                .await
                .is_none()
        );
    }

    #[tokio::test]
    async fn request_cap_stops_polling_before_accumulating_overflow() {
        struct Chunks(usize);
        impl Body for Chunks {
            type Data = Bytes;
            type Error = Infallible;

            fn poll_frame(
                mut self: std::pin::Pin<&mut Self>,
                _: &mut std::task::Context<'_>,
            ) -> std::task::Poll<Option<Result<hyper::body::Frame<Bytes>, Self::Error>>>
            {
                let chunk = match self.0 {
                    0 => b"12".as_slice(),
                    1 => b"34".as_slice(),
                    2 => b"5".as_slice(),
                    _ => panic!("polled after exceeding the cap"),
                };
                self.0 += 1;
                std::task::Poll::Ready(Some(Ok(hyper::body::Frame::data(Bytes::from_static(
                    chunk,
                )))))
            }
        }
        assert!(collect_bounded(Chunks(0), 4).await.is_none());
    }

    #[test]
    fn claude_tool_names_map_onto_the_builtin_groups() {
        assert_eq!(claude_group("Bash"), Some("bash"));
        assert_eq!(claude_group("Edit"), Some("files"));
        assert_eq!(claude_group("WebSearch"), Some("web"));
        assert_eq!(claude_group("TodoWrite"), None);
        assert_eq!(claude_group("mcp__deskplane__desktop_open"), None);
    }

    #[test]
    fn the_permission_server_does_not_share_the_built_in_servers_name() {
        assert_eq!(MCP_SERVER_NAME, "daimyo_permission");
        assert_ne!(MCP_SERVER_NAME, daimyo_types::contract::BUILTIN_MCP_SERVER);
    }
}
