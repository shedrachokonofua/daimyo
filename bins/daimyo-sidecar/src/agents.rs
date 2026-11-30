//! Built-in Streamable-HTTP MCP server for the caller's declared agent
//! operations (`POST /agents/mcp`, §11a).
//!
//! All call admission, child-task creation, SSE event following, background
//! dispatch, and schema generation live in [`daimyo_workload::agents`]. This
//! module owns the HTTP JSON-RPC transport and disconnect-driven cancellation
//! ([`CallBody`]).

use std::collections::HashSet;
use std::pin::Pin;
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll};

use bytes::Bytes;
use daimyo_types::grants::GrantsFile;
use daimyo_types::workload::Workload;
use daimyo_workload::agents::{
    AgentBudget, CallIdentity, CallRequest, input_schema, invoke_call, parse_background_arg,
    tool_description, tool_short_name,
};
use daimyo_workload::api::ApiEndpoint;
use http::{Request, Response, StatusCode, header};
use http_body_util::BodyExt;
use hyper::body::{Body, Frame, Incoming};
use serde_json::{Value, json};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

use crate::proxy::ProxyBody;

/// The built-in agent-tools endpoint, dispatched before grant routes.
pub const MCP_PATH: &str = "/agents/mcp";

const SESSION_HEADER: &str = "mcp-session-id";

/// Process-local MCP identities and budgets, shared across all proxy listeners.
#[derive(Default)]
pub(crate) struct AgentState {
    sessions: Mutex<HashSet<(Workload, String)>>,
    budget: Arc<AgentBudget>,
}

fn client() -> &'static reqwest::Client {
    static CLIENT: std::sync::LazyLock<reqwest::Client> =
        std::sync::LazyLock::new(reqwest::Client::new);
    &CLIENT
}

fn reply(id: Value, result: Value) -> Value {
    json!({"jsonrpc":"2.0", "id":id, "result":result})
}

fn error(id: Value, code: i64, message: impl Into<String>) -> Value {
    json!({"jsonrpc":"2.0", "id":id, "error":{"code":code,"message":message.into()}})
}

fn response(value: Value) -> Response<ProxyBody> {
    Response::builder()
        .header(header::CONTENT_TYPE, "application/json")
        .body(ProxyBody::once(Bytes::from(value.to_string())))
        .expect("static response is valid")
}

/// Answers Streamable HTTP MCP requests using the minted call list.
pub(crate) async fn serve_mcp(
    grants: &GrantsFile,
    state: Arc<AgentState>,
    request: Request<Incoming>,
) -> Response<ProxyBody> {
    let session = request
        .headers()
        .get(SESSION_HEADER)
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let message = match request.into_body().collect().await {
        Ok(body) => match serde_json::from_slice::<Value>(&body.to_bytes()) {
            Ok(message) => message,
            Err(err) => return response(error(Value::Null, -32700, err.to_string())),
        },
        Err(err) => return response(error(Value::Null, -32700, err.to_string())),
    };
    if !message.is_object() {
        return response(error(Value::Null, -32600, "expected one JSON-RPC request"));
    }
    let Some(id) = message.get("id").filter(|id| !id.is_null()).cloned() else {
        return Response::builder()
            .status(StatusCode::ACCEPTED)
            .body(ProxyBody::empty())
            .expect("static response is valid");
    };
    let params = &message["params"];
    match message["method"].as_str() {
        Some("initialize") => {
            let session = daimyo_types::ids::SessionId::generate().to_string();
            state
                .sessions
                .lock()
                .expect("MCP session registry poisoned")
                .insert((grants.workload.clone(), session.clone()));
            let mut initialized = response(reply(
                id,
                json!({
                    "protocolVersion": params["protocolVersion"].as_str().unwrap_or("2025-06-18"),
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "agents", "version": env!("CARGO_PKG_VERSION")}
                }),
            ));
            initialized.headers_mut().insert(
                SESSION_HEADER,
                session.parse().expect("generated session id is a header"),
            );
            initialized
        }
        Some("ping") => response(reply(id, json!({}))),
        Some("tools/list") => response(reply(
            id,
            json!({
                "tools": grants.calls.iter().map(|call| json!({
                    "name": tool_short_name(call),
                    "description": tool_description(grants, call),
                    "inputSchema": input_schema(grants, call),
                })).collect::<Vec<_>>()
            }),
        )),
        Some("tools/call") => {
            let Some(session) = session else {
                return crate::proxy::problem(
                    StatusCode::BAD_REQUEST,
                    "Mcp-Session-Id is required; initialize first",
                );
            };
            if !state
                .sessions
                .lock()
                .expect("MCP session registry poisoned")
                .contains(&(grants.workload.clone(), session.clone()))
            {
                return crate::proxy::problem(
                    StatusCode::NOT_FOUND,
                    "unknown MCP session; initialize again",
                );
            }
            let Some(call) = grants
                .calls
                .iter()
                .find(|call| Some(tool_short_name(call).as_str()) == params["name"].as_str())
            else {
                return response(error(id, -32601, "unknown agent tool"));
            };
            let mut arguments = params
                .get("arguments")
                .cloned()
                .unwrap_or_else(|| json!({}));
            if !arguments.is_object() {
                return response(error(id, -32602, "arguments must be an object"));
            }
            let background = match parse_background_arg(grants, call, &mut arguments) {
                Ok(bg) => bg,
                Err(message) => {
                    return response(reply(
                        id,
                        json!({"content":[{"type":"text","text":message}],"isError":true}),
                    ));
                }
            };
            let cancel = CancellationToken::new();
            let (send, receive) = oneshot::channel();
            let workload = grants.workload.clone();
            let call = call.clone();
            let disconnected = cancel.clone();
            let limits = grants.agent_call_limits;
            tokio::spawn(async move {
                let request_id_for_key = id.to_string();
                let request_id_for_tool = id.as_str().map_or_else(|| id.to_string(), str::to_owned);
                let outcome = invoke_call(
                    &state.budget,
                    client(),
                    || Ok(ApiEndpoint::Loopback),
                    CallRequest {
                        workload: &workload,
                        call: &call,
                        limits,
                        arguments,
                        background,
                        identity: CallIdentity {
                            scope: &session,
                            request_id: &request_id_for_key,
                            parent_tool_call: Some(format!("mcp:{session}:{request_id_for_tool}")),
                            cancel_message: "agent tool client disconnected",
                        },
                        fallback_parent: None,
                        cancel: disconnected,
                    },
                )
                .await;
                let result = reply(
                    id,
                    match outcome {
                        Ok(outcome) => outcome.into_mcp_result(),
                        Err(message) => {
                            json!({"content":[{"type":"text","text":message}],"isError":true})
                        }
                    },
                );
                let _ = send.send(Bytes::from(result.to_string()));
            });
            // Send headers now, letting Hyper observe disconnects while the
            // child runs. Dropping this pending body cancels the child.
            Response::builder()
                .header(header::CONTENT_TYPE, "application/json")
                .body(ProxyBody::agents(CallBody {
                    receive,
                    cancel,
                    done: false,
                }))
                .expect("static response is valid")
        }
        Some(_) => response(error(id, -32601, "unknown method")),
        None => response(error(id, -32600, "missing method")),
    }
}

/// Formats one child task outcome as an MCP `tools/call` result JSON object.
#[cfg(test)]
pub(crate) fn child_result(
    call: &daimyo_types::grants::GrantedCall,
    child: &str,
    state: &str,
    result: Result<String, String>,
) -> Value {
    daimyo_workload::agents::child_outcome(call, child, state, result).into_mcp_result()
}

/// A pending JSON reply whose lifetime owns the child's cancellation signal.
pub(crate) struct CallBody {
    receive: oneshot::Receiver<Bytes>,
    cancel: CancellationToken,
    done: bool,
}

impl Drop for CallBody {
    fn drop(&mut self) {
        self.cancel.cancel();
    }
}

impl Body for CallBody {
    type Data = Bytes;
    type Error = Box<dyn std::error::Error + Send + Sync>;

    fn poll_frame(
        mut self: Pin<&mut Self>,
        cx: &mut Context<'_>,
    ) -> Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
        if self.done {
            return Poll::Ready(None);
        }
        match Pin::new(&mut self.receive).poll(cx) {
            Poll::Pending => Poll::Pending,
            Poll::Ready(result) => {
                self.done = true;
                Poll::Ready(Some(result.map(Frame::data).map_err(Into::into)))
            }
        }
    }
}
