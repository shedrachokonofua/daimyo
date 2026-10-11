//! The MCP grant's tool allowlist and tool permission policies, enforced on
//! `tools/list` and `tools/call` (§9.1, §9.4), and the grant's forwarding.
//!
//! A grant that sets `tools` only forwards JSON-RPC traffic the allowlist
//! permits:
//!
//! - `tools/call` for a name outside the allowlist is answered locally with
//!   JSON-RPC error -32001, naming the tool, without contacting upstream.
//! - `tools/list` responses — JSON or SSE-framed — are filtered to the
//!   allowed tools, so the agent never learns the rest exist.
//!
//! A tool the allowlist forwards still passes the task's policy engine
//! (§9.4): `deny` hides the tool from `tools/list` and refuses its call,
//! `ask` parks the call on an approval until a person resolves it, and
//! every decision is audited. The allowlist stays the hard boundary: an
//! unlisted tool never reaches a policy.
//! Everything else passes through untouched. With no allowlist, SSE and JSON
//! responses stream unbuffered. Every response keeps the upstream's
//! end-to-end headers, `Mcp-Session-Id` included ([`relay_headers`]).
//!
//! Every MCP request body is read whole (bounded), and the sidecar never
//! relays an upstream redirect: same-origin redirects are followed here, and
//! any other answers 502, so a `Location` naming the upstream never reaches
//! the agent ([`send_following`]).

use bytes::{BufMut, Bytes, BytesMut};
use http::{Request, Response, StatusCode, header};
use http_body_util::{BodyExt, Full};
use hyper::body::{Body, Frame, Incoming, SizeHint};
use serde_json::Value;

use crate::journal::{BatchVerdict, ToolAnnotationStore};
use crate::proxy::ProxyBody;

/// JSON-RPC error code for a tool outside the grant's allowlist (§9.1).
pub const TOOL_DENIED: i64 = -32001;

/// JSON-RPC error code for a tool a policy refused or whose approval was
/// denied (§9.4).
pub const TOOL_POLICY_DENIED: i64 = -32002;

/// JSON-RPC error code for an `ask` whose approval could not be reached
/// (§9.4): the call fails closed rather than forwarding.
pub const TOOL_POLICY_UNAVAILABLE: i64 = -32003;

/// The JSON-RPC method whose responses carry the tool list.
const METHOD_TOOLS_CALL: &str = "tools/call";

/// How large a request or JSON response body may be to inspect (§9.1 tools
/// lists are small; anything bigger is refused rather than truncated).
const BODY_LIMIT: usize = 4 * 1024 * 1024;

/// The most same-origin redirects one MCP request follows before a 502.
const MAX_REDIRECTS: usize = 5;

/// What the allowlist decided about one request body.
#[derive(Debug)]
pub enum Verdict {
    /// Forward the original bytes.
    Passthrough,
    /// The body names a forbidden tool; answer with these error responses,
    /// already serialized, without contacting upstream.
    Denied(Bytes),
    /// Not JSON at all; the upstream answers protocol errors itself.
    NotJson,
}

/// What the sidecar decided about one fully-read MCP request body (§9.1,
/// §9.4): forward the original bytes, or answer locally with these errors.
pub enum RequestDecision {
    /// Forward the request upstream.
    Forward,
    /// Answer locally with these serialized JSON-RPC errors; the request
    /// never reaches the upstream.
    Refuse(Bytes),
    /// Not JSON at all; the upstream answers protocol errors itself.
    NotJson,
}

/// Whether `name` is in the allowlist.
fn allowed(tools: &[String], name: &str) -> bool {
    tools.iter().any(|allowed| allowed == name)
}

/// Applies the allowlist to one fully-read request body (§9.1).
///
/// Batches are decided entry by entry: one forbidden `tools/call` denies the
/// whole request, and the response carries one error object per denied
/// entry, so no forbidden call is ever forwarded alongside permitted ones.
pub fn check_request(tools: &[String], body: &[u8]) -> Verdict {
    let Ok(message) = serde_json::from_slice::<Value>(body) else {
        return Verdict::NotJson;
    };
    let entries: Vec<Value> = match &message {
        Value::Array(batch) => batch.clone(),
        object @ Value::Object(_) => vec![object.clone()],
        _ => return Verdict::NotJson,
    };
    let denied: Vec<(Value, String)> = entries
        .iter()
        .filter_map(|entry| {
            let method = entry.get("method").and_then(Value::as_str);
            if method != Some(METHOD_TOOLS_CALL) {
                return None;
            }
            let name = entry
                .get("params")
                .and_then(|params| params.get("name"))
                .and_then(Value::as_str)?;
            if allowed(tools, name) {
                return None;
            }
            let id = entry.get("id").cloned().unwrap_or(Value::Null);
            Some((id, name.to_owned()))
        })
        .collect();
    if denied.is_empty() {
        return Verdict::Passthrough;
    }
    let errors: Vec<Value> = denied
        .iter()
        .map(|(id, tool)| error_object(id.clone(), tool))
        .collect();
    // A batch answers with an array even for a single denial, so clients
    // can always correlate the response shape with the request shape.
    let body = match &message {
        Value::Array(_) => Value::Array(errors),
        _ => errors.into_iter().next().expect("one error"),
    };
    Verdict::Denied(Bytes::from(
        serde_json::to_vec(&body).expect("error responses serialize"),
    ))
}

/// How long the sidecar keeps polling an approval past its own timeout
/// before giving up: the server expires the approval at `expires_at`, so a
/// poll after it reads back `expired` rather than a still-`open` row (§9.4).
const PARK_GRACE: std::time::Duration = std::time::Duration::from_secs(15);

/// What parking one `ask` call produced (§9.4).
pub(crate) enum Parked {
    /// The call may proceed.
    Allow,
    /// A person denied the call; the note goes to the agent.
    Deny(String),
    /// The approval expired; MCP answers with a tool result, not an RPC error.
    Expired(String),
    /// The approval could not be parked or polled: the call fails closed.
    Unavailable(String),
}

/// Decides one fully-read MCP request body against the grant's allowlist and
/// the task's policy engine (§9.1, §9.4).
///
/// Without a policy engine this is [`check_request`]: the allowlist alone.
/// With one, every `tools/call` the allowlist forwards is decided: `allow`
/// is audited and forwarded, `deny` is audited and refused locally, and
/// `ask` is parked on an approval until a person resolves it — the call
/// proceeds on an allow and is refused with the approver's note on a deny.
/// An allow whose audit record could not be written is refused too: no
/// decision escapes the audit (§9.4). A batch with one refused call is
/// refused whole, so no allowed call is forwarded alongside a denied one.
pub async fn decide_request(
    tools: Option<&[String]>,
    policy: Option<&std::sync::Arc<crate::policy::PolicyState>>,
    server: &str,
    body: &[u8],
) -> RequestDecision {
    use daimyo_types::tool_policy::ToolDecision;
    let Some(policy) = policy else {
        // No policy block: the allowlist is the only boundary (§9.1).
        return match tools {
            Some(tools) => match check_request(tools, body) {
                Verdict::Denied(errors) => RequestDecision::Refuse(errors),
                _ => RequestDecision::Forward,
            },
            None => RequestDecision::Forward,
        };
    };
    let Ok(message) = serde_json::from_slice::<Value>(body) else {
        return RequestDecision::Forward;
    };
    let batch = matches!(&message, Value::Array(_));
    let entries: Vec<Value> = match &message {
        Value::Array(batch) => batch.clone(),
        object @ Value::Object(_) => vec![object.clone()],
        _ => return RequestDecision::Forward,
    };
    let mut errors: Vec<Value> = Vec::new();
    for entry in &entries {
        if entry.get("method").and_then(Value::as_str) != Some(METHOD_TOOLS_CALL) {
            continue;
        }
        let Some(name) = entry
            .get("params")
            .and_then(|params| params.get("name"))
            .and_then(Value::as_str)
        else {
            continue;
        };
        let id = entry.get("id").cloned().unwrap_or(Value::Null);
        if let Some(tools) = tools
            && !allowed(tools, name)
        {
            // The allowlist is the hard boundary: an unlisted tool never
            // reaches a policy (§9.1).
            audit(policy, Some(server), name, "allowlist", ToolDecision::Deny).await;
            errors.push(error_object(id, name));
            continue;
        }
        let args = entry
            .get("params")
            .and_then(|params| params.get("arguments"))
            .cloned()
            .unwrap_or_else(|| Value::Object(Default::default()));
        let decision = policy.gate.decide_mcp(server, name, &args);
        match decision.decision {
            ToolDecision::Deny => {
                audit(
                    policy,
                    Some(server),
                    name,
                    &decision.policy,
                    ToolDecision::Deny,
                )
                .await;
                errors.push(policy_error(id, name, &decision.policy, None));
            }
            ToolDecision::Allow => {
                if !audit(
                    policy,
                    Some(server),
                    name,
                    &decision.policy,
                    ToolDecision::Allow,
                )
                .await
                {
                    errors.push(policy_unavailable(
                        id,
                        name,
                        "the decision could not be audited",
                    ));
                }
            }
            ToolDecision::Ask => match park(policy, Some(server), name, &args, &decision.policy)
                .await
            {
                Parked::Allow => {}
                Parked::Deny(note) => {
                    errors.push(policy_error(id, name, &decision.policy, Some(&note)))
                }
                Parked::Expired(reason) => errors.push(serde_json::json!({
                    "jsonrpc": "2.0",
                    "id": id,
                    "result": {
                        "isError": true,
                        "content": [{ "type": "text", "text": reason }],
                    },
                })),
                Parked::Unavailable(reason) => errors.push(policy_unavailable(id, name, &reason)),
            },
        }
    }
    if errors.is_empty() {
        return RequestDecision::Forward;
    }
    // A batch answers with an array even for a single refusal, so clients
    // can always correlate the response shape with the request shape.
    let body = if batch {
        Value::Array(errors)
    } else {
        errors.into_iter().next().expect("one error")
    };
    RequestDecision::Refuse(Bytes::from(
        serde_json::to_vec(&body).expect("error responses serialize"),
    ))
}

/// Parks one `ask` call on an approval and waits for its resolution (§9.4).
pub(crate) async fn park(
    policy: &std::sync::Arc<crate::policy::PolicyState>,
    server: Option<&str>,
    tool: &str,
    args: &Value,
    label: &str,
) -> Parked {
    let Some(api) = &policy.api else {
        return Parked::Unavailable("the task has no Daimyo API grant".to_owned());
    };
    let timeout = policy.gate.approval_timeout();
    let deadline = std::time::Instant::now() + timeout + PARK_GRACE;
    let approval = match api
        .park(server, tool, args, label, timeout.as_secs() as u32)
        .await
    {
        // A prior `allow_session` resolution covers the call.
        Ok(None) => {
            return if audit(
                policy,
                server,
                tool,
                "session-allow",
                daimyo_types::tool_policy::ToolDecision::Allow,
            )
            .await
            {
                Parked::Allow
            } else {
                Parked::Unavailable("the decision could not be audited".to_owned())
            };
        }
        Ok(Some(id)) => id,
        Err(err) => return Parked::Unavailable(err.to_string()),
    };
    tracing::info!(server = server.unwrap_or("<builtin>"), tool, approval = %approval, "parked a tool call on an approval");
    let poll = match api.poll(&approval, deadline).await {
        Ok(poll) => poll,
        Err(err) => return Parked::Unavailable(err.to_string()),
    };
    let allows = poll.allows();
    let expired = poll.state == "expired" || poll.is_open();
    let source = if expired {
        "expired"
    } else if allows {
        poll.decision
            .as_deref()
            .expect("an allowed approval has a decision")
    } else if poll.state == "canceled" {
        "canceled"
    } else {
        "deny"
    };
    let label = format!("approval:{approval}={source}");
    let decision = if allows {
        daimyo_types::tool_policy::ToolDecision::Allow
    } else {
        daimyo_types::tool_policy::ToolDecision::Deny
    };
    let audited = audit(policy, server, tool, &label, decision).await;
    if allows {
        return if audited {
            Parked::Allow
        } else {
            Parked::Unavailable("the decision could not be audited".to_owned())
        };
    }
    if expired {
        return Parked::Expired(
            "approval expired: no decision before the approval timeout".to_owned(),
        );
    }
    Parked::Deny(poll.note.unwrap_or_else(|| {
        if poll.state == "canceled" {
            "the approval was canceled"
        } else {
            "a person denied the call"
        }
        .to_owned()
    }))
}

/// Audits one rule decision (§9.4), returning whether the record landed: an
/// `allow` whose audit failed is refused, so no decision escapes the audit.
pub(crate) async fn audit(
    policy: &std::sync::Arc<crate::policy::PolicyState>,
    server: Option<&str>,
    tool: &str,
    label: &str,
    decision: daimyo_types::tool_policy::ToolDecision,
) -> bool {
    let Some(api) = &policy.api else {
        // No API grant (the conformance kit's in-memory grants): nothing to
        // audit through, and no policy block either in practice.
        tracing::warn!(tool, "no Daimyo API grant to audit a tool decision through");
        return false;
    };
    if let Err(err) = api.audit(server, tool, label, decision).await {
        tracing::warn!(tool, decision = %decision, error = %err, "a tool decision could not be audited");
        return false;
    }
    true
}

/// One JSON-RPC error object for a `tools/call` a policy refused (§9.4). The
/// message carries the approver's note when the call was parked and denied,
/// so the agent sees why.
pub fn policy_error(id: Value, tool: &str, policy: &str, note: Option<&str>) -> Value {
    let message = match note {
        Some(note) if !note.is_empty() => format!("tool '{tool}' was denied: {note}"),
        _ => format!("tool '{tool}' is denied by policy ({policy})"),
    };
    serde_json::json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": TOOL_POLICY_DENIED,
            "message": message,
        }
    })
}

/// One JSON-RPC error object for an `ask` the sidecar could not park, or an
/// `allow` it could not audit (§9.4): the call fails closed.
pub fn policy_unavailable(id: Value, tool: &str, reason: &str) -> Value {
    serde_json::json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": TOOL_POLICY_UNAVAILABLE,
            "message": format!("tool '{tool}' was refused: {reason}"),
        }
    })
}

/// One JSON-RPC error object for a denied `tools/call`.
fn error_object(id: Value, tool: &str) -> Value {
    serde_json::json!({
        "jsonrpc": "2.0",
        "id": id,
        "error": {
            "code": TOOL_DENIED,
            "message": format!("tool '{tool}' is not in this grant's allowlist"),
        }
    })
}

/// The local response for a denied request (§9.1): JSON-RPC error -32001.
pub fn denied_response(errors: Bytes) -> Response<ProxyBody> {
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .body(ProxyBody::once(errors))
        .expect("static response is valid")
}

/// Refused request body: too large to inspect.
pub fn too_large() -> Response<ProxyBody> {
    Response::builder()
        .status(StatusCode::PAYLOAD_TOO_LARGE)
        .body(ProxyBody::once(Bytes::from_static(b"request too large")))
        .expect("static response is valid")
}

/// Reads a whole request body, or `None` when it exceeds [`BODY_LIMIT`].
pub async fn read_bounded(body: Incoming) -> Option<Bytes> {
    let bytes = body.collect().await.ok()?.to_bytes();
    (bytes.len() <= BODY_LIMIT).then_some(bytes)
}

/// Reads a whole upstream JSON response body.
pub async fn read_json_body(body: Incoming) -> Option<Bytes> {
    body.collect()
        .await
        .ok()
        .map(|collected| collected.to_bytes())
}

/// Which tools survive a `tools/list` filter (§9.1, §9.4): the grant's
/// allowlist minus the tools a policy denies.
#[derive(Clone)]
pub struct ToolFilter {
    /// The grant's allowlist; `None` forwards every tool.
    tools: Option<Vec<String>>,
    /// The task's policy state, when its grants file carries a policy block.
    policy: Option<std::sync::Arc<crate::policy::PolicyState>>,
    /// The grant name the tools belong to.
    server: String,
}

impl ToolFilter {
    /// Builds the filter of one MCP grant's route.
    pub fn new(
        tools: Option<Vec<String>>,
        policy: Option<std::sync::Arc<crate::policy::PolicyState>>,
        server: &str,
    ) -> Self {
        Self {
            tools,
            policy,
            server: server.to_owned(),
        }
    }

    /// Whether `name` survives the filter: the allowlist forwards it and no
    /// policy denies it (§9.4: a denied tool is hidden from tool lists).
    pub fn keeps(&self, name: &str) -> bool {
        if let Some(tools) = &self.tools
            && !allowed(tools, name)
        {
            return false;
        }
        !self
            .policy
            .as_ref()
            .is_some_and(|policy| policy.gate.hides_mcp(&self.server, name))
    }

    /// The grant's allowlist; `None` forwards every tool.
    pub fn tools(&self) -> Option<&[String]> {
        self.tools.as_deref()
    }
}

/// Filters `result.tools` arrays out of one JSON-RPC message (or batch) down
/// to an allowlist (§9.1).
///
/// `None` means nothing changed; the caller forwards the original bytes.
pub fn filter_json_response(tools: &[String], body: &[u8]) -> Option<Bytes> {
    filter_with(&ToolFilter::new(Some(tools.to_vec()), None, ""), body)
}

/// [`filter_json_response`] over a [`ToolFilter`]: the allowlist and the
/// policy engine's denials (§9.1, §9.4), and the image rule (R3-01).
pub fn filter_with(filter: &ToolFilter, body: &[u8]) -> Option<Bytes> {
    let Ok(message) = serde_json::from_slice::<Value>(body) else {
        return None;
    };
    let messages: Vec<Value> = match &message {
        Value::Array(batch) => batch.clone(),
        object @ Value::Object(_) => vec![object.clone()],
        _ => return None,
    };
    let mut changed = false;
    let rewritten: Vec<Value> = messages
        .into_iter()
        .map(|entry| match rewrite_entry(filter, &entry) {
            Some(rewritten) => {
                changed = true;
                rewritten
            }
            None => entry,
        })
        .collect();
    if !changed {
        return None;
    }
    let new_message = if rewritten.len() == 1 {
        rewritten.into_iter().next().expect("one message")
    } else {
        Value::Array(rewritten)
    };
    Some(Bytes::from(
        serde_json::to_vec(&new_message).expect("message serializes"),
    ))
}

/// Filters the `result.tools` array of one response entry, or `None`.
fn filter_tools_value(filter: &ToolFilter, entry: &Value) -> Option<Value> {
    let list = entry
        .get("result")
        .and_then(|result| result.get("tools"))
        .and_then(Value::as_array)?;
    let kept: Vec<Value> = list
        .iter()
        .filter(|tool| {
            tool.get("name")
                .and_then(Value::as_str)
                .is_some_and(|name| filter.keeps(name))
        })
        .cloned()
        .collect();
    if kept.len() == list.len() {
        return None;
    }
    let mut new_entry = entry.clone();
    let result = new_entry.get_mut("result").and_then(Value::as_object_mut)?;
    result.insert("tools".to_owned(), Value::Array(kept));
    Some(new_entry)
}

/// One response entry rewritten by the allowlist, the policy and the image
/// rule, or `None` when none of them applies.
fn rewrite_entry(filter: &ToolFilter, entry: &Value) -> Option<Value> {
    let tools = filter_tools_value(filter, entry);
    let normalized = image_result_without_structured_content(tools.as_ref().unwrap_or(entry));
    normalized.or(tools)
}

/// Drops `structuredContent` from a `tools/call` result that carries an image
/// block, or `None` when there is nothing to drop (R3-01).
///
/// Claude Code 2.1 maps a result's `structuredContent` to the tool result
/// before its `content` array, so a screenshot sent beside its metadata
/// reaches the model as that metadata alone and the image never arrives. The
/// text block a server sends beside the image carries the same metadata, so
/// only the structured copy goes.
fn image_result_without_structured_content(entry: &Value) -> Option<Value> {
    let result = entry.get("result")?.as_object()?;
    if !result.contains_key("structuredContent") {
        return None;
    }
    let carries_image = result
        .get("content")?
        .as_array()?
        .iter()
        .any(|block| block.get("type").and_then(Value::as_str) == Some("image"));
    if !carries_image {
        return None;
    }
    let mut new_entry = entry.clone();
    new_entry
        .get_mut("result")
        .and_then(Value::as_object_mut)?
        .remove("structuredContent");
    Some(new_entry)
}

/// Forwards one MCP request to `upstream_uri` (§9.1, §9.4).
///
/// The request body is read whole (bounded), so refused calls can be answered
/// locally and a 307/308 redirect can replay it. `tools`, when set, is the
/// grant's allowlist and `policy`, when set, is the task's policy engine:
/// together they decide every `tools/call` ([`decide_request`]) and filter
/// every `tools/list` response ([`ToolFilter`]). Every response also passes
/// the image rule of [`image_result_without_structured_content`] (R3-01).
/// JSON responses are read whole, and SSE responses stream through
/// [`FilteredSseBody`], one frame at a time. Either way the client gets the
/// upstream's headers, as [`relay_headers`] prepares them.
#[allow(clippy::too_many_arguments)]
pub async fn forward(
    route: &crate::config::ProxyRoute,
    target: &str,
    client: &crate::proxy::BufferedClient,
    upstream_uri: http::Uri,
    request: Request<Incoming>,
    tools: Option<Vec<String>>,
    policy: Option<std::sync::Arc<crate::policy::PolicyState>>,
    journal: Option<crate::journal::JournalHandle>,
    started: std::time::Instant,
) -> Response<ProxyBody> {
    let method = request.method().clone();
    let server = match &route.rule {
        crate::config::PathRule::Mcp { name } => name.clone(),
        _ => String::new(),
    };
    let (mut parts, body) = request.into_parts();
    let Some(bytes) = read_bounded(body).await else {
        crate::proxy::record(&method, target, StatusCode::PAYLOAD_TOO_LARGE, 0, started);
        return too_large();
    };
    // Where this route's `tools/list` answers are learned, before any filter sees them (§8.7).
    let learner = match journal.as_ref() {
        Some(journal) => Some(journal.lock().await.annotations()),
        None => None,
    };
    // The replay guard of a resumed pod (§8.7): the interrupted tool call is
    // answered here, before it reaches the server a second time.
    if let Some(journal) = journal.as_ref() {
        match replay_guard(journal, &server, &bytes).await {
            GuardDecision::Interrupt(answer) => {
                crate::proxy::record(
                    &method,
                    target,
                    StatusCode::OK,
                    answer.len() as u64,
                    started,
                );
                return denied_response(answer);
            }
            GuardDecision::Pass | GuardDecision::Forward => {}
        }
    }
    let filter = ToolFilter::new(tools, policy.clone(), &server);
    if let RequestDecision::Refuse(errors) =
        decide_request(filter.tools(), policy.as_ref(), &server, &bytes).await
    {
        // A refused call never reaches the upstream.
        crate::proxy::record(
            &method,
            target,
            StatusCode::OK,
            errors.len() as u64,
            started,
        );
        return denied_response(errors);
    }
    parts.headers.remove(header::AUTHORIZATION);
    parts.headers.remove(crate::proxy::X_API_KEY);
    parts.headers.remove(header::HOST);
    route.credential.apply(&mut parts.headers);
    // `Mcp-Session-Id` and `Accept` pass through with every other header.
    let response = match send_following(client, &parts, bytes, upstream_uri).await {
        Ok(response) => response,
        Err(refusal) => {
            crate::proxy::record(&method, target, StatusCode::BAD_GATEWAY, 0, started);
            return crate::proxy::problem(StatusCode::BAD_GATEWAY, refusal.message());
        }
    };
    let (mut parts, body) = response.into_parts();
    relay_headers(&mut parts.headers, true);
    let event_stream = parts
        .headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.starts_with("text/event-stream"));
    if event_stream {
        let body = FilteredSseBody::new(body, filter, learner);
        return Response::from_parts(parts, ProxyBody::filtered(body));
    }
    // hyper sets `Content-Length` from the whole body sent.
    let body = match read_json_body(body).await {
        Some(bytes) => {
            // Learned before the allowlist and policy filter the list (§8.7).
            if let Some(learner) = learner.as_ref() {
                learn_body(learner, &server, &bytes);
            }
            match filter_with(&filter, &bytes) {
                Some(filtered) => {
                    // Re-serialized, so no upstream coding applies any more.
                    parts.headers.remove(header::CONTENT_ENCODING);
                    ProxyBody::once(filtered)
                }
                None => ProxyBody::once(bytes),
            }
        }
        None => ProxyBody::empty(),
    };
    Response::from_parts(parts, body)
}

/// Hop-by-hop headers (RFC 9110 §7.6.1, RFC 2616 §13.5.1): they describe
/// the upstream connection, not the message, so they are never relayed.
const HOP_BY_HOP: [http::HeaderName; 9] = [
    header::CONNECTION,
    http::HeaderName::from_static("keep-alive"),
    http::HeaderName::from_static("proxy-connection"),
    header::PROXY_AUTHENTICATE,
    header::PROXY_AUTHORIZATION,
    header::TE,
    header::TRAILER,
    header::TRANSFER_ENCODING,
    header::UPGRADE,
];

/// Prepares the upstream response's headers for the client.
///
/// Every end-to-end header reaches the client — `Mcp-Session-Id` above all,
/// without which a Streamable-HTTP client cannot send anything after
/// `initialize`, and `Cache-Control` and `X-Accel-Buffering`, which keep an
/// SSE stream unbuffered downstream. Removed are the hop-by-hop headers,
/// including any the upstream's `Connection` names, and, when the sidecar
/// rewrites the body (`rewritten`), its `Content-Length`. The body is never
/// decoded, so `Content-Encoding` stays unless the caller re-serializes.
fn relay_headers(headers: &mut http::HeaderMap, rewritten: bool) {
    let nominated: Vec<http::HeaderName> = headers
        .get_all(header::CONNECTION)
        .iter()
        .filter_map(|value| value.to_str().ok())
        .flat_map(|value| value.split(','))
        .filter_map(|name| http::HeaderName::from_bytes(name.trim().as_bytes()).ok())
        .collect();
    for name in nominated.iter().chain(&HOP_BY_HOP) {
        headers.remove(name);
    }
    if rewritten {
        headers.remove(header::CONTENT_LENGTH);
    }
}

/// Why the sidecar answered an MCP request with its own 502.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Refusal {
    /// The upstream exchange failed.
    Unreachable,
    /// The upstream redirected off its origin, without a usable `Location`,
    /// with a status no client follows, or more than [`MAX_REDIRECTS`] times.
    Redirect,
}

impl Refusal {
    /// The 502 body; it never names the upstream.
    fn message(self) -> &'static str {
        match self {
            Refusal::Unreachable => "bad gateway",
            Refusal::Redirect => "upstream redirect refused",
        }
    }
}

/// Sends the prepared request to `uri`, following same-origin redirects.
///
/// The sidecar never relays an upstream redirect (§9.1): its `Location`
/// names the upstream, which would steer the agent past the allowlist. 307
/// and 308 replay the method and body; 303, and 301/302 after a POST,
/// continue as a body-less GET (HEAD stays HEAD), as HTTP clients do
/// (RFC 9110 §15.4). The credential stays attached because the origin does.
/// A cross-origin `Location`, a missing or unparseable one, any other 3xx
/// but 304, or a chain past [`MAX_REDIRECTS`] is refused.
async fn send_following(
    client: &crate::proxy::BufferedClient,
    parts: &http::request::Parts,
    mut body: Bytes,
    mut uri: http::Uri,
) -> Result<Response<Incoming>, Refusal> {
    let mut method = parts.method.clone();
    let mut headers = parts.headers.clone();
    for _ in 0..=MAX_REDIRECTS {
        let mut request = Request::new(Full::new(body.clone()));
        *request.method_mut() = method.clone();
        *request.uri_mut() = uri.clone();
        *request.version_mut() = parts.version;
        *request.headers_mut() = headers.clone();
        let response = client.request(request).await.map_err(|error| {
            tracing::debug!(error = %error, "upstream request failed");
            Refusal::Unreachable
        })?;
        let status = response.status();
        match status.as_u16() {
            301 | 302 | 303 | 307 | 308 => {}
            300 | 305 | 306 | 309..=399 => {
                tracing::debug!(status = status.as_u16(), "refusing an upstream redirect");
                return Err(Refusal::Redirect);
            }
            _ => return Ok(response),
        }
        let Some(next) = redirect_target(&uri, response.headers()) else {
            tracing::debug!(
                status = status.as_u16(),
                "refusing a cross-origin or unusable upstream redirect"
            );
            return Err(Refusal::Redirect);
        };
        let becomes_get = (status == StatusCode::SEE_OTHER && method != http::Method::HEAD)
            || (matches!(status.as_u16(), 301 | 302) && method == http::Method::POST);
        if becomes_get {
            method = http::Method::GET;
            body = Bytes::new();
            for name in [
                header::CONTENT_LENGTH,
                header::CONTENT_TYPE,
                header::CONTENT_ENCODING,
                header::TRANSFER_ENCODING,
            ] {
                headers.remove(name);
            }
        }
        uri = next;
    }
    tracing::debug!(
        max = MAX_REDIRECTS,
        "refusing an over-long upstream redirect chain"
    );
    Err(Refusal::Redirect)
}

/// The redirect's `Location` resolved against `current`, when it stays on
/// `current`'s origin (scheme, host and port).
fn redirect_target(current: &http::Uri, headers: &http::HeaderMap) -> Option<http::Uri> {
    let location = headers.get(header::LOCATION)?.to_str().ok()?;
    let base = url::Url::parse(&current.to_string()).ok()?;
    let mut next = base.join(location).ok()?;
    if next.origin() != base.origin() {
        return None;
    }
    next.set_fragment(None);
    next.as_str().parse().ok()
}

/// A streaming SSE body whose `data:` frames are filtered as they arrive.
///
/// Bytes are buffered only until one complete SSE frame (`\n\n`) is
/// available; frames are re-emitted (or passed through) one at a time. A
/// frame that is not JSON, or whose JSON holds no `result.tools`, passes
/// through verbatim, so keep-alives and notifications stream untouched.
pub struct FilteredSseBody {
    inner: Incoming,
    /// The allowlist and policy denials each frame's tool list is filtered
    /// through (§9.1, §9.4).
    filter: ToolFilter,
    /// Bytes not yet forming a complete frame.
    partial: BytesMut,
    /// Filtered frames ready to emit.
    queue: std::collections::VecDeque<Bytes>,
    /// The upstream finished; `partial` holds the tail to flush.
    done: bool,
    /// Where the tool annotations of each `tools/list` frame are learned.
    learner: Option<ToolAnnotationStore>,
}

impl FilteredSseBody {
    /// Wraps `inner`, filtering each frame's tool list through `filter`, and
    /// learning the tool annotations of each `tools/list` frame into `learner`.
    pub fn new(inner: Incoming, filter: ToolFilter, learner: Option<ToolAnnotationStore>) -> Self {
        Self {
            inner,
            filter,
            learner,
            partial: BytesMut::new(),
            queue: std::collections::VecDeque::new(),
            done: false,
        }
    }

    /// Feeds `chunk` through the frame parser, filling `queue`.
    fn feed(&mut self, chunk: &[u8]) {
        self.partial.put_slice(chunk);
        while let Some(end) = find_frame_end(&self.partial) {
            let frame: Bytes = self.partial.split_to(end).freeze();
            match self.filter_frame(&frame) {
                Some(filtered) => self.queue.push_back(filtered),
                None => self.queue.push_back(frame),
            }
        }
    }

    /// Filters one complete SSE frame, or `None` to pass it through. A frame
    /// that is a `tools/list` answer is learned first, so the filter below
    /// never hides what the replay guard must know (§8.7).
    fn filter_frame(&self, frame: &[u8]) -> Option<Bytes> {
        let data = sse_data(frame)?;
        if let Some(learner) = &self.learner
            && let Ok(message) = serde_json::from_slice::<Value>(&data)
        {
            learner.learn_message(&self.filter.server, &message);
        }
        let filtered = filter_with(&self.filter, &data)?;
        Some(sse_frame(&filtered))
    }
}

/// The length of the buffer up to and including the first complete SSE
/// frame's terminator (`\n\n` or `\r\n\r\n`), or `None`.
fn find_frame_end(buf: &[u8]) -> Option<usize> {
    let mut search_from = 0;
    while let Some(pos) = buf[search_from..].iter().position(|&b| b == b'\n') {
        let absolute = search_from + pos;
        // `\n\n`: the frame ends with the second newline.
        if buf.get(absolute + 1) == Some(&b'\n') {
            return Some(absolute + 2);
        }
        // `\r\n\r\n`: the frame ends with the final `\n`.
        if absolute >= 3 && &buf[absolute - 3..=absolute] == b"\r\n\r\n" {
            return Some(absolute + 1);
        }
        search_from = absolute + 1;
    }
    None
}

/// The JSON payload of one complete SSE frame, or `None`.
fn sse_data(frame: &[u8]) -> Option<Bytes> {
    let text = std::str::from_utf8(frame).ok()?;
    let data: Vec<&str> = text
        .lines()
        .filter_map(|line| line.strip_prefix("data:"))
        .map(|payload| payload.strip_prefix(' ').unwrap_or(payload))
        .collect();
    (!data.is_empty()).then(|| Bytes::from(data.join("\n").into_bytes()))
}

/// One SSE frame carrying `payload`.
fn sse_frame(payload: &[u8]) -> Bytes {
    let mut frame = BytesMut::with_capacity(payload.len() + 7);
    frame.put_slice(b"data: ");
    frame.put_slice(payload);
    frame.put_slice(b"\n\n");
    frame.freeze()
}

impl Body for FilteredSseBody {
    type Data = Bytes;
    type Error = Box<dyn std::error::Error + Send + Sync>;

    fn poll_frame(
        mut self: std::pin::Pin<&mut Self>,
        cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Option<Result<Frame<Self::Data>, Self::Error>>> {
        loop {
            if let Some(frame) = self.queue.pop_front() {
                return std::task::Poll::Ready(Some(Ok(Frame::data(frame))));
            }
            if self.done {
                if self.partial.is_empty() {
                    return std::task::Poll::Ready(None);
                }
                let tail = self.partial.split().freeze();
                return std::task::Poll::Ready(Some(Ok(Frame::data(tail))));
            }
            match std::pin::Pin::new(&mut self.inner).poll_frame(cx) {
                std::task::Poll::Ready(Some(Ok(frame))) => match frame.data_ref() {
                    Some(chunk) => self.feed(chunk),
                    // Trailers and other frame kinds end the data stream.
                    None => continue,
                },
                std::task::Poll::Ready(Some(Err(error))) => {
                    return std::task::Poll::Ready(Some(Err(error.into())));
                }
                std::task::Poll::Ready(None) => {
                    self.done = true;
                }
                std::task::Poll::Pending => return std::task::Poll::Pending,
            }
        }
    }

    /// Unknown: filtering changes the length, so the upstream's no longer
    /// holds and must not become the response's `Content-Length`.
    fn size_hint(&self) -> SizeHint {
        SizeHint::default()
    }
}

/// The full body for a filtered JSON response.
pub type JsonBody = Full<Bytes>;

#[cfg(test)]
mod tests {
    use super::*;

    fn tools() -> Vec<String> {
        vec!["browser_open".to_owned(), "browser_scrape".to_owned()]
    }

    #[test]
    fn allowed_call_passes_through() {
        let body = br#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{"name":"browser_open","arguments":{}}}"#;
        assert!(matches!(
            check_request(&tools(), body),
            Verdict::Passthrough
        ));
    }

    #[test]
    fn denied_call_is_refused_with_the_tool_named() {
        let body =
            br#"{"jsonrpc":"2.0","id":7,"method":"tools/call","params":{"name":"desktop_delete"}}"#;
        match check_request(&tools(), body) {
            Verdict::Denied(errors) => {
                let parsed: Value = serde_json::from_slice(&errors).unwrap();
                assert_eq!(parsed["id"], Value::from(7));
                assert_eq!(parsed["error"]["code"], Value::from(TOOL_DENIED));
                assert!(
                    parsed["error"]["message"]
                        .as_str()
                        .unwrap()
                        .contains("desktop_delete")
                );
            }
            other => panic!("expected denial, got {other:?}"),
        }
    }

    #[test]
    fn malformed_call_name_passes_through() {
        let body = br#"{"jsonrpc":"2.0","id":1,"method":"tools/call","params":{}}"#;
        assert!(matches!(
            check_request(&tools(), body),
            Verdict::Passthrough
        ));
    }

    #[test]
    fn non_json_request_is_forwarded() {
        assert!(matches!(
            check_request(&tools(), b"not json"),
            Verdict::NotJson
        ));
    }

    #[test]
    fn tools_list_response_is_filtered() {
        let body = br#"{"jsonrpc":"2.0","id":1,"result":{"tools":[{"name":"browser_open"},{"name":"desktop_delete"},{"name":"browser_scrape"}]}}"#;
        let filtered = filter_json_response(&tools(), body).expect("rewritten");
        let parsed: Value = serde_json::from_slice(&filtered).unwrap();
        let names: Vec<&str> = parsed["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, vec!["browser_open", "browser_scrape"]);
    }

    #[test]
    fn unchanged_list_response_is_not_rewritten() {
        let body = br#"{"jsonrpc":"2.0","id":1,"result":{"tools":[{"name":"browser_open"}]}}"#;
        assert!(filter_json_response(&tools(), body).is_none());
    }

    #[test]
    fn other_results_are_not_touched() {
        let body = br#"{"jsonrpc":"2.0","id":1,"result":{"content":[]}}"#;
        assert!(filter_json_response(&tools(), body).is_none());
    }

    #[test]
    fn an_image_result_loses_its_structured_content() {
        let body = br#"{"jsonrpc":"2.0","id":2,"result":{"content":[{"type":"image","data":"/9j/4A==","mimeType":"image/jpeg"},{"type":"text","text":"Screenshot of session s1: 1280x657"}],"structuredContent":{"width":1280,"height":657},"isError":false}}"#;
        let filtered = filter_json_response(&tools(), body).expect("rewritten");
        let parsed: Value = serde_json::from_slice(&filtered).unwrap();
        assert!(parsed["result"].get("structuredContent").is_none());
        assert_eq!(parsed["result"]["content"][0]["type"], "image");
        assert_eq!(parsed["result"]["content"][0]["data"], "/9j/4A==");
        assert_eq!(
            parsed["result"]["content"][1]["text"],
            "Screenshot of session s1: 1280x657"
        );
        assert_eq!(parsed["result"]["isError"], false);
    }

    #[test]
    fn a_text_result_keeps_its_structured_content() {
        let body = br#"{"jsonrpc":"2.0","id":3,"result":{"content":[{"type":"text","text":"ok"}],"structuredContent":{"n":1}}}"#;
        assert!(filter_json_response(&tools(), body).is_none());
    }

    #[test]
    fn sse_data_extracts_multi_line_payloads() {
        let frame = b"data: {\"a\":\ndata: 1}\n\n";
        assert_eq!(sse_data(frame).unwrap(), Bytes::from_static(b"{\"a\":\n1}"));
    }

    #[test]
    fn sse_frame_helpers_round_trip() {
        let list_frame = sse_frame(
            br#"{"jsonrpc":"2.0","id":1,"result":{"tools":[{"name":"browser_open"},{"name":"desktop_delete"}]}}"#.as_ref(),
        );
        let payload = sse_data(&list_frame).expect("data frame");
        let filtered = filter_json_response(&tools(), &payload).expect("filtered");
        let names_frame = sse_frame(&filtered);
        let reparsed: Value = serde_json::from_slice(&sse_data(&names_frame).unwrap()).unwrap();
        let names: Vec<&str> = reparsed["result"]["tools"]
            .as_array()
            .unwrap()
            .iter()
            .map(|tool| tool["name"].as_str().unwrap())
            .collect();
        assert_eq!(names, vec!["browser_open"]);
    }

    #[test]
    fn frame_finder_locates_terminators() {
        assert_eq!(find_frame_end(b"data: 1\n\nnext"), Some(9));
        assert_eq!(find_frame_end(b"data: 1\r\n\r\nrest"), Some(11));
        assert_eq!(find_frame_end(b"data: 1\nx"), None);
    }

    fn upstream_headers() -> http::HeaderMap {
        let mut headers = http::HeaderMap::new();
        for (name, value) in [
            ("content-type", "text/event-stream"),
            ("mcp-session-id", "abc"),
            ("cache-control", "no-cache"),
            ("x-accel-buffering", "no"),
            ("content-length", "120"),
            ("content-encoding", "gzip"),
            ("transfer-encoding", "chunked"),
            ("connection", "keep-alive, x-upstream-hop"),
            ("keep-alive", "timeout=5"),
            ("x-upstream-hop", "1"),
            ("upgrade", "h2c"),
        ] {
            headers.insert(http::HeaderName::from_static(name), value.parse().unwrap());
        }
        headers
    }

    #[test]
    fn relayed_headers_keep_end_to_end_and_drop_hop_by_hop() {
        for rewritten in [false, true] {
            let mut headers = upstream_headers();
            relay_headers(&mut headers, rewritten);
            for kept in [
                "content-type",
                "mcp-session-id",
                "cache-control",
                "x-accel-buffering",
                "content-encoding",
            ] {
                assert!(
                    headers.contains_key(kept),
                    "{kept} (rewritten: {rewritten})"
                );
            }
            for dropped in [
                "transfer-encoding",
                "connection",
                "keep-alive",
                "x-upstream-hop",
                "upgrade",
            ] {
                assert!(
                    !headers.contains_key(dropped),
                    "{dropped} (rewritten: {rewritten})"
                );
            }
            assert_eq!(
                headers.contains_key(header::CONTENT_LENGTH),
                !rewritten,
                "Content-Length survives only an untouched body"
            );
        }
    }

    fn location(value: &str) -> http::HeaderMap {
        let mut headers = http::HeaderMap::new();
        headers.insert(header::LOCATION, value.parse().unwrap());
        headers
    }

    #[test]
    fn same_origin_redirects_resolve() {
        let current: http::Uri = "http://deskplane-mcp.deskplane.svc:8100/mcp"
            .parse()
            .unwrap();
        assert_eq!(
            redirect_target(&current, &location("/mcp/")).unwrap(),
            "http://deskplane-mcp.deskplane.svc:8100/mcp/"
        );
        assert_eq!(
            redirect_target(
                &current,
                &location("http://deskplane-mcp.deskplane.svc:8100/mcp?a=1#f")
            )
            .unwrap(),
            "http://deskplane-mcp.deskplane.svc:8100/mcp?a=1"
        );
        let default_port: http::Uri = "http://mcp.internal/mcp".parse().unwrap();
        assert_eq!(
            redirect_target(&default_port, &location("http://mcp.internal:80/v2")).unwrap(),
            "http://mcp.internal/v2"
        );
    }

    #[test]
    fn cross_origin_and_unusable_redirects_are_refused() {
        let current: http::Uri = "http://mcp.internal:8100/mcp".parse().unwrap();
        for refused in [
            "http://evil.example/mcp",
            "http://mcp.internal:8101/mcp",
            "https://mcp.internal:8100/mcp",
            "//evil.example/mcp",
            "http://[::1",
        ] {
            assert_eq!(
                redirect_target(&current, &location(refused)),
                None,
                "{refused}"
            );
        }
        assert_eq!(redirect_target(&current, &http::HeaderMap::new()), None);
    }
}

/// What the replay guard decided about one request (§8.7).
#[derive(Debug)]
pub enum GuardDecision {
    /// No interrupted call matches: forward the request.
    Pass,
    /// Every interrupted call the request carries is known to be safe: forward
    /// it, once.
    Forward,
    /// An interrupted call is not known to be safe: answer this JSON-RPC
    /// result instead of forwarding.
    Interrupt(Bytes),
}

/// The replay guard's verdict on one request (§8.7).
///
/// A request that is not JSON, or carries no `tools/call`, passes through. Each
/// `tools/call` that matches an interrupted call the guard still holds claims
/// it once: forwarded when the tool's `tools/list` annotations say
/// `readOnlyHint` or `idempotentHint`, otherwise answered `tool_interrupted`.
/// A batch takes one verdict: when any call it claims is unsafe, nothing in it
/// runs — the unsafe calls are answered `tool_interrupted` and its other calls
/// with a JSON-RPC error, so the agent resends them one by one.
pub async fn replay_guard(
    journal: &crate::journal::JournalHandle,
    server: &str,
    body: &[u8],
) -> GuardDecision {
    let Ok(entry) = serde_json::from_slice::<Value>(body) else {
        return GuardDecision::Pass;
    };
    if let Value::Array(items) = &entry {
        return batch_guard(journal, server, items).await;
    }
    let Some((name, args)) = tool_call(&entry) else {
        return GuardDecision::Pass;
    };
    match crate::journal::claim_batch(journal, server, &[(0, name, args)]).await {
        BatchVerdict::Pass => GuardDecision::Pass,
        BatchVerdict::Forward => GuardDecision::Forward,
        BatchVerdict::Interrupt(interrupted) => {
            let Some((_, result)) = interrupted.into_iter().next() else {
                return GuardDecision::Pass;
            };
            GuardDecision::Interrupt(answer(&entry, result))
        }
    }
}

/// The guard's verdict on a JSON-RPC batch (§8.7).
async fn batch_guard(
    journal: &crate::journal::JournalHandle,
    server: &str,
    items: &[Value],
) -> GuardDecision {
    let calls: Vec<(usize, String, Value)> = items
        .iter()
        .enumerate()
        .filter_map(|(position, item)| tool_call(item).map(|(name, args)| (position, name, args)))
        .collect();
    match crate::journal::claim_batch(journal, server, &calls).await {
        BatchVerdict::Pass => GuardDecision::Pass,
        BatchVerdict::Forward => GuardDecision::Forward,
        BatchVerdict::Interrupt(interrupted) => {
            let answers: Vec<Value> = items
                .iter()
                .enumerate()
                .filter_map(|(position, item)| {
                    let id = item.get("id")?.clone();
                    Some(match interrupted.iter().find(|(claimed, _)| *claimed == position) {
                        Some((_, result)) => {
                            serde_json::json!({"jsonrpc": "2.0", "id": id, "result": result.clone()})
                        }
                        None => serde_json::json!({
                            "jsonrpc": "2.0",
                            "id": id,
                            "error": {
                                "code": -32600,
                                "message": "not run: the batch carried a tool call the resumed task must not repeat; send the calls one by one",
                            },
                        }),
                    })
                })
                .collect();
            GuardDecision::Interrupt(Bytes::from(
                serde_json::to_vec(&answers).expect("the answers serialize"),
            ))
        }
    }
}

/// The name and arguments of a `tools/call` request, when the entry is one.
fn tool_call(entry: &Value) -> Option<(String, Value)> {
    if entry.get("method").and_then(Value::as_str) != Some(METHOD_TOOLS_CALL) {
        return None;
    }
    let params = entry.get("params")?;
    let name = params.get("name")?.as_str()?;
    let args = params
        .get("arguments")
        .cloned()
        .unwrap_or_else(|| serde_json::json!({}));
    Some((name.to_owned(), args))
}

/// The JSON-RPC answer carrying `result` to the request `entry`.
fn answer(entry: &Value, result: Value) -> Bytes {
    let id = entry.get("id").cloned().unwrap_or(Value::Null);
    let answer = serde_json::json!({"jsonrpc": "2.0", "id": id, "result": result});
    Bytes::from(serde_json::to_vec(&answer).expect("the answer serializes"))
}

/// Records the annotations of one `tools/list` answer, as one JSON message or
/// as SSE frames (§8.7). A body that is not a tools list is ignored, so every
/// response may be offered here.
pub fn learn_body(store: &crate::journal::ToolAnnotationStore, server: &str, body: &[u8]) {
    if let Ok(message) = serde_json::from_slice::<Value>(body) {
        store.learn_message(server, &message);
        return;
    }
    let mut rest = body;
    while !rest.is_empty() {
        let end = find_frame_end(rest).unwrap_or(rest.len());
        learn_frame(store, server, &rest[..end]);
        rest = &rest[end..];
    }
}

/// Learns the tools of one SSE frame's JSON payload (§8.7).
fn learn_frame(store: &crate::journal::ToolAnnotationStore, server: &str, frame: &[u8]) {
    if let Some(data) = sse_data(frame)
        && let Ok(message) = serde_json::from_slice::<Value>(&data)
    {
        store.learn_message(server, &message);
    }
}
