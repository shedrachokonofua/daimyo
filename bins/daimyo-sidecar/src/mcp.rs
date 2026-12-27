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
//!
//! A grant may also carry file rules (§9.6). A single `tools/call` that
//! names a workspace file — `{"$file": "<path>"}` as the rule's argument, or
//! a string `$out` — is then not forwarded: once the replay guard, the
//! allowlist, the policy decision, its approval and its audit have passed
//! exactly as for a forwarded call, [`crate::files`] moves the file through
//! one of the task's `http` grants and answers the call. The `tools/list`
//! answers of such a grant advertise the convention on the tools with rules.
//!
//! Everything else passes through untouched. Without filtering or annotation
//! learning, responses stream unbuffered; learning SSE buffers one bounded
//! frame at a time. Every response keeps the upstream's end-to-end headers,
//! `Mcp-Session-Id` included ([`relay_headers`]).
//!
//! Every MCP request body is read whole (bounded), and the sidecar never
//! relays an upstream redirect: same-origin redirects are followed here, and
//! any other answers 502, so a `Location` naming the upstream never reaches
//! the agent ([`send_following`]).
//!
//! Each forwarded request carries the run's trace context to the gateway,
//! and each `tools/call` is an `execute_tool` span ([`trace_request`]).

use bytes::{BufMut, Bytes, BytesMut};
use http::{Request, Response, StatusCode, header};
use http_body_util::{BodyExt, Full};
use hyper::body::{Body, Frame, Incoming, SizeHint};
use serde_json::Value;
use tracing::Instrument;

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
/// `X-Daimyo-Background-Job: <generation> <nativeChildId>`.
const BACKGROUND_JOB_HEADER: &str = "x-daimyo-background-job";

/// One native child identity from [`BACKGROUND_JOB_HEADER`].
///
/// The value is `<generation> <nativeChildId>` with exactly one space.
/// A malformed supplied identity must never fall back to the foreground turn.
fn background_job_header(
    value: Option<&http::HeaderValue>,
) -> Result<Option<(String, String)>, ()> {
    let Some(value) = value else {
        return Ok(None);
    };
    let value = value.to_str().map_err(|_| ())?;
    let (generation, native_id) = value.split_once(' ').ok_or(())?;
    if generation.is_empty()
        || native_id.is_empty()
        || generation
            .bytes()
            .any(|byte| byte.is_ascii_whitespace() || byte.is_ascii_control())
        || native_id
            .bytes()
            .any(|byte| byte.is_ascii_whitespace() || byte.is_ascii_control())
    {
        return Err(());
    }
    Ok(Some((generation.to_owned(), native_id.to_owned())))
}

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

/// Whether `name` matches any pattern in the allowlist (§9.1, §9.4).
fn allowed(tools: &[String], name: &str) -> bool {
    tools
        .iter()
        .any(|pattern| daimyo_types::tool_policy::glob_matches(pattern, name))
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
pub enum Parked {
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
    background: Option<&(String, String)>,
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
            audit(
                policy,
                Some(server),
                name,
                "allowlist",
                ToolDecision::Deny,
                background,
            )
            .await;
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
                    background,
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
                    background,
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
            ToolDecision::Ask => match park(
                policy,
                Some(server),
                name,
                &args,
                &decision.policy,
                background,
            )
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
pub async fn park(
    policy: &std::sync::Arc<crate::policy::PolicyState>,
    server: Option<&str>,
    tool: &str,
    args: &Value,
    label: &str,
    background: Option<&(String, String)>,
) -> Parked {
    match park_start(policy, server, tool, args, label, background).await {
        ParkStart::Settled(parked) => parked,
        ParkStart::Pending(pending) => park_wait(policy, server, tool, &pending, background).await,
    }
}

/// An `ask` call parked on an approval nobody has resolved yet (§9.4).
pub struct PendingApproval {
    /// The approval the call is parked on.
    approval: String,
    /// When the sidecar stops polling it.
    deadline: std::time::Instant,
}

/// What asking the API to park one `ask` call produced (§9.4).
pub enum ParkStart {
    /// The call is decided without a person: a prior `allow_session`
    /// resolution covers it, or it could not be parked and fails closed.
    Settled(Parked),
    /// The call waits on a person; [`park_wait`] reads the resolution.
    Pending(PendingApproval),
}

/// Asks the API to park one `ask` call, without waiting for a person (§9.4).
///
/// [`park`] is this followed by [`park_wait`]. A caller that cannot carry
/// [`park`]'s reason to the agent once it is waiting (the Molecule runtime's
/// approval control is a bare yes or no) calls the two itself, so a call the
/// API would not park is refused with its reason before any wait begins.
pub async fn park_start(
    policy: &std::sync::Arc<crate::policy::PolicyState>,
    server: Option<&str>,
    tool: &str,
    args: &Value,
    label: &str,
    background: Option<&(String, String)>,
) -> ParkStart {
    let Some(api) = &policy.api else {
        return ParkStart::Settled(Parked::Unavailable(
            "the task has no Daimyo API grant".to_owned(),
        ));
    };
    let timeout = policy.gate.approval_timeout();
    let deadline = std::time::Instant::now() + timeout + PARK_GRACE;
    let approval = match api
        .park(
            server,
            tool,
            args,
            label,
            timeout.as_secs() as u32,
            background,
        )
        .await
    {
        // A prior `allow_session` resolution covers the call.
        Ok(None) => {
            return ParkStart::Settled(
                if audit(
                    policy,
                    server,
                    tool,
                    "session-allow",
                    daimyo_types::tool_policy::ToolDecision::Allow,
                    background,
                )
                .await
                {
                    Parked::Allow
                } else {
                    Parked::Unavailable("the decision could not be audited".to_owned())
                },
            );
        }
        Ok(Some(id)) => id,
        Err(err) => return ParkStart::Settled(Parked::Unavailable(err.to_string())),
    };
    tracing::info!(server = server.unwrap_or("<builtin>"), tool, approval = %approval, "parked a tool call on an approval");
    ParkStart::Pending(PendingApproval { approval, deadline })
}

/// Waits for the resolution of a call [`park_start`] parked, and audits it
/// (§9.4).
pub async fn park_wait(
    policy: &std::sync::Arc<crate::policy::PolicyState>,
    server: Option<&str>,
    tool: &str,
    pending: &PendingApproval,
    background: Option<&(String, String)>,
) -> Parked {
    let Some(api) = &policy.api else {
        return Parked::Unavailable("the task has no Daimyo API grant".to_owned());
    };
    let PendingApproval { approval, deadline } = pending;
    let poll = match api.poll(approval, *deadline).await {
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
    let audited = audit(policy, server, tool, &label, decision, background).await;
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
pub async fn audit(
    policy: &std::sync::Arc<crate::policy::PolicyState>,
    server: Option<&str>,
    tool: &str,
    label: &str,
    decision: daimyo_types::tool_policy::ToolDecision,
    background: Option<&(String, String)>,
) -> bool {
    let Some(api) = &policy.api else {
        // No API grant (the conformance kit's in-memory grants): nothing to
        // audit through, and no policy block either in practice.
        tracing::warn!(tool, "no Daimyo API grant to audit a tool decision through");
        return false;
    };
    if let Err(err) = api.audit(server, tool, label, decision, background).await {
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
    collect_bounded(body, BODY_LIMIT).await
}

pub(crate) async fn collect_bounded<B: Body<Data = Bytes> + Unpin>(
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
            bytes.put_slice(&chunk);
        }
    }
    Some(bytes.freeze())
}

/// Reads a whole upstream JSON response body, bounded by [`BODY_LIMIT`].
pub async fn read_json_body(body: Incoming) -> Option<Bytes> {
    read_bounded(body).await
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
    /// The grant's file rules, advertised on the tools they name (§9.6).
    files: Vec<daimyo_types::tool_files::McpFileRule>,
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
            files: Vec::new(),
        }
    }

    /// Also advertises `files`, the grant's file rules, on the tools they
    /// name (§9.6).
    pub fn with_files(mut self, files: &[daimyo_types::tool_files::McpFileRule]) -> Self {
        self.files = files.to_vec();
        self
    }

    /// Whether any rewriting applies at all: without an allowlist, a policy
    /// engine or file rules, responses stream unbuffered.
    pub fn filters(&self) -> bool {
        self.tools.is_some() || self.policy.is_some() || !self.files.is_empty()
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
/// policy engine's denials (§9.1, §9.4).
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
        .map(|entry| match filter_tools_value(filter, &entry) {
            Some(filtered) => {
                changed = true;
                filtered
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

/// Filters the `result.tools` array of one response entry and advertises
/// the grant's file rules on the tools that stay (§9.6), or `None` when
/// neither changed anything.
fn filter_tools_value(filter: &ToolFilter, entry: &Value) -> Option<Value> {
    let list = entry
        .get("result")
        .and_then(|result| result.get("tools"))
        .and_then(Value::as_array)?;
    let mut advertised = false;
    let kept: Vec<Value> = list
        .iter()
        .filter(|tool| {
            tool.get("name")
                .and_then(Value::as_str)
                .is_some_and(|name| filter.keeps(name))
        })
        .cloned()
        .map(|mut tool| {
            advertised |= crate::files::advertise(&filter.files, &mut tool);
            tool
        })
        .collect();
    if kept.len() == list.len() && !advertised {
        return None;
    }
    let mut new_entry = entry.clone();
    let result = new_entry.get_mut("result").and_then(Value::as_object_mut)?;
    result.insert("tools".to_owned(), Value::Array(kept));
    Some(new_entry)
}

/// GET streams may replay tool lists; other requests only inspect explicit lists.
fn needs_response_inspection(method: &http::Method, body: &[u8]) -> bool {
    if method == http::Method::GET {
        return true;
    }
    let Ok(message) = serde_json::from_slice::<Value>(body) else {
        return false;
    };
    let is_list = |entry: &Value| entry.get("method").and_then(Value::as_str) == Some("tools/list");
    match &message {
        Value::Array(batch) => batch.iter().any(is_list),
        entry => is_list(entry),
    }
}

/// Single deadline budget for idempotent discovery (`initialize` / `tools/list`)
/// retries inside the sidecar.
const DISCOVERY_DEADLINE: std::time::Duration = std::time::Duration::from_secs(20);

/// Maximum total attempts for idempotent discovery (`initialize` / `tools/list`).
const DISCOVERY_MAX_ATTEMPTS: usize = 3;

/// Base exponential backoff delays (jittered in `[0.5x, 1.0x]`) between discovery retries.
const DISCOVERY_BASE_DELAYS_MS: [u64; 2] = [100, 300];

/// Safe static header carrying the sidecar-classified MCP failure stage.
const HEADER_MCP_STAGE: http::HeaderName = http::HeaderName::from_static("x-daimyo-mcp-stage");

/// Safe static header carrying the sidecar-classified MCP failure cause code.
const HEADER_MCP_CAUSE: http::HeaderName = http::HeaderName::from_static("x-daimyo-mcp-cause");

/// Counter mixed with wall-clock nanos for lightweight retry jitter without extra deps.
static JITTER_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(1);

/// The idempotent discovery operation carried by a request body, if every entry
/// in the JSON-RPC payload is strictly `initialize` or `tools/list`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DiscoveryOp {
    Initialize,
    ListTools,
}

impl DiscoveryOp {
    fn as_str(self) -> &'static str {
        match self {
            Self::Initialize => "initialize",
            Self::ListTools => "list_tools",
        }
    }
}

/// Classifies strictly idempotent discovery requests (`initialize` and
/// `tools/list`). Writes, mixed batches, notifications, DELETE, and non-JSON
/// bodies return `None` and are never retried.
fn discovery_operation(method: &http::Method, body: &[u8]) -> Option<DiscoveryOp> {
    if method != http::Method::POST {
        return None;
    }
    let message = serde_json::from_slice::<Value>(body).ok()?;
    let classify = |entry: &Value| match entry.get("method").and_then(Value::as_str) {
        Some("initialize") => Some(DiscoveryOp::Initialize),
        Some("tools/list") => Some(DiscoveryOp::ListTools),
        _ => None,
    };
    match &message {
        Value::Object(_) => classify(&message),
        Value::Array(batch) if !batch.is_empty() => {
            let mut op = None;
            for entry in batch {
                let entry_op = classify(entry)?;
                op = match op {
                    None => Some(entry_op),
                    Some(DiscoveryOp::ListTools) | Some(_)
                        if entry_op == DiscoveryOp::ListTools =>
                    {
                        Some(DiscoveryOp::ListTools)
                    }
                    Some(prev) => Some(prev),
                };
            }
            op
        }
        _ => None,
    }
}

/// Identifies the operation label for structured failure logs without leaking payload content.
fn request_operation_label(method: &http::Method, body: &[u8]) -> &'static str {
    if let Some(op) = discovery_operation(method, body) {
        return op.as_str();
    }
    if method == http::Method::DELETE {
        return "delete_session";
    }
    if method == http::Method::POST
        && let Ok(message) = serde_json::from_slice::<Value>(body)
    {
        let is_call =
            |entry: &Value| entry.get("method").and_then(Value::as_str) == Some(METHOD_TOOLS_CALL);
        match &message {
            Value::Object(_) if is_call(&message) => return "tools_call",
            Value::Array(batch) if batch.iter().any(is_call) => return "tools_call",
            _ => {}
        }
    }
    "mcp"
}

fn is_transient_discovery_status(status: StatusCode) -> bool {
    matches!(
        status,
        StatusCode::BAD_GATEWAY | StatusCode::SERVICE_UNAVAILABLE | StatusCode::GATEWAY_TIMEOUT
    )
}

fn jitter_fraction() -> f64 {
    let nanos = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.subsec_nanos() as u64);
    let seq = JITTER_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
    let mut x = nanos ^ seq.wrapping_mul(0x9e37_79b9_7f4a_7c15);
    x = (x ^ (x >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    x = (x ^ (x >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    x ^= x >> 31;
    (x as f64) / (u64::MAX as f64)
}

fn jittered_delay(base_ms: u64, unit_sample: f64) -> std::time::Duration {
    let factor = unit_sample.clamp(0.0, 1.0);
    let ms = ((base_ms as f64) * (0.5 + 0.5 * factor)).round() as u64;
    std::time::Duration::from_millis(ms)
}

fn classify_io_kind(kind: std::io::ErrorKind) -> (&'static str, &'static str, bool) {
    use std::io::ErrorKind;
    match kind {
        ErrorKind::ConnectionRefused => ("connect", "connection_refused", true),
        ErrorKind::ConnectionReset => ("connect", "connection_reset", true),
        ErrorKind::BrokenPipe => ("connect", "broken_pipe", true),
        ErrorKind::UnexpectedEof => ("connect", "unexpected_eof", true),
        ErrorKind::ConnectionAborted => ("connect", "connection_closed", true),
        ErrorKind::TimedOut => ("timeout", "connect_timeout", true),
        _ => ("connect", "transport_error", false),
    }
}

fn classify_hyper_error(error: &hyper_util::client::legacy::Error) -> Refusal {
    let mut cursor: Option<&(dyn std::error::Error + 'static)> = std::error::Error::source(error);
    while let Some(source) = cursor {
        if let Some(hyper_err) = source.downcast_ref::<hyper::Error>() {
            if hyper_err.is_incomplete_message() {
                return Refusal::Connect("incomplete_message", true);
            }
            if hyper_err.is_closed() {
                return Refusal::Connect("connection_closed", true);
            }
            if hyper_err.is_timeout() {
                return Refusal::Timeout("connect_timeout", true);
            }
        }
        if let Some(io) = source.downcast_ref::<std::io::Error>() {
            let (stage, cause, retryable) = classify_io_kind(io.kind());
            return if stage == "timeout" {
                Refusal::Timeout(cause, retryable)
            } else {
                Refusal::Connect(cause, retryable)
            };
        }
        cursor = source.source();
    }
    if error.is_connect() {
        Refusal::Connect("connect_error", true)
    } else {
        Refusal::Connect("transport_error", false)
    }
}

fn problem_with_diag(
    status: StatusCode,
    message: &'static str,
    stage: &'static str,
    cause: &'static str,
) -> Response<ProxyBody> {
    let mut response = crate::proxy::problem(status, message);
    response
        .headers_mut()
        .insert(HEADER_MCP_STAGE, http::HeaderValue::from_static(stage));
    response
        .headers_mut()
        .insert(HEADER_MCP_CAUSE, http::HeaderValue::from_static(cause));
    response
}

fn status_stage_and_cause(status: StatusCode) -> Option<(&'static str, String)> {
    if status.is_redirection() {
        Some(("redirect", format!("http_{}", status.as_u16())))
    } else if matches!(status, StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN) {
        Some(("auth", format!("http_{}", status.as_u16())))
    } else if status.is_server_error() {
        Some(("upstream_5xx", format!("http_{}", status.as_u16())))
    } else {
        None
    }
}

/// Forwards one MCP request to `upstream_uri` (§9.1, §9.4).
///
/// The request body is read whole (bounded), so refused calls can be answered
/// locally and a 307/308 redirect can replay it. `tools`, when set, is the
/// grant's allowlist and `policy`, when set, is the task's policy engine:
/// together they decide every `tools/call` ([`decide_request`]) and filter
/// every `tools/list` response ([`ToolFilter`]) — JSON responses are then
/// read whole (bounded), and SSE responses stream through [`FilteredSseBody`],
/// one bounded frame at a time. Requests containing `tools/list` and GET streams
/// (which may replay lists) need inspection; other responses stream untouched.
/// Annotation learning preserves frames when no filtering applies. Either way
/// the client gets the upstream's headers, as [`relay_headers`] prepares them.
///
/// `files`, when set, is the grant's file broker (§9.6). What the body asks
/// of the file rules is planned before anything else, so a malformed file
/// argument or a batch carrying one is answered at once; a planned transfer
/// runs only after the guard and the decision below have let the call
/// through, in place of the forward.
///
/// Every forwarded request carries the trace context of the run
/// `conversation` (the workload id) upstream, and a `tools/call` runs in its
/// own `execute_tool` span ([`trace_request`]).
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
    files: Option<crate::files::Broker<'_>>,
    conversation: &str,
    started: std::time::Instant,
) -> Response<ProxyBody> {
    let method = request.method().clone();
    let server = match &route.rule {
        crate::config::PathRule::Mcp { name } => name.clone(),
        _ => String::new(),
    };
    let (mut parts, body) = request.into_parts();
    let background = match background_job_header(parts.headers.get(BACKGROUND_JOB_HEADER)) {
        Ok(identity) if parts.headers.get_all(BACKGROUND_JOB_HEADER).iter().count() <= 1 => {
            identity
        }
        _ => {
            crate::proxy::record(&method, target, StatusCode::BAD_REQUEST, 0, started);
            return crate::proxy::problem(
                StatusCode::BAD_REQUEST,
                "invalid background job identity",
            );
        }
    };
    parts.headers.remove(BACKGROUND_JOB_HEADER);
    let Some(bytes) = read_bounded(body).await else {
        crate::proxy::record(&method, target, StatusCode::PAYLOAD_TOO_LARGE, 0, started);
        return crate::proxy::problem(StatusCode::PAYLOAD_TOO_LARGE, "request body too large");
    };
    let inspect_response = needs_response_inspection(&method, &bytes);
    let discovery_op = discovery_operation(&method, &bytes);
    let operation = request_operation_label(&method, &bytes);
    let transfer = match files.as_ref() {
        Some(files) => match crate::files::plan(files.rules, &bytes) {
            crate::files::Plan::Refuse(errors) => {
                crate::proxy::record(
                    &method,
                    target,
                    StatusCode::OK,
                    errors.len() as u64,
                    started,
                );
                return denied_response(errors);
            }
            plan => plan,
        },
        None => crate::files::Plan::Forward,
    };
    // Where this route's `tools/list` answers are learned, before any filter sees them (§8.7).
    let learner = journal.as_ref().map(|journal| journal.annotations());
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
            GuardDecision::Pass => {}
        }
    }
    let filter = ToolFilter::new(tools, policy.clone(), &server)
        .with_files(files.as_ref().map_or(&[], |files| files.rules));
    if let RequestDecision::Refuse(errors) = decide_request(
        filter.tools(),
        policy.as_ref(),
        &server,
        &bytes,
        background.as_ref(),
    )
    .await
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
    // The call is allowed and audited: a transfer the file rules planned
    // now runs instead of the forward (§9.6). The MCP server is not
    // contacted, and the span of the transfer's own request is recorded by
    // the broker.
    if let Some(files) = files.as_ref() {
        let trace = parts.headers.get("traceparent").cloned();
        let answer = match transfer {
            crate::files::Plan::Upload(upload) => Some(files.upload(upload, trace).await),
            crate::files::Plan::Download(download) => Some(files.download(download, trace).await),
            crate::files::Plan::Forward | crate::files::Plan::Refuse(_) => None,
        };
        if let Some(answer) = answer {
            return denied_response(answer);
        }
    }
    parts.headers.remove(header::AUTHORIZATION);
    parts.headers.remove(crate::proxy::X_API_KEY);
    parts.headers.remove(header::HOST);
    route.credential.apply(&mut parts.headers);
    let (bytes, tool_span) = trace_request(&mut parts.headers, bytes, &server, conversation);
    let failed = |error: &str| {
        if let Some(span) = &tool_span {
            span.record("error.type", error);
        }
    };
    // `Mcp-Session-Id` and `Accept` pass through with every other header.
    let deadline = discovery_op.map(|_| tokio::time::Instant::now() + DISCOVERY_DEADLINE);
    let sent =
        send_with_discovery_retry(client, &parts, bytes, upstream_uri, discovery_op, deadline);
    let (sent, attempts) = match &tool_span {
        Some(span) => sent.instrument(span.clone()).await,
        None => sent.await,
    };
    let response = match sent {
        Ok(response) => response,
        Err(refusal) => {
            let latency_ms = started.elapsed().as_secs_f64() * 1_000.0;
            failed(refusal.error_type());
            tracing::warn!(
                server = %server,
                stage = refusal.stage(),
                operation,
                cause = refusal.cause(),
                status = StatusCode::BAD_GATEWAY.as_u16(),
                attempts,
                latency_ms,
                "mcp request failed"
            );
            crate::proxy::record(&method, target, StatusCode::BAD_GATEWAY, 0, started);
            return problem_with_diag(
                StatusCode::BAD_GATEWAY,
                refusal.message(),
                refusal.stage(),
                refusal.cause(),
            );
        }
    };
    let status = response.status();
    if status.is_client_error() || status.is_server_error() {
        failed(status.as_str());
    }
    if let Some((stage, cause)) = status_stage_and_cause(status) {
        let latency_ms = started.elapsed().as_secs_f64() * 1_000.0;
        tracing::warn!(
            server = %server,
            stage,
            operation,
            cause = %cause,
            status = status.as_u16(),
            attempts,
            latency_ms,
            "mcp upstream error"
        );
    }
    let (mut parts, body) = response.into_parts();
    let event_stream = parts
        .headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .is_some_and(|value| value.starts_with("text/event-stream"));
    // A tool's answer, JSON or SSE, is read as it streams to the agent for
    // how the call ended, and the call's span ends with it (§15.4).
    let traced = |body: ProxyBody| match &tool_span {
        Some(span) if status.is_success() => body.traced(event_stream, span.clone()),
        _ => body,
    };
    if !inspect_response || !status.is_success() || (!filter.filters() && learner.is_none()) {
        relay_headers(&mut parts.headers, false);
        let bytes = body.size_hint().lower();
        crate::proxy::record(&method, target, status, bytes, started);
        return Response::from_parts(parts, traced(ProxyBody::upstream(body)));
    }
    relay_headers(&mut parts.headers, true);
    if event_stream {
        let body = FilteredSseBody::new(body, filter, learner);
        return Response::from_parts(parts, traced(ProxyBody::filtered(body)));
    }
    // hyper sets `Content-Length` from the whole body sent.
    let body = match read_json_body(body).await {
        Some(bytes) => {
            // Learned before the allowlist and policy filter the list (§8.7).
            if let Some(learner) = learner.as_ref() {
                learn_body(learner, &server, &bytes);
            }
            match filter
                .filters()
                .then(|| filter_with(&filter, &bytes))
                .flatten()
            {
                Some(filtered) => {
                    // Re-serialized, so no upstream coding applies any more.
                    parts.headers.remove(header::CONTENT_ENCODING);
                    ProxyBody::once(filtered)
                }
                None => ProxyBody::once(bytes),
            }
        }
        None => {
            let latency_ms = started.elapsed().as_secs_f64() * 1_000.0;
            tracing::warn!(
                server = %server,
                stage = "list_tools",
                operation,
                cause = "body_read_failed",
                status = StatusCode::BAD_GATEWAY.as_u16(),
                attempts,
                latency_ms,
                "mcp response inspection failed"
            );
            crate::proxy::record(&method, target, StatusCode::BAD_GATEWAY, 0, started);
            return problem_with_diag(
                StatusCode::BAD_GATEWAY,
                "bad gateway",
                "list_tools",
                "body_read_failed",
            );
        }
    };
    Response::from_parts(parts, traced(body))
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
    /// Upstream TCP/TLS/transport failure with static cause and retryability.
    Connect(&'static str, bool),
    /// Upstream deadline or connect timeout with static cause and retryability.
    Timeout(&'static str, bool),
    /// The upstream redirected off its origin, without a usable `Location`,
    /// with a status no client follows, or more than [`MAX_REDIRECTS`] times.
    Redirect(&'static str),
}

impl Refusal {
    /// The 502 body; it never names the upstream or leaks redirect locations.
    fn message(self) -> &'static str {
        match self {
            Refusal::Connect(..) => "bad gateway",
            Refusal::Timeout(..) => "upstream timeout",
            Refusal::Redirect(_) => "upstream redirect refused",
        }
    }

    /// Safe static diagnostic stage.
    fn stage(self) -> &'static str {
        match self {
            Refusal::Connect(..) => "connect",
            Refusal::Timeout(..) => "timeout",
            Refusal::Redirect(_) => "redirect",
        }
    }

    /// Safe static diagnostic cause code.
    fn cause(self) -> &'static str {
        match self {
            Refusal::Connect(cause, _) | Refusal::Timeout(cause, _) | Refusal::Redirect(cause) => {
                cause
            }
        }
    }

    /// Whether an idempotent discovery request may retry this failure within deadline.
    fn retryable(self) -> bool {
        match self {
            Refusal::Connect(_, retryable) | Refusal::Timeout(_, retryable) => retryable,
            Refusal::Redirect(_) => false,
        }
    }

    /// The `error.type` of the tool call's span.
    fn error_type(self) -> &'static str {
        match self {
            Refusal::Connect(..) => "unreachable",
            Refusal::Timeout(..) => "timeout",
            Refusal::Redirect(_) => "redirect_refused",
        }
    }
}

/// The trace context headers a forwarded MCP request carries (§15.4).
const TRACE_HEADERS: [&str; 3] = ["traceparent", "tracestate", "baggage"];

/// Opens the span of a `tools/call` request and makes the request carry the
/// run's trace context to the MCP gateway (§15.4).
///
/// A single `tools/call` gets an `execute_tool <tool>` span (OpenTelemetry
/// GenAI conventions) under the current `sidecar.proxy` span; every request
/// gets the innermost span's `traceparent` and `tracestate`, and W3C baggage
/// naming the run `conversation` beside the caller's other entries, on its
/// headers. When spans are not
/// exported the `traceparent` already on the headers (the caller's, or the
/// task's root) stays. A `tools/call` also carries the same values in
/// `params._meta`, which the gateway prefers, beside any other `_meta` keys.
/// Batches and bodies that are not JSON-RPC objects get the headers only.
fn trace_request(
    headers: &mut http::HeaderMap,
    body: Bytes,
    server: &str,
    conversation: &str,
) -> (Bytes, Option<tracing::Span>) {
    let mut message = serde_json::from_slice::<Value>(&body)
        .ok()
        .filter(|message| tool_call(message).is_some());
    let span = message.as_ref().and_then(tool_call).map(|(tool, _)| {
        tracing::info_span!(
            "execute_tool",
            otel.name = format!("execute_tool {tool}"),
            otel.kind = "client",
            "gen_ai.operation.name" = "execute_tool",
            "gen_ai.tool.name" = tool.as_str(),
            "mcp.method.name" = METHOD_TOOLS_CALL,
            "gen_ai.conversation.id" = conversation,
            "daimyo.mcp.server" = server,
            "error.type" = tracing::field::Empty,
        )
    });
    // The agent's own baggage goes on; only the run is the sidecar's to say.
    let caller = headers
        .get("baggage")
        .and_then(|value| value.to_str().ok())
        .map(str::to_owned);
    let context = daimyo_telemetry::TraceHeaders::continuing(
        span.as_ref().unwrap_or(&tracing::Span::current()),
        conversation,
        caller.as_deref(),
    );
    // A fresh `traceparent` makes the caller's `tracestate` stale.
    if context.iter().any(|(name, _)| name == "traceparent") {
        headers.remove("tracestate");
    }
    for (name, value) in context.iter() {
        if let (Ok(name), Ok(value)) = (
            http::HeaderName::from_bytes(name.as_bytes()),
            http::HeaderValue::from_str(value),
        ) {
            headers.insert(name, value);
        }
    }
    let Some(params) = message
        .as_mut()
        .and_then(|message| message.get_mut("params"))
        .and_then(Value::as_object_mut)
    else {
        return (body, span);
    };
    let meta = params
        .entry("_meta")
        .or_insert_with(|| Value::Object(serde_json::Map::new()));
    let Some(meta) = meta.as_object_mut() else {
        return (body, span);
    };
    // The headers as sent, so `_meta` and the headers never disagree.
    for name in TRACE_HEADERS {
        meta.remove(name);
        if let Some(value) = headers.get(name).and_then(|value| value.to_str().ok()) {
            meta.insert(name.to_owned(), Value::from(value));
        }
    }
    let body = Bytes::from(serde_json::to_vec(&message).expect("a JSON value serializes"));
    headers.insert(header::CONTENT_LENGTH, http::HeaderValue::from(body.len()));
    (body, span)
}

/// Sends one request with bounded jittered retries ONLY for idempotent
/// discovery (`initialize` / `tools/list`) on transient transport or
/// `502`/`503`/`504` responses inside `deadline`.
///
/// Permanent failures (redirects, `401`/`403`, other `4xx`, non-transient
/// `5xx`, unknown transport errors) return immediately on the first attempt.
async fn send_with_discovery_retry(
    client: &crate::proxy::BufferedClient,
    parts: &http::request::Parts,
    body: Bytes,
    uri: http::Uri,
    discovery_op: Option<DiscoveryOp>,
    deadline: Option<tokio::time::Instant>,
) -> (Result<Response<Incoming>, Refusal>, usize) {
    let max_attempts = if discovery_op.is_some() {
        DISCOVERY_MAX_ATTEMPTS
    } else {
        1
    };
    for attempt in 1..=max_attempts {
        let sent = send_following(client, parts, body.clone(), uri.clone(), deadline).await;
        match sent {
            Ok(response) => {
                let status = response.status();
                if discovery_op.is_some()
                    && is_transient_discovery_status(status)
                    && attempt < max_attempts
                {
                    let base = DISCOVERY_BASE_DELAYS_MS
                        .get(attempt - 1)
                        .copied()
                        .unwrap_or(DISCOVERY_BASE_DELAYS_MS[DISCOVERY_BASE_DELAYS_MS.len() - 1]);
                    let delay = jittered_delay(base, jitter_fraction());
                    let remaining = deadline
                        .map(|d| d.saturating_duration_since(tokio::time::Instant::now()))
                        .unwrap_or(delay);
                    if remaining > delay {
                        // Drop the transient 5xx body unread before retrying.
                        drop(response);
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                }
                return (Ok(response), attempt);
            }
            Err(refusal) => {
                if discovery_op.is_some() && refusal.retryable() && attempt < max_attempts {
                    let base = DISCOVERY_BASE_DELAYS_MS
                        .get(attempt - 1)
                        .copied()
                        .unwrap_or(DISCOVERY_BASE_DELAYS_MS[DISCOVERY_BASE_DELAYS_MS.len() - 1]);
                    let delay = jittered_delay(base, jitter_fraction());
                    let remaining = deadline
                        .map(|d| d.saturating_duration_since(tokio::time::Instant::now()))
                        .unwrap_or(delay);
                    if remaining > delay {
                        tokio::time::sleep(delay).await;
                        continue;
                    }
                }
                return (Err(refusal), attempt);
            }
        }
    }
    unreachable!("max_attempts >= 1")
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
    deadline: Option<tokio::time::Instant>,
) -> Result<Response<Incoming>, Refusal> {
    let mut method = parts.method.clone();
    let mut headers = parts.headers.clone();
    for _ in 0..=MAX_REDIRECTS {
        let mut request = Request::new(Full::new(body.clone()));
        *request.method_mut() = method.clone();
        *request.uri_mut() = uri.clone();
        *request.version_mut() = parts.version;
        *request.headers_mut() = headers.clone();
        let response = match deadline {
            Some(deadline) => {
                match tokio::time::timeout_at(deadline, client.request(request)).await {
                    Ok(result) => result.map_err(|error| {
                        let refusal = classify_hyper_error(&error);
                        tracing::debug!(
                            stage = refusal.stage(),
                            cause = refusal.cause(),
                            "upstream request failed"
                        );
                        refusal
                    })?,
                    Err(_) => return Err(Refusal::Timeout("deadline_exceeded", false)),
                }
            }
            None => client.request(request).await.map_err(|error| {
                let refusal = classify_hyper_error(&error);
                tracing::debug!(
                    stage = refusal.stage(),
                    cause = refusal.cause(),
                    "upstream request failed"
                );
                refusal
            })?,
        };
        let status = response.status();
        match status.as_u16() {
            301 | 302 | 303 | 307 | 308 => {}
            300 | 305 | 306 | 309..=399 => {
                tracing::debug!(status = status.as_u16(), "refusing an upstream redirect");
                return Err(Refusal::Redirect("redirect_disallowed_status"));
            }
            _ => return Ok(response),
        }
        let next = match redirect_target_checked(&uri, response.headers()) {
            Ok(next) => next,
            Err(cause) => {
                tracing::debug!(
                    status = status.as_u16(),
                    cause,
                    "refusing a cross-origin or unusable upstream redirect"
                );
                return Err(Refusal::Redirect(cause));
            }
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
    Err(Refusal::Redirect("redirect_loop"))
}

/// The redirect's `Location` resolved against `current`, when it stays on
/// `current`'s origin (scheme, host and port), or a safe static refusal cause.
fn redirect_target_checked(
    current: &http::Uri,
    headers: &http::HeaderMap,
) -> Result<http::Uri, &'static str> {
    let Some(raw) = headers.get(header::LOCATION) else {
        return Err("redirect_missing_location");
    };
    let Ok(location) = raw.to_str() else {
        return Err("redirect_invalid_location");
    };
    let base = url::Url::parse(&current.to_string()).map_err(|_| "redirect_invalid_location")?;
    let mut next = base
        .join(location)
        .map_err(|_| "redirect_invalid_location")?;
    if next.origin() != base.origin() {
        return Err("redirect_cross_origin");
    }
    next.set_fragment(None);
    next.as_str()
        .parse()
        .map_err(|_| "redirect_invalid_location")
}

/// The redirect's `Location` resolved against `current`, when it stays on
/// `current`'s origin (scheme, host and port).
#[cfg(test)]
fn redirect_target(current: &http::Uri, headers: &http::HeaderMap) -> Option<http::Uri> {
    redirect_target_checked(current, headers).ok()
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

    /// Feeds `chunk` through the bounded frame parser, filling `queue`.
    fn feed(&mut self, mut chunk: &[u8]) -> Result<(), std::io::Error> {
        while let Some(frame) = next_sse_frame(&mut self.partial, &mut chunk, BODY_LIMIT)? {
            match self.filter_frame(&frame) {
                Some(filtered) => self.queue.push_back(filtered),
                None => self.queue.push_back(frame),
            }
        }
        Ok(())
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
        if !self.filter.filters() {
            return None;
        }
        let filtered = filter_with(&self.filter, &data)?;
        Some(sse_frame(&filtered))
    }
}

/// Accumulates at most one bounded frame, even when a transport chunk is larger.
fn next_sse_frame(
    partial: &mut BytesMut,
    chunk: &mut &[u8],
    limit: usize,
) -> Result<Option<Bytes>, std::io::Error> {
    loop {
        if let Some(end) = find_frame_end(partial) {
            return Ok(Some(partial.split_to(end).freeze()));
        }
        if chunk.is_empty() {
            return Ok(None);
        }
        let remaining = limit - partial.len();
        if remaining == 0 {
            return Err(std::io::Error::new(
                std::io::ErrorKind::InvalidData,
                "upstream SSE frame too large",
            ));
        }
        let take = remaining.min(chunk.len());
        partial.put_slice(&chunk[..take]);
        *chunk = &chunk[take..];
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
                    Some(chunk) => {
                        if let Err(error) = self.feed(chunk) {
                            self.done = true;
                            self.partial.clear();
                            self.queue.clear();
                            return std::task::Poll::Ready(Some(Err(error.into())));
                        }
                    }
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

    #[test]
    fn tool_lists_and_resumed_get_streams_require_response_inspection() {
        let post = http::Method::POST;
        assert!(needs_response_inspection(
            &post,
            br#"{"method":"tools/list","id":1}"#
        ));
        assert!(needs_response_inspection(
            &post,
            br#"[{"method":"tools/call"},{"method":"tools/list"}]"#
        ));
        assert!(!needs_response_inspection(
            &post,
            br#"{"method":"tools/call","id":1}"#
        ));
        assert!(!needs_response_inspection(
            &post,
            br#"[{"method":"initialize"},{"method":"tools/call"}]"#
        ));
        assert!(!needs_response_inspection(&post, b"not json"));
        assert!(!needs_response_inspection(&post, b""));
        assert!(needs_response_inspection(&http::Method::GET, b""));
    }

    #[tokio::test]
    async fn inspected_body_cap_accepts_exact_limit() {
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
    async fn inspected_body_stops_polling_at_incremental_overflow() {
        struct Chunks(usize);
        impl Body for Chunks {
            type Data = Bytes;
            type Error = std::convert::Infallible;

            fn poll_frame(
                mut self: std::pin::Pin<&mut Self>,
                _: &mut std::task::Context<'_>,
            ) -> std::task::Poll<Option<Result<Frame<Bytes>, Self::Error>>> {
                let chunk = match self.0 {
                    0 => b"12".as_slice(),
                    1 => b"34".as_slice(),
                    2 => b"5".as_slice(),
                    _ => panic!("polled after exceeding the cap"),
                };
                self.0 += 1;
                std::task::Poll::Ready(Some(Ok(Frame::data(Bytes::from_static(chunk)))))
            }
        }
        assert!(collect_bounded(Chunks(0), 4).await.is_none());
    }

    #[test]
    fn sse_cap_rejects_split_oversized_frame_without_growing_buffer() {
        let mut partial = BytesMut::new();
        assert!(
            next_sse_frame(&mut partial, &mut b"data".as_slice(), 4)
                .unwrap()
                .is_none()
        );
        let error = next_sse_frame(&mut partial, &mut b": x\n\n".as_slice(), 4).unwrap_err();
        assert_eq!(error.kind(), std::io::ErrorKind::InvalidData);
        assert_eq!(partial.as_ref(), b"data");
    }

    #[test]
    fn sse_cap_is_per_frame_and_preserves_wire_bytes() {
        let mut partial = BytesMut::new();
        let mut chunk = b"x\r\n\r\ny\n\n".as_slice();
        assert_eq!(
            next_sse_frame(&mut partial, &mut chunk, 5)
                .unwrap()
                .unwrap(),
            Bytes::from_static(b"x\r\n\r\n"),
        );
        assert_eq!(
            next_sse_frame(&mut partial, &mut chunk, 5)
                .unwrap()
                .unwrap(),
            Bytes::from_static(b"y\n\n"),
        );
        assert!(
            next_sse_frame(&mut partial, &mut chunk, 5)
                .unwrap()
                .is_none()
        );
    }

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

    #[test]
    fn discovery_operation_only_allows_initialize_and_tools_list() {
        let post = http::Method::POST;
        assert_eq!(
            discovery_operation(&post, br#"{"jsonrpc":"2.0","id":1,"method":"initialize"}"#),
            Some(DiscoveryOp::Initialize)
        );
        assert_eq!(
            discovery_operation(&post, br#"{"jsonrpc":"2.0","id":2,"method":"tools/list"}"#),
            Some(DiscoveryOp::ListTools)
        );
        assert_eq!(
            discovery_operation(
                &post,
                br#"[{"method":"initialize"},{"method":"tools/list"}]"#
            ),
            Some(DiscoveryOp::ListTools)
        );
        assert_eq!(
            discovery_operation(&post, br#"{"jsonrpc":"2.0","id":3,"method":"tools/call"}"#),
            None
        );
        assert_eq!(
            discovery_operation(
                &post,
                br#"[{"method":"tools/list"},{"method":"tools/call"}]"#
            ),
            None
        );
        assert_eq!(
            discovery_operation(
                &post,
                br#"{"jsonrpc":"2.0","method":"notifications/initialized"}"#
            ),
            None
        );
        assert_eq!(
            discovery_operation(&http::Method::DELETE, br#"{"method":"initialize"}"#),
            None
        );
        assert_eq!(discovery_operation(&post, b"not json"), None);
        assert_eq!(discovery_operation(&post, b"[]"), None);
    }

    #[test]
    fn discovery_classification_and_jitter_are_bounded_and_safe() {
        assert!(is_transient_discovery_status(StatusCode::BAD_GATEWAY));
        assert!(is_transient_discovery_status(
            StatusCode::SERVICE_UNAVAILABLE
        ));
        assert!(is_transient_discovery_status(StatusCode::GATEWAY_TIMEOUT));
        assert!(!is_transient_discovery_status(
            StatusCode::INTERNAL_SERVER_ERROR
        ));
        assert!(!is_transient_discovery_status(StatusCode::UNAUTHORIZED));
        assert!(!is_transient_discovery_status(
            StatusCode::TEMPORARY_REDIRECT
        ));

        assert_eq!(
            status_stage_and_cause(StatusCode::TEMPORARY_REDIRECT),
            Some(("redirect", "http_307".to_owned()))
        );
        assert_eq!(
            status_stage_and_cause(StatusCode::UNAUTHORIZED),
            Some(("auth", "http_401".to_owned()))
        );
        assert_eq!(
            status_stage_and_cause(StatusCode::BAD_GATEWAY),
            Some(("upstream_5xx", "http_502".to_owned()))
        );
        assert_eq!(status_stage_and_cause(StatusCode::OK), None);

        assert_eq!(
            classify_io_kind(std::io::ErrorKind::ConnectionRefused),
            ("connect", "connection_refused", true)
        );
        assert_eq!(
            classify_io_kind(std::io::ErrorKind::ConnectionReset),
            ("connect", "connection_reset", true)
        );
        assert_eq!(
            classify_io_kind(std::io::ErrorKind::TimedOut),
            ("timeout", "connect_timeout", true)
        );
        assert_eq!(
            classify_io_kind(std::io::ErrorKind::Other),
            ("connect", "transport_error", false)
        );

        let current: http::Uri = "http://mcp.internal:8100/mcp".parse().unwrap();
        assert_eq!(
            redirect_target_checked(&current, &http::HeaderMap::new()),
            Err("redirect_missing_location")
        );
        assert_eq!(
            redirect_target_checked(&current, &location("http://evil.example/secret?tok=1")),
            Err("redirect_cross_origin")
        );
        assert_eq!(
            redirect_target_checked(&current, &location("http://[::1")),
            Err("redirect_invalid_location")
        );

        assert_eq!(
            jittered_delay(200, 0.0),
            std::time::Duration::from_millis(100)
        );
        assert_eq!(
            jittered_delay(200, 1.0),
            std::time::Duration::from_millis(200)
        );
    }

    const CALLER: &str = "00-0af7651916cd43dd8448eb211c80319c-00f067aa0ba902b7-01";
    const RUN: &str = "01J9Z8GYB2M3N4P5Q6R7S8T9V0";

    fn traced_headers() -> http::HeaderMap {
        let mut headers = http::HeaderMap::new();
        headers.insert("traceparent", http::HeaderValue::from_static(CALLER));
        headers.insert("tracestate", http::HeaderValue::from_static("caller=1"));
        headers.insert(
            "baggage",
            http::HeaderValue::from_static("other=1,gen_ai.conversation.id=said-by-the-agent"),
        );
        headers.insert(header::CONTENT_LENGTH, http::HeaderValue::from(1));
        headers
    }

    const CONVERSATION: &str = "gen_ai.conversation.id";

    /// The `baggage` header's entries, sorted: the agent's go on beside the
    /// run, which only the sidecar names.
    fn baggage_of(headers: &http::HeaderMap) -> Vec<&str> {
        let mut entries: Vec<&str> = headers["baggage"].to_str().unwrap().split(',').collect();
        entries.sort_unstable();
        entries
    }

    fn tool_call_body() -> Bytes {
        Bytes::from(
            serde_json::to_vec(&serde_json::json!({
                "jsonrpc": "2.0",
                "id": 3,
                "method": "tools/call",
                "params": {
                    "name": "browser_open",
                    "arguments": {"url": "https://example.com"},
                    "_meta": {"progressToken": 9, "traceparent": "00-stale"},
                },
            }))
            .unwrap(),
        )
    }

    fn attribute(span: &opentelemetry_sdk::trace::SpanData, key: &str) -> Option<String> {
        span.attributes
            .iter()
            .find(|kv| kv.key.as_str() == key)
            .map(|kv| kv.value.as_str().into_owned())
    }

    /// With spans exported, a `tools/call` is an `execute_tool` child of the
    /// proxy span, and the gateway sees that span in the headers and `_meta`.
    #[test]
    fn a_tool_call_is_an_execute_tool_span_the_gateway_continues() {
        let exporter = opentelemetry_sdk::trace::InMemorySpanExporter::default();
        let provider = daimyo_telemetry::tracer_provider("daimyo-sidecar", exporter.clone());
        // With one dispatcher alive, tracing caches a callsite's interest
        // from whichever thread hits it first, and the proxy tests' servers
        // have no subscriber; a second one makes every thread ask this one.
        let _second = tracing::Dispatch::new(tracing::subscriber::NoSubscriber::default());
        let mut headers = traced_headers();
        let (body, proxy_id) = tracing::subscriber::with_default(
            daimyo_telemetry::subscriber("daimyo-sidecar", std::io::sink, Some(&provider)),
            || {
                tracing::callsite::rebuild_interest_cache();
                let proxy = tracing::info_span!("sidecar.proxy");
                daimyo_telemetry::set_remote_parent(&proxy, CALLER);
                let proxy_id = daimyo_telemetry::parse_traceparent(
                    &daimyo_telemetry::traceparent_of(&proxy).unwrap(),
                )
                .unwrap()
                .span_id();
                let (body, span) =
                    proxy.in_scope(|| trace_request(&mut headers, tool_call_body(), "web", RUN));
                let span = span.expect("a tools/call has a span");
                span.record("error.type", "tool_error");
                (body, proxy_id)
            },
        );
        provider.force_flush().unwrap();
        let spans = exporter.get_finished_spans().unwrap();
        let tool = spans
            .iter()
            .find(|span| span.name == "execute_tool browser_open")
            .expect("the tool span is exported");
        assert_eq!(tool.parent_span_id, proxy_id);
        for (key, value) in [
            ("gen_ai.operation.name", "execute_tool"),
            ("gen_ai.tool.name", "browser_open"),
            ("mcp.method.name", "tools/call"),
            ("gen_ai.conversation.id", RUN),
            ("daimyo.mcp.server", "web"),
            ("error.type", "tool_error"),
        ] {
            assert_eq!(attribute(tool, key).as_deref(), Some(value), "{key}");
        }

        let sent = headers.get("traceparent").unwrap().to_str().unwrap();
        let sent = daimyo_telemetry::parse_traceparent(sent).unwrap();
        assert_eq!(sent.span_id(), tool.span_context.span_id());
        assert_eq!(sent.trace_id(), tool.span_context.trace_id());
        assert_eq!(
            baggage_of(&headers),
            [&*format!("{CONVERSATION}={RUN}"), "other=1"]
        );
        assert!(headers.get("tracestate").is_none(), "the caller's is stale");
        assert_eq!(
            headers.get(header::CONTENT_LENGTH).unwrap(),
            &body.len().to_string()
        );

        let message: Value = serde_json::from_slice(&body).unwrap();
        let meta = &message["params"]["_meta"];
        assert_eq!(meta["progressToken"], 9, "other _meta keys stay");
        assert_eq!(
            meta["traceparent"],
            headers["traceparent"].to_str().unwrap()
        );
        assert_eq!(meta["baggage"], headers["baggage"].to_str().unwrap());
        assert_eq!(message["params"]["arguments"]["url"], "https://example.com");
    }

    /// Without exported spans the traceparent already on the request goes
    /// upstream, in `_meta` too, and every request names the run.
    #[test]
    fn without_exported_spans_the_parent_goes_upstream_and_names_the_run() {
        let mut headers = traced_headers();
        let (body, span) = trace_request(&mut headers, tool_call_body(), "web", RUN);
        assert!(span.is_some());
        assert_eq!(headers.get("traceparent").unwrap(), CALLER);
        let message: Value = serde_json::from_slice(&body).unwrap();
        assert_eq!(message["params"]["_meta"]["traceparent"], CALLER);
        assert_eq!(message["params"]["_meta"]["tracestate"], "caller=1");

        let mut headers = traced_headers();
        let initialize = Bytes::from_static(br#"{"jsonrpc":"2.0","id":1,"method":"initialize"}"#);
        let (body, span) = trace_request(&mut headers, initialize.clone(), "web", RUN);
        assert!(span.is_none(), "only tools/call is a tool span");
        assert_eq!(
            body, initialize,
            "other requests are forwarded byte for byte"
        );
        assert_eq!(
            baggage_of(&headers),
            [&*format!("{CONVERSATION}={RUN}"), "other=1"]
        );
    }
}

/// What the replay guard decided about one request (§8.7).
#[derive(Debug)]
pub enum GuardDecision {
    /// No interrupted call matches: forward the request.
    Pass,
    /// An interrupted call is not known to be safe: answer this JSON-RPC
    /// result instead of forwarding.
    Interrupt(Bytes),
}

/// The replay guard's verdict on one request (§8.7).
///
/// A request that is not JSON, or carries no `tools/call`, passes through. Each
/// `tools/call` that matches an interrupted call the guard still holds claims
/// it once. Peer annotations are advisory. An interrupted call gets a
/// structured result and no member of its batch is forwarded.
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
