//! The MCP grant's tool allowlist, enforced on `tools/list` and `tools/call`
//! (§9.1).
//!
//! A grant that sets `tools` only forwards JSON-RPC traffic the allowlist
//! permits:
//!
//! - `tools/call` for a name outside the allowlist is answered locally with
//!   JSON-RPC error -32001, naming the tool, without contacting upstream.
//! - `tools/list` responses — JSON or SSE-framed — are filtered to the
//!   allowed tools, so the agent never learns the rest exist.
//!
//! Everything else passes through untouched. With no allowlist the module is
//! not consulted at all, so SSE and JSON responses stream unbuffered.

use bytes::{BufMut, Bytes, BytesMut};
use http::{Request, Response, StatusCode, header};
use http_body_util::{BodyExt, Full};
use hyper::body::{Body, Frame, Incoming, SizeHint};
use serde_json::Value;

use crate::proxy::ProxyBody;

/// JSON-RPC error code for a tool outside the grant's allowlist (§9.1).
pub const TOOL_DENIED: i64 = -32001;

/// The JSON-RPC method whose responses carry the tool list.
const METHOD_TOOLS_CALL: &str = "tools/call";

/// How large a request or JSON response body may be to inspect (§9.1 tools
/// lists are small; anything bigger is refused rather than truncated).
const BODY_LIMIT: usize = 4 * 1024 * 1024;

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

/// Filters `result.tools` arrays out of one JSON-RPC message (or batch).
///
/// `None` means nothing changed; the caller forwards the original bytes.
pub fn filter_json_response(tools: &[String], body: &[u8]) -> Option<Bytes> {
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
        .map(|entry| match filter_tools_value(tools, &entry) {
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

/// Filters the `result.tools` array of one response entry, or `None`.
fn filter_tools_value(tools: &[String], entry: &Value) -> Option<Value> {
    let list = entry
        .get("result")
        .and_then(|result| result.get("tools"))
        .and_then(Value::as_array)?;
    let kept: Vec<Value> = list
        .iter()
        .filter(|tool| {
            tool.get("name")
                .and_then(Value::as_str)
                .is_some_and(|name| allowed(tools, name))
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

/// Forwards one MCP request with the allowlist enforced (§9.1).
///
/// `tools` is non-empty (the caller checked). The request body is read
/// whole (bounded) so denied calls can be answered locally; JSON responses
/// are read whole to filter `tools/list`, and SSE responses stream through
/// [`FilteredSseBody`], one frame at a time.
pub async fn forward_filtered(
    route: &crate::config::ProxyRoute,
    target: &str,
    client: &crate::proxy::BufferedClient,
    request: Request<Incoming>,
    tools: Vec<String>,
    method: http::Method,
    started: std::time::Instant,
) -> Response<ProxyBody> {
    let (mut parts, body) = request.into_parts();
    let Some(bytes) = read_bounded(body).await else {
        crate::proxy::record(&method, target, StatusCode::PAYLOAD_TOO_LARGE, 0, started);
        return too_large();
    };
    if let Verdict::Denied(errors) = check_request(&tools, &bytes) {
        // A denied call never reaches the upstream.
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
    let mut upstream = Request::from_parts(parts, Full::new(bytes.clone()));
    match crate::proxy::join_upstream(&route.upstream, target) {
        Ok(uri) => *upstream.uri_mut() = uri,
        Err(error) => {
            crate::proxy::record(&method, target, StatusCode::BAD_GATEWAY, 0, started);
            tracing::debug!(error = %error, "rejecting request with an unjoinable target");
            return crate::proxy::problem(StatusCode::BAD_GATEWAY, "bad gateway");
        }
    };

    let response = match client.request(upstream).await {
        Ok(response) => response,
        Err(error) => {
            crate::proxy::record(&method, target, StatusCode::BAD_GATEWAY, 0, started);
            tracing::debug!(error = %error, "upstream request failed");
            return crate::proxy::problem(StatusCode::BAD_GATEWAY, "bad gateway");
        }
    };
    let status = response.status();
    let content_type = response
        .headers()
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    if content_type.starts_with("text/event-stream") {
        let body = FilteredSseBody::new(response.into_body(), tools);
        let mut filtered = Response::builder()
            .status(status)
            .body(ProxyBody::filtered(body))
            .expect("static response is valid");
        filtered
            .headers_mut()
            .insert(header::CONTENT_TYPE, content_type.parse().unwrap());
        return filtered;
    }
    let (mut parts, body) = response.into_parts();
    let bytes = read_json_body(body).await;
    let filtered = bytes
        .as_deref()
        .and_then(|bytes| filter_json_response(&tools, bytes));
    match filtered {
        Some(filtered) => {
            parts.headers.insert(
                header::CONTENT_LENGTH,
                filtered.len().to_string().parse().unwrap(),
            );
            Response::from_parts(parts, ProxyBody::once(filtered))
        }
        None => {
            let body = match bytes {
                Some(bytes) => ProxyBody::once(bytes),
                None => ProxyBody::empty(),
            };
            Response::from_parts(parts, body)
        }
    }
}

/// A streaming SSE body whose `data:` frames are filtered as they arrive.
///
/// Bytes are buffered only until one complete SSE frame (`\n\n`) is
/// available; frames are re-emitted (or passed through) one at a time. A
/// frame that is not JSON, or whose JSON holds no `result.tools`, passes
/// through verbatim, so keep-alives and notifications stream untouched.
pub struct FilteredSseBody {
    inner: Incoming,
    tools: Vec<String>,
    /// Bytes not yet forming a complete frame.
    partial: BytesMut,
    /// Filtered frames ready to emit.
    queue: std::collections::VecDeque<Bytes>,
    /// The upstream finished; `partial` holds the tail to flush.
    done: bool,
}

impl FilteredSseBody {
    /// Wraps `inner`; `tools` empty disables filtering.
    pub fn new(inner: Incoming, tools: Vec<String>) -> Self {
        Self {
            inner,
            tools,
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

    /// Filters one complete SSE frame, or `None` to pass it through.
    fn filter_frame(&self, frame: &[u8]) -> Option<Bytes> {
        let data = sse_data(frame)?;
        let filtered = filter_json_response(&self.tools, &data)?;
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

    fn size_hint(&self) -> SizeHint {
        self.inner.size_hint()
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
}
