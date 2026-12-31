//! Grant-scoped SEP-3415 (`io.modelcontextprotocol/events`) consumer client for
//! external MCP servers (including Meridian when an `McpGrant.url` points to it).
//!
//! Enforces `McpGrant::allows_event` before every call, prefers resumable
//! `events/stream` when permitted (`Auto`/`Stream`) and falls back to
//! `events/poll`, honoring provider pagination (`hasMore`), `nextPollMs`, and
//! `Retry-After` guidance. Never advances a cursor inside this client — the
//! caller commits deliveries/dispositions durably before persisting the cursor.

use std::time::Duration;

use chrono::{DateTime, Utc};
use daimyo_broker::SecretStore;
use daimyo_identity::TaskTokenIssuer;
use daimyo_types::crd::McpGrant;
use daimyo_types::events::{CloudEvent, EXT_EVENT_V1};
use daimyo_types::trigger_source::{DEFAULT_MCP_POLL_INTERVAL_SECS, McpEventMode, McpEventSource};
use futures::StreamExt;
use http::header::{ACCEPT, CONTENT_TYPE, HeaderName, HeaderValue, RETRY_AFTER};
use serde_json::{Map, Value, json};

use crate::call::{CallIdentity, resolve_grant_auth};

/// SEP-3415 protocol version advertised to upstream MCP event servers.
const MCP_EVENTS_PROTOCOL_VERSION: &str = "2026-07-28";
/// Default poll timeout per upstream request.
const DEFAULT_POLL_TIMEOUT: Duration = Duration::from_secs(30);
/// Maximum response body size read from a single poll response (4 MiB).
const MAX_POLL_BODY_BYTES: usize = 4 * 1024 * 1024;
/// Minimum clamped poll delay to avoid tight spinning.
const MIN_POLL_WAIT_MS: u64 = 100;
/// Maximum clamped poll delay (5 minutes).
const MAX_POLL_WAIT_MS: u64 = 300_000;

/// Errors returned by [`poll_mcp_events`] / [`stream_mcp_events_batch`].
#[derive(Clone, Debug, thiserror::Error)]
pub enum McpEventError {
    /// Grant does not allow the requested event or arguments.
    #[error("forbidden by grant: {0}")]
    Forbidden(String),
    /// Upstream reported cursor expiry / truncation / unsupported event.
    #[error("degraded ({code}): {message}")]
    Degraded {
        /// Stable machine-readable degraded reason.
        code: String,
        /// Human-readable message (secret-free).
        message: String,
    },
    /// Upstream asked us to retry after a delay (e.g. HTTP 429/503).
    #[error("retryable after {retry_after_ms}ms: {message}")]
    Retryable {
        /// Provider-recommended backoff in milliseconds.
        retry_after_ms: u64,
        /// Detail string.
        message: String,
    },
    /// Upstream does not support `events/stream` (caller should fall back to poll).
    #[error("stream unsupported: {0}")]
    StreamUnsupported(String),
}

/// One normalized event decoded from an upstream SEP-3415 response.
#[derive(Clone, Debug)]
pub struct UpstreamMcpEvent {
    /// Optional per-event cursor (present on `events/stream`, omitted on `events/poll`).
    pub cursor: Option<String>,
    /// Upstream event identifier (preserved for deduplication).
    pub upstream_id: String,
    /// Occurrence timestamp.
    pub occurred_at: DateTime<Utc>,
    /// Normalized CloudEvent preserving provenance and external trust payload.
    pub event: CloudEvent,
}

/// One page returned from `events/poll` or a bounded `events/stream` batch.
#[derive(Clone, Debug)]
pub struct McpEventBatch {
    /// Mode used (`"stream"` or `"poll"`).
    pub mode: &'static str,
    /// Events received in order.
    pub events: Vec<UpstreamMcpEvent>,
    /// Page-level cursor to persist **only after** every event in `events` is durably accounted for.
    pub next_cursor: Option<String>,
    /// Whether the upstream indicated more events are immediately queued.
    pub has_more: bool,
    /// Whether the upstream flagged truncation/gap (must surface as degraded!).
    pub truncated: bool,
    /// Provider-suggested delay before the next poll.
    pub next_poll_ms: u64,
}

/// Validates `grant.allows_event` strictly against `source.event` and `source.arguments`.
pub fn authorize_mcp_event(grant: &McpGrant, source: &McpEventSource) -> Result<(), McpEventError> {
    let args_map: Map<String, Value> = source
        .arguments
        .iter()
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect();
    if !grant.allows_event(&source.event, &args_map) {
        return Err(McpEventError::Forbidden(format!(
            "grant {:?} does not permit event {:?}",
            source.grant, source.event
        )));
    }
    Ok(())
}

/// Fetches one page of events according to `source.mode` (`Auto` tries stream
/// then falls back to poll if the upstream reports unsupported).
#[allow(clippy::too_many_arguments)]
pub async fn fetch_mcp_events(
    http: &reqwest::Client,
    secrets: &dyn SecretStore,
    org_openbao_path: Option<&str>,
    task_issuer: Option<&TaskTokenIssuer>,
    identity: Option<&CallIdentity>,
    grant: &McpGrant,
    source: &McpEventSource,
    cursor: Option<&str>,
    timeout: Duration,
) -> Result<McpEventBatch, McpEventError> {
    authorize_mcp_event(grant, source)?;
    match source.mode {
        McpEventMode::Poll => {
            poll_mcp_events(
                http,
                secrets,
                org_openbao_path,
                task_issuer,
                identity,
                grant,
                source,
                cursor,
                timeout,
            )
            .await
        }
        McpEventMode::Stream => {
            stream_mcp_events_batch(
                http,
                secrets,
                org_openbao_path,
                task_issuer,
                identity,
                grant,
                source,
                cursor,
                timeout,
            )
            .await
        }
        McpEventMode::Auto => {
            match stream_mcp_events_batch(
                http,
                secrets,
                org_openbao_path,
                task_issuer,
                identity,
                grant,
                source,
                cursor,
                timeout.min(Duration::from_secs(5)),
            )
            .await
            {
                Ok(batch) => Ok(batch),
                Err(McpEventError::StreamUnsupported(_)) => {
                    poll_mcp_events(
                        http,
                        secrets,
                        org_openbao_path,
                        task_issuer,
                        identity,
                        grant,
                        source,
                        cursor,
                        timeout,
                    )
                    .await
                }
                Err(other) => Err(other),
            }
        }
    }
}

/// Calls SEP-3415 `events/poll` against `grant.url`.
#[allow(clippy::too_many_arguments)]
pub async fn poll_mcp_events(
    http: &reqwest::Client,
    secrets: &dyn SecretStore,
    org_openbao_path: Option<&str>,
    task_issuer: Option<&TaskTokenIssuer>,
    identity: Option<&CallIdentity>,
    grant: &McpGrant,
    source: &McpEventSource,
    cursor: Option<&str>,
    timeout: Duration,
) -> Result<McpEventBatch, McpEventError> {
    authorize_mcp_event(grant, source)?;
    let auth = resolve_grant_auth(
        http,
        secrets,
        org_openbao_path,
        task_issuer,
        identity,
        grant.auth.as_ref(),
        &source.grant,
        timeout,
    )
    .await
    .map_err(|msg| McpEventError::Retryable {
        retry_after_ms: DEFAULT_MCP_POLL_INTERVAL_SECS * 1_000,
        message: format!("auth failed: {msg}"),
    })?;

    let mut params = json!({
        "name": source.event,
        "arguments": source.arguments,
        "maxEvents": source.max_events.unwrap_or(100).clamp(1, 500),
    });
    if let Some(c) = cursor {
        params["cursor"] = json!(c);
    }
    let body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "events/poll",
        "params": params,
    });

    let mut req = http
        .post(grant.url.clone())
        .timeout(
            timeout
                .max(DEFAULT_POLL_TIMEOUT)
                .min(Duration::from_secs(300)),
        )
        .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
        .header(ACCEPT, HeaderValue::from_static("application/json"))
        .header(
            HeaderName::from_static("mcp-protocol-version"),
            HeaderValue::from_static(MCP_EVENTS_PROTOCOL_VERSION),
        )
        .header(
            HeaderName::from_static("mcp-method"),
            HeaderValue::from_static("events/poll"),
        )
        .json(&body);
    if let Ok(name_val) = HeaderValue::from_str(&source.event) {
        req = req.header(HeaderName::from_static("mcp-name"), name_val);
    }
    if let Some((k, v)) = auth {
        req = req.header(k, v);
    }

    let resp = req.send().await.map_err(|err| McpEventError::Retryable {
        retry_after_ms: default_poll_ms(source),
        message: format!("upstream poll failed: {err}"),
    })?;
    let status = resp.status();
    let retry_ms = parse_retry_after_ms(resp.headers()).unwrap_or_else(|| default_poll_ms(source));
    if status == reqwest::StatusCode::TOO_MANY_REQUESTS
        || status == reqwest::StatusCode::SERVICE_UNAVAILABLE
        || status.is_server_error()
    {
        return Err(McpEventError::Retryable {
            retry_after_ms: retry_ms,
            message: format!("upstream HTTP {status}"),
        });
    }
    if status == reqwest::StatusCode::UNAUTHORIZED || status == reqwest::StatusCode::FORBIDDEN {
        return Err(McpEventError::Forbidden(format!("upstream HTTP {status}")));
    }
    if !status.is_success() {
        return Err(McpEventError::Degraded {
            code: format!("http_{}", status.as_u16()),
            message: format!("upstream poll returned HTTP {status}"),
        });
    }

    // Stream body incrementally and enforce the 4 MiB ceiling before buffering everything.
    let mut buf = Vec::new();
    let mut body_stream = resp.bytes_stream();
    while let Some(chunk) = body_stream.next().await {
        let chunk = chunk.map_err(|err| McpEventError::Retryable {
            retry_after_ms: retry_ms,
            message: format!("reading poll body failed: {err}"),
        })?;
        if buf.len().saturating_add(chunk.len()) > MAX_POLL_BODY_BYTES {
            return Err(McpEventError::Degraded {
                code: "response_too_large".into(),
                message: "upstream poll response exceeded 4 MiB limit".into(),
            });
        }
        buf.extend_from_slice(&chunk);
    }
    let envelope: Value = serde_json::from_slice(&buf).map_err(|err| McpEventError::Degraded {
        code: "invalid_json".into(),
        message: format!("upstream poll returned invalid JSON: {err}"),
    })?;
    if let Some(err) = envelope.get("error").filter(|v| !v.is_null()) {
        return Err(map_rpc_error(err));
    }
    let result = envelope.get("result").unwrap_or(&envelope);
    let raw_events = result
        .get("events")
        .and_then(Value::as_array)
        .cloned()
        .ok_or_else(|| McpEventError::Degraded {
            code: "invalid_response".into(),
            message: "upstream events/poll result is missing the `events` array".into(),
        })?;
    let mut events = Vec::with_capacity(raw_events.len());
    for (idx, item) in raw_events.into_iter().enumerate() {
        events.push(normalize_upstream_event(
            &source.grant,
            &source.event,
            item,
            idx,
        ));
    }
    let next_cursor = result
        .get("cursor")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let has_more = result
        .get("hasMore")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let truncated = result
        .get("truncated")
        .and_then(Value::as_bool)
        .unwrap_or(false);
    let next_poll_ms = result
        .get("nextPollMs")
        .and_then(Value::as_u64)
        .unwrap_or_else(|| {
            if has_more {
                200
            } else {
                default_poll_ms(source)
            }
        })
        .clamp(MIN_POLL_WAIT_MS, MAX_POLL_WAIT_MS);

    Ok(McpEventBatch {
        mode: "poll",
        events,
        next_cursor,
        has_more,
        truncated,
        next_poll_ms,
    })
}

/// Opens a bounded resumable SEP-3415 `events/stream` SSE read and collects
/// available events up to `max_events` or `window`.
#[allow(clippy::too_many_arguments)]
pub async fn stream_mcp_events_batch(
    http: &reqwest::Client,
    secrets: &dyn SecretStore,
    org_openbao_path: Option<&str>,
    task_issuer: Option<&TaskTokenIssuer>,
    identity: Option<&CallIdentity>,
    grant: &McpGrant,
    source: &McpEventSource,
    cursor: Option<&str>,
    window: Duration,
) -> Result<McpEventBatch, McpEventError> {
    authorize_mcp_event(grant, source)?;
    let auth = resolve_grant_auth(
        http,
        secrets,
        org_openbao_path,
        task_issuer,
        identity,
        grant.auth.as_ref(),
        &source.grant,
        window,
    )
    .await
    .map_err(|msg| McpEventError::Retryable {
        retry_after_ms: default_poll_ms(source),
        message: format!("auth failed: {msg}"),
    })?;

    let mut params = json!({
        "name": source.event,
        "arguments": source.arguments,
    });
    if let Some(c) = cursor {
        params["cursor"] = json!(c);
    }
    let body = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": "events/stream",
        "params": params,
    });

    let read_window = window
        .max(Duration::from_millis(500))
        .min(Duration::from_secs(55));
    let mut req = http
        .post(grant.url.clone())
        .timeout(read_window + Duration::from_secs(5))
        .header(CONTENT_TYPE, HeaderValue::from_static("application/json"))
        .header(
            ACCEPT,
            HeaderValue::from_static("text/event-stream, application/json"),
        )
        .header(
            HeaderName::from_static("mcp-protocol-version"),
            HeaderValue::from_static(MCP_EVENTS_PROTOCOL_VERSION),
        )
        .header(
            HeaderName::from_static("mcp-method"),
            HeaderValue::from_static("events/stream"),
        )
        .json(&body);
    if let Ok(name_val) = HeaderValue::from_str(&source.event) {
        req = req.header(HeaderName::from_static("mcp-name"), name_val);
    }
    if let Some((k, v)) = auth {
        req = req.header(k, v);
    }

    let resp = req.send().await.map_err(|err| McpEventError::Retryable {
        retry_after_ms: default_poll_ms(source),
        message: format!("upstream stream connect failed: {err}"),
    })?;
    let status = resp.status();
    let retry_ms = parse_retry_after_ms(resp.headers()).unwrap_or_else(|| default_poll_ms(source));
    if status == reqwest::StatusCode::NOT_FOUND
        || status == reqwest::StatusCode::METHOD_NOT_ALLOWED
        || status == reqwest::StatusCode::NOT_IMPLEMENTED
    {
        return Err(McpEventError::StreamUnsupported(format!("HTTP {status}")));
    }
    if status == reqwest::StatusCode::UNAUTHORIZED || status == reqwest::StatusCode::FORBIDDEN {
        return Err(McpEventError::Forbidden(format!("upstream HTTP {status}")));
    }
    if status == reqwest::StatusCode::TOO_MANY_REQUESTS || status.is_server_error() {
        return Err(McpEventError::Retryable {
            retry_after_ms: retry_ms,
            message: format!("upstream stream HTTP {status}"),
        });
    }
    let content_type = resp
        .headers()
        .get(CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_ascii_lowercase();
    if !content_type.contains("text/event-stream") {
        let bytes = resp.bytes().await.unwrap_or_default();
        if let Ok(env) = serde_json::from_slice::<Value>(&bytes)
            && let Some(err) = env.get("error").filter(|v| !v.is_null())
        {
            let code = err.get("code").and_then(Value::as_i64).unwrap_or_default();
            if code == -32601 || code == -32026 {
                return Err(McpEventError::StreamUnsupported(err.to_string()));
            }
            return Err(map_rpc_error(err));
        }
        return Err(McpEventError::StreamUnsupported(format!(
            "unexpected content-type {content_type:?}"
        )));
    }

    let max_events = source.max_events.unwrap_or(100).clamp(1, 500) as usize;
    let mut events = Vec::new();
    let mut next_cursor: Option<String> = None;
    let mut truncated = false;
    let mut buf = Vec::new();
    let mut stream = resp.bytes_stream();
    let deadline = tokio::time::Instant::now() + read_window;

    while events.len() < max_events {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        if remaining.is_zero() {
            break;
        }
        let next = match tokio::time::timeout(remaining, stream.next()).await {
            Ok(Some(Ok(chunk))) => chunk,
            Ok(Some(Err(err))) => {
                if !events.is_empty() {
                    break;
                }
                return Err(McpEventError::Retryable {
                    retry_after_ms: retry_ms,
                    message: format!("upstream stream interrupted: {err}"),
                });
            }
            Ok(None) | Err(_) => break,
        };
        buf.extend_from_slice(&next);
        while let Some(pos) = find_sse_boundary(&buf) {
            let frame = String::from_utf8_lossy(&buf[..pos]).into_owned();
            let skip = if buf[pos..].starts_with(b"\r\n\r\n") {
                4
            } else {
                2
            };
            buf.drain(..pos + skip);
            let Some(data) = extract_sse_data(&frame) else {
                continue;
            };
            let Ok(msg) = serde_json::from_str::<Value>(&data) else {
                continue;
            };
            let method = msg
                .get("method")
                .and_then(Value::as_str)
                .unwrap_or_default();
            let params = msg.get("params").cloned().unwrap_or(Value::Null);
            match method {
                "notifications/events/active" => {
                    if let Some(c) = params.get("cursor").and_then(Value::as_str) {
                        next_cursor = Some(c.to_owned());
                    }
                    if params.get("truncated").and_then(Value::as_bool) == Some(true) {
                        truncated = true;
                    }
                }
                "notifications/events/event" => {
                    let ev = normalize_upstream_event(
                        &source.grant,
                        &source.event,
                        params.clone(),
                        events.len(),
                    );
                    if let Some(c) = ev.cursor.clone() {
                        next_cursor = Some(c);
                    }
                    events.push(ev);
                }
                "notifications/events/terminated" => {
                    let detail = params.get("error").unwrap_or(&params).to_string();
                    return Err(McpEventError::Degraded {
                        code: "stream_terminated".into(),
                        message: detail,
                    });
                }
                "notifications/events/heartbeat" => {
                    // Heartbeats never emit business events or reset inactivity clocks.
                }
                _ => {}
            }
        }
        if buf.len() > MAX_POLL_BODY_BYTES {
            return Err(McpEventError::Degraded {
                code: "stream_buffer_overflow".into(),
                message: "upstream SSE frame exceeded 4 MiB limit".into(),
            });
        }
    }

    Ok(McpEventBatch {
        mode: "stream",
        has_more: events.len() >= max_events,
        events,
        next_cursor,
        truncated,
        next_poll_ms: default_poll_ms(source),
    })
}

fn find_sse_boundary(buf: &[u8]) -> Option<usize> {
    for i in 0..buf.len().saturating_sub(1) {
        if buf[i..].starts_with(b"\n\n") || (i + 3 < buf.len() && buf[i..].starts_with(b"\r\n\r\n"))
        {
            return Some(i);
        }
    }
    None
}

fn extract_sse_data(frame: &str) -> Option<String> {
    let mut lines = Vec::new();
    for line in frame.lines() {
        let line = line.trim_end_matches('\r');
        if let Some(rest) = line.strip_prefix("data:") {
            lines.push(rest.trim_start());
        }
    }
    if lines.is_empty() {
        None
    } else {
        Some(lines.join("\n"))
    }
}

fn normalize_upstream_event(
    grant: &str,
    event_name: &str,
    item: Value,
    index: usize,
) -> UpstreamMcpEvent {
    let cursor = item
        .get("cursor")
        .and_then(Value::as_str)
        .map(str::to_owned);
    let data = item.get("data").cloned().unwrap_or_else(|| item.clone());
    let upstream_id = item
        .get("eventId")
        .and_then(Value::as_str)
        .or_else(|| item.get("id").and_then(Value::as_str))
        .or_else(|| data.get("id").and_then(Value::as_str))
        .or(cursor.as_deref())
        .map(str::to_owned)
        .unwrap_or_else(|| format!("{grant}:{event_name}:{index}:{}", ulid::Ulid::generate()));
    let occurred_at = item
        .get("timestamp")
        .or_else(|| item.get("time"))
        .and_then(Value::as_str)
        .and_then(|s| DateTime::parse_from_rfc3339(s).ok())
        .map(|dt| dt.with_timezone(&Utc))
        .unwrap_or_else(Utc::now);
    let event_type = item
        .get("eventType")
        .and_then(Value::as_str)
        .or_else(|| data.get("eventType").and_then(Value::as_str))
        .unwrap_or(EXT_EVENT_V1)
        .to_owned();
    let sequence = item
        .get("sequence")
        .and_then(Value::as_i64)
        .or_else(|| data.get("sequence").and_then(Value::as_i64))
        .unwrap_or(0);
    let mut event = CloudEvent::new(
        format!("/mcp/{grant}"),
        format!("events/{event_name}"),
        &event_type,
        sequence,
        data,
    );
    event.id = upstream_id.clone();
    event.time = occurred_at;
    UpstreamMcpEvent {
        cursor,
        upstream_id,
        occurred_at,
        event,
    }
}

fn map_rpc_error(err: &Value) -> McpEventError {
    let code = err.get("code").and_then(Value::as_i64).unwrap_or_default();
    let msg = err
        .get("message")
        .and_then(Value::as_str)
        .unwrap_or("upstream error")
        .to_owned();
    match code {
        -32024 => McpEventError::Forbidden(msg),
        -32026 | -32601 => McpEventError::Degraded {
            code: "unsupported".into(),
            message: msg,
        },
        -32025 => McpEventError::Retryable {
            retry_after_ms: 5_000,
            message: msg,
        },
        -32023 => McpEventError::Degraded {
            code: "not_found".into(),
            message: msg,
        },
        _ => McpEventError::Degraded {
            code: format!("rpc_{code}"),
            message: msg,
        },
    }
}

fn parse_retry_after_ms(headers: &http::HeaderMap) -> Option<u64> {
    let raw = headers.get(RETRY_AFTER)?.to_str().ok()?.trim();
    let secs: u64 = raw.parse().ok()?;
    Some((secs * 1_000).clamp(MIN_POLL_WAIT_MS, MAX_POLL_WAIT_MS))
}

fn default_poll_ms(source: &McpEventSource) -> u64 {
    source
        .poll_interval
        .map(|d| d.as_secs() * 1_000)
        .unwrap_or(DEFAULT_MCP_POLL_INTERVAL_SECS * 1_000)
        .clamp(MIN_POLL_WAIT_MS, MAX_POLL_WAIT_MS)
}
