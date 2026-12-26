//! Built-in workload `sandbox_*` MCP tools (WS-9 Item #2).
//!
//! Both `daimyo-sidecar` (`/daimyo/mcp`) and `daimyo-molecule` (`mcp__daimyo__*`)
//! advertise these 5 tools strictly when [`GrantsFile::sandboxes`] is non-empty
//! (non-external workloads granted at least one `SandboxClass`). Every request
//! goes through the Daimyo REST API (`/v1/orgs/{org}/sandboxes`,
//! `/v1/sandboxes/{id}/exec`, `/v1/sandboxes/{id}/files/{path}`,
//! `/v1/sandboxes/{id}`), where Cedar `baseline-task-sandboxes` enforces org,
//! class, and workload ownership server-side.

use std::collections::BTreeMap;
use std::sync::OnceLock;
use std::time::Duration;

use daimyo_exec::proto::{ExecOutcome, push_tail_capped};
use daimyo_types::grants::GrantsFile;
use futures_util::StreamExt;
use serde_json::{Map, Value, json};

use crate::api::{ApiEndpoint, api_json, checked_response};

/// Create a sandbox from one of the workload's granted `SandboxClass`es.
pub const SANDBOX_CREATE_TOOL: &str = "sandbox_create";
/// Execute a command inside a sandbox and collect bounded stdout/stderr/exit status.
pub const SANDBOX_EXEC_TOOL: &str = "sandbox_exec";
/// Read a bounded slice of a workspace-relative file inside a sandbox.
pub const SANDBOX_READ_FILE_TOOL: &str = "sandbox_read_file";
/// Write UTF-8 text into a workspace-relative file inside a sandbox.
pub const SANDBOX_WRITE_FILE_TOOL: &str = "sandbox_write_file";
/// Delete a sandbox owned by this workload.
pub const SANDBOX_DELETE_TOOL: &str = "sandbox_delete";

/// All 5 built-in sandbox tool names (without `mcp__daimyo__` prefix).
pub const SANDBOX_TOOLS: &[&str] = &[
    SANDBOX_CREATE_TOOL,
    SANDBOX_EXEC_TOOL,
    SANDBOX_READ_FILE_TOOL,
    SANDBOX_WRITE_FILE_TOOL,
    SANDBOX_DELETE_TOOL,
];

/// Maximum stdout bytes retained from a single `sandbox_exec` call.
const MAX_EXEC_STDOUT_BYTES: usize = 64 * 1024;
/// Maximum stderr bytes retained from a single `sandbox_exec` call.
const MAX_EXEC_STDERR_BYTES: usize = 16 * 1024;
/// Default bytes returned by `sandbox_read_file`.
const DEFAULT_READ_FILE_LIMIT: usize = 32 * 1024;
/// Maximum bytes returned by a single `sandbox_read_file` call.
const MAX_READ_FILE_LIMIT: usize = 64 * 1024;
/// Maximum UTF-8 bytes accepted by a single `sandbox_write_file` call.
const MAX_WRITE_FILE_BYTES: usize = 1024 * 1024;
/// Upper bound for `sandbox_create` (covers cold Kata VM boot + pull).
const SANDBOX_CREATE_TIMEOUT: Duration = Duration::from_secs(180);
/// Upper bound for file I/O and delete control requests.
const SANDBOX_CONTROL_TIMEOUT: Duration = Duration::from_secs(60);
/// Default command timeout used to bound the client HTTP request when
/// `timeoutSeconds` is omitted.
const DEFAULT_EXEC_TIMEOUT_SECS: u64 = 600;
/// Maximum `timeoutSeconds` accepted on `sandbox_exec`.
const MAX_EXEC_TIMEOUT_SECS: u64 = 3600;
/// Grace buffer added to `timeoutSeconds` so the server's exit SSE event
/// arrives before the HTTP client aborts the stream.
const EXEC_STREAM_GRACE_SECS: u64 = 60;

static SANDBOX_HTTP_CLIENT: OnceLock<reqwest::Client> = OnceLock::new();

/// Shared HTTP client for sandbox control and long-lived SSE `exec` streams.
///
/// Uses a bounded connect timeout and leaves per-request timeouts to each
/// sandbox operation so multi-minute `sandbox_exec` streams are never cut
/// short by a 60-second memory-sync client timeout.
pub fn sandbox_http_client() -> &'static reqwest::Client {
    SANDBOX_HTTP_CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .connect_timeout(Duration::from_secs(15))
            .build()
            .expect("the sandbox http client builds")
    })
}

/// Whether `name` is one of the built-in sandbox tools (bare name without prefix).
pub fn is_sandbox_tool(name: &str) -> bool {
    SANDBOX_TOOLS.contains(&name)
}

/// Returns MCP `tools/list` definitions for all 5 sandbox tools, advertising
/// `allowed_classes` in `sandbox_create`'s schema.
pub fn tools(allowed_classes: &[String]) -> Vec<Value> {
    let class_schema = if allowed_classes.is_empty() {
        json!({
            "type": "string",
            "minLength": 1,
            "description": "SandboxClass name to instantiate."
        })
    } else {
        json!({
            "type": "string",
            "enum": allowed_classes,
            "description": format!(
                "Granted SandboxClass name to instantiate (allowed: {}).",
                allowed_classes.join(", ")
            )
        })
    };

    vec![
        json!({
            "name": SANDBOX_CREATE_TOOL,
            "description": "Create an isolated sandbox from one of the SandboxClasses granted to this workload. Returns `{id, state, class, image, owner, expiresAt, labels}`.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "class": class_schema,
                    "image": {
                        "type": ["string", "null"],
                        "description": "Optional digest-pinned image override when the class uses `imageRepository`."
                    },
                    "ttl": {
                        "type": ["string", "null"],
                        "description": "Optional lifetime as a Kubernetes-style duration (e.g. `30m`, `1h`)."
                    },
                    "labels": {
                        "type": ["object", "null"],
                        "description": "Optional caller-supplied labels stored on the sandbox."
                    },
                    "idempotencyKey": {
                        "type": ["string", "null"],
                        "description": "Optional idempotency key so retries resolve to the same sandbox."
                    }
                },
                "required": ["class"],
                "additionalProperties": false
            }
        }),
        json!({
            "name": SANDBOX_EXEC_TOOL,
            "description": "Execute a command inside an owned sandbox and return `{exitCode, timedOut, truncated, stdout, stderr}` (stdout capped at 64 KiB, stderr at 16 KiB). Pass `command` as an argv array `[\"cmd\", \"arg1\"]` or set `shell: true` (or pass a single string) to run via `bash -lc`.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "sandboxId": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Identifier of the sandbox returned by `sandbox_create`."
                    },
                    "command": {
                        "oneOf": [
                            { "type": "array", "items": { "type": "string" }, "minItems": 1 },
                            { "type": "string", "minLength": 1 }
                        ],
                        "description": "Argv array (no shell) or shell command string (executed via `bash -lc`)."
                    },
                    "shell": {
                        "type": ["boolean", "null"],
                        "description": "When true, wraps `command` under `bash -lc` so login/BASH_ENV initialization runs."
                    },
                    "cwd": {
                        "type": ["string", "null"],
                        "description": "Optional working directory relative to `/workspace`."
                    },
                    "env": {
                        "type": ["object", "null"],
                        "additionalProperties": { "type": "string" },
                        "description": "Optional environment variables added to the command."
                    },
                    "timeoutSeconds": {
                        "type": ["integer", "null"],
                        "minimum": 1,
                        "maximum": 3600,
                        "description": "Optional timeout in seconds."
                    }
                },
                "required": ["sandboxId", "command"],
                "additionalProperties": false
            }
        }),
        json!({
            "name": SANDBOX_READ_FILE_TOOL,
            "description": "Read a bounded UTF-8 slice of a workspace-relative file inside an owned sandbox (useful for inspecting large tool outputs written under `/workspace`).",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "sandboxId": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Identifier of the sandbox."
                    },
                    "path": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Workspace-relative file path (must not start with `/` or contain `..`)."
                    },
                    "offset": {
                        "type": ["integer", "null"],
                        "minimum": 0,
                        "description": "Byte offset into the file (default 0)."
                    },
                    "limit": {
                        "type": ["integer", "null"],
                        "minimum": 1,
                        "maximum": 65536,
                        "description": "Maximum bytes to return (default 32768, max 65536)."
                    }
                },
                "required": ["sandboxId", "path"],
                "additionalProperties": false
            }
        }),
        json!({
            "name": SANDBOX_WRITE_FILE_TOOL,
            "description": "Write UTF-8 text into a workspace-relative file inside an owned sandbox.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "sandboxId": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Identifier of the sandbox."
                    },
                    "path": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Workspace-relative file path (must not start with `/` or contain `..`)."
                    },
                    "content": {
                        "type": "string",
                        "description": "UTF-8 file contents to write (<= 1 MiB)."
                    }
                },
                "required": ["sandboxId", "path", "content"],
                "additionalProperties": false
            }
        }),
        json!({
            "name": SANDBOX_DELETE_TOOL,
            "description": "Delete an owned sandbox immediately when finished.",
            "inputSchema": {
                "type": "object",
                "properties": {
                    "sandboxId": {
                        "type": "string",
                        "minLength": 1,
                        "description": "Identifier of the sandbox to delete."
                    }
                },
                "required": ["sandboxId"],
                "additionalProperties": false
            }
        }),
    ]
}

/// Dispatches one built-in sandbox tool call against the Daimyo REST API.
pub async fn call(
    client: &reqwest::Client,
    endpoint: &ApiEndpoint,
    grants: &GrantsFile,
    name: &str,
    arguments: Option<&Value>,
) -> Result<String, String> {
    if grants.sandboxes.is_empty() {
        return Err(format!("'{name}' is not granted to this workload"));
    }
    let args = arguments
        .and_then(Value::as_object)
        .ok_or_else(|| "arguments must be an object".to_owned())?;
    match name {
        SANDBOX_CREATE_TOOL => call_create(client, endpoint, grants, args).await,
        SANDBOX_EXEC_TOOL => call_exec(client, endpoint, args).await,
        SANDBOX_READ_FILE_TOOL => call_read_file(client, endpoint, args).await,
        SANDBOX_WRITE_FILE_TOOL => call_write_file(client, endpoint, args).await,
        SANDBOX_DELETE_TOOL => call_delete(client, endpoint, args).await,
        other => Err(format!("unknown sandbox tool '{other}'")),
    }
}

fn resolve_org(grants: &GrantsFile) -> Result<&str, String> {
    grants
        .org
        .as_deref()
        .filter(|s| !s.trim().is_empty())
        .or_else(|| {
            grants
                .tool_policies
                .as_ref()
                .map(|p| p.context.org.as_str())
                .filter(|s| !s.trim().is_empty())
        })
        .or_else(|| {
            grants
                .calls
                .first()
                .map(|c| c.org.as_str())
                .filter(|s| !s.trim().is_empty())
        })
        .ok_or_else(|| "workload grants carry no organization name for sandbox creation".to_owned())
}

fn require_non_empty_str<'a>(
    args: &'a Map<String, Value>,
    camel: &str,
    snake: Option<&str>,
) -> Result<&'a str, String> {
    args.get(camel)
        .or_else(|| snake.and_then(|s| args.get(s)))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .ok_or_else(|| format!("{camel} must be a non-empty string"))
}

fn validate_sandbox_id(id: &str) -> Result<&str, String> {
    if id.is_empty()
        || id.contains('/')
        || id.contains('\\')
        || id.contains("..")
        || id.chars().any(char::is_whitespace)
    {
        return Err(format!("invalid sandboxId '{id}'"));
    }
    Ok(id)
}

fn encode_workspace_path(raw: &str) -> Result<String, String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.starts_with('/') || trimmed.contains('\\') {
        return Err("path must be a non-empty workspace-relative path".to_owned());
    }
    let mut encoded = Vec::new();
    for seg in trimmed.split('/') {
        if seg.is_empty() || seg == "." || seg == ".." {
            return Err(format!("invalid path segment '{seg}' in workspace path"));
        }
        encoded.push(percent_encode_segment(seg));
    }
    Ok(encoded.join("/"))
}

fn percent_encode_segment(seg: &str) -> String {
    let mut out = String::with_capacity(seg.len());
    for byte in seg.bytes() {
        if byte.is_ascii_alphanumeric() || matches!(byte, b'-' | b'_' | b'.' | b'~') {
            out.push(byte as char);
        } else {
            out.push_str(&format!("%{byte:02X}"));
        }
    }
    out
}

async fn call_create(
    client: &reqwest::Client,
    endpoint: &ApiEndpoint,
    grants: &GrantsFile,
    args: &Map<String, Value>,
) -> Result<String, String> {
    let class = require_non_empty_str(args, "class", None)?;
    if !grants.sandboxes.iter().any(|allowed| allowed == class) {
        return Err(format!(
            "sandbox class '{class}' is not granted to this workload (allowed: {})",
            grants.sandboxes.join(", ")
        ));
    }
    let org = resolve_org(grants)?;

    let mut body = Map::new();
    body.insert("class".to_owned(), Value::String(class.to_owned()));
    if let Some(image) = args
        .get("image")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        body.insert("image".to_owned(), Value::String(image.to_owned()));
    }
    if let Some(ttl) = args
        .get("ttl")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        body.insert("ttl".to_owned(), Value::String(ttl.to_owned()));
    }
    if let Some(labels) = args.get("labels").filter(|v| !v.is_null()) {
        body.insert("labels".to_owned(), labels.clone());
    }

    let path = format!("v1/orgs/{}/sandboxes", percent_encode_segment(org));
    let mut req = endpoint
        .post(client, &path)?
        .timeout(SANDBOX_CREATE_TIMEOUT)
        .json(&Value::Object(body));
    if let Some(idem) = args
        .get("idempotencyKey")
        .or_else(|| args.get("idempotency_key"))
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        req = req.header("Idempotency-Key", idem);
    }
    let res = api_json(req).await?;
    serde_json::to_string_pretty(&res).map_err(|err| err.to_string())
}

fn parse_exec_command(args: &Map<String, Value>) -> Result<Vec<String>, String> {
    let shell = args.get("shell").and_then(Value::as_bool).unwrap_or(false);
    let Some(raw) = args.get("command") else {
        return Err("command is required".to_owned());
    };
    match raw {
        Value::String(cmd) => {
            let trimmed = cmd.trim();
            if trimmed.is_empty() {
                return Err("command must not be empty".to_owned());
            }
            Ok(vec![
                "bash".to_owned(),
                "-lc".to_owned(),
                trimmed.to_owned(),
            ])
        }
        Value::Array(items) => {
            let mut argv = Vec::with_capacity(items.len());
            for item in items {
                let s = item
                    .as_str()
                    .ok_or_else(|| "command array entries must be strings".to_owned())?;
                if s.is_empty() {
                    return Err("command arguments must not be empty".to_owned());
                }
                argv.push(s.to_owned());
            }
            if argv.is_empty() {
                return Err("command must not be empty".to_owned());
            }
            if shell && argv.len() == 1 {
                Ok(vec!["bash".to_owned(), "-lc".to_owned(), argv.remove(0)])
            } else {
                Ok(argv)
            }
        }
        _ => Err("command must be a non-empty array of strings or a string".to_owned()),
    }
}

struct ExecCollector {
    stdout: Vec<u8>,
    stderr: Vec<u8>,
    stdout_dropped: u64,
    stderr_dropped: u64,
    outcome: Option<ExecOutcome>,
}

impl ExecCollector {
    fn new() -> Self {
        Self {
            stdout: Vec::new(),
            stderr: Vec::new(),
            stdout_dropped: 0,
            stderr_dropped: 0,
            outcome: None,
        }
    }

    fn decode_chunk(val: &Value) -> Vec<u8> {
        let Some(data) = val.get("data").and_then(Value::as_str) else {
            return Vec::new();
        };
        if val.get("encoding").and_then(Value::as_str) == Some("base64") {
            use base64::Engine as _;
            base64::engine::general_purpose::STANDARD
                .decode(data.as_bytes())
                .unwrap_or_else(|_| data.as_bytes().to_vec())
        } else {
            data.as_bytes().to_vec()
        }
    }

    fn ingest_data_line(&mut self, json_str: &str) {
        let Ok(val) = serde_json::from_str::<Value>(json_str) else {
            return;
        };
        match val.get("type").and_then(Value::as_str) {
            Some("stdout") => {
                let bytes = Self::decode_chunk(&val);
                push_tail_capped(
                    &mut self.stdout,
                    &bytes,
                    MAX_EXEC_STDOUT_BYTES,
                    &mut self.stdout_dropped,
                );
            }
            Some("stderr") => {
                let bytes = Self::decode_chunk(&val);
                push_tail_capped(
                    &mut self.stderr,
                    &bytes,
                    MAX_EXEC_STDERR_BYTES,
                    &mut self.stderr_dropped,
                );
            }
            Some("exit") => {
                let timed_out = val
                    .get("timedOut")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
                let exit_code = val
                    .get("exitCode")
                    .and_then(Value::as_i64)
                    .and_then(|n| i32::try_from(n).ok());
                let signal = val
                    .get("signal")
                    .and_then(Value::as_i64)
                    .and_then(|n| i32::try_from(n).ok());
                self.outcome = Some(if timed_out {
                    ExecOutcome::TimedOut
                } else if let Some(sig) = signal {
                    ExecOutcome::Signaled(sig)
                } else if let Some(code) = exit_code {
                    ExecOutcome::Exited(code)
                } else {
                    ExecOutcome::Lost("exec ended without exit code or signal".to_owned())
                });
            }
            _ => {}
        }
    }

    fn truncated(&self) -> bool {
        self.stdout_dropped > 0 || self.stderr_dropped > 0
    }
}

async fn call_exec(
    client: &reqwest::Client,
    endpoint: &ApiEndpoint,
    args: &Map<String, Value>,
) -> Result<String, String> {
    let sandbox_id = validate_sandbox_id(require_non_empty_str(
        args,
        "sandboxId",
        Some("sandbox_id"),
    )?)?;
    let command = parse_exec_command(args)?;

    let mut body = Map::new();
    body.insert(
        "command".to_owned(),
        Value::Array(command.into_iter().map(Value::String).collect()),
    );
    if let Some(cwd) = args
        .get("cwd")
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        body.insert("cwd".to_owned(), Value::String(cwd.to_owned()));
    }
    if let Some(env_obj) = args.get("env").and_then(Value::as_object) {
        let mut env_map = BTreeMap::new();
        for (k, v) in env_obj {
            let s = v
                .as_str()
                .ok_or_else(|| format!("env.{k} must be a string"))?;
            env_map.insert(k.clone(), s.to_owned());
        }
        body.insert(
            "env".to_owned(),
            serde_json::to_value(env_map).map_err(|err| err.to_string())?,
        );
    }
    let exec_timeout_secs = if let Some(timeout) = args
        .get("timeoutSeconds")
        .or_else(|| args.get("timeout_seconds"))
        .and_then(Value::as_u64)
    {
        let bounded = timeout.clamp(1, MAX_EXEC_TIMEOUT_SECS);
        body.insert("timeoutSeconds".to_owned(), Value::Number(bounded.into()));
        bounded
    } else {
        DEFAULT_EXEC_TIMEOUT_SECS
    };

    let path = format!("v1/sandboxes/{sandbox_id}/exec");
    let response = endpoint
        .post(client, &path)?
        .timeout(Duration::from_secs(
            exec_timeout_secs.saturating_add(EXEC_STREAM_GRACE_SECS),
        ))
        .json(&Value::Object(body))
        .send()
        .await
        .map_err(|err| err.to_string())?;
    let response = checked_response(response).await?;

    let mut collector = ExecCollector::new();
    let mut stream = response.bytes_stream();
    let mut pending = String::new();
    while let Some(chunk) = stream.next().await {
        let chunk = chunk.map_err(|err| format!("sandbox exec stream read failed: {err}"))?;
        pending.push_str(&String::from_utf8_lossy(&chunk));
        while let Some(nl) = pending.find('\n') {
            let line = pending[..nl].trim_end_matches('\r').to_owned();
            pending.drain(..=nl);
            if let Some(data) = line.strip_prefix("data:") {
                let trimmed = data.trim();
                if !trimmed.is_empty() {
                    collector.ingest_data_line(trimmed);
                }
            }
        }
    }
    if let Some(data) = pending.trim().strip_prefix("data:") {
        let trimmed = data.trim();
        if !trimmed.is_empty() {
            collector.ingest_data_line(trimmed);
        }
    }

    let outcome = collector.outcome.clone();
    let exit_code = outcome.as_ref().and_then(ExecOutcome::exit_code);
    let signal = outcome.as_ref().and_then(ExecOutcome::signal);
    let timed_out = outcome.as_ref().is_some_and(ExecOutcome::is_timed_out);
    serde_json::to_string_pretty(&json!({
        "sandboxId": sandbox_id,
        "outcome": outcome,
        "exitCode": exit_code,
        "signal": signal,
        "timedOut": timed_out,
        "truncated": collector.truncated(),
        "stdoutDroppedBytes": collector.stdout_dropped,
        "stderrDroppedBytes": collector.stderr_dropped,
        "stdout": String::from_utf8_lossy(&collector.stdout),
        "stderr": String::from_utf8_lossy(&collector.stderr),
    }))
    .map_err(|err| err.to_string())
}

async fn call_read_file(
    client: &reqwest::Client,
    endpoint: &ApiEndpoint,
    args: &Map<String, Value>,
) -> Result<String, String> {
    let sandbox_id = validate_sandbox_id(require_non_empty_str(
        args,
        "sandboxId",
        Some("sandbox_id"),
    )?)?;
    let raw_path = require_non_empty_str(args, "path", None)?;
    let encoded_path = encode_workspace_path(raw_path)?;
    let offset = args.get("offset").and_then(Value::as_u64).unwrap_or(0) as usize;
    let limit = (args
        .get("limit")
        .and_then(Value::as_u64)
        .unwrap_or(DEFAULT_READ_FILE_LIMIT as u64) as usize)
        .clamp(1, MAX_READ_FILE_LIMIT);

    let path = format!("v1/sandboxes/{sandbox_id}/files/{encoded_path}");
    let response = endpoint
        .get(client, &path)?
        .timeout(SANDBOX_CONTROL_TIMEOUT)
        .send()
        .await
        .map_err(|err| err.to_string())?;
    let bytes = checked_response(response)
        .await?
        .bytes()
        .await
        .map_err(|err| err.to_string())?;

    let total_bytes = bytes.len();
    let start = offset.min(total_bytes);
    let end = start.saturating_add(limit).min(total_bytes);
    let content = String::from_utf8_lossy(&bytes[start..end]).into_owned();

    serde_json::to_string_pretty(&json!({
        "sandboxId": sandbox_id,
        "path": raw_path,
        "offset": start,
        "totalBytes": total_bytes,
        "truncated": end < total_bytes,
        "content": content,
    }))
    .map_err(|err| err.to_string())
}

async fn call_write_file(
    client: &reqwest::Client,
    endpoint: &ApiEndpoint,
    args: &Map<String, Value>,
) -> Result<String, String> {
    let sandbox_id = validate_sandbox_id(require_non_empty_str(
        args,
        "sandboxId",
        Some("sandbox_id"),
    )?)?;
    let raw_path = require_non_empty_str(args, "path", None)?;
    let encoded_path = encode_workspace_path(raw_path)?;
    let content = args
        .get("content")
        .and_then(Value::as_str)
        .ok_or_else(|| "content must be a string".to_owned())?;
    if content.len() > MAX_WRITE_FILE_BYTES {
        return Err(format!(
            "content exceeds maximum {MAX_WRITE_FILE_BYTES} bytes"
        ));
    }

    let path = format!("v1/sandboxes/{sandbox_id}/files/{encoded_path}");
    let response = endpoint
        .put(client, &path)?
        .timeout(SANDBOX_CONTROL_TIMEOUT)
        .header("content-type", "application/octet-stream")
        .body(content.as_bytes().to_vec())
        .send()
        .await
        .map_err(|err| err.to_string())?;
    checked_response(response).await?;

    serde_json::to_string_pretty(&json!({
        "sandboxId": sandbox_id,
        "path": raw_path,
        "bytesWritten": content.len(),
    }))
    .map_err(|err| err.to_string())
}

async fn call_delete(
    client: &reqwest::Client,
    endpoint: &ApiEndpoint,
    args: &Map<String, Value>,
) -> Result<String, String> {
    let sandbox_id = validate_sandbox_id(require_non_empty_str(
        args,
        "sandboxId",
        Some("sandbox_id"),
    )?)?;
    let path = format!("v1/sandboxes/{sandbox_id}");
    let response = endpoint
        .delete(client, &path)?
        .timeout(SANDBOX_CONTROL_TIMEOUT)
        .send()
        .await
        .map_err(|err| err.to_string())?;
    checked_response(response).await?;

    serde_json::to_string_pretty(&json!({
        "deleted": true,
        "sandboxId": sandbox_id,
    }))
    .map_err(|err| err.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use daimyo_types::ids::TaskId;
    use daimyo_types::workload::Workload;

    #[test]
    fn encodes_relative_workspace_paths_and_rejects_traversal() {
        assert_eq!(
            encode_workspace_path("out/results 1.jsonl").unwrap(),
            "out/results%201.jsonl"
        );
        assert!(encode_workspace_path("/etc/passwd").is_err());
        assert!(encode_workspace_path("../secret").is_err());
        assert!(encode_workspace_path("a/../b").is_err());
    }

    #[test]
    fn parses_exec_command_array_and_shell_string() {
        let arr: Map<String, Value> =
            serde_json::from_value(json!({ "command": ["echo", "hi"] })).unwrap();
        assert_eq!(parse_exec_command(&arr).unwrap(), vec!["echo", "hi"]);

        let str_cmd: Map<String, Value> =
            serde_json::from_value(json!({ "command": "echo hi | wc -c" })).unwrap();
        assert_eq!(
            parse_exec_command(&str_cmd).unwrap(),
            vec!["bash", "-lc", "echo hi | wc -c"]
        );
    }

    #[test]
    fn collector_parses_sse_events_keeps_tail_and_decodes_split_utf8_base64() {
        use base64::Engine as _;
        let mut c = ExecCollector::new();
        c.ingest_data_line(r#"{"type":"stdout","data":"hello "}"#);
        c.ingest_data_line(r#"{"type":"stderr","data":"warn\n"}"#);
        // Split 4-byte UTF-8 emoji across two base64 chunks so neither chunk is valid UTF-8 alone.
        let emoji = "🦀".as_bytes();
        let b1 = base64::engine::general_purpose::STANDARD.encode(&emoji[..2]);
        let b2 = base64::engine::general_purpose::STANDARD.encode(&emoji[2..]);
        c.ingest_data_line(
            &json!({"type": "stdout", "data": b1, "encoding": "base64"}).to_string(),
        );
        c.ingest_data_line(
            &json!({"type": "stdout", "data": b2, "encoding": "base64"}).to_string(),
        );
        assert_eq!(String::from_utf8_lossy(&c.stdout), "hello 🦀");

        let mut c2 = ExecCollector::new();
        c2.ingest_data_line(
            &json!({"type": "stdout", "data": format!("{}END", "x".repeat(MAX_EXEC_STDOUT_BYTES + 128))})
                .to_string(),
        );
        c2.ingest_data_line(r#"{"type":"exit","exitCode":0,"timedOut":false}"#);

        assert_eq!(c2.stdout.len(), MAX_EXEC_STDOUT_BYTES);
        assert!(c2.stdout.ends_with(b"END"));
        assert_eq!(c2.stdout_dropped, 131);
        assert_eq!(c2.outcome, Some(ExecOutcome::Exited(0)));
        assert!(c2.truncated());
    }

    #[tokio::test]
    async fn call_refuses_ungranted_class_before_network() {
        let grants = GrantsFile::new(
            Workload::Task(TaskId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap()),
            Vec::new(),
        )
        .with_org("personal")
        .with_sandboxes(vec!["dev-sandbox".to_owned()]);
        let client = reqwest::Client::new();
        let err = call(
            &client,
            &ApiEndpoint::Loopback,
            &grants,
            SANDBOX_CREATE_TOOL,
            Some(&json!({ "class": "forbidden-class" })),
        )
        .await
        .expect_err("ungranted class must fail locally");
        assert!(err.contains("not granted"));
    }

    #[tokio::test]
    async fn end_to_end_create_exec_sse_files_and_delete_roundtrip() {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        use tokio::net::TcpListener;

        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap();
        let server = tokio::spawn(async move {
            for _ in 0..5 {
                let (mut sock, _) = listener.accept().await.unwrap();
                let mut buf = vec![0u8; 8192];
                let n = sock.read(&mut buf).await.unwrap();
                let req = String::from_utf8_lossy(&buf[..n]);
                let first_line = req.lines().next().unwrap_or("");
                let resp = if first_line.starts_with("POST /v1/orgs/personal/sandboxes ") {
                    let body = json!({
                        "id": "sbx-test1",
                        "state": "running",
                        "class": "metatron-kali",
                        "image": "registry/kali@sha256:abc",
                        "owner": "task-1",
                        "expiresAt": "2026-12-11T16:00:00Z",
                        "labels": {}
                    })
                    .to_string();
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    )
                } else if first_line.starts_with("POST /v1/sandboxes/sbx-test1/exec ") {
                    let sse = concat!(
                        ": ping\n\n",
                        "event: stdout\ndata: {\"type\":\"stdout\",\"data\":\"hello kali\\n\"}\n\n",
                        "event: stderr\ndata: {\"type\":\"stderr\",\"data\":\"note\\n\"}\n\n",
                        "event: exit\ndata: {\"type\":\"exit\",\"exitCode\":0,\"timedOut\":false}\n\n"
                    );
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: text/event-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        sse.len(),
                        sse
                    )
                } else if first_line
                    .starts_with("PUT /v1/sandboxes/sbx-test1/files/out/targets.txt ")
                {
                    "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: 2\r\nConnection: close\r\n\r\n{}".to_owned()
                } else if first_line
                    .starts_with("GET /v1/sandboxes/sbx-test1/files/out/targets.txt ")
                {
                    let body = "https://brief.seven30.xyz\nhttps://nextcloud.shdr.ch\n";
                    format!(
                        "HTTP/1.1 200 OK\r\nContent-Type: application/octet-stream\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{}",
                        body.len(),
                        body
                    )
                } else if first_line.starts_with("DELETE /v1/sandboxes/sbx-test1 ") {
                    "HTTP/1.1 204 No Content\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        .to_owned()
                } else {
                    "HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\nConnection: close\r\n\r\n"
                        .to_owned()
                };
                sock.write_all(resp.as_bytes()).await.unwrap();
            }
        });

        let grants = GrantsFile::new(
            Workload::Task(TaskId::new("01J9Z8GYB2M3N4P5Q6R7S8T9V0").unwrap()),
            Vec::new(),
        )
        .with_org("personal")
        .with_sandboxes(vec!["metatron-kali".to_owned()]);
        let endpoint = ApiEndpoint::direct(
            url::Url::parse(&format!("http://{addr}/")).unwrap(),
            "tok-123",
        );
        let client = reqwest::Client::new();

        let created: Value = serde_json::from_str(
            &call(
                &client,
                &endpoint,
                &grants,
                SANDBOX_CREATE_TOOL,
                Some(&json!({ "class": "metatron-kali", "ttl": "15m" })),
            )
            .await
            .unwrap(),
        )
        .unwrap();
        assert_eq!(created["id"], "sbx-test1");

        let exec: Value = serde_json::from_str(
            &call(
                &client,
                &endpoint,
                &grants,
                SANDBOX_EXEC_TOOL,
                Some(&json!({ "sandboxId": "sbx-test1", "command": "echo hi" })),
            )
            .await
            .unwrap(),
        )
        .unwrap();
        assert_eq!(exec["exitCode"], 0);
        assert_eq!(exec["stdout"], "hello kali\n");
        assert_eq!(exec["stderr"], "note\n");
        assert_eq!(exec["truncated"], false);

        let written: Value = serde_json::from_str(
            &call(
                &client,
                &endpoint,
                &grants,
                SANDBOX_WRITE_FILE_TOOL,
                Some(&json!({
                    "sandboxId": "sbx-test1",
                    "path": "out/targets.txt",
                    "content": "https://brief.seven30.xyz\n"
                })),
            )
            .await
            .unwrap(),
        )
        .unwrap();
        assert_eq!(written["bytesWritten"], 26);

        let read: Value = serde_json::from_str(
            &call(
                &client,
                &endpoint,
                &grants,
                SANDBOX_READ_FILE_TOOL,
                Some(&json!({
                    "sandboxId": "sbx-test1",
                    "path": "out/targets.txt",
                    "offset": 0,
                    "limit": 25
                })),
            )
            .await
            .unwrap(),
        )
        .unwrap();
        assert_eq!(read["content"], "https://brief.seven30.xyz");
        assert_eq!(read["truncated"], true);

        let deleted: Value = serde_json::from_str(
            &call(
                &client,
                &endpoint,
                &grants,
                SANDBOX_DELETE_TOOL,
                Some(&json!({ "sandboxId": "sbx-test1" })),
            )
            .await
            .unwrap(),
        )
        .unwrap();
        assert_eq!(deleted["deleted"], true);

        server.await.unwrap();
    }
}
