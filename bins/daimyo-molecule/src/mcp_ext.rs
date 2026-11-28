//! MCP `2026-07-28` extensions, rich content conversion, and host-side MRTR
//! state persistence:
//!
//! - **SEP-3415 (`io.modelcontextprotocol/events`)**: typed `events/list`,
//!   `events/poll`, and host-held `events/stream` buffer (`McpEventHub`).
//! - **SEP-2640 (`io.modelcontextprotocol/skills`)**: digest-verified skill
//!   materialization under `/skills/mcp/<server>/<skill>/` that never shadows
//!   bundled skills.
//! - **SEP-2322 (`MRTR`)**: host-only `.daimyo/molecule/mrtr.json` state for
//!   pending human elicitations (`ElicitRequest` Form + URL) and paused tasks.
//! - **Rich `ContentBlock` extraction & Daimyo `AgentEvent::ToolResult`
//!   clipping** (256 KiB MCP/subagent head-clip, 16 KiB built-in tail-clip).

use std::collections::{BTreeMap, VecDeque};
use std::path::{Component, Path, PathBuf};
use std::sync::Mutex;

use molecule_host::hooks::{AudioBlock, ContentBlock, ImageBlock, ResourceLinkBlock, ToolOutput};
use rmcp::model::{CallToolResult, ContentBlock as McpContentBlock, ResourceContents};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};

/// Extension identifier for MCP Events (SEP-3415).
pub const EVENTS_EXTENSION_ID: &str = "io.modelcontextprotocol/events";

/// Extension identifier for MCP Tasks (SEP-2663).
pub const TASKS_EXTENSION_ID: &str = "io.modelcontextprotocol/tasks";

/// Maximum serialized bytes for an MCP or subagent `AgentEvent::ToolResult.result`.
pub const MCP_RESULT_LIMIT: usize = 256 * 1024;

/// Maximum serialized bytes for a built-in tool `AgentEvent::ToolResult.result`.
pub const BUILTIN_RESULT_LIMIT: usize = 16 * 1024;

/// Relative path under the workspace where host-side pending MRTR state lives.
/// Never exposed to the model or injected into prompts.
pub const MRTR_STATE_PATH: &str = ".daimyo/molecule/mrtr.json";

/// Maximum buffered events retained per run in [`McpEventHub`].
const MAX_BUFFERED_EVENTS: usize = 256;

// ---------------------------------------------------------------------------
// SEP-3415: io.modelcontextprotocol/events
// ---------------------------------------------------------------------------

/// One event channel advertised by `events/list`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventChannel {
    /// Channel identifier.
    pub name: String,
    /// Human-readable description of the channel.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub description: Option<String>,
    /// Optional JSON Schema of event payloads on this channel.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema: Option<Value>,
}

/// Response payload of `events/list`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventsListResult {
    /// Available channels.
    #[serde(default)]
    pub channels: Vec<EventChannel>,
    /// Optional pagination cursor.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
}

/// One typed event delivered by `events/poll` or `events/stream`.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct McpEvent {
    /// Event identifier (opaque cursor anchor).
    pub id: String,
    /// Channel the event came from.
    #[serde(default)]
    pub channel: String,
    /// Event type name.
    #[serde(rename = "type", default)]
    pub kind: String,
    /// ISO-8601 timestamp, if supplied by the server.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timestamp: Option<String>,
    /// Event payload.
    #[serde(default)]
    pub data: Value,
}

/// Response payload of `events/poll`.
#[derive(Clone, Debug, Default, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct EventsPollResult {
    /// Events returned in order.
    #[serde(default)]
    pub events: Vec<McpEvent>,
    /// Cursor for the next poll.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_cursor: Option<String>,
    /// Whether more events are immediately available.
    #[serde(default)]
    pub has_more: bool,
}

/// One buffered event tagged with the MCP grant name that emitted it.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeliveredMcpEvent {
    /// MCP grant name.
    pub server: String,
    /// The event itself.
    pub event: McpEvent,
}

/// Host-held per-run buffer for SEP-3415 `events/stream` / push event
/// notifications delivered into the session.
#[derive(Default)]
pub struct McpEventHub {
    queue: Mutex<VecDeque<DeliveredMcpEvent>>,
}

impl McpEventHub {
    /// Creates an empty event hub.
    pub fn new() -> Self {
        Self::default()
    }

    /// Enqueues a delivered event, dropping the oldest if the buffer is full.
    pub fn push(&self, server: impl Into<String>, event: McpEvent) {
        let mut queue = self
            .queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        while queue.len() >= MAX_BUFFERED_EVENTS {
            queue.pop_front();
        }
        queue.push_back(DeliveredMcpEvent {
            server: server.into(),
            event,
        });
    }

    /// Drains all buffered events for delivery into a session turn or tool call.
    pub fn drain(&self) -> Vec<DeliveredMcpEvent> {
        let mut queue = self
            .queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        queue.drain(..).collect()
    }

    /// Number of currently queued events.
    pub fn len(&self) -> usize {
        self.queue
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .len()
    }

    /// Whether no events are queued.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

// ---------------------------------------------------------------------------
// SEP-2640: io.modelcontextprotocol/skills safe materialization
// ---------------------------------------------------------------------------

/// Materializes verified skill files under `<skills_root>/mcp/<server>/<skill>/`.
///
/// Refuses any skill name that would shadow a bundled skill already present at
/// `<skills_root>/<skill>`, and validates every path segment to stay strictly
/// inside its destination directory.
pub fn materialize_mcp_skill(
    skills_root: &Path,
    server: &str,
    skill_name: &str,
    files: &[(String, Vec<u8>)],
) -> anyhow::Result<PathBuf> {
    validate_segment(server)?;
    validate_segment(skill_name)?;
    // Never shadow a bundled skill.
    if skills_root.join(skill_name).exists() {
        anyhow::bail!(
            "MCP skill {skill_name:?} from {server:?} cannot shadow bundled skill /skills/{skill_name}"
        );
    }
    let dest = skills_root.join("mcp").join(server).join(skill_name);
    std::fs::create_dir_all(&dest)?;
    for (rel, bytes) in files {
        let path = safe_relative_join(&dest, rel)?;
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        std::fs::write(&path, bytes)?;
    }
    Ok(dest)
}

fn validate_segment(seg: &str) -> anyhow::Result<()> {
    anyhow::ensure!(
        !seg.is_empty() && seg != "." && seg != ".." && !seg.contains(['/', '\\', '\0']),
        "invalid skill path segment {seg:?}"
    );
    Ok(())
}

fn safe_relative_join(base: &Path, rel: &str) -> anyhow::Result<PathBuf> {
    let mut out = base.to_path_buf();
    let mut has_normal = false;
    for comp in Path::new(rel).components() {
        match comp {
            Component::Normal(part) => {
                out.push(part);
                has_normal = true;
            }
            Component::CurDir => {}
            _ => anyhow::bail!("skill file path {rel:?} escapes its directory"),
        }
    }
    anyhow::ensure!(has_normal, "skill file path {rel:?} is empty");
    Ok(out)
}

// ---------------------------------------------------------------------------
// SEP-2322: MRTR host-side pending elicitation state
// ---------------------------------------------------------------------------

/// One pending server elicitation (Form JSON Schema or URL mode) that paused
/// a turn awaiting human input.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingElicitation {
    /// Request key inside MRTR `inputRequests` (or `"task"` for SEP-2663 task input).
    pub request_key: String,
    /// Human-facing prompt message from the server.
    pub message: String,
    /// Elicitation mode: `"form"` or `"url"`.
    pub mode: String,
    /// Form JSON Schema (when `mode == "form"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub requested_schema: Option<Value>,
    /// Target URL (when `mode == "url"`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    /// Optional server elicitation correlation id (URL mode).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub elicitation_id: Option<String>,
}

/// Host-side state persisted to `.daimyo/molecule/mrtr.json` when an MCP tool
/// call (or task) pauses awaiting human elicitation.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PendingMrtr {
    /// MCP grant name.
    pub server: String,
    /// MCP tool name.
    pub tool: String,
    /// Original tool call arguments JSON object.
    pub arguments: Value,
    /// Opaque `requestState` echoed back on resume (SEP-2322).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_state: Option<Value>,
    /// Optional SEP-2663 task id when paused via task `input_required`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_id: Option<String>,
    /// Responses already fulfilled automatically (e.g. `roots/list`).
    #[serde(default)]
    pub resolved_responses: BTreeMap<String, Value>,
    /// Human elicitations awaiting the next user turn.
    pub elicitations: Vec<PendingElicitation>,
}

/// Persists `state` safely beneath `work` at [`MRTR_STATE_PATH`].
pub fn save_pending_mrtr(work: &Path, state: &PendingMrtr) -> anyhow::Result<()> {
    let root = crate::files::open_root(work)?;
    let bytes = serde_json::to_vec_pretty(state)?;
    crate::files::write_beneath(&root, Path::new(MRTR_STATE_PATH), &bytes)
        .map_err(|err| anyhow::anyhow!("saving MRTR state: {err}"))
}

/// Loads pending MRTR state beneath `work`, returning `None` when absent.
pub fn load_pending_mrtr(work: &Path) -> Option<PendingMrtr> {
    let root = crate::files::open_root(work).ok()?;
    let bytes = crate::files::read_beneath(&root, Path::new(MRTR_STATE_PATH), "mrtr state").ok()?;
    serde_json::from_slice(&bytes).ok()
}

/// Removes persisted MRTR state after it has been resumed or canceled.
pub fn clear_pending_mrtr(work: &Path) {
    if let Ok(root) = crate::files::open_root(work) {
        let _ = cap_primitives::fs::remove_file(&root, Path::new(MRTR_STATE_PATH));
    }
}

// ---------------------------------------------------------------------------
// Rich ContentBlock extraction & Daimyo AgentEvent::ToolResult clipping
// ---------------------------------------------------------------------------

/// Converts an `rmcp` [`CallToolResult`] into Molecule's rich [`ToolOutput`],
/// preserving all MCP `ContentBlock` variants (`text`, `image`, `audio`,
/// `resource_link`, embedded `resource`), `structuredContent`, and `_meta`.
pub fn rmcp_result_to_tool_output(result: &CallToolResult) -> ToolOutput {
    let mut texts = Vec::new();
    let mut blocks = Vec::new();

    for item in &result.content {
        match item {
            McpContentBlock::Text(t) => {
                texts.push(t.text.clone());
                blocks.push(ContentBlock::Text(t.text.clone()));
            }
            McpContentBlock::Image(img) => {
                blocks.push(ContentBlock::Image(ImageBlock {
                    mime_type: img.mime_type.clone(),
                    data_base64: img.data.clone(),
                }));
            }
            McpContentBlock::Audio(aud) => {
                blocks.push(ContentBlock::Audio(AudioBlock {
                    mime_type: aud.mime_type.clone(),
                    data_base64: aud.data.clone(),
                }));
            }
            McpContentBlock::ResourceLink(link) => {
                let summary = match &link.description {
                    Some(desc) if !desc.is_empty() => {
                        format!("[resource {} ({}) — {}]", link.name, link.uri, desc)
                    }
                    _ => format!("[resource {} ({})]", link.name, link.uri),
                };
                texts.push(summary);
                blocks.push(ContentBlock::ResourceLink(ResourceLinkBlock {
                    uri: link.uri.clone(),
                    name: Some(link.name.clone()),
                    description: link.description.clone(),
                    mime_type: link.mime_type.clone(),
                }));
            }
            McpContentBlock::Resource(emb) => match &emb.resource {
                ResourceContents::TextResourceContents { text, uri, .. } => {
                    let rendered = format!("[resource {uri}]\n{text}");
                    texts.push(rendered.clone());
                    blocks.push(ContentBlock::Text(rendered));
                }
                ResourceContents::BlobResourceContents {
                    blob,
                    mime_type,
                    uri,
                    ..
                } => {
                    let mime = mime_type.as_deref().unwrap_or("application/octet-stream");
                    if mime.starts_with("image/") {
                        blocks.push(ContentBlock::Image(ImageBlock {
                            mime_type: mime.to_owned(),
                            data_base64: blob.clone(),
                        }));
                    } else if mime.starts_with("audio/") {
                        blocks.push(ContentBlock::Audio(AudioBlock {
                            mime_type: mime.to_owned(),
                            data_base64: blob.clone(),
                        }));
                    } else {
                        let summary = format!(
                            "[binary resource {uri} ({mime}, {} base64 chars)]",
                            blob.len()
                        );
                        texts.push(summary.clone());
                        blocks.push(ContentBlock::Text(summary));
                    }
                }
                _ => {}
            },
            _ => {
                if let Ok(v) = serde_json::to_value(item) {
                    let s = v.to_string();
                    texts.push(s.clone());
                    blocks.push(ContentBlock::Text(s));
                }
            }
        }
    }

    let structured_json = result.structured_content.as_ref().map(Value::to_string);
    let meta_json = result
        .meta
        .as_ref()
        .and_then(|m| serde_json::to_string(m).ok());

    let text = if !texts.is_empty() {
        texts.join("\n")
    } else if let Some(structured) = &structured_json {
        structured.clone()
    } else if !blocks.is_empty() {
        format!("[{} content block(s)]", blocks.len())
    } else {
        String::new()
    };

    ToolOutput {
        text,
        blocks,
        structured_json,
        meta_json,
        is_error: result.is_error.unwrap_or(false),
    }
}

/// Builds the bounded `AgentEvent::ToolResult.result` JSON block array and
/// `result_truncated` flag matching Daimyo's contract:
///
/// - When `is_full` is `true` (MCP tools & subagents): up to 256 KiB,
///   head-clipped (dropping trailing images first, then head-truncating text).
/// - When `is_full` is `false` (built-in tools like `bash`, `read_file`): up
///   to 16 KiB, tail-clipped so final lines / error traces stay intact.
pub fn build_contract_tool_result(
    is_full: bool,
    output: &str,
    blocks: &[ContentBlock],
) -> (Option<Value>, bool) {
    let limit = if is_full {
        MCP_RESULT_LIMIT
    } else {
        BUILTIN_RESULT_LIMIT
    };

    let mut items: Vec<Value> = Vec::new();
    if blocks.is_empty() {
        if !output.is_empty() {
            items.push(json!({"type": "text", "text": output}));
        }
    } else {
        for block in blocks {
            match block {
                ContentBlock::Text(text) => items.push(json!({"type": "text", "text": text})),
                ContentBlock::Image(img) => items.push(json!({
                    "type": "image",
                    "data": img.data_base64,
                    "mimeType": img.mime_type,
                })),
                ContentBlock::Audio(aud) => items.push(json!({
                    "type": "text",
                    "text": format!("[audio: {} ({} base64 chars)]", aud.mime_type, aud.data_base64.len()),
                })),
                ContentBlock::ResourceLink(link) => items.push(json!({
                    "type": "text",
                    "text": format!("[resource {}: {}]", link.name.as_deref().unwrap_or(&link.uri), link.uri),
                })),
            }
        }
        if items.is_empty() && !output.is_empty() {
            items.push(json!({"type": "text", "text": output}));
        }
    }

    if items.is_empty() {
        return (None, false);
    }

    let byte_len = |arr: &[Value]| {
        serde_json::to_string(arr)
            .map(|s| s.len())
            .unwrap_or(usize::MAX)
    };
    let mut truncated = false;

    if byte_len(&items) > limit {
        // Drop trailing images first (matching SDK adapter behavior).
        let mut idx = items.len();
        while idx > 0 && byte_len(&items) > limit {
            idx -= 1;
            if items[idx].get("type").and_then(Value::as_str) == Some("image") {
                items.remove(idx);
                truncated = true;
            }
        }
        // Clip text blocks to fit within `limit`.
        while byte_len(&items) > limit {
            let Some(last) = items.last_mut() else {
                break;
            };
            let Some(orig) = last.get("text").and_then(Value::as_str).map(str::to_owned) else {
                items.pop();
                truncated = true;
                continue;
            };
            last["text"] = Value::String(String::new());
            if byte_len(&items) > limit {
                items.pop();
                truncated = true;
                continue;
            }
            if is_full {
                // Head-clip for MCP / subagents.
                let mut lo = 0usize;
                let mut hi = orig.len();
                while lo < hi {
                    let mid = (lo + hi).div_ceil(2);
                    let mut cut = mid;
                    while cut > 0 && !orig.is_char_boundary(cut) {
                        cut -= 1;
                    }
                    items.last_mut().unwrap()["text"] = Value::String(orig[..cut].to_owned());
                    if byte_len(&items) <= limit {
                        lo = mid;
                    } else {
                        hi = mid - 1;
                    }
                }
                let mut cut = lo;
                while cut > 0 && !orig.is_char_boundary(cut) {
                    cut -= 1;
                }
                items.last_mut().unwrap()["text"] = Value::String(orig[..cut].to_owned());
            } else {
                // Tail-clip for built-in tools (bash/files).
                let mut lo = 0usize;
                let mut hi = orig.len();
                while lo < hi {
                    let mid = (lo + hi).div_ceil(2);
                    let mut start = orig.len().saturating_sub(mid);
                    while start < orig.len() && !orig.is_char_boundary(start) {
                        start += 1;
                    }
                    items.last_mut().unwrap()["text"] = Value::String(orig[start..].to_owned());
                    if byte_len(&items) <= limit {
                        lo = mid;
                    } else {
                        hi = mid - 1;
                    }
                }
                let mut start = orig.len().saturating_sub(lo);
                while start < orig.len() && !orig.is_char_boundary(start) {
                    start += 1;
                }
                items.last_mut().unwrap()["text"] = Value::String(orig[start..].to_owned());
            }
            truncated = true;
        }
    }

    (Some(Value::Array(items)), truncated)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn mcp_result_head_clips_and_builtin_tail_clips() {
        let big_mcp = format!("HEAD-MARKER-{}-TAIL-MARKER", "a".repeat(MCP_RESULT_LIMIT));
        let (val, trunc) = build_contract_tool_result(true, &big_mcp, &[]);
        assert!(trunc);
        let serialized = serde_json::to_string(&val.as_ref().unwrap()).unwrap();
        assert!(serialized.len() <= MCP_RESULT_LIMIT);
        let text = val.unwrap()[0]["text"].as_str().unwrap().to_owned();
        assert!(text.starts_with("HEAD-MARKER-"));
        assert!(!text.contains("TAIL-MARKER"));

        let big_builtin = format!(
            "HEAD-MARKER-{}-TAIL-MARKER",
            "b".repeat(BUILTIN_RESULT_LIMIT)
        );
        let (val, trunc) = build_contract_tool_result(false, &big_builtin, &[]);
        assert!(trunc);
        let serialized = serde_json::to_string(&val.as_ref().unwrap()).unwrap();
        assert!(serialized.len() <= BUILTIN_RESULT_LIMIT);
        let text = val.unwrap()[0]["text"].as_str().unwrap().to_owned();
        assert!(text.ends_with("-TAIL-MARKER"));
        assert!(!text.contains("HEAD-MARKER"));
    }

    #[test]
    fn mcp_skill_materialization_refuses_to_shadow_bundled_skills() {
        let dir = std::env::temp_dir().join(format!("mcp-skill-test-{}", ulid::Ulid::generate()));
        std::fs::create_dir_all(dir.join("bundled-skill")).unwrap();
        let err = materialize_mcp_skill(
            &dir,
            "srv",
            "bundled-skill",
            &[("SKILL.md".to_owned(), b"shadow".to_vec())],
        )
        .unwrap_err();
        assert!(err.to_string().contains("shadow"), "{err}");

        let ok = materialize_mcp_skill(
            &dir,
            "srv",
            "remote-skill",
            &[("SKILL.md".to_owned(), b"# Remote".to_vec())],
        )
        .unwrap();
        assert_eq!(
            std::fs::read_to_string(ok.join("SKILL.md")).unwrap(),
            "# Remote"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn event_hub_bounds_buffer_and_drains_in_fifo_order() {
        let hub = McpEventHub::new();
        for i in 0..(MAX_BUFFERED_EVENTS + 5) {
            hub.push(
                "srv",
                McpEvent {
                    id: format!("e-{i}"),
                    channel: "alerts".to_owned(),
                    kind: "ping".to_owned(),
                    timestamp: None,
                    data: json!({"n": i}),
                },
            );
        }
        assert_eq!(hub.len(), MAX_BUFFERED_EVENTS);
        let drained = hub.drain();
        assert_eq!(drained[0].event.id, "e-5");
        assert!(hub.is_empty());
    }
}
