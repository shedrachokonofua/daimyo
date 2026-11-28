//! Daimyo-specific extensions over [`molecule_mcp`]:
//! - Workspace-scoped cross-turn MRTR elicitation persistence beneath `/work`
//!   using `cap-primitives` openat handles ([`save_pending_mrtr`],
//!   [`load_pending_mrtr`], [`clear_pending_mrtr`]).
//! - Agent-contract `AgentEvent::ToolResult` clipping (256 KiB head-clip for
//!   MCP/subagent outputs, 16 KiB tail-clip for built-in tools).

use std::path::Path;

use molecule_host::hooks::ContentBlock;
use serde_json::{Value, json};

pub use molecule_mcp::{
    EVENTS_EXTENSION_ID, EventChannel, EventsListResult, EventsPollResult, MAX_BUFFERED_EVENTS,
    McpEvent, McpEventHub, PendingElicitation, PendingMrtr, TASKS_EXTENSION_ID,
    build_elicitation_response, materialize_mcp_skill, rmcp_result_to_tool_output,
};

/// Contract size limit for MCP and subagent `AgentEvent::ToolResult` payloads.
pub const MCP_RESULT_LIMIT: usize = 256 * 1024;

/// Contract size limit for built-in tool (`bash`, `read_file`, etc.) payloads.
pub const BUILTIN_RESULT_LIMIT: usize = 16 * 1024;

/// Relative path under the run workspace where cross-turn MRTR state is saved.
pub const MRTR_STATE_PATH: &str = ".daimyo/molecule/mrtr.json";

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
}
