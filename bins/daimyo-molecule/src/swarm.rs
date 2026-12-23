//! Molecule adapters for built-in runtime swarm tools (`mcp__daimyo__swarm_*`,
//! SPEC-0005 §5.3).

use daimyo_workload::api::ApiEndpoint;
use daimyo_workload::memory::sync_client;
use daimyo_workload::swarm::{
    SWARM_ITEM_CREATE_TOOL, SWARM_ITEM_GET_TOOL, SWARM_ITEM_LIST_TOOL, SWARM_ITEM_UPDATE_TOOL,
    SWARM_MEMBERS_TOOL, SWARM_POST_TOOL, SWARM_READ_TOOL,
};
use molecule_host::hooks::{ToolOutput, ToolSpec};
use serde_json::Value;

use crate::grants::GrantsCell;

/// Built-in MCP tool name for posting a swarm message.
pub const MCP_SWARM_POST: &str = "mcp__daimyo__swarm_post";
/// Built-in MCP tool name for reading swarm messages.
pub const MCP_SWARM_READ: &str = "mcp__daimyo__swarm_read";
/// Built-in MCP tool name for listing swarm members.
pub const MCP_SWARM_MEMBERS: &str = "mcp__daimyo__swarm_members";
/// Built-in MCP tool name for creating a swarm work item.
pub const MCP_SWARM_ITEM_CREATE: &str = "mcp__daimyo__swarm_item_create";
/// Built-in MCP tool name for updating a swarm work item (CAS).
pub const MCP_SWARM_ITEM_UPDATE: &str = "mcp__daimyo__swarm_item_update";
/// Built-in MCP tool name for listing swarm work items.
pub const MCP_SWARM_ITEM_LIST: &str = "mcp__daimyo__swarm_item_list";
/// Built-in MCP tool name for reading one swarm work item.
pub const MCP_SWARM_ITEM_GET: &str = "mcp__daimyo__swarm_item_get";

/// Whether `name` is one of the built-in `mcp__daimyo__swarm_*` meta-tools.
pub fn is_swarm_meta_tool(name: &str) -> bool {
    bare_tool_name(name).is_some()
}

/// Maps `mcp__daimyo__swarm_*` to the bare tool name in [`daimyo_workload::swarm`].
pub fn bare_tool_name(name: &str) -> Option<&'static str> {
    match name {
        MCP_SWARM_POST => Some(SWARM_POST_TOOL),
        MCP_SWARM_READ => Some(SWARM_READ_TOOL),
        MCP_SWARM_MEMBERS => Some(SWARM_MEMBERS_TOOL),
        MCP_SWARM_ITEM_CREATE => Some(SWARM_ITEM_CREATE_TOOL),
        MCP_SWARM_ITEM_UPDATE => Some(SWARM_ITEM_UPDATE_TOOL),
        MCP_SWARM_ITEM_LIST => Some(SWARM_ITEM_LIST_TOOL),
        MCP_SWARM_ITEM_GET => Some(SWARM_ITEM_GET_TOOL),
        _ => None,
    }
}

/// Returns [`ToolSpec`] entries for all 7 built-in swarm tools.
pub fn tool_specs() -> Vec<ToolSpec> {
    daimyo_workload::swarm::tools()
        .into_iter()
        .map(|raw| {
            let bare = raw["name"].as_str().unwrap_or_default();
            let (full_name, title) = match bare {
                SWARM_POST_TOOL => (MCP_SWARM_POST, "Swarm Post Message"),
                SWARM_READ_TOOL => (MCP_SWARM_READ, "Swarm Read Messages"),
                SWARM_MEMBERS_TOOL => (MCP_SWARM_MEMBERS, "Swarm List Members"),
                SWARM_ITEM_CREATE_TOOL => (MCP_SWARM_ITEM_CREATE, "Swarm Create Work Item"),
                SWARM_ITEM_UPDATE_TOOL => (MCP_SWARM_ITEM_UPDATE, "Swarm Update Work Item"),
                SWARM_ITEM_LIST_TOOL => (MCP_SWARM_ITEM_LIST, "Swarm List Work Items"),
                SWARM_ITEM_GET_TOOL => (MCP_SWARM_ITEM_GET, "Swarm Read Work Item"),
                _ => (MCP_SWARM_POST, "Swarm Tool"),
            };
            ToolSpec {
                name: full_name.to_owned(),
                title: Some(title.to_owned()),
                description: raw["description"].as_str().unwrap_or_default().to_owned(),
                parameters_json: raw["inputSchema"].to_string(),
                output_schema_json: None,
                annotations_json: raw.get("annotations").map(Value::to_string),
            }
        })
        .collect()
}

/// Executes one `mcp__daimyo__swarm_*` tool call against the run's live
/// Daimyo API grant and [`daimyo_types::swarm::SwarmGrant`].
pub async fn exec_swarm_tool(
    grants: &GrantsCell,
    name: &str,
    args_json: &str,
) -> anyhow::Result<ToolOutput> {
    let bare =
        bare_tool_name(name).ok_or_else(|| anyhow::anyhow!("unknown swarm meta-tool '{name}'"))?;
    let args: Value = if args_json.trim().is_empty() {
        Value::Object(Default::default())
    } else {
        serde_json::from_str(args_json)?
    };
    let current = grants.current();
    let swarm = current
        .file
        .swarm
        .as_ref()
        .ok_or_else(|| anyhow::anyhow!("{name} is only available to swarm member sessions"))?;
    let (api_url, api_token) = current
        .daimyo_api()
        .ok_or_else(|| anyhow::anyhow!("the run holds no Daimyo API grant"))?;
    let endpoint = ApiEndpoint::direct(api_url.clone(), api_token.expose());
    match daimyo_workload::swarm::call(&sync_client(), &endpoint, swarm, bare, Some(&args)).await {
        Ok(text) => Ok(ToolOutput {
            text,
            blocks: Vec::new(),
            structured_json: None,
            meta_json: None,
            is_error: false,
        }),
        Err(err) => Ok(ToolOutput {
            text: err,
            blocks: Vec::new(),
            structured_json: None,
            meta_json: None,
            is_error: true,
        }),
    }
}
