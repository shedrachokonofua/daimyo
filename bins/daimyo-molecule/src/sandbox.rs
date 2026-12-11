//! Molecule adapters for built-in workload `sandbox_*` tools
//! (`mcp__daimyo__sandbox_*`, WS-9 Item #2).

use daimyo_workload::api::ApiEndpoint;
use daimyo_workload::sandbox::{
    SANDBOX_CREATE_TOOL, SANDBOX_DELETE_TOOL, SANDBOX_EXEC_TOOL, SANDBOX_READ_FILE_TOOL,
    SANDBOX_WRITE_FILE_TOOL, sandbox_http_client,
};
use molecule_host::hooks::{ToolOutput, ToolSpec};
use serde_json::Value;

use crate::grants::GrantsCell;

/// Built-in MCP tool name for creating a sandbox.
pub const MCP_SANDBOX_CREATE: &str = "mcp__daimyo__sandbox_create";
/// Built-in MCP tool name for executing a command in a sandbox.
pub const MCP_SANDBOX_EXEC: &str = "mcp__daimyo__sandbox_exec";
/// Built-in MCP tool name for reading a file from a sandbox.
pub const MCP_SANDBOX_READ_FILE: &str = "mcp__daimyo__sandbox_read_file";
/// Built-in MCP tool name for writing a file into a sandbox.
pub const MCP_SANDBOX_WRITE_FILE: &str = "mcp__daimyo__sandbox_write_file";
/// Built-in MCP tool name for deleting a sandbox.
pub const MCP_SANDBOX_DELETE: &str = "mcp__daimyo__sandbox_delete";

/// Whether `name` is one of the built-in `mcp__daimyo__sandbox_*` meta-tools.
pub fn is_sandbox_meta_tool(name: &str) -> bool {
    bare_tool_name(name).is_some()
}

/// Maps `mcp__daimyo__sandbox_*` to the bare tool name in [`daimyo_workload::sandbox`].
pub fn bare_tool_name(name: &str) -> Option<&'static str> {
    match name {
        MCP_SANDBOX_CREATE => Some(SANDBOX_CREATE_TOOL),
        MCP_SANDBOX_EXEC => Some(SANDBOX_EXEC_TOOL),
        MCP_SANDBOX_READ_FILE => Some(SANDBOX_READ_FILE_TOOL),
        MCP_SANDBOX_WRITE_FILE => Some(SANDBOX_WRITE_FILE_TOOL),
        MCP_SANDBOX_DELETE => Some(SANDBOX_DELETE_TOOL),
        _ => None,
    }
}

/// Returns [`ToolSpec`] entries for all 5 built-in sandbox tools.
pub fn tool_specs(allowed_classes: &[String]) -> Vec<ToolSpec> {
    daimyo_workload::sandbox::tools(allowed_classes)
        .into_iter()
        .map(|raw| {
            let bare = raw["name"].as_str().unwrap_or_default();
            let (full_name, title) = match bare {
                SANDBOX_CREATE_TOOL => (MCP_SANDBOX_CREATE, "Sandbox Create"),
                SANDBOX_EXEC_TOOL => (MCP_SANDBOX_EXEC, "Sandbox Exec"),
                SANDBOX_READ_FILE_TOOL => (MCP_SANDBOX_READ_FILE, "Sandbox Read File"),
                SANDBOX_WRITE_FILE_TOOL => (MCP_SANDBOX_WRITE_FILE, "Sandbox Write File"),
                SANDBOX_DELETE_TOOL => (MCP_SANDBOX_DELETE, "Sandbox Delete"),
                _ => (MCP_SANDBOX_CREATE, "Sandbox Tool"),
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

/// Executes one `mcp__daimyo__sandbox_*` tool call against the run's live
/// Daimyo API grant.
pub async fn exec_sandbox_tool(
    grants: &GrantsCell,
    name: &str,
    args_json: &str,
) -> anyhow::Result<ToolOutput> {
    let bare = bare_tool_name(name)
        .ok_or_else(|| anyhow::anyhow!("unknown sandbox meta-tool '{name}'"))?;
    let args: Value = if args_json.trim().is_empty() {
        Value::Object(Default::default())
    } else {
        serde_json::from_str(args_json)?
    };
    let current = grants.current();
    if current.file.sandboxes.is_empty() {
        anyhow::bail!("{name} is not granted to this workload");
    }
    let (api_url, api_token) = current
        .daimyo_api()
        .ok_or_else(|| anyhow::anyhow!("the run holds no Daimyo API grant"))?;
    let endpoint = ApiEndpoint::direct(api_url.clone(), api_token.expose());
    match daimyo_workload::sandbox::call(
        sandbox_http_client(),
        &endpoint,
        &current.file,
        bare,
        Some(&args),
    )
    .await
    {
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
