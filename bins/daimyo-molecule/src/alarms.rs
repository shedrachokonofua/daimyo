//! Molecule adapters for built-in durable `session_alarm` tools
//! (`mcp__daimyo__session_alarm_*`, SPEC-0005 Stage 2).

use daimyo_workload::alarms::{
    SESSION_ALARM_CANCEL_TOOL, SESSION_ALARM_LIST_TOOL, SESSION_ALARM_SET_TOOL,
};
use daimyo_workload::api::ApiEndpoint;
use daimyo_workload::memory::sync_client;
use molecule_host::hooks::{ToolOutput, ToolSpec};
use serde_json::Value;

use crate::grants::GrantsCell;

/// Built-in MCP tool name for scheduling a durable session alarm.
pub const MCP_SESSION_ALARM_SET: &str = "mcp__daimyo__session_alarm_set";
/// Built-in MCP tool name for listing open session alarms.
pub const MCP_SESSION_ALARM_LIST: &str = "mcp__daimyo__session_alarm_list";
/// Built-in MCP tool name for canceling an open session alarm.
pub const MCP_SESSION_ALARM_CANCEL: &str = "mcp__daimyo__session_alarm_cancel";

/// Whether `name` is one of the built-in `mcp__daimyo__session_alarm_*` meta-tools.
pub fn is_alarm_meta_tool(name: &str) -> bool {
    bare_tool_name(name).is_some()
}

/// Maps `mcp__daimyo__session_alarm_*` to the bare tool name in [`daimyo_workload::alarms`].
pub fn bare_tool_name(name: &str) -> Option<&'static str> {
    match name {
        MCP_SESSION_ALARM_SET => Some(SESSION_ALARM_SET_TOOL),
        MCP_SESSION_ALARM_LIST => Some(SESSION_ALARM_LIST_TOOL),
        MCP_SESSION_ALARM_CANCEL => Some(SESSION_ALARM_CANCEL_TOOL),
        _ => None,
    }
}

/// Returns [`ToolSpec`] entries for all 3 built-in session alarm tools.
pub fn tool_specs() -> Vec<ToolSpec> {
    daimyo_workload::alarms::tools()
        .into_iter()
        .map(|raw| {
            let bare = raw["name"].as_str().unwrap_or_default();
            let (full_name, title) = match bare {
                SESSION_ALARM_SET_TOOL => (MCP_SESSION_ALARM_SET, "Session Alarm Set"),
                SESSION_ALARM_LIST_TOOL => (MCP_SESSION_ALARM_LIST, "Session Alarm List"),
                SESSION_ALARM_CANCEL_TOOL => (MCP_SESSION_ALARM_CANCEL, "Session Alarm Cancel"),
                _ => (MCP_SESSION_ALARM_SET, "Session Alarm Tool"),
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

/// Executes one `mcp__daimyo__session_alarm_*` tool call against the run's live
/// Daimyo API grant.
pub async fn exec_alarm_tool(
    grants: &GrantsCell,
    name: &str,
    args_json: &str,
) -> anyhow::Result<ToolOutput> {
    let bare = bare_tool_name(name)
        .ok_or_else(|| anyhow::anyhow!("unknown session alarm meta-tool '{name}'"))?;
    let args: Value = if args_json.trim().is_empty() {
        Value::Object(Default::default())
    } else {
        serde_json::from_str(args_json)?
    };
    let current = grants.current();
    if !current.file.session_alarms {
        anyhow::bail!("{name} is not enabled for this session");
    }
    let session_id = current
        .file
        .workload
        .session()
        .ok_or_else(|| anyhow::anyhow!("{name} is only available to session workloads"))?;
    let (api_url, api_token) = current
        .daimyo_api()
        .ok_or_else(|| anyhow::anyhow!("the run holds no Daimyo API grant"))?;
    let endpoint = ApiEndpoint::direct(api_url.clone(), api_token.expose());
    match daimyo_workload::alarms::call(&sync_client(), &endpoint, session_id, bare, Some(&args))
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
