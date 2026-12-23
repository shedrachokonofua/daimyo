//! Built-in `mcp__daimyo__*` data store tools for `daimyo-molecule`.
//!
//! Exposed when the run's grants name an attached data store. Delegates to the
//! shared implementation in [`daimyo_workload::stores`]. Their results are
//! stored data other principals may have written, so they stay fenced as
//! untrusted ([`crate::result_enrich::should_fence_mcp_tool`]).

use daimyo_types::grants::DataStoreGrant;
use daimyo_workload::api::ApiEndpoint;
use daimyo_workload::memory::sync_client;
use daimyo_workload::stores::is_store_tool;
use molecule_host::hooks::{ToolOutput, ToolSpec};
use serde_json::Value;

use crate::grants::GrantsCell;

const PREFIX: &str = "mcp__daimyo__";

/// Built-in MCP tool name for listing the attached data stores.
pub const MCP_DATA_STORES_LIST: &str = "mcp__daimyo__data_stores_list";
/// Built-in MCP tool name for reading one StateStore record.
pub const MCP_STATE_READ: &str = "mcp__daimyo__state_read";
/// Built-in MCP tool name for querying a StateStore projection.
pub const MCP_STATE_QUERY: &str = "mcp__daimyo__state_query";
/// Built-in MCP tool name for listing a StateStore record's versions.
pub const MCP_STATE_HISTORY: &str = "mcp__daimyo__state_history";
/// Built-in MCP tool name for writing one StateStore record.
pub const MCP_STATE_WRITE: &str = "mcp__daimyo__state_write";
/// Built-in MCP tool name for reading one DocStore document.
pub const MCP_DOC_GET: &str = "mcp__daimyo__doc_get";
/// Built-in MCP tool name for changing one DocStore document.
pub const MCP_DOC_PATCH: &str = "mcp__daimyo__doc_patch";

/// Whether `name` is one of the built-in `mcp__daimyo__*` data store meta-tools.
pub fn is_store_meta_tool(name: &str) -> bool {
    bare_tool_name(name).is_some()
}

/// Maps a `mcp__daimyo__*` store tool to its bare name in [`daimyo_workload::stores`].
pub fn bare_tool_name(name: &str) -> Option<&str> {
    name.strip_prefix(PREFIX).filter(|bare| is_store_tool(bare))
}

/// Returns [`ToolSpec`] entries for the store tools `stores` can serve.
pub fn tool_specs(stores: &[DataStoreGrant]) -> Vec<ToolSpec> {
    daimyo_workload::stores::tools(stores)
        .into_iter()
        .map(|raw| {
            let bare = raw["name"].as_str().unwrap_or_default();
            ToolSpec {
                name: format!("{PREFIX}{bare}"),
                title: Some(title(bare).to_owned()),
                description: raw["description"].as_str().unwrap_or_default().to_owned(),
                parameters_json: raw["inputSchema"].to_string(),
                output_schema_json: None,
                annotations_json: raw.get("annotations").map(Value::to_string),
            }
        })
        .collect()
}

fn title(bare: &str) -> &'static str {
    match bare {
        daimyo_workload::stores::DATA_STORES_LIST_TOOL => "Data Stores List",
        daimyo_workload::stores::STATE_READ_TOOL => "State Read",
        daimyo_workload::stores::STATE_QUERY_TOOL => "State Query",
        daimyo_workload::stores::STATE_HISTORY_TOOL => "State History",
        daimyo_workload::stores::STATE_WRITE_TOOL => "State Write",
        daimyo_workload::stores::DOC_GET_TOOL => "Document Read",
        _ => "Document Patch",
    }
}

/// Executes one `mcp__daimyo__*` data store tool call against the run's live
/// Daimyo API grant.
pub async fn exec_store_tool(
    grants: &GrantsCell,
    name: &str,
    args_json: &str,
) -> anyhow::Result<ToolOutput> {
    let bare =
        bare_tool_name(name).ok_or_else(|| anyhow::anyhow!("unknown store meta-tool '{name}'"))?;
    let args: Value = if args_json.trim().is_empty() {
        Value::Object(Default::default())
    } else {
        serde_json::from_str(args_json)?
    };
    let current = grants.current();
    if current.file.data_stores.is_empty() {
        anyhow::bail!("{name} is not granted to this workload");
    }
    let (api_url, api_token) = current
        .daimyo_api()
        .ok_or_else(|| anyhow::anyhow!("the run holds no Daimyo API grant"))?;
    let endpoint = ApiEndpoint::direct(api_url.clone(), api_token.expose());
    let result = daimyo_workload::stores::call(
        &sync_client(),
        &endpoint,
        &current.file.data_stores,
        bare,
        Some(&args),
    )
    .await;
    let is_error = result.is_err();
    Ok(ToolOutput {
        text: result.unwrap_or_else(|err| err),
        blocks: Vec::new(),
        structured_json: None,
        meta_json: None,
        is_error,
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn every_store_tool_is_offered_under_a_name_the_bindings_know() {
        let stores = ["state", "doc"].map(|kind| DataStoreGrant {
            name: kind.to_owned(),
            kind: kind.to_owned(),
            write: true,
        });
        let names: Vec<String> = tool_specs(&stores).into_iter().map(|s| s.name).collect();
        assert_eq!(
            names,
            [
                MCP_DATA_STORES_LIST,
                MCP_STATE_READ,
                MCP_STATE_QUERY,
                MCP_STATE_HISTORY,
                MCP_STATE_WRITE,
                MCP_DOC_GET,
                MCP_DOC_PATCH
            ]
        );
        assert!(names.iter().all(|name| is_store_meta_tool(name)));
        assert!(!is_store_meta_tool("mcp__daimyo__swarm_read"));
        assert!(tool_specs(&[]).is_empty());
    }

    #[test]
    fn stored_data_stays_fenced_as_untrusted() {
        assert!(crate::result_enrich::should_fence_mcp_tool(MCP_STATE_READ));
        assert!(crate::result_enrich::should_fence_mcp_tool(MCP_DOC_GET));
    }
}
