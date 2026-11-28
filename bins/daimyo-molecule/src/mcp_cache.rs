//! Runner-wide cache of MCP servers' raw tool lists and verified skill
//! resources, backed by [`molecule_mcp`].
//!
//! Entries never cross org, project, or agent boundaries: [`scope_of`] encodes
//! all three into a [`molecule_mcp::McpScope`]. Credentials are neither key nor
//! value, and responses marked `cacheScope: "private"` are never shared.

use daimyo_launcher::LaunchTarget;
use daimyo_types::ids::{AgentName, OrgName, ProjectName};

pub use molecule_mcp::{
    CacheLookup, MCP_SKILL_FILES_CAPACITY, MCP_SKILL_FILES_MAX_BYTES, MCP_TOOLS_CAPACITY,
    MCP_TOOLS_TTL, McpCacheKey, McpScope, McpSkillCache, McpToolCache, SubscriptionClaim,
};

/// Encodes `(org, project, agent)` as an isolated [`McpScope`].
pub fn scope_for(org: &OrgName, project: &ProjectName, agent: &AgentName) -> McpScope {
    McpScope::new(format!("{org}/{project}/{agent}"))
}

/// The cache scope of the run launched for `target`.
pub fn scope_of(target: &LaunchTarget) -> McpScope {
    scope_for(&target.org, &target.project, &target.agent)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn scope_for_isolates_org_project_and_agent() {
        let a = scope_for(
            &"acme".parse().unwrap(),
            &"web".parse().unwrap(),
            &"bot".parse().unwrap(),
        );
        let b = scope_for(
            &"acme".parse().unwrap(),
            &"web".parse().unwrap(),
            &"other".parse().unwrap(),
        );
        assert_ne!(a, b);
        assert_eq!(a.as_str(), "acme/web/bot");
    }
}
