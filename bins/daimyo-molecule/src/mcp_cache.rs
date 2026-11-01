//! The runner-wide cache of MCP servers' raw tool lists, shared by every
//! session's [`McpTools`](crate::bindings::McpTools) so a new session lists
//! tools without a network round trip (§9.1).
//!
//! A tool list holds no secrets, but it is what one grant's upstream
//! answered to an agent's credential, so entries never cross org, project or
//! agent boundaries: the key names all three, the grant, and the upstream.
//! Credentials are neither key nor value.

use std::collections::HashMap;
use std::sync::Arc;
use std::time::{Duration, Instant};

use daimyo_launcher::LaunchTarget;
use daimyo_types::ids::{AgentName, OrgName, ProjectName};

/// How long an entry is served without a background refresh.
pub const MCP_TOOLS_TTL: Duration = Duration::from_secs(10 * 60);

/// How many entries the cache keeps; the least recently used goes first.
pub const MCP_TOOLS_CAPACITY: usize = 256;

/// The identity a cached tool list belongs to: the agent that runs it.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct McpScope {
    org: OrgName,
    project: ProjectName,
    agent: AgentName,
}

impl McpScope {
    /// The scope of `agent` in `project` of `org`.
    pub fn new(org: OrgName, project: ProjectName, agent: AgentName) -> Self {
        Self {
            org,
            project,
            agent,
        }
    }

    /// The scope of the run launched for `target`.
    pub fn of(target: &LaunchTarget) -> Self {
        Self::new(
            target.org.clone(),
            target.project.clone(),
            target.agent.clone(),
        )
    }
}

/// One cached tool list: a scope's grant at an upstream.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct McpCacheKey {
    scope: McpScope,
    grant: String,
    upstream: url::Url,
}

impl McpCacheKey {
    /// The key of `scope`'s grant `grant` at `upstream`.
    pub fn new(scope: &McpScope, grant: &str, upstream: &url::Url) -> Self {
        Self {
            scope: scope.clone(),
            grant: grant.to_owned(),
            upstream: upstream.clone(),
        }
    }
}

/// What a lookup found.
pub struct McpCacheHit {
    /// The raw tool list (no allowlist applied).
    pub tools: Arc<Vec<rmcp::model::Tool>>,
    /// The entry is older than the TTL and the caller now owns its refresh:
    /// no other caller is told so until the entry is replaced or removed.
    pub refresh: bool,
}

struct Entry {
    tools: Arc<Vec<rmcp::model::Tool>>,
    fetched: Instant,
    refreshing: bool,
    used: u64,
}

#[derive(Default)]
struct Entries {
    map: HashMap<McpCacheKey, Entry>,
    /// Orders uses: the entry with the smallest `used` is the least recent.
    tick: u64,
}

/// The shared cache. One per runner process, held by the pool.
pub struct McpToolCache {
    entries: std::sync::Mutex<Entries>,
    ttl: Duration,
    capacity: usize,
}

impl Default for McpToolCache {
    fn default() -> Self {
        Self::with_limits(MCP_TOOLS_TTL, MCP_TOOLS_CAPACITY)
    }
}

impl McpToolCache {
    /// A cache serving entries unrefreshed for `ttl` and holding at most
    /// `capacity` entries.
    pub fn with_limits(ttl: Duration, capacity: usize) -> Self {
        Self {
            entries: std::sync::Mutex::new(Entries::default()),
            ttl,
            capacity: capacity.max(1),
        }
    }

    fn entries(&self) -> std::sync::MutexGuard<'_, Entries> {
        self.entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// The entry of `key`, if any. A stale entry hands its refresh to the
    /// first caller that finds it.
    pub fn get(&self, key: &McpCacheKey) -> Option<McpCacheHit> {
        let mut entries = self.entries();
        entries.tick += 1;
        let tick = entries.tick;
        let entry = entries.map.get_mut(key)?;
        entry.used = tick;
        let refresh = !entry.refreshing && entry.fetched.elapsed() >= self.ttl;
        entry.refreshing |= refresh;
        Some(McpCacheHit {
            tools: entry.tools.clone(),
            refresh,
        })
    }

    /// The list of `key` without touching its recency or refresh state.
    pub fn peek(&self, key: &McpCacheKey) -> Option<Arc<Vec<rmcp::model::Tool>>> {
        self.entries().map.get(key).map(|entry| entry.tools.clone())
    }

    /// Stores a freshly fetched list, replacing any entry of `key` and
    /// evicting the least recently used entry when the cache is full.
    pub fn put(&self, key: McpCacheKey, tools: Arc<Vec<rmcp::model::Tool>>) {
        let mut entries = self.entries();
        entries.tick += 1;
        let used = entries.tick;
        if !entries.map.contains_key(&key) && entries.map.len() >= self.capacity {
            let oldest = entries
                .map
                .iter()
                .min_by_key(|(_, entry)| entry.used)
                .map(|(key, _)| key.clone());
            if let Some(oldest) = oldest {
                entries.map.remove(&oldest);
            }
        }
        entries.map.insert(
            key,
            Entry {
                tools,
                fetched: Instant::now(),
                refreshing: false,
                used,
            },
        );
    }

    /// Drops the entry of `key`, so the next list refetches.
    pub fn remove(&self, key: &McpCacheKey) {
        self.entries().map.remove(key);
    }

    /// The number of cached lists.
    pub fn len(&self) -> usize {
        self.entries().map.len()
    }

    /// Whether the cache holds nothing.
    pub fn is_empty(&self) -> bool {
        self.len() == 0
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn key(grant: &str) -> McpCacheKey {
        let scope = McpScope::new(
            "acme".parse().unwrap(),
            "web".parse().unwrap(),
            "bot".parse().unwrap(),
        );
        McpCacheKey::new(&scope, grant, &"http://127.0.0.1:1/mcp".parse().unwrap())
    }

    #[test]
    fn the_least_recently_used_entry_goes_first() {
        let cache = McpToolCache::with_limits(MCP_TOOLS_TTL, 2);
        cache.put(key("a"), Arc::default());
        cache.put(key("b"), Arc::default());
        assert!(cache.get(&key("a")).is_some());
        cache.put(key("c"), Arc::default());
        assert_eq!(cache.len(), 2);
        assert!(cache.get(&key("a")).is_some());
        assert!(cache.get(&key("b")).is_none());
        assert!(cache.get(&key("c")).is_some());
    }

    #[test]
    fn a_stale_entry_hands_its_refresh_to_one_caller() {
        let cache = McpToolCache::with_limits(Duration::ZERO, 4);
        cache.put(key("a"), Arc::default());
        assert!(cache.get(&key("a")).unwrap().refresh);
        assert!(!cache.get(&key("a")).unwrap().refresh);
        cache.put(key("a"), Arc::default());
        assert!(cache.get(&key("a")).unwrap().refresh);
    }

    #[test]
    fn a_fresh_entry_needs_no_refresh() {
        let cache = McpToolCache::default();
        cache.put(key("a"), Arc::default());
        assert!(!cache.get(&key("a")).unwrap().refresh);
        cache.remove(&key("a"));
        assert!(cache.is_empty());
    }
}
