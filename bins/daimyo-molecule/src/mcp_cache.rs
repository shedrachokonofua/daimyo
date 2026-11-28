//! The runner-wide cache of MCP servers' raw tool lists and verified skill
//! resources, shared by every session's [`McpTools`](crate::bindings::McpTools)
//! so a new session lists tools without a network round trip (§9.1, MCP
//! `2026-07-28` cache hints + `subscriptions/listen` invalidation).
//!
//! A tool list holds no secrets, but it is what one grant's upstream
//! answered to an agent's credential, so entries never cross org, project or
//! agent boundaries: the key names all three, the grant, and the upstream.
//! Credentials are neither key nor value. Responses marked
//! `cacheScope: "private"` are never placed in the runner-wide shared cache.

use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::time::{Duration, Instant};

use daimyo_launcher::LaunchTarget;
use daimyo_types::ids::{AgentName, OrgName, ProjectName};
use rmcp::model::CacheScope;

/// How long an entry is served without a background refresh when the server
/// omits `ttlMs`.
pub const MCP_TOOLS_TTL: Duration = Duration::from_secs(10 * 60);

/// How many entries the tool cache keeps; the least recently used goes first.
pub const MCP_TOOLS_CAPACITY: usize = 256;

/// How many verified `skill://` resource blobs the runner caches.
pub const MCP_SKILL_FILES_CAPACITY: usize = 512;

/// Maximum total cached bytes across all verified `skill://` resource blobs.
pub const MCP_SKILL_FILES_MAX_BYTES: usize = 32 * 1024 * 1024;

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

    /// The owning agent scope.
    pub fn scope(&self) -> &McpScope {
        &self.scope
    }

    /// The MCP grant name.
    pub fn grant(&self) -> &str {
        &self.grant
    }
}

/// One lookup in [`McpToolCache`].
pub struct McpCacheHit {
    /// The server's raw tool list.
    pub tools: Arc<Vec<rmcp::model::Tool>>,
    /// Whether the entry is past its TTL and this caller should refresh it in
    /// the background. At most one caller is told so until the entry is
    /// replaced or removed.
    pub refresh: bool,
}

struct Entry {
    tools: Arc<Vec<rmcp::model::Tool>>,
    fetched: Instant,
    ttl: Duration,
    refreshing: bool,
    used: u64,
}

#[derive(Default)]
struct Entries {
    map: HashMap<McpCacheKey, Entry>,
    /// Orders uses: the entry with the smallest `used` is the least recent.
    tick: u64,
}

/// Guard releasing a runner-shared `subscriptions/listen` claim on drop.
pub struct SubscriptionClaim {
    key: McpCacheKey,
    active: Arc<std::sync::Mutex<HashSet<McpCacheKey>>>,
}

impl Drop for SubscriptionClaim {
    fn drop(&mut self) {
        self.active
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .remove(&self.key);
    }
}

/// The shared cache. One per runner process, held by the pool.
pub struct McpToolCache {
    entries: std::sync::Mutex<Entries>,
    ttl: Duration,
    capacity: usize,
    subscriptions: Arc<std::sync::Mutex<HashSet<McpCacheKey>>>,
    skills: McpSkillCache,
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
            subscriptions: Arc::new(std::sync::Mutex::new(HashSet::new())),
            skills: McpSkillCache::default(),
        }
    }

    /// Runner-wide digest-verified MCP skill resource cache (SEP-2640).
    pub fn skills(&self) -> &McpSkillCache {
        &self.skills
    }

    fn entries(&self) -> std::sync::MutexGuard<'_, Entries> {
        self.entries
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Claims the single runner-shared `subscriptions/listen` task slot for
    /// `key`. Returns `None` if another task is already subscribed to `key`.
    pub fn claim_subscription(&self, key: McpCacheKey) -> Option<SubscriptionClaim> {
        let mut active = self
            .subscriptions
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        if active.insert(key.clone()) {
            Some(SubscriptionClaim {
                key,
                active: self.subscriptions.clone(),
            })
        } else {
            None
        }
    }

    /// The entry of `key`, if any. A stale entry hands its refresh to the
    /// first caller that finds it.
    pub fn get(&self, key: &McpCacheKey) -> Option<McpCacheHit> {
        let mut entries = self.entries();
        entries.tick += 1;
        let tick = entries.tick;
        let entry = entries.map.get_mut(key)?;
        entry.used = tick;
        let refresh = !entry.refreshing && entry.fetched.elapsed() >= entry.ttl;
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

    /// Stores a freshly fetched list with default TTL and public scope.
    pub fn put(&self, key: McpCacheKey, tools: Arc<Vec<rmcp::model::Tool>>) {
        self.put_with_hint(key, tools, None, None);
    }

    /// Stores a freshly fetched list honoring MCP `2026-07-28` `ttlMs` and
    /// `cacheScope` hints. Returns `false` when `cacheScope == Private` (the
    /// entry is withheld from the runner-wide cache and any prior shared entry
    /// is evicted).
    pub fn put_with_hint(
        &self,
        key: McpCacheKey,
        tools: Arc<Vec<rmcp::model::Tool>>,
        ttl_ms: Option<u64>,
        cache_scope: Option<CacheScope>,
    ) -> bool {
        if cache_scope == Some(CacheScope::Private) {
            self.remove(&key);
            return false;
        }
        let effective_ttl = ttl_ms
            .map(|ms| Duration::from_millis(ms).min(self.ttl))
            .unwrap_or(self.ttl);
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
                ttl: effective_ttl,
                refreshing: false,
                used,
            },
        );
        true
    }

    /// Drops the entry of `key`, so the next list refetches.
    pub fn remove(&self, key: &McpCacheKey) {
        self.entries().map.remove(key);
    }

    /// Drops all cached entries for `(scope, grant)` (e.g. on a
    /// `notifications/tools/list_changed` push).
    pub fn invalidate_grant(&self, scope: &McpScope, grant: &str) {
        self.entries()
            .map
            .retain(|k, _| !(&k.scope == scope && k.grant == grant));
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

/// Key for one digest-verified `skill://` resource blob.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct SkillBlobKey {
    server: McpCacheKey,
    uri: String,
    digest: String,
}

struct SkillBlobEntry {
    bytes: Arc<[u8]>,
    used: u64,
}

#[derive(Default)]
struct SkillBlobs {
    map: HashMap<SkillBlobKey, SkillBlobEntry>,
    total_bytes: usize,
    tick: u64,
}

/// Digest-verified LRU cache for MCP skill resource bytes (SEP-2640).
pub struct McpSkillCache {
    blobs: std::sync::Mutex<SkillBlobs>,
    capacity: usize,
    max_bytes: usize,
}

impl Default for McpSkillCache {
    fn default() -> Self {
        Self::with_limits(MCP_SKILL_FILES_CAPACITY, MCP_SKILL_FILES_MAX_BYTES)
    }
}

impl McpSkillCache {
    /// Creates a skill resource cache bounded by entry count and total bytes.
    pub fn with_limits(capacity: usize, max_bytes: usize) -> Self {
        Self {
            blobs: std::sync::Mutex::new(SkillBlobs::default()),
            capacity: capacity.max(1),
            max_bytes: max_bytes.max(1024),
        }
    }

    /// Returns cached verified bytes for `(server, uri, digest)` if present.
    pub fn get(&self, server: &McpCacheKey, uri: &str, digest: &str) -> Option<Arc<[u8]>> {
        let mut blobs = self
            .blobs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        blobs.tick += 1;
        let tick = blobs.tick;
        let key = SkillBlobKey {
            server: server.clone(),
            uri: uri.to_owned(),
            digest: digest.to_owned(),
        };
        let entry = blobs.map.get_mut(&key)?;
        entry.used = tick;
        Some(entry.bytes.clone())
    }

    /// Verifies `bytes` against `resource` (`size` + `sha256:` digest) and
    /// stores them in the cache when they fit under the byte limit.
    pub fn verify_and_put(
        &self,
        server: &McpCacheKey,
        resource: &rmcp::model::SkillResource,
        bytes: Vec<u8>,
    ) -> Result<Arc<[u8]>, rmcp::model::SkillIntegrityError> {
        resource.verify(&bytes)?;
        let len = bytes.len();
        let arc: Arc<[u8]> = Arc::from(bytes);
        if len > self.max_bytes {
            return Ok(arc);
        }
        let mut blobs = self
            .blobs
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        blobs.tick += 1;
        let used = blobs.tick;
        let key = SkillBlobKey {
            server: server.clone(),
            uri: resource.uri.clone(),
            digest: resource.digest.clone(),
        };
        if let Some(prev) = blobs.map.remove(&key) {
            blobs.total_bytes = blobs.total_bytes.saturating_sub(prev.bytes.len());
        }
        while !blobs.map.is_empty()
            && (blobs.map.len() >= self.capacity || blobs.total_bytes + len > self.max_bytes)
        {
            let oldest = blobs
                .map
                .iter()
                .min_by_key(|(_, entry)| entry.used)
                .map(|(k, _)| k.clone());
            if let Some(oldest) = oldest
                && let Some(removed) = blobs.map.remove(&oldest)
            {
                blobs.total_bytes = blobs.total_bytes.saturating_sub(removed.bytes.len());
            } else {
                break;
            }
        }
        blobs.total_bytes += len;
        blobs.map.insert(
            key,
            SkillBlobEntry {
                bytes: arc.clone(),
                used,
            },
        );
        Ok(arc)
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

    #[test]
    fn private_cache_scope_is_never_shared_and_zero_ttl_refreshes_immediately() {
        let cache = McpToolCache::default();
        cache.put(key("a"), Arc::default());
        assert!(!cache.put_with_hint(
            key("a"),
            Arc::default(),
            Some(60_000),
            Some(CacheScope::Private),
        ));
        assert!(cache.get(&key("a")).is_none());

        assert!(cache.put_with_hint(key("b"), Arc::default(), Some(0), Some(CacheScope::Public),));
        assert!(cache.get(&key("b")).unwrap().refresh);
    }

    #[test]
    fn subscription_claims_deduplicate_per_key_and_release_on_drop() {
        let cache = McpToolCache::default();
        let claim = cache.claim_subscription(key("a"));
        assert!(claim.is_some());
        assert!(cache.claim_subscription(key("a")).is_none());
        drop(claim);
        assert!(cache.claim_subscription(key("a")).is_some());
    }

    #[test]
    fn skill_cache_verifies_digest_and_rejects_tampering() {
        let cache = McpSkillCache::default();
        let k = key("skills-srv");
        let bytes = b"# Skill\nhello".to_vec();
        let res = rmcp::model::SkillResource::from_bytes("skill://demo/SKILL.md", &bytes);
        let stored = cache.verify_and_put(&k, &res, bytes.clone()).unwrap();
        assert_eq!(stored.as_ref(), bytes.as_slice());
        assert_eq!(
            cache.get(&k, &res.uri, &res.digest).unwrap().as_ref(),
            bytes.as_slice()
        );
        let err = cache
            .verify_and_put(&k, &res, b"# Skill\ntampr".to_vec())
            .unwrap_err();
        assert!(err.to_string().contains("digest"), "{err}");
    }
}
