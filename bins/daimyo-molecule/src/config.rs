//! The runner's configuration file (SPEC-0003 §13).

use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use serde::Deserialize;

/// Where the config is read from when neither `--config` nor the
/// environment names a file.
pub const DEFAULT_PATH: &str = "/etc/daimyo-molecule/config.toml";

/// The environment variable naming the config file.
pub const PATH_ENV: &str = "DAIMYO_MOLECULE_CONFIG";

/// `daimyo-molecule.toml`.
#[derive(Clone, Debug, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct RunnerConfig {
    /// Where the runner API and the runs' A2A agents listen.
    #[serde(default = "default_listen")]
    pub listen: SocketAddr,
    /// File holding the bearer token the engine authenticates with.
    pub token_file: PathBuf,
    /// The name cut reports and handles carry: the pod name.
    #[serde(default = "default_name")]
    pub name: String,
    /// Directory of components: `molecule-agent.wasm` plus the command
    /// components (`git.wasm`, `coreutils.wasm` with its `.names`, …).
    pub components: PathBuf,
    /// Directory the runs' workspaces live under.
    pub runs: PathBuf,
    /// Runs one runner holds at once; more are refused with `503`.
    #[serde(default = "default_max_runs")]
    pub max_runs: usize,
    /// The model context window the agent manages its history against.
    #[serde(default = "default_context_window")]
    pub context_window: u32,
    /// How deep the agent's subagents may nest (molecule §2.4).
    #[serde(default = "default_spawn_max_depth")]
    pub spawn_max_depth: u32,
    /// How many subagents of one run execute at once.
    #[serde(default = "default_spawn_max_concurrency")]
    pub spawn_max_concurrency: u32,
    /// Org-scoped host directories exposed as read-only PVC mounts (`spec.mounts`).
    #[serde(default)]
    pub mounts: Vec<RunnerMount>,
    /// Local tenant-isolated LRU warm cache under `<runs>/.cache/`.
    #[serde(default)]
    pub cache: CacheConfig,
    /// Optional Prometheus `/metrics` listener address (disabled when omitted).
    #[serde(default)]
    pub metrics_addr: Option<SocketAddr>,
    /// Maximum seconds to wait for active turns to finish on SIGTERM drain.
    #[serde(default = "default_drain_timeout_secs")]
    pub drain_timeout_secs: u64,
    /// Per-run disk usage cap in bytes (`0` disables per-run disk eviction).
    #[serde(default = "default_max_run_disk_bytes")]
    pub max_run_disk_bytes: u64,
    /// Runner-wide WebAssembly memory ceiling in bytes across all active runs,
    /// subagents, and commands (`0` disables the runner-wide cap while still
    /// enforcing each run's individual memory limit).
    #[serde(default = "default_max_total_memory_bytes")]
    pub max_total_memory_bytes: u64,
}

/// Default SIGTERM graceful drain timeout (150 s, inside a 180 s pod termination grace).
pub const DEFAULT_DRAIN_TIMEOUT_SECS: u64 = 150;

/// Default maximum disk usage per active run before eviction (4 GiB).
pub const DEFAULT_MAX_RUN_DISK_BYTES: u64 = 4 * 1024 * 1024 * 1024;

/// Default runner-wide WebAssembly memory ceiling (6 GiB, leaving headroom inside
/// an 8 GiB Kata microVM for host runtime, Wasmtime code maps, and OS buffers).
pub const DEFAULT_MAX_TOTAL_MEMORY_BYTES: u64 = 6 * 1024 * 1024 * 1024;

/// Default maximum total size for cached session workspaces (4 GiB).
pub const DEFAULT_CACHE_MAX_BYTES: u64 = 4 * 1024 * 1024 * 1024;

/// Default maximum total size for cached memory documents (512 MiB).
pub const DEFAULT_MEMORY_CACHE_MAX_BYTES: u64 = 512 * 1024 * 1024;

/// Local tenant-isolated LRU warm cache settings (`[cache]`).
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct CacheConfig {
    /// Enable the local warm cache under `<runs>/.cache/`.
    #[serde(default = "default_true")]
    pub enabled: bool,
    /// Maximum total bytes retained for cached session workspaces (LRU evicted).
    /// Setting this to `0` disables workspace caching.
    #[serde(default = "default_cache_max_bytes")]
    pub max_bytes: u64,
    /// Maximum total bytes retained for cached memory documents (LRU evicted).
    /// Setting this to `0` disables memory document caching.
    #[serde(default = "default_memory_cache_max_bytes")]
    pub memory_max_bytes: u64,
}

impl Default for CacheConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            max_bytes: DEFAULT_CACHE_MAX_BYTES,
            memory_max_bytes: DEFAULT_MEMORY_CACHE_MAX_BYTES,
        }
    }
}

impl CacheConfig {
    /// Whether session workspace caching is active.
    pub fn workspaces_enabled(&self) -> bool {
        self.enabled && self.max_bytes > 0
    }

    /// Whether org-scoped memory document caching is active.
    pub fn memory_enabled(&self) -> bool {
        self.enabled && self.memory_max_bytes > 0
    }
}

/// One org-scoped host directory allowed to back a read-only `AgentMount`.
#[derive(Clone, Debug, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields, rename_all = "camelCase")]
pub struct RunnerMount {
    /// Organization permitted to mount this claim (never cross-org).
    pub org: String,
    /// PersistentVolumeClaim name matching `AgentMount.claim`.
    pub claim: String,
    /// Host path inside the runner container where the PVC is mounted.
    pub path: PathBuf,
    /// Whether the mount is read-only; molecule refuses read-write mounts.
    #[serde(default = "default_true")]
    pub read_only: bool,
}

fn default_true() -> bool {
    true
}

fn default_cache_max_bytes() -> u64 {
    DEFAULT_CACHE_MAX_BYTES
}

fn default_memory_cache_max_bytes() -> u64 {
    DEFAULT_MEMORY_CACHE_MAX_BYTES
}

fn default_listen() -> SocketAddr {
    SocketAddr::from(([0, 0, 0, 0], 8090))
}

fn default_name() -> String {
    // Kubernetes sets the hostname of a pod to its name.
    std::env::var("HOSTNAME")
        .ok()
        .filter(|name| !name.is_empty())
        .unwrap_or_else(|| "daimyo-molecule".to_owned())
}

fn default_max_runs() -> usize {
    32
}

fn default_context_window() -> u32 {
    131_072
}

fn default_spawn_max_depth() -> u32 {
    2
}

fn default_spawn_max_concurrency() -> u32 {
    4
}

fn default_drain_timeout_secs() -> u64 {
    DEFAULT_DRAIN_TIMEOUT_SECS
}

fn default_max_run_disk_bytes() -> u64 {
    DEFAULT_MAX_RUN_DISK_BYTES
}

fn default_max_total_memory_bytes() -> u64 {
    DEFAULT_MAX_TOTAL_MEMORY_BYTES
}

impl RunnerConfig {
    /// Reads and parses `path`.
    pub fn load(path: &Path) -> anyhow::Result<Self> {
        let text = std::fs::read_to_string(path)
            .map_err(|error| anyhow::anyhow!("reading {}: {error}", path.display()))?;
        toml::from_str(&text).map_err(|error| anyhow::anyhow!("{}: {error}", path.display()))
    }

    /// The bearer token, read from [`RunnerConfig::token_file`]; an empty file
    /// is refused, since every request would then authenticate.
    pub fn token(&self) -> anyhow::Result<String> {
        let token = std::fs::read_to_string(&self.token_file)
            .map_err(|error| anyhow::anyhow!("reading {}: {error}", self.token_file.display()))?
            .trim()
            .to_owned();
        anyhow::ensure!(
            !token.is_empty(),
            "the runner token file {} is empty",
            self.token_file.display()
        );
        Ok(token)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn defaults_fill_everything_but_the_paths() {
        let config: RunnerConfig = toml::from_str(
            r#"
            tokenFile = "/t"
            components = "/c"
            runs = "/r"
            "#,
        )
        .expect("parses");
        assert_eq!(config.listen, default_listen());
        assert_eq!(config.max_runs, 32);
        assert_eq!(config.spawn_max_depth, 2);
        assert_eq!(config.cache, CacheConfig::default());
        assert!(config.cache.workspaces_enabled());
        assert!(config.cache.memory_enabled());
        assert_eq!(config.metrics_addr, None);
        assert_eq!(config.drain_timeout_secs, DEFAULT_DRAIN_TIMEOUT_SECS);
        assert_eq!(config.max_run_disk_bytes, DEFAULT_MAX_RUN_DISK_BYTES);
    }

    #[test]
    fn cache_section_overrides_and_disables_cleanly() {
        let disabled: RunnerConfig = toml::from_str(
            r#"
            tokenFile = "/t"
            components = "/c"
            runs = "/r"
            [cache]
            enabled = false
            "#,
        )
        .expect("parses");
        assert!(!disabled.cache.enabled);
        assert!(!disabled.cache.workspaces_enabled());
        assert!(!disabled.cache.memory_enabled());

        let custom: RunnerConfig = toml::from_str(
            r#"
            tokenFile = "/t"
            components = "/c"
            runs = "/r"
            [cache]
            maxBytes = 0
            memoryMaxBytes = 1048576
            "#,
        )
        .expect("parses");
        assert!(custom.cache.enabled);
        assert!(!custom.cache.workspaces_enabled());
        assert!(custom.cache.memory_enabled());
        assert_eq!(custom.cache.memory_max_bytes, 1_048_576);
    }

    #[test]
    fn unknown_keys_are_refused() {
        let error = toml::from_str::<RunnerConfig>(
            r#"
            tokenFile = "/t"
            components = "/c"
            runs = "/r"
            maxRun = 3
            "#,
        )
        .expect_err("a typo is an error, not a silent default");
        assert!(error.to_string().contains("maxRun"), "{error}");
    }
}
