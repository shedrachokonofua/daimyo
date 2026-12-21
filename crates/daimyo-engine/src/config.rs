//! Timing, caps and defaults the engine runs with (§8.5, §17).

use std::collections::BTreeMap;
use std::path::PathBuf;
use std::time::Duration;

/// Default cluster-wide concurrency caps per harness kind (`agy: 4`),
/// shared across all orgs and swarms so subscription-backed CLI harnesses
/// overflow cleanly to Molecule fallback agents instead of saturating quota.
pub fn default_harness_max_concurrent() -> BTreeMap<String, u32> {
    BTreeMap::from([("agy".to_owned(), 4)])
}

/// Which search engine backs `memory_search`, `recall_search`, and
/// `recall_query`'s `semantic_score()`.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "lowercase")]
pub enum SearchBackendKind {
    /// Standalone built-in PostgreSQL FTS + pgvector hybrid search (default).
    #[default]
    Postgres,
    /// External Delphi HTTP search & rerank service.
    Delphi,
}

impl SearchBackendKind {
    /// Parses `"postgres"` or `"delphi"` (case-insensitive, trimmed).
    pub fn parse(raw: &str) -> Result<Self, String> {
        match raw.trim().to_ascii_lowercase().as_str() {
            "postgres" => Ok(Self::Postgres),
            "delphi" => Ok(Self::Delphi),
            other => Err(format!(
                "invalid DAIMYO_SEARCH_BACKEND {other:?}: expected \"postgres\" or \"delphi\""
            )),
        }
    }

    /// Lowercase canonical backend name.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Postgres => "postgres",
            Self::Delphi => "delphi",
        }
    }
}

/// Default collection name prefix in Delphi (`<prefix><org>.memory` / `<prefix><org>.recall`).
pub const DEFAULT_DELPHI_COLLECTION_PREFIX: &str = "daimyo.";

/// Default HTTP request timeout for Delphi calls (10 seconds).
pub const DEFAULT_DELPHI_TIMEOUT_MS: u64 = 10_000;

/// Client configuration for the Delphi search backend.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct DelphiConfig {
    /// Base URL of the Delphi HTTP API (e.g. `http://delphi.delphi.svc.cluster.local:8080`).
    pub url: String,
    /// Path to a projected Kubernetes ServiceAccount JWT (cached 60s).
    pub token_file: Option<PathBuf>,
    /// Optional static bearer token for local development or tests.
    pub token: Option<String>,
    /// Global default for `egress_allowed` on provisioned Delphi collections.
    pub egress_allowed: bool,
    /// Per-org allowlist permitted to set `egress_allowed: true` even when
    /// `egress_allowed` is `false` (e.g. `["personal"]`).
    pub egress_orgs: Vec<String>,
    /// Collection prefix (default `"daimyo."`).
    pub collection_prefix: String,
    /// HTTP request timeout (default 10s).
    pub timeout: Duration,
}

impl Default for DelphiConfig {
    fn default() -> Self {
        Self {
            url: String::new(),
            token_file: None,
            token: None,
            egress_allowed: false,
            egress_orgs: Vec::new(),
            collection_prefix: DEFAULT_DELPHI_COLLECTION_PREFIX.to_owned(),
            timeout: Duration::from_millis(DEFAULT_DELPHI_TIMEOUT_MS),
        }
    }
}

impl DelphiConfig {
    /// Whether `org`'s Delphi collections should enable external model egress
    /// (LLM Decision Judge + Router) rather than staying local-only.
    pub fn egress_allowed_for_org(&self, org: &str) -> bool {
        self.egress_allowed || self.egress_orgs.iter().any(|allowed| allowed == org)
    }

    /// Validates that Delphi settings are complete and well-formed.
    pub fn validate(&self) -> Result<(), String> {
        let trimmed = self.url.trim();
        if trimmed.is_empty() {
            return Err(
                "search backend is set to \"delphi\" but DAIMYO_DELPHI_URL (or search.delphi.url) is empty"
                    .to_owned(),
            );
        }
        let parsed = url::Url::parse(trimmed)
            .map_err(|err| format!("invalid Delphi URL {trimmed:?}: {err}"))?;
        if !matches!(parsed.scheme(), "http" | "https") {
            return Err(format!(
                "invalid Delphi URL {trimmed:?}: scheme must be http or https"
            ));
        }
        if self.collection_prefix.trim().is_empty() {
            return Err("DAIMYO_DELPHI_COLLECTION_PREFIX must not be empty".to_owned());
        }
        if self.timeout.is_zero() {
            return Err("DAIMYO_DELPHI_TIMEOUT_MS must be greater than 0".to_owned());
        }
        Ok(())
    }
}

/// Pluggable search backend selection and settings.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct SearchConfig {
    /// Selected search backend (`Postgres` by default).
    pub backend: SearchBackendKind,
    /// Delphi connection and policy settings (required when `backend == Delphi`).
    pub delphi: DelphiConfig,
}

impl SearchConfig {
    /// Builds a [`SearchConfig`] from process environment variables and validates it.
    pub fn from_env() -> Result<Self, String> {
        Self::from_lookup(|key| std::env::var(key).ok())
    }

    /// Builds a [`SearchConfig`] from a custom key lookup (deterministic in tests).
    pub fn from_lookup<F>(lookup: F) -> Result<Self, String>
    where
        F: Fn(&str) -> Option<String>,
    {
        let mut cfg = Self::default();
        cfg.apply_env_lookup(lookup)?;
        cfg.validate()?;
        Ok(cfg)
    }

    /// Applies `DAIMYO_SEARCH_*` / `DAIMYO_DELPHI_*` overrides from process environment.
    pub fn apply_env_overrides(&mut self) -> Result<(), String> {
        self.apply_env_lookup(|key| std::env::var(key).ok())
    }

    /// Applies `DAIMYO_SEARCH_*` / `DAIMYO_DELPHI_*` overrides from a lookup closure.
    pub fn apply_env_lookup<F>(&mut self, lookup: F) -> Result<(), String>
    where
        F: Fn(&str) -> Option<String>,
    {
        if let Some(raw) = lookup("DAIMYO_SEARCH_BACKEND")
            && !raw.trim().is_empty()
        {
            self.backend = SearchBackendKind::parse(&raw)?;
        }
        if let Some(raw) = lookup("DAIMYO_DELPHI_URL") {
            self.delphi.url = raw.trim().to_owned();
        }
        if let Some(raw) = lookup("DAIMYO_DELPHI_TOKEN_FILE") {
            let trimmed = raw.trim();
            self.delphi.token_file = (!trimmed.is_empty()).then(|| PathBuf::from(trimmed));
        }
        if let Some(raw) = lookup("DAIMYO_DELPHI_TOKEN") {
            let trimmed = raw.trim();
            self.delphi.token = (!trimmed.is_empty()).then(|| trimmed.to_owned());
        }
        if let Some(raw) = lookup("DAIMYO_DELPHI_EGRESS_ALLOWED")
            && !raw.trim().is_empty()
        {
            self.delphi.egress_allowed = parse_env_bool("DAIMYO_DELPHI_EGRESS_ALLOWED", &raw)?;
        }
        if let Some(raw) = lookup("DAIMYO_DELPHI_EGRESS_ORGS") {
            self.delphi.egress_orgs = parse_comma_list(&raw);
        }
        if let Some(raw) = lookup("DAIMYO_DELPHI_COLLECTION_PREFIX")
            && !raw.trim().is_empty()
        {
            self.delphi.collection_prefix = raw.trim().to_owned();
        }
        if let Some(raw) = lookup("DAIMYO_DELPHI_TIMEOUT_MS")
            && !raw.trim().is_empty()
        {
            let ms: u64 = raw.trim().parse().map_err(|_| {
                format!("invalid DAIMYO_DELPHI_TIMEOUT_MS {raw:?}: expected a positive integer")
            })?;
            if ms == 0 {
                return Err("DAIMYO_DELPHI_TIMEOUT_MS must be greater than 0".to_owned());
            }
            self.delphi.timeout = Duration::from_millis(ms);
        }
        Ok(())
    }

    /// Validates the active search backend configuration.
    pub fn validate(&self) -> Result<(), String> {
        match self.backend {
            SearchBackendKind::Postgres => Ok(()),
            SearchBackendKind::Delphi => self.delphi.validate(),
        }
    }
}

fn parse_env_bool(name: &str, raw: &str) -> Result<bool, String> {
    match raw.trim().to_ascii_lowercase().as_str() {
        "true" | "1" | "yes" => Ok(true),
        "false" | "0" | "no" => Ok(false),
        other => Err(format!("invalid {name} {other:?}: expected true or false")),
    }
}

fn parse_comma_list(raw: &str) -> Vec<String> {
    raw.split(',')
        .map(str::trim)
        .filter(|item| !item.is_empty())
        .map(str::to_owned)
        .collect()
}

/// Output caps of one task (§8.5, §17).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct Caps {
    /// Largest serialized event the engine relays, in bytes.
    pub max_event_bytes: usize,
    /// Largest serialized result the engine accepts, in bytes.
    pub max_result_bytes: usize,
    /// Most events one task may emit.
    pub max_events: u64,
}

impl Default for Caps {
    fn default() -> Self {
        Self {
            // 1 MiB ceiling so verbose reasoning/text/tool-call progress events
            // and Molecule's 256 KiB MCP_RESULT_LIMIT never trip the cap.
            max_event_bytes: 1024 * 1024,
            max_result_bytes: 1024 * 1024,
            max_events: 50_000,
        }
    }
}

/// Persistent block PVC workspace configuration for Pod sessions.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct WorkspacePvcConfig {
    /// Kubernetes `StorageClass` name (e.g. `"ceph-rbd"`). Empty uses the
    /// cluster's default storage class.
    pub storage_class: String,
    /// CSI `VolumeSnapshotClass` name (e.g. `"ceph-rbd-snapshot"`). Empty
    /// disables CSI turn-boundary snapshots and grace-period compaction.
    pub snapshot_class: String,
    /// Minimum virtual capacity requested for each session PVC (e.g. `"20Gi"`);
    /// actual request is `max(default_size, agent.resources.workspace)`.
    pub default_size: String,
    /// How long a cold session keeps its detached PVC before compacting it into
    /// a `VolumeSnapshot` and deleting the PVC (default 24 h).
    pub pvc_grace: Duration,
    /// How often the compactor scans for cold PVCs past `pvc_grace` (default 5 m).
    pub compaction_interval: Duration,
}

impl Default for WorkspacePvcConfig {
    fn default() -> Self {
        Self {
            storage_class: String::new(),
            snapshot_class: String::new(),
            default_size: "20Gi".to_owned(),
            pvc_grace: Duration::from_secs(86_400),
            compaction_interval: Duration::from_secs(300),
        }
    }
}

/// How one engine replica behaves.
#[derive(Clone, Debug, PartialEq)]
pub struct EngineConfig {
    /// Lease owner written into `tasks.lease_owner`.
    pub replica_id: String,
    /// How long a lease stays valid without renewal (§8.5).
    pub lease_ttl: Duration,
    /// How often a supervising replica renews its leases (§8.5).
    pub lease_renew: Duration,
    /// How long a cancellation waits for the agent's terminal event (§8.5).
    pub cancel_grace: Duration,
    /// Deadline of a task that names none, and whose operation names none (§17).
    pub deadline_default: Duration,
    /// The longest deadline a task may have (§17).
    pub deadline_max: Duration,
    /// Output caps (§8.5).
    pub caps: Caps,
    /// Idle scan backstop when a wake is missed; expiry scans cap it by half the lease TTL.
    pub poll_interval: Duration,
    /// Maximum adoption recovery delay, also bounded by half the lease TTL.
    pub adoption_interval: Duration,
    /// Concurrent tasks assumed when the org row carries no quota (§17).
    pub quota_default_concurrent_tasks: u32,
    /// Internal concurrent hot-session ceiling for lightweight Wasm-backed
    /// sessions (SPEC-0005 Stage 1A; intentionally kept out of `Org` CRDs).
    pub quota_default_molecule_sessions: u32,
    /// Internal concurrent active-task ceiling for lightweight Wasm-backed
    /// tasks (SPEC-0005 Stage 1A; intentionally kept out of `Org` CRDs).
    pub quota_default_molecule_tasks: u32,
    /// Cluster-wide concurrency caps per harness kind (e.g. `agy: 4`).
    /// Swarm role pools overflow to the next entry in `RoleSpec.agents` once
    /// a harness reaches its cap across all orgs and swarms.
    pub harness_max_concurrent: BTreeMap<String, u32>,
    /// Per-parent agent-call budgets, also enforced on direct API/MCP creation.
    pub agent_call_limits: daimyo_types::grants::AgentCallLimits,
    /// Image of the `daimyo-sidecar` injected into every task pod (§8.3).
    pub sidecar_image: String,
    /// Image of the built-in `workflow-runner` (§11.5), pinned to a digest;
    /// `None` when the server configures none, and script runs then fail.
    pub runner_image: Option<String>,
    /// Email domain for per-agent Git attribution; absent uses `daimyo.invalid`.
    pub git_identity_email_domain: Option<String>,
    /// The longest a session workspace snapshot may run in the sidecar
    /// before it is abandoned and the pod torn down anyway (§11a.2).
    pub snapshot_timeout: Duration,
    /// The longest a session route waits for a hot session's pod to
    /// settle before it gives up: the workspace file routes wait for the
    /// first pod handle — the window between create, `:warm` or a resume
    /// and the supervisor recording the handle — and answer 503
    /// `retry_after` (§11a.5), except that no journal means an empty
    /// listing or a missing file; a rewind waits for the pod it stopped
    /// to be gone — the manifest cut must not race the dying pod's
    /// journal sync — and refuses with nothing changed (§11a.7).
    pub session_pod_wait: Duration,
    /// How long a renewed session grants file is given to settle on the
    /// running pod (its sidecar re-reads the file on every request, so a
    /// request already in flight keeps the old key) before the set it
    /// replaced is revoked (X5).
    pub grant_handoff: Duration,
    /// How often a pod syncs its memory mounts while it lives (§11c.3).
    pub memory_sync_interval: Duration,
    /// The longest a memory sync exec may run in the sidecar before it is
    /// abandoned; the next tick or the terminal sync retries (§11c.3).
    pub memory_sync_timeout: Duration,
    /// The largest total of documents one mount fetches into `/memory` (§17).
    pub memory_max_mount_bytes: i64,
    /// The LiteLLM model alias memory documents are embedded with (§11c.3).
    pub memory_embedding_model: String,
    /// Text put before a recall question when it is embedded
    /// (`[memory] embeddingQueryPrefix`, §11c.3): the instruction an
    /// embedding model trained with one expects on the question's side.
    /// `None` embeds the question bare.
    pub memory_embedding_query_prefix: Option<String>,
    /// The LiteLLM rerank alias recall orders its candidates with
    /// (`[memory] rerankModel`, §11c.3). `None` keeps the fused order.
    pub memory_rerank_model: Option<String>,
    /// How often the memory indexer looks for documents to index.
    pub memory_index_interval: Duration,
    /// How many documents one indexer pass embeds.
    pub memory_index_batch: i64,
    /// The model alias the built-in dreamer runs on (`[memory] dreamerModel`,
    /// §11c.3). `None` refuses a dream that names no `agent` (`invalid-input`).
    pub memory_dreamer_model: Option<String>,
    /// The dollar budget of the built-in dreamer's model grant (§11c.3).
    pub memory_dreamer_budget_usd: f64,
    /// The model alias the built-in observer runs on (`[memory]
    /// observerModel`, §11c.3). `None` leaves observation off.
    pub memory_observer_model: Option<String>,
    /// The dollar budget of the built-in observer's model grant (§11c.3).
    pub memory_observer_budget_usd: f64,
    /// Image of the claude-code harness the built-in dreamer runs, pinned by
    /// digest (`[harness.images].claude-code`); `None` when none is configured.
    pub dreamer_image: Option<String>,
    /// Current molecule agent component pinned by digest
    /// (`[harness.images].molecule`, SPEC-0003 D-M4); `None` when none is
    /// configured. Used when a session or durable task pinned to a retired
    /// molecule component digest can no longer find a runner holding it.
    pub molecule_agent_component: Option<String>,
    /// How many archived conversations one dream reads at most (§11c.3): a
    /// guard against a store with years of them and no `since`, not a size
    /// the dreamer has to fit.
    pub memory_dream_transcripts: i64,
    /// The upkeep settings a store takes for what it does not set itself
    /// (`[memory.upkeep]`, §11c.3).
    pub memory_upkeep: daimyo_types::memory::Upkeep,
    /// How often the upkeep loop looks for what is due.
    pub memory_upkeep_interval: Duration,
    /// Persistent block PVC workspace settings for Pod sessions (`None` keeps
    /// ephemeral `emptyDir` + S3 workspace snapshots).
    pub workspace_pvc: Option<WorkspacePvcConfig>,
    /// Optional allowlist of service principal `sub`s permitted to create and
    /// release file sets (§8.6). Empty permits any authenticated same-org
    /// `Principal::Service`; workloads and human users are always denied.
    pub file_set_owners: Vec<String>,
    /// Pluggable search backend selection and settings (`Postgres` by default).
    pub search: SearchConfig,
}

impl Default for EngineConfig {
    fn default() -> Self {
        Self {
            replica_id: default_replica_id(),
            lease_ttl: Duration::from_secs(30),
            lease_renew: Duration::from_secs(10),
            cancel_grace: daimyo_types::task::CANCEL_GRACE,
            deadline_default: Duration::from_secs(60 * 60),
            deadline_max: Duration::from_secs(8 * 60 * 60),
            caps: Caps::default(),
            poll_interval: Duration::from_secs(5),
            adoption_interval: Duration::from_secs(1),
            quota_default_concurrent_tasks: 10,
            quota_default_molecule_sessions: 64,
            quota_default_molecule_tasks: 64,
            harness_max_concurrent: default_harness_max_concurrent(),
            agent_call_limits: Default::default(),
            sidecar_image: String::new(),
            runner_image: None,
            git_identity_email_domain: None,
            snapshot_timeout: Duration::from_secs(120),
            session_pod_wait: Duration::from_secs(60),
            grant_handoff: Duration::from_secs(3 * 60),
            memory_sync_interval: Duration::from_secs(60),
            memory_sync_timeout: Duration::from_secs(120),
            memory_max_mount_bytes: daimyo_types::memory::MAX_MOUNT_BYTES,
            memory_embedding_model: "text-embedding-3-small".to_owned(),
            memory_embedding_query_prefix: None,
            memory_rerank_model: None,
            memory_index_interval: Duration::from_secs(30),
            memory_index_batch: 32,
            memory_dreamer_model: None,
            memory_dreamer_budget_usd: 0.25,
            memory_observer_model: None,
            memory_observer_budget_usd: 1.0,
            dreamer_image: None,
            molecule_agent_component: None,
            memory_dream_transcripts: 1000,
            memory_upkeep: daimyo_types::memory::Upkeep::default(),
            memory_upkeep_interval: Duration::from_secs(5 * 60),
            workspace_pvc: None,
            file_set_owners: Vec::new(),
            search: SearchConfig::default(),
        }
    }
}

/// A replica id from the hostname and process id, stable for the process.
fn default_replica_id() -> String {
    let host = std::env::var("HOSTNAME").unwrap_or_else(|_| "daimyo".to_owned());
    format!("{host}-{}", std::process::id())
}

/// Resolve the commit attribution of a task or session pod before it is
/// launched: the agent's `git.author` (from its compiled revision), else the
/// org's Git config.
pub(crate) async fn configure_git_identity(
    deps: &crate::EngineDeps,
    compiled: &daimyo_config::CompiledRevision,
    launch: &mut daimyo_launcher::LaunchSpec,
) -> Result<(), String> {
    let mut tx = deps
        .store
        .engine_tx()
        .await
        .map_err(|err| err.to_string())?;
    let row = daimyo_store::orgs::get(&mut tx, launch.target.org.as_str())
        .await
        .map_err(|err| err.to_string())?
        .ok_or_else(|| format!("org {} is gone", launch.target.org))?;
    let org: daimyo_types::crd::OrgSpec =
        serde_json::from_value(row.spec).map_err(|err| err.to_string())?;
    tx.commit().await.map_err(|err| err.to_string())?;
    daimyo_launcher::git_identity_env(
        &mut launch.env,
        &launch.target,
        org.git.as_ref(),
        compiled.git_author.as_ref(),
        deps.cfg.git_identity_email_domain.as_deref(),
    );
    Ok(())
}

#[cfg(test)]
mod tests {
    #[test]
    fn engine_agent_call_limits_match_sidecar_defaults() {
        let limits = super::EngineConfig::default().agent_call_limits;
        assert_eq!(limits, daimyo_types::grants::AgentCallLimits::default());
        assert_eq!((limits.concurrent, limits.total), (4, 16));
    }

    #[test]
    fn default_max_event_bytes_accommodates_molecule_mcp_limit() {
        assert_eq!(super::Caps::default().max_event_bytes, 1024 * 1024);
    }

    #[test]
    fn search_config_defaults_to_postgres_and_validates_delphi() {
        let default = super::SearchConfig::from_lookup(|_| None).expect("defaults valid");
        assert_eq!(default.backend, super::SearchBackendKind::Postgres);
        assert_eq!(default.delphi.collection_prefix, "daimyo.");
        assert_eq!(default.delphi.timeout, std::time::Duration::from_secs(10));
        assert!(!default.delphi.egress_allowed);
        assert!(default.delphi.egress_orgs.is_empty());

        // Delphi without URL fails fast with a clear error.
        let missing_url = super::SearchConfig::from_lookup(|k| match k {
            "DAIMYO_SEARCH_BACKEND" => Some("delphi".to_owned()),
            _ => None,
        })
        .expect_err("delphi without URL must fail");
        assert!(
            missing_url.contains("DAIMYO_DELPHI_URL"),
            "unexpected error: {missing_url}"
        );

        // Unknown backend fails cleanly.
        let bad_backend = super::SearchConfig::from_lookup(|k| match k {
            "DAIMYO_SEARCH_BACKEND" => Some("elasticsearch".to_owned()),
            _ => None,
        })
        .expect_err("unknown backend must fail");
        assert!(bad_backend.contains("DAIMYO_SEARCH_BACKEND"));

        // Full Delphi configuration parses all env vars and per-org egress allowlist.
        let delphi = super::SearchConfig::from_lookup(|k| match k {
            "DAIMYO_SEARCH_BACKEND" => Some("delphi".to_owned()),
            "DAIMYO_DELPHI_URL" => Some("http://delphi.delphi.svc.cluster.local:8080".to_owned()),
            "DAIMYO_DELPHI_TOKEN_FILE" => Some("/var/run/secrets/delphi/token".to_owned()),
            "DAIMYO_DELPHI_EGRESS_ALLOWED" => Some("false".to_owned()),
            "DAIMYO_DELPHI_EGRESS_ORGS" => Some("personal, lab ".to_owned()),
            "DAIMYO_DELPHI_COLLECTION_PREFIX" => Some("custom.".to_owned()),
            "DAIMYO_DELPHI_TIMEOUT_MS" => Some("4500".to_owned()),
            _ => None,
        })
        .expect("full delphi config parses");
        assert_eq!(delphi.backend, super::SearchBackendKind::Delphi);
        assert_eq!(
            delphi.delphi.url,
            "http://delphi.delphi.svc.cluster.local:8080"
        );
        assert_eq!(
            delphi.delphi.token_file,
            Some(std::path::PathBuf::from("/var/run/secrets/delphi/token"))
        );
        assert!(!delphi.delphi.egress_allowed);
        assert!(delphi.delphi.egress_allowed_for_org("personal"));
        assert!(delphi.delphi.egress_allowed_for_org("lab"));
        assert!(!delphi.delphi.egress_allowed_for_org("seven30"));
        assert_eq!(delphi.delphi.collection_prefix, "custom.");
        assert_eq!(
            delphi.delphi.timeout,
            std::time::Duration::from_millis(4500)
        );

        // Zero timeout fails.
        assert!(
            super::SearchConfig::from_lookup(|k| match k {
                "DAIMYO_SEARCH_BACKEND" => Some("delphi".to_owned()),
                "DAIMYO_DELPHI_URL" => Some("http://delphi:8080".to_owned()),
                "DAIMYO_DELPHI_TIMEOUT_MS" => Some("0".to_owned()),
                _ => None,
            })
            .is_err()
        );
    }
}
