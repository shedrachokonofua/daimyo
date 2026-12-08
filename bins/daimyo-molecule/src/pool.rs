//! The runs one runner holds, and how a run is prepared (SPEC-0003 §4.3, §7).

use std::collections::HashMap;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};

use daimyo_launcher::{LaunchSpec, Runtime};
use daimyo_sidecar::inputs::InputFile;
use daimyo_sidecar::journal::{
    Journal, read_restored_marker, restore_journal, staging_dir, write_restored_marker,
};
use molecule_host::hooks::SpawnPolicy;
use molecule_host::registry::Registry;
use sha2::{Digest, Sha256};
use tokio::sync::RwLock;

use crate::cache::{CACHE_DIR_NAME, MemoryFetchStats, WarmCache, canonical_object_path};
use crate::config::{RunnerConfig, RunnerMount};
use crate::harness::HarnessDoc;
use crate::memory::resolve_pvc_mounts;
use crate::run::{Run, RunCacheSeed, RunDirs, Shared};

/// How long past its deadline a run is kept before the reaper removes it:
/// the engine finishes every run it knows of, so only an orphan lives this long.
const REAP_AFTER_DEADLINE: chrono::TimeDelta = chrono::TimeDelta::minutes(5);

/// How often the reaper looks.
const REAP_INTERVAL: Duration = Duration::from_secs(60);

/// Why a run could not be created.
#[derive(Debug, thiserror::Error)]
pub enum CreateError {
    /// The runner holds `maxRuns` runs.
    #[error("the runner holds {0} runs, its limit")]
    Full(usize),
    /// This runner does not hold the agent component the spec pins (a
    /// rollout in progress): another runner may.
    #[error("{0}")]
    NoComponent(String),
    /// The spec is not one this runner can serve.
    #[error("{0}")]
    Invalid(String),
    /// A workspace or journal restore failed; `container` names which, as the
    /// pod backend's init containers do.
    #[error("{container} failed: {detail}")]
    Restore {
        /// `restore` or `restore-journal`.
        container: &'static str,
        /// What failed.
        detail: String,
    },
    /// The run's directories, inputs or journal could not be prepared.
    #[error("{0}")]
    Prepare(String),
}

/// Every run on this runner.
pub struct Pool {
    /// This runner process's identity; a restart is a new boot id, so the
    /// engine can tell its runs are gone (SPEC-0003 D-M10).
    pub boot_id: String,
    shared: Shared,
    agents: HashMap<String, Arc<[u8]>>,
    runs_dir: PathBuf,
    max_runs: usize,
    runner_mounts: Vec<RunnerMount>,
    cache: Arc<WarmCache>,
    http_client: reqwest::Client,
    runs: RwLock<HashMap<String, Arc<Run>>>,
}

impl Pool {
    /// Loads the components and precompiles every command and agent, so no
    /// run pays a compile.
    pub fn load(config: &RunnerConfig) -> anyhow::Result<Self> {
        let registry = Registry::load(&config.components)?;
        let agents = load_agents(&config.components.join("agents"), &registry)?;
        anyhow::ensure!(
            !agents.is_empty(),
            "no agent component under {}/agents",
            config.components.display()
        );
        clear_runs(&config.runs)?;
        let cache = Arc::new(WarmCache::open(
            config.runs.join(CACHE_DIR_NAME),
            config.cache.clone(),
        )?);
        let http_client = reqwest::Client::new();
        let model_client = molecule_cli::model::client()?;
        let git_client = molecule_cli::git::client()?;
        let tls = daimyo_sidecar::proxy::tls_config(None)?;
        let files_client = daimyo_sidecar::proxy::Clients::new(tls).files;
        Ok(Self {
            boot_id: ulid::Ulid::generate().to_string(),
            shared: Shared {
                registry,
                context_window: config.context_window,
                spawn: SpawnPolicy {
                    max_depth: config.spawn_max_depth,
                    max_concurrency: config.spawn_max_concurrency,
                },
                model_client,
                git_client,
                files_client,
                mcp_tools: Arc::default(),
                model_limits: Arc::default(),
            },
            agents,
            runs_dir: config.runs.clone(),
            max_runs: config.max_runs,
            runner_mounts: config.mounts.clone(),
            cache,
            http_client,
            runs: RwLock::new(HashMap::new()),
        })
    }

    /// The runner's local tenant-isolated warm cache.
    pub fn cache(&self) -> &Arc<WarmCache> {
        &self.cache
    }

    /// The agent digests this runner can run, `sha256:<hex>`.
    pub fn agent_digests(&self) -> Vec<String> {
        let mut digests: Vec<_> = self
            .agents
            .keys()
            .map(|hex| format!("sha256:{hex}"))
            .collect();
        digests.sort();
        digests
    }

    /// The run of `workload`.
    pub async fn get(&self, workload: &str) -> Option<Arc<Run>> {
        self.runs.read().await.get(workload).cloned()
    }

    /// Prepares and registers a run; an existing run of the same workload is
    /// replaced (a retried start).
    pub async fn create(&self, spec: LaunchSpec) -> Result<Arc<Run>, CreateError> {
        if spec.runtime != Runtime::Molecule {
            return Err(CreateError::Invalid(
                "the spec is not a molecule launch".to_owned(),
            ));
        }
        let doc = HarnessDoc::from_bundle(&spec.config_bundle).map_err(CreateError::Invalid)?;
        let agent = self.agent(&spec.image)?;
        let workload = spec.target.workload.to_string();
        validate_segment(&workload).map_err(CreateError::Invalid)?;
        let pvc_mounts =
            resolve_pvc_mounts(spec.target.org.as_ref(), &spec.mounts, &self.runner_mounts)
                .map_err(CreateError::Invalid)?;
        {
            let runs = self.runs.read().await;
            if !runs.contains_key(&workload) && runs.len() >= self.max_runs {
                return Err(CreateError::Full(self.max_runs));
            }
        }
        self.remove(&workload).await;

        let mut dirs = RunDirs::at(self.runs_dir.join(&workload));
        let prepared = match prepare(&spec, &doc, &mut dirs, &self.cache, &self.http_client).await {
            Ok(prepared) => prepared,
            Err(error) => {
                let _ = tokio::fs::remove_dir_all(&dirs.root).await;
                return Err(error);
            }
        };
        let secret = hex::encode(rand::random::<[u8; 24]>());
        let root = dirs.root.clone();
        let run = match Run::new(
            spec,
            doc,
            agent,
            self.shared.clone(),
            dirs,
            prepared.journal,
            secret,
            pvc_mounts,
            RunCacheSeed {
                restored_manifest_sha256: prepared.restored_manifest_sha256,
                restored_snapshot_key: prepared.restored_snapshot_key,
                had_initial_files: prepared.had_initial_files,
            },
        ) {
            Ok(run) => Arc::new(run),
            Err(error) => {
                let _ = tokio::fs::remove_dir_all(&root).await;
                return Err(error);
            }
        };
        let mut runs = self.runs.write().await;
        if !runs.contains_key(&workload) && runs.len() >= self.max_runs {
            drop(runs);
            let _ = tokio::fs::remove_dir_all(&run.dirs.root).await;
            return Err(CreateError::Full(self.max_runs));
        }
        runs.insert(workload, run.clone());
        Ok(run)
    }

    /// Removes `workload`'s run: cancels its turn, caches its workspace when it
    /// is a clean retired session, and deletes the remaining run directory.
    pub async fn remove(&self, workload: &str) {
        let removed = self.runs.write().await.remove(workload);
        if let Some(run) = removed {
            // The turn must be over before its directory moves or goes: a turn
            // still running would journal the deletion as the workspace's state.
            run.retire().await;
            if self.cache.workspaces_enabled() && run.is_session() {
                let (manifest_sha256, snapshot_key) = run.cache_keys().await;
                if (manifest_sha256.is_some() || snapshot_key.is_some())
                    && let Err(error) = self
                        .cache
                        .put_workspace(
                            run.org(),
                            &run.workload,
                            &run.dirs.work,
                            manifest_sha256,
                            snapshot_key,
                        )
                        .await
                {
                    tracing::warn!(
                        org = %run.org(),
                        workload = %run.workload,
                        %error,
                        "could not cache retired session workspace"
                    );
                }
            }
        }
        let root = self.runs_dir.join(workload);
        if validate_segment(workload).is_ok()
            && tokio::fs::try_exists(&root).await.unwrap_or(false)
            && let Err(error) = tokio::fs::remove_dir_all(&root).await
        {
            tracing::warn!(%workload, %error, "a run directory could not be removed");
        }
    }

    /// Removes runs past their deadline, every [`REAP_INTERVAL`], forever.
    pub async fn reap(self: Arc<Self>) {
        let mut tick = tokio::time::interval(REAP_INTERVAL);
        loop {
            tick.tick().await;
            let now = chrono::Utc::now();
            let expired: Vec<String> = self
                .runs
                .read()
                .await
                .iter()
                .filter(|(_, run)| run.deadline + REAP_AFTER_DEADLINE < now)
                .map(|(workload, _)| workload.clone())
                .collect();
            for workload in expired {
                tracing::info!(%workload, "reaping a run past its deadline");
                self.remove(&workload).await;
            }
        }
    }

    /// The agent component `image` pins: `<name>@sha256:<hex>`.
    fn agent(&self, image: &str) -> Result<Arc<[u8]>, CreateError> {
        let hex = image
            .rsplit_once("@sha256:")
            .map(|(_, hex)| hex)
            .ok_or_else(|| {
                CreateError::Invalid(format!("agent component {image:?} is not pinned by sha256"))
            })?;
        self.agents.get(hex).cloned().ok_or_else(|| {
            CreateError::NoComponent(format!(
                "this runner has no agent component sha256:{hex}; it holds {:?}",
                self.agent_digests()
            ))
        })
    }
}

/// Creates the runs directory, clearing stale active run directories from a
/// previous runner process while preserving `.cache/` across restarts.
pub(crate) fn clear_runs(dir: &Path) -> anyhow::Result<()> {
    std::fs::create_dir_all(dir)?;
    for entry in std::fs::read_dir(dir)? {
        let entry = entry?;
        if entry.file_name() == CACHE_DIR_NAME {
            continue;
        }
        let path = entry.path();
        let meta = std::fs::symlink_metadata(&path)?;
        if meta.is_dir() {
            std::fs::remove_dir_all(&path)?;
        } else {
            std::fs::remove_file(&path)?;
        }
    }
    Ok(())
}

/// Every `agents/*.wasm`, by the hex SHA-256 of its bytes, each compiled now.
fn load_agents(dir: &Path, registry: &Registry) -> anyhow::Result<HashMap<String, Arc<[u8]>>> {
    let mut agents = HashMap::new();
    let Ok(entries) = std::fs::read_dir(dir) else {
        return Ok(agents);
    };
    for entry in entries {
        let path = entry?.path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("wasm") {
            continue;
        }
        let bytes = std::fs::read(&path)?;
        let hex = hex::encode(Sha256::digest(&bytes));
        registry.component_from_bytes(&bytes)?;
        tracing::info!(path = %path.display(), digest = %format!("sha256:{hex}"), "loaded agent component");
        agents.insert(hex, Arc::from(bytes));
    }
    Ok(agents)
}

/// Output of [`prepare`]: opened journal plus cache provenance & metrics.
pub(crate) struct PreparedRun {
    pub(crate) journal: Option<Journal>,
    pub(crate) restored_manifest_sha256: Option<String>,
    pub(crate) restored_snapshot_key: Option<String>,
    pub(crate) had_initial_files: bool,
    pub(crate) workspace_cache: &'static str,
    pub(crate) restore_kind: &'static str,
    pub(crate) memory_stats: MemoryFetchStats,
}

/// Lays out the run: restores workspace + turn files + journal concurrently
/// with memory document hydration, then writes skills.
pub(crate) async fn prepare(
    spec: &LaunchSpec,
    doc: &HarnessDoc,
    dirs: &mut RunDirs,
    cache: &Arc<WarmCache>,
    http_client: &reqwest::Client,
) -> Result<PreparedRun, CreateError> {
    let started = Instant::now();
    let prepare_error = |what: &str, error: &dyn std::fmt::Display| {
        CreateError::Prepare(format!("{what}: {error}"))
    };
    // Create root, spool, and memory upfront; defer `dirs.work` so a warm-cache
    // hit can atomically rename cached `work/` directly into `dirs.work`.
    for dir in [&dirs.root, &dirs.spool, &dirs.memory] {
        tokio::fs::create_dir_all(dir)
            .await
            .map_err(|error| prepare_error("creating the run directory", &error))?;
    }

    let work_dir = dirs.work.clone();
    let spool_dir = dirs.spool.clone();
    let memory_dir = dirs.memory.clone();

    let work_branch = async {
        let is_session = spec.target.workload.session().is_some();
        let org = spec.target.org.as_ref();
        let workload = spec.target.workload.as_str();
        let mut workspace_cache: &'static str = "none";
        let mut restore_kind: &'static str = "none";
        let mut restored_manifest_sha256: Option<String> = None;
        let mut restored_snapshot_key: Option<String> = None;

        if let Some(restore) = &spec.journal_restore {
            restore_kind = "journal";
            let mut hit = false;
            if is_session
                && cache.workspaces_enabled()
                && let Some(meta) = cache.peek_workspace(org, workload)
            {
                if let Some(cached_sha) = meta.manifest_sha256 {
                    match WarmCache::fetch_manifest_sha256(http_client, &restore.manifest).await {
                        Ok(remote_sha) if remote_sha == cached_sha => {
                            match cache
                                .take_workspace_for_journal(org, workload, &remote_sha, &work_dir)
                                .await
                            {
                                Ok(true) => {
                                    let tmp_ok =
                                        tokio::fs::create_dir_all(work_dir.join("tmp")).await;
                                    let staging = staging_dir(&spool_dir);
                                    let sha_for_marker = remote_sha.clone();
                                    let marker_ok = tokio::task::spawn_blocking(move || {
                                        write_restored_marker(&staging, &sha_for_marker)
                                    })
                                    .await
                                    .map_err(|error| error.to_string())
                                    .and_then(|res| res.map_err(|error| error.to_string()));
                                    match (tmp_ok, marker_ok) {
                                        (Ok(()), Ok(())) => {
                                            hit = true;
                                            workspace_cache = "hit";
                                            restored_manifest_sha256 = Some(remote_sha);
                                        }
                                        (tmp_res, marker_res) => {
                                            tracing::warn!(
                                                %org,
                                                %workload,
                                                tmp_err = ?tmp_res.err(),
                                                marker_err = ?marker_res.err(),
                                                "journal cache hit setup failed; falling back to S3"
                                            );
                                            let _ = tokio::fs::remove_dir_all(&work_dir).await;
                                        }
                                    }
                                }
                                Ok(false) => {}
                                Err(error) => {
                                    tracing::warn!(
                                        %org,
                                        %workload,
                                        %error,
                                        "journal cache claim failed; falling back to S3"
                                    );
                                }
                            }
                        }
                        Ok(remote_sha) => {
                            tracing::debug!(
                                %org,
                                %workload,
                                cached_sha = %cached_sha,
                                remote_sha = %remote_sha,
                                "journal manifest changed; invalidating stale workspace cache"
                            );
                            cache.invalidate_workspace(org, workload).await;
                        }
                        Err(error) => {
                            tracing::warn!(
                                %org,
                                %workload,
                                %error,
                                "could not verify cached journal manifest; falling back to S3"
                            );
                        }
                    }
                } else {
                    cache.invalidate_workspace(org, workload).await;
                }
            }
            if !hit {
                workspace_cache = "miss";
                ensure_work_dirs(&work_dir).await?;
                restore_journal(&restore.manifest, &restore.objects, &work_dir, &spool_dir)
                    .await
                    .map_err(|error| CreateError::Restore {
                        container: "restore-journal",
                        detail: error.to_string(),
                    })?;
                restored_manifest_sha256 = read_restored_marker(&staging_dir(&spool_dir));
            }
        } else if let Some(url) = &spec.restore {
            restore_kind = "snapshot";
            let canonical = canonical_object_path(url);
            let mut hit = false;
            if is_session
                && cache.workspaces_enabled()
                && let Some(key) = canonical.as_deref()
            {
                match cache
                    .take_workspace_for_snapshot(org, workload, key, &work_dir)
                    .await
                {
                    Ok(true) => match tokio::fs::create_dir_all(work_dir.join("tmp")).await {
                        Ok(()) => {
                            hit = true;
                            workspace_cache = "hit";
                            restored_snapshot_key = Some(key.to_owned());
                        }
                        Err(error) => {
                            tracing::warn!(
                                %org,
                                %workload,
                                %error,
                                "snapshot cache hit tmp setup failed; falling back to S3"
                            );
                            let _ = tokio::fs::remove_dir_all(&work_dir).await;
                        }
                    },
                    Ok(false) => {}
                    Err(error) => {
                        tracing::warn!(
                            %org,
                            %workload,
                            %error,
                            "snapshot cache claim failed; falling back to S3"
                        );
                    }
                }
            }
            if !hit {
                workspace_cache = "miss";
                ensure_work_dirs(&work_dir).await?;
                daimyo_sidecar::snapshot::restore(url, &work_dir, &spool_dir)
                    .await
                    .map_err(|error| CreateError::Restore {
                        container: "restore",
                        detail: error.to_string(),
                    })?;
                restored_snapshot_key = canonical;
            }
        } else {
            ensure_work_dirs(&work_dir).await?;
        }

        let mut had_initial_files = false;
        if let Some(files) = &spec.files {
            let files: Vec<InputFile> = serde_json::from_str(files)
                .map_err(|error| CreateError::Invalid(format!("file inputs: {error}")))?;
            if !files.is_empty() {
                had_initial_files = true;
                crate::files::fetch_inputs(&work_dir, &files)
                    .await
                    .map_err(|error| prepare_error("fetching the file inputs", &error))?;
            }
        }

        let journal = match &spec.grants.journal {
            None => None,
            Some(sink) => {
                let mut attempt = 0;
                loop {
                    match Journal::open(sink.clone(), work_dir.clone(), staging_dir(&spool_dir))
                        .await
                    {
                        Ok(journal) => break Some(journal),
                        // An unreadable manifest must never reset the chain:
                        // retry, then refuse the start rather than start fresh.
                        Err(error) if attempt < 3 => {
                            attempt += 1;
                            tracing::warn!(%error, attempt, "opening the journal failed; retrying");
                            tokio::time::sleep(Duration::from_millis(200 * attempt)).await;
                        }
                        Err(error) => return Err(prepare_error("opening the journal", &error)),
                    }
                }
            }
        };

        Ok::<_, CreateError>((
            journal,
            restored_manifest_sha256,
            restored_snapshot_key,
            had_initial_files,
            workspace_cache,
            restore_kind,
        ))
    };

    let memory_branch = async {
        if let Some(memory) = &spec.grants.memory {
            for mount in &memory.mounts {
                if daimyo_types::memory::validate_store(&mount.store).is_ok() {
                    tokio::fs::create_dir_all(memory_dir.join(&mount.store))
                        .await
                        .map_err(|error| {
                            prepare_error("creating memory store directory", &error)
                        })?;
                }
            }
        }
        let mut memory_stats = MemoryFetchStats::default();
        if let Some(memory_fetch) = &spec.memory_fetch {
            let files: Vec<InputFile> = serde_json::from_str(memory_fetch)
                .map_err(|error| CreateError::Invalid(format!("memory fetch inputs: {error}")))?;
            memory_stats = cache
                .fetch_memory_files(http_client, spec.target.org.as_ref(), &files, &memory_dir)
                .await
                .map_err(|error| prepare_error("fetching memory documents", &error))?;
        }
        Ok::<_, CreateError>(memory_stats)
    };

    let (
        (
            journal,
            restored_manifest_sha256,
            restored_snapshot_key,
            had_initial_files,
            workspace_cache,
            restore_kind,
        ),
        memory_stats,
    ) = tokio::try_join!(work_branch, memory_branch)?;

    if !doc.skills.is_empty() {
        let skills = dirs.root.join("skills");
        write_skills(&skills, doc).map_err(CreateError::Invalid)?;
        dirs.skills = Some(skills);
    }

    let prepared = PreparedRun {
        journal,
        restored_manifest_sha256,
        restored_snapshot_key,
        had_initial_files,
        workspace_cache,
        restore_kind,
        memory_stats,
    };

    tracing::info!(
        org = %spec.target.org,
        workload = %spec.target.workload,
        workspace_cache = prepared.workspace_cache,
        restore_kind = prepared.restore_kind,
        memory_cache_hits = prepared.memory_stats.hits,
        memory_cache_misses = prepared.memory_stats.misses,
        prepare_ms = started.elapsed().as_millis() as u64,
        "run prepared"
    );

    Ok(prepared)
}

async fn ensure_work_dirs(work: &Path) -> Result<(), CreateError> {
    let work_tmp = work.join("tmp");
    for dir in [work, &work_tmp] {
        tokio::fs::create_dir_all(dir).await.map_err(|error| {
            CreateError::Prepare(format!("creating the run directory: {error}"))
        })?;
    }
    Ok(())
}

/// Writes the bundle's skills under `dir/<name>/<path>`, every path checked
/// to stay inside its skill.
fn write_skills(dir: &Path, doc: &HarnessDoc) -> Result<(), String> {
    write_skills_map(dir, &doc.skills)
}

/// Writes `skills` (`name -> (relative path -> text)`) under `dir/<name>/<path>`.
pub fn write_skills_map(
    dir: &Path,
    skills: &std::collections::BTreeMap<String, std::collections::BTreeMap<String, String>>,
) -> Result<(), String> {
    for (name, files) in skills {
        validate_segment(name)?;
        for (relative, text) in files {
            let path = safe_join(&dir.join(name), relative)?;
            if let Some(parent) = path.parent() {
                std::fs::create_dir_all(parent).map_err(|error| error.to_string())?;
            }
            std::fs::write(&path, text).map_err(|error| error.to_string())?;
        }
    }
    Ok(())
}

/// One path segment: no separator, not `.` or `..` or `.cache`, not empty.
fn validate_segment(segment: &str) -> Result<(), String> {
    if segment.is_empty()
        || segment == "."
        || segment == ".."
        || segment == CACHE_DIR_NAME
        || segment.contains(['/', '\\'])
    {
        return Err(format!("{segment:?} is not a single path segment"));
    }
    Ok(())
}

/// `relative` under `base`, refusing absolute paths and `..`.
pub fn safe_join(base: &Path, relative: &str) -> Result<PathBuf, String> {
    let path = Path::new(relative);
    let mut out = base.to_path_buf();
    for component in path.components() {
        match component {
            Component::Normal(part) => out.push(part),
            Component::CurDir => {}
            _ => return Err(format!("path {relative:?} leaves its directory")),
        }
    }
    Ok(out)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::sync::Mutex as StdMutex;

    use axum::Router;
    use axum::body::Bytes;
    use axum::extract::{Path as AxumPath, State};
    use axum::http::StatusCode;
    use axum::response::IntoResponse;
    use axum::routing::get;
    use daimyo_launcher::{JournalRestore, LaunchTarget};
    use daimyo_types::crd::Resources;
    use daimyo_types::grants::{GrantsFile, JournalSink, SecretString};
    use daimyo_types::ids::{AgentName, OrgName, ProjectName, SessionId};
    use daimyo_types::workload::Workload;
    use serde_json::json;
    use tokio::sync::Barrier;
    use url::Url;

    use crate::config::CacheConfig;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(tag: &str) -> Self {
            let path = std::env::temp_dir()
                .join(format!("daimyo-mol-pool-{tag}-{}", ulid::Ulid::generate()));
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[derive(Clone, Default)]
    struct MockS3 {
        objects: Arc<StdMutex<BTreeMap<String, Vec<u8>>>>,
        get_counts: Arc<StdMutex<BTreeMap<String, usize>>>,
    }

    impl MockS3 {
        fn put(&self, key: &str, bytes: Vec<u8>) {
            self.objects.lock().unwrap().insert(key.to_owned(), bytes);
        }

        fn reset_counts(&self) {
            self.get_counts.lock().unwrap().clear();
        }

        fn gets(&self, key: &str) -> usize {
            *self.get_counts.lock().unwrap().get(key).unwrap_or(&0)
        }

        fn total_state_gets(&self) -> usize {
            self.get_counts
                .lock()
                .unwrap()
                .iter()
                .filter(|(k, _)| k.contains("/state/"))
                .map(|(_, v)| *v)
                .sum()
        }

        async fn start(&self) -> (String, tokio::task::JoinHandle<()>) {
            let app =
                Router::new()
                    .route(
                        "/{*key}",
                        get(
                            |State(s): State<MockS3>, AxumPath(key): AxumPath<String>| async move {
                                *s.get_counts.lock().unwrap().entry(key.clone()).or_insert(0) += 1;
                                match s.objects.lock().unwrap().get(&key).cloned() {
                                    Some(body) => (StatusCode::OK, body).into_response(),
                                    None => StatusCode::NOT_FOUND.into_response(),
                                }
                            },
                        )
                        .put(
                            |State(s): State<MockS3>,
                             AxumPath(key): AxumPath<String>,
                             body: Bytes| async move {
                                s.objects.lock().unwrap().insert(key, body.to_vec());
                                StatusCode::OK
                            },
                        ),
                    )
                    .with_state(self.clone());
            let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
            let base = format!("http://{}", listener.local_addr().unwrap());
            let handle = tokio::spawn(async move {
                let _ = axum::serve(listener, app).await;
            });
            (base, handle)
        }
    }

    fn minimal_bundle() -> serde_json::Value {
        json!({
            "harness": {
                "kind": "molecule",
                "model": "moira/strong",
                "operations": [{ "name": "chat", "structured": false }]
            }
        })
    }

    fn session_spec(
        org: &str,
        session: &SessionId,
        journal_sink: Option<JournalSink>,
        journal_restore: Option<JournalRestore>,
        restore: Option<Url>,
        memory_fetch: Option<String>,
    ) -> LaunchSpec {
        let workload = Workload::Session(session.clone());
        let mut grants = GrantsFile::new(workload.clone(), Vec::new());
        grants.journal = journal_sink;
        LaunchSpec {
            runtime: Runtime::Molecule,
            target: LaunchTarget {
                org: OrgName::new(org).unwrap(),
                project: ProjectName::new("proj").unwrap(),
                agent: AgentName::new("orion").unwrap(),
                workload,
            },
            image: "molecule-agent@sha256:0000000000000000000000000000000000000000000000000000000000000000".to_owned(),
            resources: serde_json::from_value::<Resources>(json!({
                "cpu": "1",
                "memory": "1Gi",
                "workspace": "1Gi"
            }))
            .unwrap(),
            env: BTreeMap::new(),
            grants,
            config_bundle: minimal_bundle(),
            deadline: chrono::Utc::now() + chrono::TimeDelta::minutes(10),
            sidecar_image: "sidecar@sha256:0000".to_owned(),
            namespace: format!("{org}-tasks"),
            restore,
            journal_restore,
            files: None,
            memory_fetch,
            workspace_readonly_in_sidecar: false,
            mounts: Vec::new(),
        }
    }

    #[test]
    fn joins_stay_inside_their_base() {
        let base = Path::new("/runs/w/work");
        assert_eq!(
            safe_join(base, "a/./b.txt").unwrap(),
            Path::new("/runs/w/work/a/b.txt")
        );
        for escaping in ["../x", "/etc/passwd", "a/../../x"] {
            assert!(safe_join(base, escaping).is_err(), "{escaping}");
        }
        assert!(validate_segment("01JABC").is_ok());
        assert!(validate_segment("a/b").is_err());
        assert!(validate_segment("..").is_err());
        assert!(validate_segment(CACHE_DIR_NAME).is_err());
    }

    #[test]
    fn clear_runs_removes_stale_runs_but_preserves_cache() {
        let tmp = TempDir::new("clear-runs");
        let runs = tmp.0.join("runs");
        let stale_run = runs.join("01STALERUN0000000000000000");
        std::fs::create_dir_all(stale_run.join("work")).unwrap();
        std::fs::write(stale_run.join("work/temp.txt"), b"stale").unwrap();
        std::fs::write(runs.join("stray-file"), b"junk").unwrap();

        let cached_ws = runs
            .join(CACHE_DIR_NAME)
            .join("workspaces/personal/sess1/work");
        std::fs::create_dir_all(&cached_ws).unwrap();
        std::fs::write(cached_ws.join("keep.txt"), b"warm").unwrap();

        clear_runs(&runs).unwrap();

        assert!(!stale_run.exists(), "stale run directory must be deleted");
        assert!(
            !runs.join("stray-file").exists(),
            "stray file must be deleted"
        );
        assert_eq!(
            std::fs::read(cached_ws.join("keep.txt")).unwrap(),
            b"warm",
            ".cache must survive clear_runs"
        );
    }

    #[tokio::test]
    async fn journal_cache_hit_skips_archive_gets_and_adopts_baseline() {
        let tmp = TempDir::new("journal-hit");
        let s3 = MockS3::default();
        let (endpoint, server) = s3.start().await;
        let session = SessionId::generate();
        let prefix = format!("sessions/{session}/journal/");
        let sink = JournalSink {
            endpoint: endpoint.parse().unwrap(),
            region: "us-east-1".to_owned(),
            bucket: "org-personal".to_owned(),
            prefix: prefix.clone(),
            access_key_id: "k".to_owned(),
            secret_access_key: SecretString::new("s"),
            interval_secs: 60,
            start_sequence: 1,
            resume_guard: Vec::new(),
        };

        // 1. Seed a committed journal in mock S3 from an initial workspace.
        let ws1 = tmp.0.join("ws1");
        let spool1 = tmp.0.join("spool1");
        std::fs::create_dir_all(ws1.join("notes")).unwrap();
        std::fs::write(ws1.join("notes/state.txt"), b"committed state").unwrap();
        let mut j1 = Journal::open(sink.clone(), ws1.clone(), staging_dir(&spool1))
            .await
            .unwrap();
        j1.sync().await.unwrap();
        let manifest_sha = j1
            .committed_manifest_sha256_if_clean()
            .await
            .expect("clean committed manifest sha");

        // Uncommitted edit must make committed_manifest_sha256_if_clean return None.
        std::fs::write(ws1.join("notes/uncommitted.txt"), b"dirty").unwrap();
        assert!(
            j1.committed_manifest_sha256_if_clean().await.is_none(),
            "dirty workspace must not report clean manifest sha"
        );
        std::fs::remove_file(ws1.join("notes/uncommitted.txt")).unwrap();
        assert_eq!(
            j1.committed_manifest_sha256_if_clean().await.as_deref(),
            Some(manifest_sha.as_str())
        );

        let base_key = j1.manifest().chains[0].base.key.clone();
        drop(j1);

        // 2. Move the clean workspace into WarmCache as Pool::remove does.
        let cache =
            Arc::new(WarmCache::open(tmp.0.join(CACHE_DIR_NAME), CacheConfig::default()).unwrap());
        assert!(
            cache
                .put_workspace(
                    "personal",
                    session.as_ref(),
                    &ws1,
                    Some(manifest_sha.clone()),
                    None,
                )
                .await
                .unwrap()
        );

        // 3. Resume via prepare() with journal_restore + journal sink.
        s3.reset_counts();
        let manifest_url = Url::parse(&format!(
            "{endpoint}/org-personal/{prefix}manifest.json?X-Amz-Signature=sig1"
        ))
        .unwrap();
        let base_url = Url::parse(&format!(
            "{endpoint}/org-personal/{base_key}?X-Amz-Signature=sig1"
        ))
        .unwrap();
        let spec = session_spec(
            "personal",
            &session,
            Some(sink.clone()),
            Some(JournalRestore {
                manifest: manifest_url,
                objects: vec![base_url],
            }),
            None,
            None,
        );
        let doc = HarnessDoc::from_bundle(&spec.config_bundle).unwrap();
        let mut dirs = RunDirs::at(tmp.0.join("run-hit"));
        let client = reqwest::Client::new();

        let prepared = prepare(&spec, &doc, &mut dirs, &cache, &client)
            .await
            .unwrap();
        assert_eq!(prepared.workspace_cache, "hit");
        assert_eq!(prepared.restore_kind, "journal");
        assert_eq!(
            prepared.restored_manifest_sha256.as_deref(),
            Some(manifest_sha.as_str())
        );
        assert_eq!(
            s3.total_state_gets(),
            0,
            "warm-cache journal hit must download ZERO archive objects"
        );
        assert_eq!(
            std::fs::read(dirs.work.join("notes/state.txt")).unwrap(),
            b"committed state"
        );
        assert!(dirs.work.join("tmp").is_dir());

        // 4. Verify Journal::open adopted the cached workspace as baseline:
        //    adding one file and syncing must emit an increment, NOT a new base.
        let mut j2 = prepared.journal.expect("journal opened");
        std::fs::write(dirs.work.join("notes/turn2.txt"), b"delta").unwrap();
        j2.sync().await.unwrap();
        assert_eq!(
            j2.manifest().chains.len(),
            1,
            "adopted baseline must keep generation 1 instead of re-basing"
        );
        assert_eq!(
            j2.manifest().chains[0].increments.len(),
            1,
            "first sync after cache hit must write an increment only"
        );

        server.abort();
    }

    #[tokio::test]
    async fn journal_manifest_mismatch_invalidates_cache_and_falls_back_to_s3() {
        let tmp = TempDir::new("journal-miss");
        let s3 = MockS3::default();
        let (endpoint, server) = s3.start().await;
        let session = SessionId::generate();
        let prefix = format!("sessions/{session}/journal/");
        let sink = JournalSink {
            endpoint: endpoint.parse().unwrap(),
            region: "us-east-1".to_owned(),
            bucket: "org-personal".to_owned(),
            prefix: prefix.clone(),
            access_key_id: "k".to_owned(),
            secret_access_key: SecretString::new("s"),
            interval_secs: 60,
            start_sequence: 1,
            resume_guard: Vec::new(),
        };

        // Upload a fresh journal state to mock S3.
        let fresh_ws = tmp.0.join("fresh");
        let fresh_spool = tmp.0.join("fresh-spool");
        std::fs::create_dir_all(&fresh_ws).unwrap();
        std::fs::write(fresh_ws.join("hello.txt"), b"fresh from s3").unwrap();
        let mut j_seed = Journal::open(sink.clone(), fresh_ws.clone(), staging_dir(&fresh_spool))
            .await
            .unwrap();
        j_seed.sync().await.unwrap();
        let fresh_sha = j_seed.committed_manifest_sha256().unwrap();
        let base_key = j_seed.manifest().chains[0].base.key.clone();
        drop(j_seed);

        // Seed WarmCache with a STALE workspace and outdated manifest SHA-256.
        let cache =
            Arc::new(WarmCache::open(tmp.0.join(CACHE_DIR_NAME), CacheConfig::default()).unwrap());
        let stale_ws = tmp.0.join("stale");
        std::fs::create_dir_all(&stale_ws).unwrap();
        std::fs::write(stale_ws.join("hello.txt"), b"stale cached copy").unwrap();
        cache
            .put_workspace(
                "personal",
                session.as_ref(),
                &stale_ws,
                Some("000000000000000000000000000000000000000000000000000000000000dead".to_owned()),
                None,
            )
            .await
            .unwrap();

        s3.reset_counts();
        let spec = session_spec(
            "personal",
            &session,
            Some(sink),
            Some(JournalRestore {
                manifest: Url::parse(&format!("{endpoint}/org-personal/{prefix}manifest.json"))
                    .unwrap(),
                objects: vec![Url::parse(&format!("{endpoint}/org-personal/{base_key}")).unwrap()],
            }),
            None,
            None,
        );
        let doc = HarnessDoc::from_bundle(&spec.config_bundle).unwrap();
        let mut dirs = RunDirs::at(tmp.0.join("run-miss"));
        let client = reqwest::Client::new();

        let prepared = prepare(&spec, &doc, &mut dirs, &cache, &client)
            .await
            .unwrap();
        assert_eq!(prepared.workspace_cache, "miss");
        assert!(s3.total_state_gets() >= 1);
        assert_eq!(
            std::fs::read(dirs.work.join("hello.txt")).unwrap(),
            b"fresh from s3"
        );
        assert!(
            cache.peek_workspace("personal", session.as_ref()).is_none(),
            "stale cache entry must be invalidated on mismatch"
        );
        assert_eq!(
            prepared.restored_manifest_sha256.as_deref(),
            Some(fresh_sha.as_str())
        );

        server.abort();
    }

    #[tokio::test]
    async fn snapshot_canonical_key_hits_and_newer_seq_misses() {
        let tmp = TempDir::new("snap-cache");
        let s3 = MockS3::default();
        let (endpoint, server) = s3.start().await;
        let session = SessionId::generate();

        // Build two distinct real tar.zst snapshot archives (seq 1 and seq 2).
        let pack_ws = |name: &str, text: &[u8]| -> Vec<u8> {
            let ws = tmp.0.join(name);
            let sp = tmp.0.join(format!("{name}-spool"));
            std::fs::create_dir_all(&ws).unwrap();
            std::fs::write(ws.join("notes.txt"), text).unwrap();
            let packed = daimyo_sidecar::archive::pack(&ws, &sp).unwrap();
            let bytes = std::fs::read(&packed.path).unwrap();
            packed.remove();
            bytes
        };
        let key1 = format!("org-personal/sessions/{session}/workspace-1.tar.zst");
        let key2 = format!("org-personal/sessions/{session}/workspace-2.tar.zst");
        s3.put(&key1, pack_ws("snap1", b"version 1"));
        s3.put(&key2, pack_ws("snap2", b"version 2"));

        // Seed cache with workspace-1.
        let cache =
            Arc::new(WarmCache::open(tmp.0.join(CACHE_DIR_NAME), CacheConfig::default()).unwrap());
        let ws_cached = tmp.0.join("ws-cached");
        std::fs::create_dir_all(&ws_cached).unwrap();
        std::fs::write(ws_cached.join("notes.txt"), b"version 1").unwrap();
        cache
            .put_workspace(
                "personal",
                session.as_ref(),
                &ws_cached,
                None,
                Some(format!("/{key1}")),
            )
            .await
            .unwrap();

        let client = reqwest::Client::new();

        // 1. Resume workspace-1 with a DIFFERENT presigned query string -> CACHE HIT!
        s3.reset_counts();
        let spec_hit = session_spec(
            "personal",
            &session,
            None,
            None,
            Some(Url::parse(&format!("{endpoint}/{key1}?X-Amz-Signature=new-sig")).unwrap()),
            None,
        );
        let doc = HarnessDoc::from_bundle(&spec_hit.config_bundle).unwrap();
        let mut dirs_hit = RunDirs::at(tmp.0.join("run-hit"));
        let res_hit = prepare(&spec_hit, &doc, &mut dirs_hit, &cache, &client)
            .await
            .unwrap();
        assert_eq!(res_hit.workspace_cache, "hit");
        assert_eq!(res_hit.restore_kind, "snapshot");
        assert_eq!(s3.gets(&key1), 0, "snapshot cache hit must skip download");
        assert_eq!(
            std::fs::read(dirs_hit.work.join("notes.txt")).unwrap(),
            b"version 1"
        );

        // 2. Re-cache under workspace-1, then resume newer workspace-2 -> CACHE MISS!
        cache
            .put_workspace(
                "personal",
                session.as_ref(),
                &dirs_hit.work,
                None,
                Some(format!("/{key1}")),
            )
            .await
            .unwrap();
        let spec_miss = session_spec(
            "personal",
            &session,
            None,
            None,
            Some(Url::parse(&format!("{endpoint}/{key2}?X-Amz-Signature=sig-2")).unwrap()),
            None,
        );
        let mut dirs_miss = RunDirs::at(tmp.0.join("run-miss"));
        let res_miss = prepare(&spec_miss, &doc, &mut dirs_miss, &cache, &client)
            .await
            .unwrap();
        assert_eq!(res_miss.workspace_cache, "miss");
        assert_eq!(s3.gets(&key2), 1);
        assert_eq!(
            std::fs::read(dirs_miss.work.join("notes.txt")).unwrap(),
            b"version 2"
        );
        assert_eq!(
            res_miss.restored_snapshot_key.as_deref(),
            Some(format!("/{key2}").as_str())
        );

        server.abort();
    }

    #[tokio::test]
    async fn prepare_runs_workspace_restore_and_memory_fetch_in_parallel() {
        let tmp = TempDir::new("parallel");
        let session = SessionId::generate();

        // Pack a small real tar.zst snapshot.
        let src = tmp.0.join("src");
        let sp = tmp.0.join("sp");
        std::fs::create_dir_all(&src).unwrap();
        std::fs::write(src.join("work.txt"), b"from snapshot").unwrap();
        let packed = daimyo_sidecar::archive::pack(&src, &sp).unwrap();
        let snap_bytes = Arc::new(std::fs::read(&packed.path).unwrap());
        packed.remove();

        // A 2-party barrier forces BOTH /snapshot.tar.zst AND /memory/doc.md
        // to be in flight concurrently before either responds. Sequential
        // prepare() would deadlock and fail the timeout.
        let barrier = Arc::new(Barrier::new(2));
        let b1 = Arc::clone(&barrier);
        let b2 = Arc::clone(&barrier);
        let sb = Arc::clone(&snap_bytes);

        let app = Router::new()
            .route(
                "/snapshot.tar.zst",
                get(move || {
                    let b = Arc::clone(&b1);
                    let sb = Arc::clone(&sb);
                    async move {
                        b.wait().await;
                        (StatusCode::OK, (*sb).clone())
                    }
                }),
            )
            .route(
                "/memory/doc.md",
                get(move || {
                    let b = Arc::clone(&b2);
                    async move {
                        b.wait().await;
                        (StatusCode::OK, "parallel memory doc")
                    }
                }),
            );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let memory_fetch = serde_json::to_string(&json!([{
            "url": format!("{base}/memory/doc.md"),
            "path": "store/doc.md",
            "modified": 1_700_000_123
        }]))
        .unwrap();
        let spec = session_spec(
            "personal",
            &session,
            None,
            None,
            Some(Url::parse(&format!("{base}/snapshot.tar.zst")).unwrap()),
            Some(memory_fetch),
        );
        let doc = HarnessDoc::from_bundle(&spec.config_bundle).unwrap();
        let mut dirs = RunDirs::at(tmp.0.join("run"));
        let cache =
            Arc::new(WarmCache::open(tmp.0.join(CACHE_DIR_NAME), CacheConfig::default()).unwrap());
        let client = reqwest::Client::new();

        let prepared = tokio::time::timeout(
            Duration::from_secs(5),
            prepare(&spec, &doc, &mut dirs, &cache, &client),
        )
        .await
        .expect("workspace restore and memory_fetch must run concurrently")
        .unwrap();

        assert_eq!(
            prepared.memory_stats,
            MemoryFetchStats { hits: 0, misses: 1 }
        );
        assert_eq!(
            std::fs::read(dirs.work.join("work.txt")).unwrap(),
            b"from snapshot"
        );
        assert_eq!(
            std::fs::read(dirs.memory.join("store/doc.md")).unwrap(),
            b"parallel memory doc"
        );
        server.abort();
    }

    #[tokio::test]
    async fn corrupt_cached_workspace_falls_back_cleanly_to_s3() {
        let tmp = TempDir::new("corrupt-fallback");
        let s3 = MockS3::default();
        let (endpoint, server) = s3.start().await;
        let session = SessionId::generate();

        let src = tmp.0.join("src");
        let sp = tmp.0.join("sp");
        std::fs::create_dir_all(&src).unwrap();
        std::fs::write(src.join("ok.txt"), b"from s3 fallback").unwrap();
        let packed = daimyo_sidecar::archive::pack(&src, &sp).unwrap();
        let key = format!("org-personal/sessions/{session}/workspace-1.tar.zst");
        s3.put(&key, std::fs::read(&packed.path).unwrap());
        packed.remove();

        let cache =
            Arc::new(WarmCache::open(tmp.0.join(CACHE_DIR_NAME), CacheConfig::default()).unwrap());
        let dummy = tmp.0.join("dummy");
        std::fs::create_dir_all(&dummy).unwrap();
        std::fs::write(dummy.join("ok.txt"), b"cached").unwrap();
        cache
            .put_workspace(
                "personal",
                session.as_ref(),
                &dummy,
                None,
                Some(format!("/{key}")),
            )
            .await
            .unwrap();

        // Sabotage the cached work dir behind the cache's back so rename fails.
        let cached_work = cache
            .root()
            .join("workspaces/personal")
            .join(session.as_ref())
            .join("work");
        std::fs::remove_dir_all(&cached_work).unwrap();

        let spec = session_spec(
            "personal",
            &session,
            None,
            None,
            Some(Url::parse(&format!("{endpoint}/{key}")).unwrap()),
            None,
        );
        let doc = HarnessDoc::from_bundle(&spec.config_bundle).unwrap();
        let mut dirs = RunDirs::at(tmp.0.join("run"));
        let client = reqwest::Client::new();

        let prepared = prepare(&spec, &doc, &mut dirs, &cache, &client)
            .await
            .unwrap();
        assert_eq!(prepared.workspace_cache, "miss");
        assert_eq!(s3.gets(&key), 1);
        assert_eq!(
            std::fs::read(dirs.work.join("ok.txt")).unwrap(),
            b"from s3 fallback"
        );
        server.abort();
    }
}
