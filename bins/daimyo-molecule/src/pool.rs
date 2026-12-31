//! The runs one runner holds, and how a run is prepared (SPEC-0003 §4.3, §7).

use std::collections::HashMap;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{Duration, Instant};

use daimyo_launcher::{LaunchSpec, Runtime};
use daimyo_sidecar::inputs::InputFile;
use daimyo_sidecar::journal::{
    Journal, read_restored_marker, restore_journal, staging_dir, write_restored_marker,
};
use futures::StreamExt;
use molecule_host::hooks::SpawnPolicy;
use molecule_host::registry::Registry;
use sha2::{Digest, Sha256};
use tokio::sync::{RwLock, watch};

use crate::cache::{CACHE_DIR_NAME, MemoryFetchStats, WarmCache, canonical_object_path};
use crate::config::{RunnerConfig, RunnerMount};
use crate::harness::HarnessDoc;
use crate::memory::resolve_pvc_mounts;
use crate::metrics::RunnerMetrics;
use crate::model::{build_gateway_model_client, build_model_client};
use crate::run::{Run, RunCacheSeed, RunDirs, Shared, TIDY_BOUND, restore_host_job_reports};
use daimyo_types::interruption::InterruptionCause;

/// How long past its deadline a run is kept before the reaper removes it:
/// the engine finishes every run it knows of, so only an orphan lives this long.
const REAP_AFTER_DEADLINE: chrono::TimeDelta = chrono::TimeDelta::minutes(5);

/// How often the reaper checks expired runs and per-run disk quotas.
const REAP_INTERVAL: Duration = Duration::from_secs(30);

/// Headroom reserved after the graceful drain timeout for concurrent
/// finalization/retirement (20 s inside the chart's 25 s grace margin:
/// 180 s grace - 5 s preStop - 150 s drain = 25 s).
const DEFAULT_SHUTDOWN_FINALIZE_BUDGET: Duration = Duration::from_secs(20);

/// Upper bound on concurrent run retirements/flushes during shutdown so a
/// full 32-slot runner retires in one parallel wave inside the stop budget.
const DEFAULT_SHUTDOWN_CONCURRENCY: usize = 32;

/// Lifecycle state of one workload slot in [`Pool`].
enum Slot {
    /// Slot reserved before `prepare()` runs; counts toward `max_runs`.
    Preparing(watch::Receiver<bool>),
    /// Live run serving A2A and `/v1` routes; counts toward `max_runs`.
    Active(Arc<Run>),
    /// Run is retiring (`retire()` + optional warm-cache move + directory removal).
    /// Concurrent `DELETE` or `create` calls await this barrier instead of racing
    /// on the run's directory mid-journal.
    Retiring(watch::Receiver<bool>),
}

/// Summary returned by [`Pool::precompile_components`].
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct PrecompileSummary {
    /// Number of command names registered.
    pub commands: usize,
    /// Number of agent components precompiled under `<dir>/agents`.
    pub agents: usize,
}

/// Why a run could not be created.
#[derive(Debug, thiserror::Error)]
pub enum CreateError {
    /// The runner holds `maxRuns` runs.
    #[error("the runner holds {0} runs, its limit")]
    Full(usize),
    /// The runner is draining for shutdown and refuses new runs (`503`).
    #[error("the runner is draining and not accepting new runs")]
    Draining,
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
    /// The runner's name, which its handles and cut reports carry.
    pub name: String,
    shared: Shared,
    agents: HashMap<String, Arc<[u8]>>,
    runs_dir: PathBuf,
    max_runs: usize,
    max_run_disk_bytes: u64,
    runner_mounts: Vec<RunnerMount>,
    cache: Arc<WarmCache>,
    http_client: reqwest::Client,
    runs: Arc<RwLock<HashMap<String, Slot>>>,
    draining: Arc<AtomicBool>,
}

fn occupied_slots(runs: &HashMap<String, Slot>) -> usize {
    runs.values()
        .filter(|slot| matches!(slot, Slot::Preparing(_) | Slot::Active(_)))
        .count()
}

/// Releases a `Slot::Preparing` reservation if `prepare()` / `Run::new()` fails
/// or the creating future is dropped before activation.
struct PrepareSlotGuard {
    runs: Arc<RwLock<HashMap<String, Slot>>>,
    metrics: Arc<RunnerMetrics>,
    workload: String,
    tx: Option<watch::Sender<bool>>,
    armed: bool,
}

impl PrepareSlotGuard {
    fn disarm(mut self) -> Option<watch::Sender<bool>> {
        self.armed = false;
        self.tx.take()
    }
}

impl Drop for PrepareSlotGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let runs = Arc::clone(&self.runs);
        let metrics = Arc::clone(&self.metrics);
        let workload = self.workload.clone();
        let tx = self.tx.take();
        if let Ok(handle) = tokio::runtime::Handle::try_current() {
            handle.spawn(async move {
                let mut guard = runs.write().await;
                if matches!(guard.get(&workload), Some(Slot::Preparing(_))) {
                    guard.remove(&workload);
                    metrics.active_runs.set(occupied_slots(&guard) as i64);
                }
                drop(guard);
                if let Some(tx) = tx {
                    let _ = tx.send(true);
                }
            });
        } else if let Some(tx) = tx {
            let _ = tx.send(true);
        }
    }
}

impl Pool {
    /// Precompiles every command `.wasm` under `dir` and every agent `.wasm`
    /// under `dir/agents` into `.cwasm` cache files using the exact same
    /// `wasmtime::Config` as [`Pool::load`]. Used at Docker build time via
    /// `daimyo-molecule --precompile <dir>`.
    pub fn precompile_components(dir: &Path) -> anyhow::Result<PrecompileSummary> {
        let registry = Registry::load(dir)?;
        let agents = load_agents(&dir.join("agents"), &registry)?;
        Ok(PrecompileSummary {
            commands: registry.names().len(),
            agents: agents.len(),
        })
    }

    /// Loads the components and precompiles (or deserializes from `.cwasm`)
    /// every command and agent, so no run pays a compile.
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
        let model_client = build_model_client()?;
        let gateway_model_client = build_gateway_model_client()?;
        let git_client = molecule_cli::git::client()?;
        let tls = daimyo_sidecar::proxy::tls_config(None)?;
        let files_client = daimyo_sidecar::proxy::Clients::new(tls).files;
        let metrics = Arc::new(RunnerMetrics::new());
        let memory_budget = (config.max_total_memory_bytes > 0).then(|| {
            molecule_host::limits::SharedMemoryBudget::new(
                usize::try_from(config.max_total_memory_bytes).unwrap_or(usize::MAX),
            )
        });
        let draining = Arc::new(AtomicBool::new(false));
        Ok(Self {
            name: config.name.clone(),
            boot_id: ulid::Ulid::generate().to_string(),
            shared: Shared {
                registry,
                context_window: config.context_window,
                spawn: SpawnPolicy {
                    max_depth: config.spawn_max_depth,
                    max_concurrency: config.spawn_max_concurrency,
                },
                model_client,
                gateway_model_client,
                git_client,
                files_client,
                mcp_tools: Arc::default(),
                model_limits: Arc::default(),
                cooldowns: Default::default(),
                metrics,
                memory_budget,
                draining: Arc::clone(&draining),
            },
            agents,
            runs_dir: config.runs.clone(),
            max_runs: config.max_runs,
            max_run_disk_bytes: config.max_run_disk_bytes,
            runner_mounts: config.mounts.clone(),
            cache,
            http_client,
            runs: Arc::new(RwLock::new(HashMap::new())),
            draining,
        })
    }

    /// The runner's local tenant-isolated warm cache.
    pub fn cache(&self) -> &Arc<WarmCache> {
        &self.cache
    }

    /// The runner's Prometheus metrics registry.
    pub fn metrics(&self) -> &Arc<RunnerMetrics> {
        &self.shared.metrics
    }

    /// Whether the runner is draining for shutdown (`/readyz` -> `503`).
    pub fn is_draining(&self) -> bool {
        self.draining.load(Ordering::SeqCst)
    }

    /// Marks the runner as draining: `/readyz` and `POST /v1/runs` immediately
    /// return `503`, while in-flight turns keep running to completion.
    pub fn begin_drain(&self) {
        if !self.draining.swap(true, Ordering::SeqCst) {
            tracing::info!(boot = %self.boot_id, "runner entering drain mode");
        }
    }

    /// Waits up to `timeout` for all active turns and preparing/retiring slots
    /// to settle, then flushes idle runs or cuts and retires remaining runs
    /// concurrently against one absolute stop deadline inside the shutdown
    /// grace margin.
    pub async fn drain(self: &Arc<Self>, timeout: Duration) {
        self.drain_with_budget(
            timeout,
            DEFAULT_SHUTDOWN_FINALIZE_BUDGET,
            DEFAULT_SHUTDOWN_CONCURRENCY,
        )
        .await;
    }

    pub(crate) async fn drain_with_budget(
        self: &Arc<Self>,
        graceful_timeout: Duration,
        finalize_budget: Duration,
        max_concurrency: usize,
    ) {
        self.begin_drain();
        let concurrency = max_concurrency.max(1);
        let graceful_deadline = Instant::now() + graceful_timeout;
        loop {
            let (in_transition, active_runs) = {
                let guard = self.runs.read().await;
                let mut transition = 0usize;
                let mut active = Vec::new();
                for (workload, slot) in guard.iter() {
                    match slot {
                        Slot::Preparing(_) | Slot::Retiring(_) => transition += 1,
                        Slot::Active(run) => {
                            transition += usize::from(run.is_cut());
                            active.push((workload.clone(), Arc::clone(run)));
                        }
                    }
                }
                (transition, active)
            };
            let mut busy_turns = 0usize;
            for (_, run) in &active_runs {
                if run.busy().await {
                    busy_turns += 1;
                }
            }
            if in_transition == 0 && busy_turns == 0 {
                let stop_deadline = tokio::time::Instant::now() + finalize_budget;
                let count = active_runs.len();
                tracing::info!(
                    idle_runs = count,
                    max_concurrency = concurrency,
                    "all active turns drained; flushing idle runs"
                );
                let finished = tokio::time::timeout_at(
                    stop_deadline,
                    futures::stream::iter(active_runs).for_each_concurrent(
                        concurrency,
                        |(_, run)| async move {
                            run.flush_for_shutdown().await;
                        },
                    ),
                )
                .await
                .is_ok();
                if !finished {
                    tracing::warn!(
                        idle_runs = count,
                        finalize_ms = finalize_budget.as_millis() as u64,
                        "shutdown idle flush hit stop deadline"
                    );
                }
                return;
            }
            let now = Instant::now();
            if now >= graceful_deadline {
                tracing::warn!(
                    busy_turns,
                    in_transition,
                    max_concurrency = concurrency,
                    finalize_ms = finalize_budget.as_millis() as u64,
                    "drain timeout reached; cutting and retiring remaining runs in parallel"
                );
                break;
            }
            let sleep_for =
                Duration::from_millis(200).min(graceful_deadline.saturating_duration_since(now));
            tokio::time::sleep(sleep_for).await;
        }
        let stop_deadline = tokio::time::Instant::now() + finalize_budget;
        let slots: Vec<(String, Option<Arc<Run>>)> = {
            let guard = self.runs.read().await;
            guard
                .iter()
                .map(|(workload, slot)| match slot {
                    Slot::Active(run) => (workload.clone(), Some(Arc::clone(run))),
                    _ => (workload.clone(), None),
                })
                .collect()
        };
        let finished = tokio::time::timeout_at(
            stop_deadline,
            futures::stream::iter(slots).for_each_concurrent(
                concurrency,
                |(workload, run)| async move {
                    match run {
                        Some(run) => {
                            self.cut(workload, Arc::clone(&run), InterruptionCause::DrainTimeout)
                                .await;
                            run.cut_removed().await;
                        }
                        None => self.remove(&workload).await,
                    }
                },
            ),
        )
        .await
        .is_ok();
        if !finished {
            let still_left = self.runs.read().await.len();
            tracing::warn!(
                still_left,
                finalize_ms = finalize_budget.as_millis() as u64,
                "shutdown stop deadline expired before all runs finished retiring"
            );
        }
    }

    /// Starts cutting `run` for `cause`, unless a cut already owns it. The
    /// run stays readable until the cut removes it.
    async fn cut(self: &Arc<Self>, workload: String, run: Arc<Run>, cause: InterruptionCause) {
        if !run.claim_cut().await {
            return;
        }
        let pool = Arc::clone(self);
        tokio::spawn(async move {
            run.deliver_cut(cause, &pool.name).await;
            let done = {
                let mut runs = pool.runs.write().await;
                match runs.get(&workload) {
                    Some(Slot::Active(held)) if Arc::ptr_eq(held, &run) => {
                        Some(pool.start_retire_locked(&mut runs, &workload))
                    }
                    _ => None,
                }
            };
            if let Some(mut done) = done {
                let _ = done.wait_for(|done| *done).await;
            }
            run.finish_cut();
        });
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

    /// The active run of `workload` (`Preparing` and `Retiring` return `None`).
    pub async fn get(&self, workload: &str) -> Option<Arc<Run>> {
        match self.runs.read().await.get(workload) {
            Some(Slot::Active(run)) => Some(Arc::clone(run)),
            _ => None,
        }
    }

    /// Prepares and registers a run; an existing run of the same workload is
    /// retired before replacing it (a retried start). Reserves a `Preparing`
    /// slot atomically before releasing the pool lock so concurrent starts
    /// cannot overbook `max_runs` or clobber the same run directory.
    pub async fn create(&self, spec: LaunchSpec) -> Result<Arc<Run>, CreateError> {
        if self.is_draining() {
            return Err(CreateError::Draining);
        }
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

        // Atomically reserve `Slot::Preparing` before running `prepare()`.
        let slot_guard = loop {
            if self.is_draining() {
                return Err(CreateError::Draining);
            }
            let wait_for = {
                let mut runs = self.runs.write().await;
                match runs.get(&workload) {
                    Some(Slot::Preparing(rx)) | Some(Slot::Retiring(rx)) => Some(rx.clone()),
                    // The cut removes the run; the next look finds the slot free.
                    Some(Slot::Active(run)) if run.is_cut() => {
                        let run = Arc::clone(run);
                        drop(runs);
                        run.cut_removed().await;
                        continue;
                    }
                    Some(Slot::Active(_)) => {
                        let rx = self.start_retire_locked(&mut runs, &workload);
                        Some(rx)
                    }
                    None => {
                        if occupied_slots(&runs) >= self.max_runs {
                            return Err(CreateError::Full(self.max_runs));
                        }
                        let (tx, rx) = watch::channel(false);
                        runs.insert(workload.clone(), Slot::Preparing(rx));
                        self.shared
                            .metrics
                            .active_runs
                            .set(occupied_slots(&runs) as i64);
                        break PrepareSlotGuard {
                            runs: Arc::clone(&self.runs),
                            metrics: Arc::clone(&self.shared.metrics),
                            workload: workload.clone(),
                            tx: Some(tx),
                            armed: true,
                        };
                    }
                }
            };
            if let Some(mut rx) = wait_for {
                let _ = rx.wait_for(|done| *done).await;
            }
        };

        let prepare_started = Instant::now();
        let mut dirs = RunDirs::at(self.runs_dir.join(&workload));
        let prepared = match prepare(&spec, &doc, &mut dirs, &self.cache, &self.http_client).await {
            Ok(prepared) => prepared,
            Err(error) => {
                let _ = tokio::fs::remove_dir_all(&dirs.root).await;
                self.release_preparing_slot(slot_guard).await;
                return Err(error);
            }
        };
        self.shared
            .metrics
            .prepare_seconds
            .observe(prepare_started.elapsed().as_secs_f64());
        if prepared.workspace_cache != "none" {
            self.shared
                .metrics
                .warm_cache_total
                .with_label_values(&["workspace", prepared.workspace_cache])
                .inc();
        }
        if prepared.memory_stats.hits > 0 {
            self.shared
                .metrics
                .warm_cache_total
                .with_label_values(&["memory", "hit"])
                .inc_by(prepared.memory_stats.hits as u64);
        }
        if prepared.memory_stats.misses > 0 {
            self.shared
                .metrics
                .warm_cache_total
                .with_label_values(&["memory", "miss"])
                .inc_by(prepared.memory_stats.misses as u64);
        }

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
                self.release_preparing_slot(slot_guard).await;
                return Err(error);
            }
        };

        let tx = {
            let mut runs = self.runs.write().await;
            runs.insert(workload, Slot::Active(Arc::clone(&run)));
            self.shared
                .metrics
                .active_runs
                .set(occupied_slots(&runs) as i64);
            slot_guard.disarm()
        };
        if let Some(tx) = tx {
            let _ = tx.send(true);
        }
        Ok(run)
    }

    async fn release_preparing_slot(&self, guard: PrepareSlotGuard) {
        let workload = guard.workload.clone();
        let tx = guard.disarm();
        let mut runs = self.runs.write().await;
        if matches!(runs.get(&workload), Some(Slot::Preparing(_))) {
            runs.remove(&workload);
            self.shared
                .metrics
                .active_runs
                .set(occupied_slots(&runs) as i64);
        }
        drop(runs);
        if let Some(tx) = tx {
            let _ = tx.send(true);
        }
    }

    /// Transitions an `Active(run)` slot to `Retiring(rx)` under the write lock
    /// and spawns a cancel-safe retirement task so concurrent `DELETE`s await
    /// completion instead of wiping the run directory mid-journal.
    fn start_retire_locked(
        &self,
        runs: &mut HashMap<String, Slot>,
        workload: &str,
    ) -> watch::Receiver<bool> {
        let Some(Slot::Active(run)) = runs.remove(workload) else {
            let (_, rx) = watch::channel(true);
            return rx;
        };
        let (tx, rx) = watch::channel(false);
        runs.insert(workload.to_owned(), Slot::Retiring(rx.clone()));
        self.shared
            .metrics
            .active_runs
            .set(occupied_slots(runs) as i64);

        let runs_map = Arc::clone(&self.runs);
        let cache = Arc::clone(&self.cache);
        let metrics = Arc::clone(&self.shared.metrics);
        let runs_dir = self.runs_dir.clone();
        let wl = workload.to_owned();
        tokio::spawn(async move {
            // The turn must be over before its directory moves or goes: a turn
            // still running would journal the deletion as the workspace's state.
            if run.is_cut() {
                if tokio::time::timeout(TIDY_BOUND, run.retire())
                    .await
                    .is_err()
                {
                    tracing::warn!(workload = %wl, "a cut run's last flushes did not finish");
                }
            } else {
                run.retire().await;
            }
            if cache.workspaces_enabled() && run.is_session() && !run.is_cut() {
                let (manifest_sha256, snapshot_key) = run.cache_keys().await;
                if (manifest_sha256.is_some() || snapshot_key.is_some())
                    && let Err(error) = cache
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
            let root = runs_dir.join(&wl);
            if validate_segment(&wl).is_ok()
                && tokio::fs::try_exists(&root).await.unwrap_or(false)
                && let Err(error) = tokio::fs::remove_dir_all(&root).await
            {
                tracing::warn!(workload = %wl, %error, "a run directory could not be removed");
            }
            let mut guard = runs_map.write().await;
            if matches!(guard.get(&wl), Some(Slot::Retiring(_))) {
                guard.remove(&wl);
                metrics.active_runs.set(occupied_slots(&guard) as i64);
            }
            drop(guard);
            let _ = tx.send(true);
        });
        rx
    }

    /// Removes `workload`'s run: cancels its turn, caches its workspace when it
    /// is a clean retired session, and deletes the remaining run directory.
    /// Concurrent/retried `DELETE`s await the `Retiring` barrier rather than
    /// racing on `remove_dir_all` while the first retirement is still journaling.
    pub async fn remove(&self, workload: &str) {
        loop {
            enum Action {
                WaitAndReturn(watch::Receiver<bool>),
                WaitAndRetry(watch::Receiver<bool>),
                AwaitCut(Arc<Run>),
                CleanStray,
            }
            let action = {
                let mut runs = self.runs.write().await;
                match runs.get(workload) {
                    Some(Slot::Active(run)) if run.is_cut() => Action::AwaitCut(Arc::clone(run)),
                    Some(Slot::Active(_)) => {
                        let rx = self.start_retire_locked(&mut runs, workload);
                        Action::WaitAndReturn(rx)
                    }
                    Some(Slot::Retiring(rx)) => Action::WaitAndReturn(rx.clone()),
                    Some(Slot::Preparing(rx)) => Action::WaitAndRetry(rx.clone()),
                    None => Action::CleanStray,
                }
            };
            match action {
                Action::WaitAndReturn(mut rx) => {
                    let _ = rx.wait_for(|done| *done).await;
                    return;
                }
                Action::WaitAndRetry(mut rx) => {
                    let _ = rx.wait_for(|done| *done).await;
                    continue;
                }
                Action::AwaitCut(run) => {
                    run.acknowledge_cut();
                    run.cut_removed().await;
                    return;
                }
                Action::CleanStray => {
                    let root = self.runs_dir.join(workload);
                    if validate_segment(workload).is_ok()
                        && tokio::fs::try_exists(&root).await.unwrap_or(false)
                        && let Err(error) = tokio::fs::remove_dir_all(&root).await
                    {
                        tracing::warn!(%workload, %error, "a run directory could not be removed");
                    }
                    return;
                }
            }
        }
    }

    /// Checks every active run's disk usage (without following symlinks) and
    /// cancels/evicts any run exceeding `max_run_disk_bytes` before kubelet
    /// evicts the shared runner pod.
    pub async fn check_disk_quotas(self: &Arc<Self>) {
        if self.max_run_disk_bytes == 0 {
            return;
        }
        let active: Vec<(String, PathBuf, Arc<Run>)> = {
            let guard = self.runs.read().await;
            guard
                .iter()
                .filter_map(|(wl, slot)| match slot {
                    Slot::Active(run) if !run.is_cut() => {
                        Some((wl.clone(), run.dirs.root.clone(), Arc::clone(run)))
                    }
                    _ => None,
                })
                .collect()
        };
        let limit = self.max_run_disk_bytes;
        for (workload, root, run) in active {
            let used = tokio::task::spawn_blocking(move || dir_disk_usage_nofollow(&root))
                .await
                .unwrap_or(0);
            if used > limit {
                tracing::warn!(
                    %workload,
                    used_bytes = used,
                    limit_bytes = limit,
                    "run exceeded per-run disk usage cap; canceling and evicting run"
                );
                self.shared.metrics.disk_evictions_total.inc();
                if run.busy().await {
                    // Not awaited: the cut waits on the server, the reaper
                    // does not.
                    self.cut(workload, run, InterruptionCause::DiskCap).await;
                } else {
                    self.remove(&workload).await;
                }
            }
        }
    }

    /// Removes runs past their deadline and enforces per-run disk quotas every
    /// [`REAP_INTERVAL`], forever.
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
                .filter_map(|(workload, slot)| match slot {
                    Slot::Active(run)
                        if !run.is_cut() && run.deadline + REAP_AFTER_DEADLINE < now =>
                    {
                        Some(workload.clone())
                    }
                    _ => None,
                })
                .collect();
            for workload in expired {
                tracing::info!(%workload, "reaping a run past its deadline");
                self.remove(&workload).await;
            }
            self.check_disk_quotas().await;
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

/// Computes total regular-file bytes beneath `root` using `symlink_metadata`
/// so guest-planted symlinks are NEVER followed into other runs or host paths.
pub(crate) fn dir_disk_usage_nofollow(root: &Path) -> u64 {
    let Ok(meta) = std::fs::symlink_metadata(root) else {
        return 0;
    };
    if meta.is_symlink() {
        return 0;
    }
    if meta.is_file() {
        return meta.len();
    }
    if !meta.is_dir() {
        return 0;
    }
    let mut total = 0u64;
    let mut stack = vec![root.to_path_buf()];
    while let Some(dir) = stack.pop() {
        let Ok(entries) = std::fs::read_dir(&dir) else {
            continue;
        };
        for entry in entries.flatten() {
            let path = entry.path();
            let Ok(meta) = std::fs::symlink_metadata(&path) else {
                continue;
            };
            if meta.is_symlink() {
                continue;
            }
            if meta.is_dir() {
                stack.push(path);
            } else if meta.is_file() {
                total = total.saturating_add(meta.len());
            }
        }
    }
    total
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
                                    let tmp_ok = ensure_work_tmp(&work_dir).await;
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
                ensure_work_tmp(&work_dir)
                    .await
                    .map_err(|error| prepare_error("preparing workspace tmp", &error))?;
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
                    Ok(true) => match ensure_work_tmp(&work_dir).await {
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
                ensure_work_tmp(&work_dir)
                    .await
                    .map_err(|error| prepare_error("preparing workspace tmp", &error))?;
                restored_snapshot_key = canonical;
            }
        } else {
            ensure_work_dirs(&work_dir).await?;
        }

        let mut had_initial_files = false;
        if let Some(files) = &spec.files {
            let payload = daimyo_sidecar::inputs::InputsPayload::parse_str(files)
                .map_err(|error| CreateError::Invalid(format!("file inputs: {error}")))?;
            if !payload.files.is_empty() || !payload.verified_slots.is_empty() {
                had_initial_files = true;
                crate::files::fetch_inputs_payload(&work_dir, &payload)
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

        if is_session
            && spec.env.contains_key("DAIMYO_JOB_GENERATION")
            && let Some(sink) = &spec.grants.journal
        {
            let mut attempt = 0;
            loop {
                match restore_host_job_reports(http_client, sink, &spool_dir).await {
                    Ok(()) => break,
                    Err(error) if attempt < 2 => {
                        attempt += 1;
                        tracing::warn!(
                            %error,
                            attempt,
                            "restoring host job reports failed; retrying"
                        );
                        tokio::time::sleep(Duration::from_millis(150 * attempt)).await;
                    }
                    Err(error) => {
                        return Err(prepare_error("restoring host job reports", &error));
                    }
                }
            }
        }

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

async fn ensure_work_tmp(work: &Path) -> Result<(), String> {
    let work = work.to_path_buf();
    tokio::task::spawn_blocking(move || {
        let root = crate::files::open_root(&work)
            .map_err(|error| format!("opening workspace root: {error}"))?;
        crate::files::ensure_dir_beneath(&root, Path::new("tmp"))
            .map_err(|error| format!("verifying workspace tmp: {error}"))
    })
    .await
    .map_err(|error| format!("verifying workspace tmp task failed: {error}"))?
}

async fn ensure_work_dirs(work: &Path) -> Result<(), CreateError> {
    tokio::fs::create_dir_all(work)
        .await
        .map_err(|error| CreateError::Prepare(format!("creating the run directory: {error}")))?;
    ensure_work_tmp(work)
        .await
        .map_err(|error| CreateError::Prepare(format!("creating the run directory: {error}")))?;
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
            readonly_input_slots: Vec::new(),
            workspace: daimyo_launcher::WorkspaceVolume::default(),
            mounts: Vec::new(),
            cache_affinity: None,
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
            event_only: false,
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
            event_only: false,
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

    /// Minimal valid empty WebAssembly Component binary (`\0asm`, version 13, layer 1).
    const EMPTY_COMPONENT_WASM: &[u8] = &[0x00, 0x61, 0x73, 0x6d, 0x0d, 0x00, 0x01, 0x00];

    fn make_test_pool(
        tmp: &TempDir,
        max_runs: usize,
        max_run_disk_bytes: u64,
    ) -> (Arc<Pool>, String) {
        let components_dir = tmp.0.join("components");
        let agents_dir = components_dir.join("agents");
        std::fs::create_dir_all(&agents_dir).unwrap();
        std::fs::write(agents_dir.join("test-agent.wasm"), EMPTY_COMPONENT_WASM).unwrap();
        let digest = hex::encode(Sha256::digest(EMPTY_COMPONENT_WASM));
        let image = format!("molecule-agent@sha256:{digest}");

        let runs_dir = tmp.0.join("runs");
        let config = RunnerConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            metrics_addr: None,
            name: "test-runner".to_owned(),
            components: components_dir,
            runs: runs_dir,
            token_file: tmp.0.join("unused-token"),
            max_runs,
            context_window: 128_000,
            spawn_max_depth: 3,
            spawn_max_concurrency: 4,
            drain_timeout_secs: 10,
            max_run_disk_bytes,
            max_total_memory_bytes: 0,
            mounts: Vec::new(),
            cache: CacheConfig::default(),
        };
        (Arc::new(Pool::load(&config).unwrap()), image)
    }

    #[tokio::test]
    async fn warm_cache_symlinked_tmp_is_rejected_and_falls_back_to_s3() {
        let tmp = TempDir::new("symlink-tmp");
        let s3 = MockS3::default();
        let (endpoint, server) = s3.start().await;
        let session = SessionId::generate();

        let src = tmp.0.join("src");
        let sp = tmp.0.join("sp");
        std::fs::create_dir_all(&src).unwrap();
        std::fs::write(src.join("clean.txt"), b"clean from s3").unwrap();
        let packed = daimyo_sidecar::archive::pack(&src, &sp).unwrap();
        let key = format!("org-personal/sessions/{session}/workspace-1.tar.zst");
        s3.put(&key, std::fs::read(&packed.path).unwrap());
        packed.remove();

        // Populate warm cache with a workspace where the guest replaced `tmp`
        // with a symlink pointing outside the workspace.
        let outside = tmp.0.join("outside-target");
        std::fs::create_dir_all(&outside).unwrap();
        let cache =
            Arc::new(WarmCache::open(tmp.0.join(CACHE_DIR_NAME), CacheConfig::default()).unwrap());
        let poisoned = tmp.0.join("poisoned");
        std::fs::create_dir_all(&poisoned).unwrap();
        std::os::unix::fs::symlink(&outside, poisoned.join("tmp")).unwrap();
        cache
            .put_workspace(
                "personal",
                session.as_ref(),
                &poisoned,
                None,
                Some(format!("/{key}")),
            )
            .await
            .unwrap();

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
        assert_eq!(
            prepared.workspace_cache, "miss",
            "symlinked tmp in warm cache must be rejected and fall back to S3"
        );
        assert_eq!(s3.gets(&key), 1);
        assert!(
            !std::fs::symlink_metadata(dirs.work.join("tmp"))
                .unwrap()
                .is_symlink()
        );
        assert!(dirs.work.join("tmp").is_dir());
        server.abort();
    }

    #[tokio::test]
    async fn concurrent_create_enforces_max_runs_without_overbooking() {
        let tmp = TempDir::new("max-runs");
        let (pool, image) = make_test_pool(&tmp, 1, 0);

        // Slow snapshot endpoint so the first `create()` holds `Slot::Preparing`
        // while the second `create()` arrives concurrently.
        let src = tmp.0.join("src");
        let sp = tmp.0.join("sp");
        std::fs::create_dir_all(&src).unwrap();
        std::fs::write(src.join("a.txt"), b"ok").unwrap();
        let packed = daimyo_sidecar::archive::pack(&src, &sp).unwrap();
        let snap_bytes = Arc::new(std::fs::read(&packed.path).unwrap());
        packed.remove();

        let (entered_tx, mut entered_rx) = watch::channel(false);
        let (release_tx, release_rx) = watch::channel(false);
        let entered_tx = Arc::new(entered_tx);
        let app = Router::new().route(
            "/slow.tar.zst",
            get(move || {
                let entered_tx = Arc::clone(&entered_tx);
                let mut release_rx = release_rx.clone();
                let bytes = Arc::clone(&snap_bytes);
                async move {
                    let _ = entered_tx.send(true);
                    let _ = release_rx.wait_for(|v| *v).await;
                    (StatusCode::OK, (*bytes).clone())
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let s1 = SessionId::generate();
        let s2 = SessionId::generate();
        let mut spec1 = session_spec(
            "personal",
            &s1,
            None,
            None,
            Some(Url::parse(&format!("{base}/slow.tar.zst")).unwrap()),
            None,
        );
        spec1.image = image.clone();
        let mut spec2 = session_spec("personal", &s2, None, None, None, None);
        spec2.image = image;

        let p1 = Arc::clone(&pool);
        let first = tokio::spawn(async move { p1.create(spec1).await });
        entered_rx.wait_for(|v| *v).await.unwrap();

        // While first run is still in `Preparing`, pool slot 1/1 is occupied.
        let second = pool.create(spec2).await;
        assert!(
            matches!(second, Err(CreateError::Full(1))),
            "expected Full(1) while first run is preparing, got {:?}",
            second.err()
        );

        let _ = release_tx.send(true);
        let run1 = first.await.unwrap().expect("first run succeeds");
        assert_eq!(pool.metrics().active_runs.get(), 1);
        pool.remove(&run1.workload).await;
        assert_eq!(pool.metrics().active_runs.get(), 0);
        server.abort();
    }

    #[tokio::test]
    async fn slow_retire_and_concurrent_delete_preserves_workspace_and_journal() {
        let tmp = TempDir::new("retire-race");
        let (pool, image) = make_test_pool(&tmp, 4, 0);

        // Mock S3 where PUTs to state objects block until released, simulating
        // a slow final journal sync inside `run.retire()`.
        let objects: Arc<StdMutex<BTreeMap<String, Vec<u8>>>> = Arc::default();
        let (put_started_tx, mut put_started_rx) = watch::channel(false);
        let (release_put_tx, release_put_rx) = watch::channel(false);
        let put_started_tx = Arc::new(put_started_tx);
        let objects_get = Arc::clone(&objects);
        let objects_put = Arc::clone(&objects);
        let app = Router::new().route(
            "/{*key}",
            get(move |AxumPath(key): AxumPath<String>| {
                let objects = Arc::clone(&objects_get);
                async move {
                    match objects.lock().unwrap().get(&key).cloned() {
                        Some(body) => (StatusCode::OK, body).into_response(),
                        None => StatusCode::NOT_FOUND.into_response(),
                    }
                }
            })
            .put(move |AxumPath(key): AxumPath<String>, body: Bytes| {
                let objects = Arc::clone(&objects_put);
                let put_started_tx = Arc::clone(&put_started_tx);
                let mut release_put_rx = release_put_rx.clone();
                async move {
                    if key.contains("/state/") {
                        let _ = put_started_tx.send(true);
                        let _ = release_put_rx.wait_for(|v| *v).await;
                    }
                    objects.lock().unwrap().insert(key, body.to_vec());
                    StatusCode::OK
                }
            }),
        );
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let endpoint = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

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
            event_only: false,
        };
        let mut spec = session_spec("personal", &session, Some(sink), None, None, None);
        spec.image = image;

        let run = pool.create(spec).await.unwrap();
        let workload = run.workload.clone();
        std::fs::write(run.dirs.work.join("important.txt"), b"must survive").unwrap();

        // Simulate an in-flight turn performing its final journal sync while
        // holding `run.turn_lock()`, blocking on the slow S3 `/state/` PUT.
        let run_for_turn = Arc::clone(&run);
        let turn_task = tokio::spawn(async move {
            let _guard = run_for_turn.turn_lock().lock().await;
            let journal = run_for_turn.journal().expect("journal").clone();
            journal.lock().await.sync().await.unwrap();
        });
        put_started_rx.wait_for(|v| *v).await.unwrap();

        // First DELETE enters `Slot::Retiring` and waits on `run.retire()`
        // (which awaits the active turn's final journal sync).
        let p1 = Arc::clone(&pool);
        let wl1 = workload.clone();
        let del1 = tokio::spawn(async move { p1.remove(&wl1).await });
        tokio::time::sleep(Duration::from_millis(50)).await;

        // Second concurrent DELETE must await the `Retiring` barrier rather than
        // calling `remove_dir_all` while the journal archive is mid-flight!
        let p2 = Arc::clone(&pool);
        let wl2 = workload.clone();
        let del2 = tokio::spawn(async move { p2.remove(&wl2).await });
        tokio::time::sleep(Duration::from_millis(50)).await;
        assert!(
            !del1.is_finished(),
            "first DELETE must wait for active turn's journal sync"
        );
        assert!(
            !del2.is_finished(),
            "second concurrent DELETE must wait for active retirement to finish"
        );
        assert!(
            run.dirs.work.join("important.txt").exists(),
            "second DELETE must not wipe workspace mid-retire"
        );

        let _ = release_put_tx.send(true);
        turn_task.await.unwrap();
        del1.await.unwrap();
        del2.await.unwrap();

        // Verify the final journal manifest was committed AND the warm cache
        // received the retired workspace intact.
        let manifest_key = format!("org-personal/{prefix}manifest.json");
        assert!(
            objects.lock().unwrap().contains_key(&manifest_key),
            "journal manifest must be committed before retirement finishes"
        );
        assert!(
            pool.cache().peek_workspace("personal", &workload).is_some(),
            "clean retired session must be saved into warm cache"
        );
        server.abort();
    }

    #[tokio::test]
    async fn dir_disk_usage_nofollow_ignores_symlinks_and_quota_evicts_oversized_run() {
        let tmp = TempDir::new("disk-quota");
        let outside = tmp.0.join("outside-huge.bin");
        std::fs::write(&outside, vec![b'x'; 20_000]).unwrap();

        let (pool, image) = make_test_pool(&tmp, 4, 4_096);
        let session = SessionId::generate();
        let mut spec = session_spec("personal", &session, None, None, None, None);
        spec.image = image;
        let run = pool.create(spec).await.unwrap();
        let workload = run.workload.clone();

        // A guest symlink to a 20 KiB external file must NOT count toward usage.
        std::os::unix::fs::symlink(&outside, run.dirs.work.join("link.bin")).unwrap();
        assert!(
            dir_disk_usage_nofollow(&run.dirs.root) < 4_096,
            "symlinks must not count toward run disk usage"
        );
        pool.check_disk_quotas().await;
        assert!(
            pool.get(&workload).await.is_some(),
            "run with only external symlink must not be evicted"
        );

        // Writing a real 8 KiB file exceeds the 4 KiB cap -> evicted + metric incremented.
        std::fs::write(run.dirs.work.join("big.bin"), vec![b'z'; 8_192]).unwrap();
        assert!(dir_disk_usage_nofollow(&run.dirs.root) >= 8_192);
        pool.check_disk_quotas().await;
        assert!(
            pool.get(&workload).await.is_none(),
            "oversized run must be evicted by check_disk_quotas"
        );
        assert_eq!(pool.metrics().disk_evictions_total.get(), 1);
    }

    #[tokio::test]
    async fn begin_drain_rejects_new_runs_with_draining() {
        let tmp = TempDir::new("drain");
        let (pool, image) = make_test_pool(&tmp, 4, 0);
        assert!(!pool.is_draining());
        pool.begin_drain();
        assert!(pool.is_draining());

        let session = SessionId::generate();
        let mut spec = session_spec("personal", &session, None, None, None, None);
        spec.image = image;
        let err = pool.create(spec).await;
        assert!(
            matches!(err, Err(CreateError::Draining)),
            "expected Draining error, got {:?}",
            err.err()
        );
    }

    #[tokio::test]
    async fn drain_retires_slow_runs_in_parallel_within_stop_deadline() {
        let tmp = TempDir::new("drain-parallel");
        let (pool, image) = make_test_pool(&tmp, 4, 0);
        let mut cancel_rxs = Vec::new();
        let mut guards = Vec::new();
        for _ in 0..3 {
            let session = SessionId::generate();
            let mut spec = session_spec("personal", &session, None, None, None, None);
            spec.image = image.clone();
            let run = pool.create(spec).await.unwrap();
            let (_, cancel_rx) = run.insert_active_test_task("", [0u8; 32]).await;
            guards.push(Arc::clone(run.turn_mutex()).lock_owned().await);
            cancel_rxs.push(cancel_rx);
        }

        let draining = Arc::clone(&pool);
        let drain = tokio::spawn(async move {
            draining
                .drain_with_budget(Duration::from_millis(30), Duration::from_secs(60), 3)
                .await;
        });
        // Every run is canceled while every turn is still running. Serial
        // retirement cancels the next run only once the one before it is done,
        // and that one is waiting for its turn (up to CANCEL_GRACE + 10 s).
        // The timeout only stops the test; it is shorter than that wait.
        let all_canceled = futures::future::join_all(cancel_rxs.iter_mut().map(|rx| async move {
            rx.wait_for(|canceled| *canceled).await.unwrap();
        }));
        tokio::time::timeout(Duration::from_secs(5), all_canceled)
            .await
            .expect("retirements run in parallel");
        drop(guards);
        drain.await.unwrap();
        assert!(pool.runs.read().await.is_empty(), "retirement must finish");
    }

    #[tokio::test]
    async fn drain_bounds_shutdown_at_stop_deadline_when_retire_hangs() {
        let tmp = TempDir::new("drain-bound");
        let (pool, image) = make_test_pool(&tmp, 4, 0);
        let mut guards = Vec::new();
        for _ in 0..2 {
            let session = SessionId::generate();
            let mut spec = session_spec("personal", &session, None, None, None, None);
            spec.image = image.clone();
            let run = pool.create(spec).await.unwrap();
            let _ = run.insert_active_test_task("", [0u8; 32]).await;
            guards.push(Arc::clone(run.turn_mutex()).lock_owned().await);
        }

        pool.drain_with_budget(Duration::from_millis(20), Duration::from_millis(150), 2)
            .await;
        // Drain gave up at its stop deadline: both retirements are under way
        // and neither has finished, as their turns are still running. A drain
        // that waited for them would return with the runs gone.
        let slots = pool.runs.read().await;
        assert_eq!(slots.len(), 2, "drain must not wait for a hung retirement");
        assert!(slots.values().all(|slot| {
            matches!(slot, Slot::Retiring(_)) || matches!(slot, Slot::Active(run) if run.is_cut())
        }));
        drop(slots);
        drop(guards);
    }

    #[test]
    fn precompile_components_writes_cwasm_cache() {
        let tmp = TempDir::new("precompile");
        let components_dir = tmp.0.join("components");
        let agents_dir = components_dir.join("agents");
        std::fs::create_dir_all(&agents_dir).unwrap();
        std::fs::write(agents_dir.join("agent.wasm"), EMPTY_COMPONENT_WASM).unwrap();

        let summary = Pool::precompile_components(&components_dir).unwrap();
        assert_eq!(summary.agents, 1);

        let digest = hex::encode(Sha256::digest(EMPTY_COMPONENT_WASM));
        let expected_cwasm = components_dir.join(format!("agent-{digest}.cwasm"));
        assert!(
            expected_cwasm.is_file(),
            "expected precompiled cwasm at {}",
            expected_cwasm.display()
        );
    }
}
