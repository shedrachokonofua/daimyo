//! The runs one runner holds, and how a run is prepared (SPEC-0003 §4.3, §7).

use std::collections::HashMap;
use std::path::{Component, Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use daimyo_launcher::{LaunchSpec, Runtime};
use daimyo_sidecar::inputs::InputFile;
use daimyo_sidecar::journal::{Journal, restore_journal, staging_dir};
use molecule_host::hooks::SpawnPolicy;
use molecule_host::registry::Registry;
use sha2::{Digest, Sha256};
use tokio::sync::RwLock;

use crate::config::{RunnerConfig, RunnerMount};
use crate::harness::HarnessDoc;
use crate::memory::resolve_pvc_mounts;
use crate::run::{Run, RunDirs, Shared};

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
            runs: RwLock::new(HashMap::new()),
        })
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
        let prepared = prepare(&spec, &doc, &mut dirs).await;
        let journal = match prepared {
            Ok(journal) => journal,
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
            journal,
            secret,
            pvc_mounts,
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

    /// Removes `workload`'s run: cancels its turn, deletes its directory.
    pub async fn remove(&self, workload: &str) {
        let removed = self.runs.write().await.remove(workload);
        if let Some(run) = removed {
            // The turn must be over before its directory goes: a turn still
            // running would journal the deletion as the workspace's state.
            run.retire().await;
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

/// Creates the runs directory, emptied: every run there belonged to a runner
/// process that is gone (a container restart keeps an emptyDir), and the
/// engine already reads those runs as lost by their boot id.
fn clear_runs(dir: &Path) -> anyhow::Result<()> {
    std::fs::create_dir_all(dir)?;
    for entry in std::fs::read_dir(dir)? {
        let path = entry?.path();
        if path.is_dir() {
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

/// Lays out the run: restores, input files, skills, the journal.
async fn prepare(
    spec: &LaunchSpec,
    doc: &HarnessDoc,
    dirs: &mut RunDirs,
) -> Result<Option<Journal>, CreateError> {
    let prepare_error = |what: &str, error: &dyn std::fmt::Display| {
        CreateError::Prepare(format!("{what}: {error}"))
    };
    let work_tmp = dirs.work.join("tmp");
    for dir in [&dirs.work, &work_tmp, &dirs.spool, &dirs.memory] {
        tokio::fs::create_dir_all(dir)
            .await
            .map_err(|error| prepare_error("creating the run directory", &error))?;
    }
    if let Some(restore) = &spec.journal_restore {
        restore_journal(&restore.manifest, &restore.objects, &dirs.work, &dirs.spool)
            .await
            .map_err(|error| CreateError::Restore {
                container: "restore-journal",
                detail: error.to_string(),
            })?;
    } else if let Some(url) = &spec.restore {
        daimyo_sidecar::snapshot::restore(url, &dirs.work, &dirs.spool)
            .await
            .map_err(|error| CreateError::Restore {
                container: "restore",
                detail: error.to_string(),
            })?;
    }
    if let Some(files) = &spec.files {
        let files: Vec<InputFile> = serde_json::from_str(files)
            .map_err(|error| CreateError::Invalid(format!("file inputs: {error}")))?;
        crate::files::fetch_inputs(&dirs.work, &files)
            .await
            .map_err(|error| prepare_error("fetching the file inputs", &error))?;
    }
    if let Some(memory) = &spec.grants.memory {
        for mount in &memory.mounts {
            if daimyo_types::memory::validate_store(&mount.store).is_ok() {
                tokio::fs::create_dir_all(dirs.memory.join(&mount.store))
                    .await
                    .map_err(|error| prepare_error("creating memory store directory", &error))?;
            }
        }
    }
    if let Some(memory_fetch) = &spec.memory_fetch {
        let files: Vec<InputFile> = serde_json::from_str(memory_fetch)
            .map_err(|error| CreateError::Invalid(format!("memory fetch inputs: {error}")))?;
        daimyo_sidecar::inputs::fetch_all(&files, &dirs.memory)
            .await
            .map_err(|error| prepare_error("fetching memory documents", &error))?;
    }
    if !doc.skills.is_empty() {
        let skills = dirs.root.join("skills");
        write_skills(&skills, doc).map_err(CreateError::Invalid)?;
        dirs.skills = Some(skills);
    }
    match &spec.grants.journal {
        None => Ok(None),
        Some(sink) => {
            let mut attempt = 0;
            loop {
                match Journal::open(sink.clone(), dirs.work.clone(), staging_dir(&dirs.spool)).await
                {
                    Ok(journal) => return Ok(Some(journal)),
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
    }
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

/// One path segment: no separator, not `.` or `..`, not empty.
fn validate_segment(segment: &str) -> Result<(), String> {
    if segment.is_empty() || segment == "." || segment == ".." || segment.contains(['/', '\\']) {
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
    }
}
