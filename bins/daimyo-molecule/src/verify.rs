//! Cold-launch verification for a Molecule runner image and its embedded agent
//! components (`daimyo-molecule --verify-launch`).
//!
//! Exercises the real runner HTTP surface and the real
//! [`daimyo_launcher::MoleculeBackend`] placement path against a loopback
//! runner instance for every requested organization (by default `personal` and
//! `seven30`):
//! - verifies `/healthz` reports every expected component digest;
//! - launches, locates, probes A2A `readyz`, optionally executes a full cold
//!   turn against a loopback mock OpenAI SSE server (proving WIT compatibility
//!   with no external network), finishes, and confirms teardown for both the
//!   primary component and any retained previous transition component;
//! - confirms a missing component digest is refused with
//!   [`LaunchError::MissingComponent`] (HTTP 409) for every organization.

use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, bail};
use axum::extract::State;
use axum::http::{StatusCode, header};
use axum::response::IntoResponse;
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use daimyo_a2a::{JsonRpcResponse, METHOD_MESSAGE_STREAM, Message, StreamResult, TaskState};
use daimyo_launcher::{
    Backend, LaunchError, LaunchSpec, LaunchTarget, MoleculeBackend, MoleculeRunners, Runtime,
    WorkspaceVolume,
};
use daimyo_types::contract::{TaskContext, TaskMessage};
use daimyo_types::crd::Resources;
use daimyo_types::grants::{GrantsFile, IssuedGrant, SecretString};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, TaskId};
use daimyo_types::task::{TriggerInfo, TriggerKind};
use daimyo_types::workload::Workload;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::watch;
use url::Url;

use crate::api::{App, router};
use crate::config::{CacheConfig, RunnerConfig};
use crate::pool::Pool;

/// Default organizations exercised during cold-launch verification.
pub const DEFAULT_ORGS: &[&str] = &["personal", "seven30"];

/// Expected primary component filename inside `<components>/agents/`.
pub const PRIMARY_COMPONENT_PIN: &str = "molecule-agent.sha256";

/// Optional retained previous component pin filename inside `<components>/agents/`.
pub const PREVIOUS_COMPONENT_PIN: &str = "previous-molecule-agent.sha256";

/// Timeout for HTTP probes during loopback cold-launch verification.
const PROBE_TIMEOUT: Duration = Duration::from_secs(30);

/// Timeout for executing one cold WASM agent turn against the loopback model.
const TURN_TIMEOUT: Duration = Duration::from_secs(60);

/// Options controlling [`verify_cold_launch`].
#[derive(Clone, Debug)]
pub struct VerifyOptions {
    /// Directory containing command components and `agents/*.wasm`.
    pub components: PathBuf,
    /// Expected primary component pin (`molecule-agent@sha256:<64 hex>`).
    pub expect_agent: String,
    /// Organizations to cold-launch and check for missing-component refusal.
    pub orgs: Vec<String>,
    /// Optional parent directory for temporary verification state (runs/token).
    pub runs: Option<PathBuf>,
    /// Whether to execute a real `message/stream` turn against a loopback mock
    /// model endpoint (proving WASM guest/host WIT compatibility).
    pub execute_turn: bool,
    /// Optional path where the JSON verification report is written.
    pub write_report: Option<PathBuf>,
}

/// One organization + component cold-launch verification result.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifyCheck {
    /// Organization exercised.
    pub org: String,
    /// Agent component pin launched (`molecule-agent@sha256:<64 hex>`).
    pub agent_component: String,
    /// Outcome (`"launched"`).
    pub outcome: String,
}

/// Machine-readable verification report emitted by `--verify-launch`.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct VerifyReport {
    /// Report format version (`1`).
    pub schema_version: u32,
    /// Requested primary agent component pin (`molecule-agent@sha256:<64 hex>`).
    pub agent_component: String,
    /// Retained previous transition component pin, when present.
    pub previous_agent_component: Option<String>,
    /// Sorted list of all loaded agent digests (`sha256:<64 hex>`).
    pub agents: Vec<String>,
    /// Organizations verified.
    pub orgs: Vec<String>,
    /// Whether a guaranteed-absent component digest was refused with 409 for every org.
    pub missing_component_rejected: bool,
    /// Whether a real `message/stream` cold turn executed for every launched check.
    pub turn_executed: bool,
    /// Individual cold-launch results across components and organizations.
    pub checks: Vec<VerifyCheck>,
}

struct TempWorkDir(PathBuf);

impl TempWorkDir {
    fn create(parent: Option<&Path>) -> anyhow::Result<Self> {
        let base = match parent {
            Some(dir) => dir.to_path_buf(),
            None => std::env::temp_dir(),
        };
        std::fs::create_dir_all(&base)
            .with_context(|| format!("creating verification base dir {}", base.display()))?;
        let path = base.join(format!("daimyo-molecule-verify-{}", ulid::Ulid::generate()));
        std::fs::create_dir_all(&path)
            .with_context(|| format!("creating verification dir {}", path.display()))?;
        Ok(Self(path))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempWorkDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

/// Parses a component pin of the form `<name>@sha256:<64 lowercase hex>` and
/// returns `(canonical_pin, hex_digest)`.
pub fn parse_component_pin(raw: &str) -> anyhow::Result<(String, String)> {
    let trimmed = raw.trim();
    let Some((name, hex)) = trimmed.rsplit_once("@sha256:") else {
        bail!("invalid component pin {trimmed:?}: expected <name>@sha256:<64 lowercase hex>");
    };
    if name.is_empty() || name.chars().any(char::is_whitespace) {
        bail!("invalid component pin {trimmed:?}: empty or whitespace component name");
    }
    if hex.len() != 64 || !hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f')) {
        bail!("invalid component pin {trimmed:?}: digest must be 64 lowercase hex characters");
    }
    Ok((trimmed.to_owned(), hex.to_owned()))
}

/// Reads and validates a component pin from a `.sha256` file.
pub fn read_component_pin_file(path: &Path) -> anyhow::Result<String> {
    let content = std::fs::read_to_string(path)
        .with_context(|| format!("reading component pin file {}", path.display()))?;
    let (pin, _) = parse_component_pin(&content)?;
    Ok(pin)
}

/// Validates and deduplicates organization names (preserving input order).
pub fn parse_orgs(raw: &str) -> anyhow::Result<Vec<String>> {
    let mut orgs = Vec::new();
    for entry in raw.split(',') {
        let trimmed = entry.trim();
        if trimmed.is_empty() {
            continue;
        }
        let parsed = OrgName::new(trimmed.to_owned())
            .map_err(|err| anyhow::anyhow!("invalid org {trimmed:?}: {err}"))?;
        let org = parsed.to_string();
        if orgs.contains(&org) {
            bail!("duplicate org {org:?} in verification org list");
        }
        orgs.push(org);
    }
    if orgs.is_empty() {
        bail!("verification requires at least one organization");
    }
    Ok(orgs)
}

/// Picks a valid `molecule-agent@sha256:<64 hex>` pin that is guaranteed absent
/// from `held_digests` (`sha256:<64 hex>`).
fn absent_component_pin(held_digests: &[String]) -> String {
    for attempt in 0u64.. {
        let digest = hex::encode(Sha256::digest(
            format!("daimyo-molecule-missing-probe-{attempt}").as_bytes(),
        ));
        let formatted = format!("sha256:{digest}");
        if !held_digests.iter().any(|held| held == &formatted) {
            return format!("molecule-agent@{formatted}");
        }
    }
    unreachable!("sha256 space cannot be exhausted")
}

fn write_token_file(path: &Path, token: &str) -> anyhow::Result<()> {
    std::fs::write(path, token)
        .with_context(|| format!("writing verification token file {}", path.display()))?;
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
            .with_context(|| format!("setting permissions on {}", path.display()))?;
    }
    Ok(())
}

fn build_launch_spec(
    org: &str,
    image: &str,
    model_url: Option<&Url>,
) -> anyhow::Result<(LaunchSpec, TaskId)> {
    let task_id = TaskId::generate();
    let workload = Workload::Task(task_id.clone());
    let grants = match model_url {
        Some(upstream) => GrantsFile::new(
            workload.clone(),
            vec![IssuedGrant::Model {
                name: "models".to_owned(),
                upstream: upstream.clone(),
                token: SecretString::new("verify-probe-key"),
                fallbacks: Default::default(),
                gateway: false,
                models: Vec::new(),
            }],
        ),
        None => GrantsFile::new(workload.clone(), Vec::new()),
    };
    let spec = LaunchSpec {
        runtime: Runtime::Molecule,
        target: LaunchTarget {
            org: OrgName::new(org.to_owned()).map_err(|err| anyhow::anyhow!("{err}"))?,
            project: ProjectName::new("verify".to_owned())
                .map_err(|err| anyhow::anyhow!("{err}"))?,
            agent: AgentName::new("probe".to_owned()).map_err(|err| anyhow::anyhow!("{err}"))?,
            workload,
        },
        image: image.to_owned(),
        resources: serde_json::from_value::<Resources>(json!({
            "cpu": "1",
            "memory": "1Gi",
            "workspace": "1Gi"
        }))
        .context("building verification resources")?,
        env: BTreeMap::new(),
        grants,
        config_bundle: json!({
            "harness": {
                "kind": "molecule",
                "model": "probe/mock",
                "systemPrompt": "Reply ok.",
                "systemPromptMode": "replace",
                "tools": { "bash": false, "files": false, "web": false },
                "maxTurns": 2,
                "operations": [{ "name": "chat", "structured": false }]
            }
        }),
        deadline: Utc::now() + chrono::TimeDelta::minutes(2),
        sidecar_image: "sidecar@sha256:0000".to_owned(),
        namespace: format!("{org}-tasks"),
        restore: None,
        journal_restore: None,
        files: None,
        memory_fetch: None,
        workspace_readonly_in_sidecar: false,
        readonly_input_slots: Vec::new(),
        workspace: WorkspaceVolume::EmptyDir,
        mounts: Vec::new(),
        cache_affinity: None,
    };
    Ok((spec, task_id))
}

#[derive(Clone)]
struct MockModelState;

async fn mock_models(State(_): State<MockModelState>) -> Json<Value> {
    Json(json!({
        "object": "list",
        "data": [{ "id": "probe/mock", "max_input_tokens": 131072 }]
    }))
}

async fn mock_chat_completions(
    State(_): State<MockModelState>,
    Json(body): Json<Value>,
) -> impl IntoResponse {
    if body.get("stream").and_then(Value::as_bool) == Some(false) {
        return Json(json!({
            "id": "chatcmpl-verify",
            "object": "chat.completion",
            "choices": [{
                "index": 0,
                "message": { "role": "assistant", "content": "ok" },
                "finish_reason": "stop"
            }],
            "usage": { "prompt_tokens": 1, "completion_tokens": 1, "total_tokens": 2 }
        }))
        .into_response();
    }
    let sse = concat!(
        "data: {\"id\":\"chatcmpl-verify\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{\"role\":\"assistant\",\"content\":\"ok\"},\"finish_reason\":null}]}\n\n",
        "data: {\"id\":\"chatcmpl-verify\",\"object\":\"chat.completion.chunk\",\"choices\":[{\"index\":0,\"delta\":{},\"finish_reason\":\"stop\"}],\"usage\":{\"prompt_tokens\":1,\"completion_tokens\":1,\"total_tokens\":2}}\n\n",
        "data: [DONE]\n\n"
    );
    ([(header::CONTENT_TYPE, "text/event-stream")], sse).into_response()
}

async fn spawn_mock_model(
    shutdown_rx: watch::Receiver<bool>,
) -> anyhow::Result<(Url, tokio::task::JoinHandle<()>)> {
    let app = Router::new()
        .route("/v1/models", get(mock_models))
        .route("/v1/chat/completions", post(mock_chat_completions))
        .with_state(MockModelState);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .context("binding loopback mock model endpoint")?;
    let addr = listener.local_addr()?;
    let url = Url::parse(&format!("http://{addr}/v1"))?;
    let mut rx = shutdown_rx;
    let task = tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = rx.wait_for(|done| *done).await;
            })
            .await;
    });
    Ok((url, task))
}

/// Parses an A2A `message/stream` SSE body and returns the final task state,
/// failing if a JSON-RPC error frame or no terminal status update was emitted.
pub fn parse_sse_terminal_state(body: &str) -> anyhow::Result<TaskState> {
    let mut terminal = None;
    for line in body.lines() {
        let line = line.trim();
        let Some(payload) = line.strip_prefix("data:") else {
            continue;
        };
        let payload = payload.trim();
        if payload.is_empty() {
            continue;
        }
        let frame: JsonRpcResponse<StreamResult> = serde_json::from_str(payload)
            .with_context(|| format!("decoding A2A SSE frame {payload:?}"))?;
        if let Some(error) = frame.error {
            bail!(
                "A2A turn returned JSON-RPC error {}: {}",
                error.code,
                error.message
            );
        }
        if let Some(StreamResult::StatusUpdate(event)) = frame.result
            && event.is_final
        {
            terminal = Some(event.status.state);
        }
    }
    terminal.ok_or_else(|| anyhow::anyhow!("A2A SSE stream ended without a final status-update"))
}

async fn run_probe_turn(
    client: &reqwest::Client,
    a2a_url: &Url,
    org: &str,
    task_id: &TaskId,
) -> anyhow::Result<()> {
    let tm = TaskMessage {
        operation: OperationName::new("chat".to_owned()).map_err(|err| anyhow::anyhow!("{err}"))?,
        input: json!({ "prompt": "Reply ok." }),
        task: TaskContext {
            id: task_id.clone(),
            org: OrgName::new(org.to_owned()).map_err(|err| anyhow::anyhow!("{err}"))?,
            project: ProjectName::new("verify".to_owned())
                .map_err(|err| anyhow::anyhow!("{err}"))?,
            agent: AgentName::new("probe".to_owned()).map_err(|err| anyhow::anyhow!("{err}"))?,
            revision: RevisionId::from_number(1).map_err(|err| anyhow::anyhow!("{err}"))?,
            config_version: 1,
            deadline: Utc::now() + chrono::TimeDelta::minutes(1),
            trigger: TriggerInfo::new(TriggerKind::Api, "verify-launch"),
            session: None,
            resume: None,
            model: None,
            reasoning_effort: None,
            attribution: BTreeMap::new(),
        },
    };
    let msg_id = format!("verify-{}", ulid::Ulid::generate());
    let rpc = json!({
        "jsonrpc": "2.0",
        "id": 1,
        "method": METHOD_MESSAGE_STREAM,
        "params": {
            "message": Message::user_data(msg_id, &tm)
                .map_err(|err| anyhow::anyhow!("building A2A message: {err}"))?
        }
    });
    let resp = client
        .post(a2a_url.clone())
        .timeout(TURN_TIMEOUT)
        .json(&rpc)
        .send()
        .await
        .context("sending A2A message/stream probe turn")?;
    let status = resp.status();
    let body = resp
        .text()
        .await
        .context("reading A2A message/stream probe response")?;
    if status != StatusCode::OK {
        bail!("A2A message/stream probe returned HTTP {status}: {body}");
    }
    let state = parse_sse_terminal_state(&body)?;
    if state != TaskState::Completed {
        bail!("A2A probe turn ended in {state:?}, expected Completed; stream: {body}");
    }
    Ok(())
}

/// Runs the cold-launch verification suite and returns the structured report.
pub async fn verify_cold_launch(options: VerifyOptions) -> anyhow::Result<VerifyReport> {
    let (primary_pin, primary_hex) = parse_component_pin(&options.expect_agent)?;
    if options.orgs.is_empty() {
        bail!("verification requires at least one organization");
    }
    let mut validated_orgs = Vec::with_capacity(options.orgs.len());
    for org in &options.orgs {
        let parsed = OrgName::new(org.clone())
            .map_err(|err| anyhow::anyhow!("invalid org {org:?}: {err}"))?;
        let s = parsed.to_string();
        if validated_orgs.contains(&s) {
            bail!("duplicate org {s:?} in verification org list");
        }
        validated_orgs.push(s);
    }

    let tmp = TempWorkDir::create(options.runs.as_deref())?;
    let runs_dir = tmp.path().join("runs");
    let token_file = tmp.path().join("token");
    let token = hex::encode(rand::random::<[u8; 32]>());
    write_token_file(&token_file, &token)?;

    let config = RunnerConfig {
        listen: "127.0.0.1:0".parse()?,
        metrics_addr: None,
        token_file,
        name: "verify-launch".to_owned(),
        components: options.components.clone(),
        runs: runs_dir,
        max_runs: 4,
        context_window: 131_072,
        spawn_max_depth: 2,
        spawn_max_concurrency: 4,
        mounts: Vec::new(),
        cache: CacheConfig::default(),
        drain_timeout_secs: 10,
        max_run_disk_bytes: 0,
        max_total_memory_bytes: 0,
    };

    let pool = Arc::new(tokio::task::block_in_place(|| Pool::load(&config))?);
    let held_digests = pool.agent_digests();
    let expected_digest = format!("sha256:{primary_hex}");
    if !held_digests.iter().any(|d| d == &expected_digest) {
        bail!(
            "requested component {primary_pin} ({expected_digest}) is missing from {}; runner holds {held_digests:?}",
            options.components.display()
        );
    }

    // If a previous pin file exists next to molecule-agent.sha256, require its
    // digest to be loaded and verified as well.
    let previous_pin_path = options
        .components
        .join("agents")
        .join(PREVIOUS_COMPONENT_PIN);
    let previous_component = if previous_pin_path.is_file() {
        let prev_pin = read_component_pin_file(&previous_pin_path)?;
        let (_, prev_hex) = parse_component_pin(&prev_pin)?;
        let prev_digest = format!("sha256:{prev_hex}");
        if !held_digests.iter().any(|d| d == &prev_digest) {
            bail!(
                "retained previous component {prev_pin} ({prev_digest}) listed in {} is missing from {}; runner holds {held_digests:?}",
                previous_pin_path.display(),
                options.components.display()
            );
        }
        Some(prev_pin)
    } else {
        None
    };

    let mut launch_components = vec![primary_pin.clone()];
    for digest in &held_digests {
        if digest != &expected_digest {
            let pin = format!("molecule-agent@{digest}");
            if !launch_components.contains(&pin) {
                launch_components.push(pin);
            }
        }
    }

    let (shutdown_tx, shutdown_rx) = watch::channel(false);
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .context("binding loopback molecule runner")?;
    let port = listener.local_addr()?.port();
    let app = router(App {
        pool: Arc::clone(&pool),
        token: Arc::from(token.clone()),
    });
    let mut runner_rx = shutdown_rx.clone();
    let runner_task = tokio::spawn(async move {
        let _ = axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = runner_rx.wait_for(|done| *done).await;
            })
            .await;
    });

    let (model_url, model_task) = if options.execute_turn {
        let (url, task) = spawn_mock_model(shutdown_rx.clone()).await?;
        (Some(url), Some(task))
    } else {
        (None, None)
    };

    let http = reqwest::Client::builder()
        .timeout(PROBE_TIMEOUT)
        .build()
        .context("building verification HTTP client")?;
    let runners = MoleculeRunners::new("127.0.0.1".to_owned(), port, token);
    let backend = MoleculeBackend::new(runners);
    let base_url = Url::parse(&format!("http://127.0.0.1:{port}"))?;

    let result: anyhow::Result<VerifyReport> = async {
        // Confirm /healthz advertises the exact same digest set as the pool.
        let health: Value = http
            .get(base_url.join("healthz")?)
            .send()
            .await
            .context("GET /healthz")?
            .error_for_status()
            .context("GET /healthz status")?
            .json()
            .await
            .context("decoding /healthz JSON")?;
        let boot_id = health
            .get("bootId")
            .and_then(Value::as_str)
            .unwrap_or_default();
        if boot_id.is_empty() {
            bail!("/healthz returned empty bootId");
        }
        let mut health_agents: Vec<String> = health
            .get("agents")
            .and_then(Value::as_array)
            .ok_or_else(|| anyhow::anyhow!("/healthz missing agents array"))?
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect();
        health_agents.sort();
        if health_agents != held_digests {
            bail!("/healthz agents {health_agents:?} != pool agents {held_digests:?}");
        }

        let mut checks = Vec::new();
        for component in &launch_components {
            for org in &validated_orgs {
                let (spec, task_id) = build_launch_spec(org, component, model_url.as_ref())?;
                let (handle, a2a_url) = backend.start(&spec).await.with_context(|| {
                    format!("cold launch failed for org={org} component={component}")
                })?;
                let check_res: anyhow::Result<()> = async {
                    let located = backend.locate(&handle).await.with_context(|| {
                        format!("locate failed for org={org} component={component}")
                    })?;
                    if located.as_ref() != Some(&a2a_url) {
                        bail!(
                            "locate mismatch for org={org} component={component}: got {located:?}, expected {a2a_url}"
                        );
                    }
                    let readyz_url = Url::parse(&format!("{}/readyz", a2a_url.as_str().trim_end_matches('/')))?;
                    let readyz = http.get(readyz_url).send().await.context("GET A2A readyz")?;
                    if readyz.status() != StatusCode::OK {
                        bail!(
                            "A2A readyz returned {} for org={org} component={component}",
                            readyz.status()
                        );
                    }
                    if options.execute_turn {
                        run_probe_turn(&http, &a2a_url, org, &task_id)
                            .await
                            .with_context(|| {
                                format!("cold turn failed for org={org} component={component}")
                            })?;
                    }
                    Ok(())
                }
                .await;
                let finish_res = backend.finish(&handle).await;
                check_res?;
                finish_res.with_context(|| {
                    format!("finish failed for org={org} component={component}")
                })?;
                let after = backend.locate(&handle).await.with_context(|| {
                    format!("post-finish locate failed for org={org} component={component}")
                })?;
                if after.is_some() {
                    bail!(
                        "run still present after finish for org={org} component={component}: {after:?}"
                    );
                }
                checks.push(VerifyCheck {
                    org: org.clone(),
                    agent_component: component.clone(),
                    outcome: "launched".to_owned(),
                });
            }
        }

        // Verify a missing component digest is refused cleanly for every org.
        let missing_pin = absent_component_pin(&held_digests);
        for org in &validated_orgs {
            let (missing_spec, _) = build_launch_spec(org, &missing_pin, model_url.as_ref())?;
            match backend.start(&missing_spec).await {
                Err(LaunchError::MissingComponent { component, .. })
                    if component == missing_pin => {}
                Err(other) => {
                    bail!(
                        "missing component probe for org={org} returned unexpected error instead of MissingComponent({missing_pin}): {other}"
                    );
                }
                Ok((handle, _)) => {
                    let _ = backend.finish(&handle).await;
                    bail!(
                        "missing component probe for org={org} unexpectedly launched absent component {missing_pin}"
                    );
                }
            }
        }

        Ok(VerifyReport {
            schema_version: 1,
            agent_component: primary_pin,
            previous_agent_component: previous_component,
            agents: held_digests,
            orgs: validated_orgs,
            missing_component_rejected: true,
            turn_executed: options.execute_turn,
            checks,
        })
    }
    .await;

    let _ = shutdown_tx.send(true);
    let _ = runner_task.await;
    if let Some(task) = model_task {
        let _ = task.await;
    }

    let report = result?;
    if let Some(report_path) = &options.write_report {
        if let Some(parent) = report_path.parent()
            && !parent.as_os_str().is_empty()
        {
            std::fs::create_dir_all(parent)
                .with_context(|| format!("creating report directory {}", parent.display()))?;
        }
        let json = serde_json::to_string_pretty(&report)?;
        std::fs::write(report_path, format!("{json}\n"))
            .with_context(|| format!("writing verification report {}", report_path.display()))?;
    }
    Ok(report)
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Minimal valid empty WebAssembly Component binary (`\0asm`, version 13, layer 1).
    const EMPTY_COMPONENT_WASM: &[u8] = &[0x00, 0x61, 0x73, 0x6d, 0x0d, 0x00, 0x01, 0x00];

    /// A second valid empty WebAssembly Component binary (distinct SHA-256 via a custom section).
    const SECOND_COMPONENT_WASM: &[u8] = &[
        0x00, 0x61, 0x73, 0x6d, 0x0d, 0x00, 0x01, 0x00, 0x00, 0x05, 0x04, b'p', b'r', b'e', b'v',
    ];

    fn sha_hex(bytes: &[u8]) -> String {
        hex::encode(Sha256::digest(bytes))
    }

    fn write_components(dir: &Path, include_previous: bool) -> (String, Option<String>) {
        let agents_dir = dir.join("agents");
        std::fs::create_dir_all(&agents_dir).unwrap();
        std::fs::write(agents_dir.join("molecule-agent.wasm"), EMPTY_COMPONENT_WASM).unwrap();
        let primary_hex = sha_hex(EMPTY_COMPONENT_WASM);
        let primary_pin = format!("molecule-agent@sha256:{primary_hex}");
        std::fs::write(
            agents_dir.join(PRIMARY_COMPONENT_PIN),
            format!("{primary_pin}\n"),
        )
        .unwrap();

        let previous_pin = if include_previous {
            let prev_hex = sha_hex(SECOND_COMPONENT_WASM);
            let pin = format!("molecule-agent@sha256:{prev_hex}");
            std::fs::write(
                agents_dir.join(format!("previous-{prev_hex}.wasm")),
                SECOND_COMPONENT_WASM,
            )
            .unwrap();
            std::fs::write(agents_dir.join(PREVIOUS_COMPONENT_PIN), format!("{pin}\n")).unwrap();
            Some(pin)
        } else {
            None
        };
        (primary_pin, previous_pin)
    }

    #[test]
    fn parse_component_pin_validates_format() {
        let hex = "a".repeat(64);
        let (pin, digest) =
            parse_component_pin(&format!("  molecule-agent@sha256:{hex}\n")).unwrap();
        assert_eq!(pin, format!("molecule-agent@sha256:{hex}"));
        assert_eq!(digest, hex);

        assert!(parse_component_pin("molecule-agent:latest").is_err());
        assert!(parse_component_pin("@sha256:aaa").is_err());
        assert!(parse_component_pin(&format!("molecule-agent@sha256:{}", "A".repeat(64))).is_err());
        assert!(parse_component_pin(&format!("molecule-agent@sha256:{}", "a".repeat(63))).is_err());
    }

    #[test]
    fn parse_orgs_validates_and_deduplicates() {
        assert_eq!(
            parse_orgs("personal, seven30").unwrap(),
            vec!["personal", "seven30"]
        );
        assert!(parse_orgs(" , ").is_err());
        assert!(parse_orgs("personal,personal").is_err());
        assert!(parse_orgs("BAD_ORG").is_err());
    }

    #[test]
    fn parse_sse_terminal_state_handles_completed_failed_and_truncated() {
        let completed = "data: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"kind\":\"status-update\",\"taskId\":\"t1\",\"contextId\":\"c1\",\"status\":{\"state\":\"completed\"},\"final\":true}}\n\n";
        assert_eq!(
            parse_sse_terminal_state(completed).unwrap(),
            TaskState::Completed
        );

        let failed = "data: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"kind\":\"status-update\",\"taskId\":\"t1\",\"contextId\":\"c1\",\"status\":{\"state\":\"failed\"},\"final\":true}}\n\n";
        assert_eq!(parse_sse_terminal_state(failed).unwrap(), TaskState::Failed);

        let rpc_err = "data: {\"jsonrpc\":\"2.0\",\"id\":1,\"error\":{\"code\":-32000,\"message\":\"boom\"}}\n\n";
        assert!(parse_sse_terminal_state(rpc_err).is_err());

        let truncated = "data: {\"jsonrpc\":\"2.0\",\"id\":1,\"result\":{\"kind\":\"status-update\",\"taskId\":\"t1\",\"contextId\":\"c1\",\"status\":{\"state\":\"working\"},\"final\":false}}\n\n";
        assert!(parse_sse_terminal_state(truncated).is_err());
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn verify_cold_launch_launches_primary_and_previous_for_both_orgs() {
        let tmp = TempWorkDir::create(None).unwrap();
        let components = tmp.path().join("components");
        let (primary_pin, previous_pin) = write_components(&components, true);
        let report_path = tmp.path().join("out/report.json");

        let report = verify_cold_launch(VerifyOptions {
            components,
            expect_agent: primary_pin.clone(),
            orgs: vec!["personal".to_owned(), "seven30".to_owned()],
            runs: Some(tmp.path().join("work")),
            execute_turn: false,
            write_report: Some(report_path.clone()),
        })
        .await
        .expect("cold-launch verification passes");

        assert_eq!(report.schema_version, 1);
        assert_eq!(report.agent_component, primary_pin);
        assert_eq!(report.previous_agent_component, previous_pin);
        assert_eq!(report.agents.len(), 2);
        assert_eq!(report.orgs, vec!["personal", "seven30"]);
        assert!(report.missing_component_rejected);
        assert!(!report.turn_executed);
        assert_eq!(report.checks.len(), 4);
        assert!(report.checks.iter().all(|c| c.outcome == "launched"));

        let written: VerifyReport =
            serde_json::from_str(&std::fs::read_to_string(&report_path).unwrap()).unwrap();
        assert_eq!(written, report);
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn verify_cold_launch_fails_when_requested_component_is_missing() {
        let tmp = TempWorkDir::create(None).unwrap();
        let components = tmp.path().join("components");
        let (actual_pin, _) = write_components(&components, false);
        let missing_hex = "f".repeat(64);
        let missing_pin = format!("molecule-agent@sha256:{missing_hex}");

        let err = verify_cold_launch(VerifyOptions {
            components,
            expect_agent: missing_pin.clone(),
            orgs: vec!["personal".to_owned(), "seven30".to_owned()],
            runs: None,
            execute_turn: false,
            write_report: None,
        })
        .await
        .expect_err("missing component must fail verification");
        let msg = err.to_string();
        assert!(
            msg.contains(&missing_pin),
            "error must name missing pin: {msg}"
        );
        assert!(
            msg.contains(actual_pin.rsplit_once('@').unwrap().1),
            "error must list held digest: {msg}"
        );
    }

    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn verify_cold_launch_fails_when_previous_pin_file_component_is_missing() {
        let tmp = TempWorkDir::create(None).unwrap();
        let components = tmp.path().join("components");
        let (primary_pin, _) = write_components(&components, false);
        let missing_prev = format!("molecule-agent@sha256:{}", "e".repeat(64));
        std::fs::write(
            components.join("agents").join(PREVIOUS_COMPONENT_PIN),
            format!("{missing_prev}\n"),
        )
        .unwrap();

        let err = verify_cold_launch(VerifyOptions {
            components,
            expect_agent: primary_pin,
            orgs: vec!["personal".to_owned(), "seven30".to_owned()],
            runs: None,
            execute_turn: false,
            write_report: None,
        })
        .await
        .expect_err("missing retained previous component must fail verification");
        assert!(err.to_string().contains(&missing_prev), "{err}");
    }
}
