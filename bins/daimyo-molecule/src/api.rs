//! The runner's HTTP surface (SPEC-0003 §4.3): the engine's API under
//! `/v1`, bearer-authenticated, and each run's A2A agent under
//! `/a2a/{workload}/{secret}`, where the secret is the capability.

use daimyo_types::git_route::{GitRestriction, restriction_names};
use std::sync::Arc;

use axum::body::Bytes;
use axum::extract::{Path, Query, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use daimyo_a2a::server::{LagPolicy, decode_params, json_rpc, live_stream, parse_rpc_request, sse};
use daimyo_a2a::{
    AgentCapabilities, AgentCard, AgentSkill, CODE_INVALID_PARAMS, CODE_METHOD_NOT_FOUND,
    CODE_RUNNER_DRAINING, CODE_TASK_NOT_CANCELABLE, CODE_TASK_NOT_FOUND, JsonRpcError,
    JsonRpcResponse, METHOD_MESSAGE_STREAM, METHOD_TASKS_CANCEL, METHOD_TASKS_GET,
    METHOD_TASKS_RESUBSCRIBE, MessageSendParams, StreamResult, TaskIdParams, TaskQueryParams,
};
use daimyo_launcher::LaunchSpec;
use daimyo_types::grants::GrantsFile;
use futures::StreamExt;
use futures::stream::{self, BoxStream};
use serde::Deserialize;
use serde_json::{Value, json};

use crate::files::{self, FileError};
use crate::pool::{CreateError, Pool};
use crate::run::{Run, RunError};

/// Largest body a file PUT or a start may carry.
const BODY_LIMIT: usize = 1024 * 1024 * 1024;

/// The router's state.
#[derive(Clone)]
pub struct App {
    /// The runs.
    pub pool: Arc<Pool>,
    /// The bearer token every `/v1` call must carry.
    pub token: Arc<str>,
}

/// The whole router.
pub fn router(app: App) -> Router {
    let v1 = Router::new()
        .route("/runs", post(start))
        .route("/runs/{workload}", get(locate).delete(finish))
        .route(
            "/runs/{workload}/grants",
            get(read_grants).put(replace_grants),
        )
        .route("/runs/{workload}/exec", post(exec))
        .route("/runs/{workload}/inputs", post(inputs))
        .route(
            "/runs/{workload}/files/{*path}",
            get(read_file).put(write_file),
        )
        .route("/runs/{workload}/list", get(list))
        .route("/runs/{workload}/archive", get(archive))
        .route_layer(middleware::from_fn_with_state(app.clone(), authenticate));
    let a2a = Router::new()
        .route("/{workload}/{secret}", post(rpc))
        .route("/{workload}/{secret}/readyz", get(readyz))
        .route("/{workload}/{secret}/status", get(status))
        .route(
            "/{workload}/{secret}/.well-known/agent-card.json",
            get(card),
        );
    Router::new()
        .route("/healthz", get(healthz))
        .route("/readyz", get(runner_readyz))
        .nest("/v1", v1)
        .nest("/a2a", a2a)
        .layer(axum::extract::DefaultBodyLimit::max(BODY_LIMIT))
        .with_state(app)
}

async fn authenticate(State(app): State<App>, request: Request, next: Next) -> Response {
    let presented = request
        .headers()
        .get(header::AUTHORIZATION)
        .and_then(|value| value.to_str().ok())
        .and_then(|value| value.strip_prefix("Bearer "));
    if presented.is_some_and(|token| constant_time_eq(token.as_bytes(), app.token.as_bytes())) {
        next.run(request).await
    } else {
        problem(StatusCode::UNAUTHORIZED, "a valid runner token is required")
    }
}

fn constant_time_eq(a: &[u8], b: &[u8]) -> bool {
    a.len() == b.len() && a.iter().zip(b).fold(0u8, |acc, (x, y)| acc | (x ^ y)) == 0
}

fn problem(status: StatusCode, error: impl std::fmt::Display) -> Response {
    (status, Json(json!({ "error": error.to_string() }))).into_response()
}

/// Also this runner's support report: the Git write restrictions its
/// `GrantGit` enforces. The server sends a restricted grant only to a runner
/// that names every restriction the grant sets.
async fn healthz(State(app): State<App>) -> Json<Value> {
    Json(json!({
        "bootId": app.pool.boot_id,
        "agents": app.pool.agent_digests(),
        "gitRestrictions": GitRestriction::ALL.map(GitRestriction::as_str),
    }))
}

/// Readiness probe: `200 OK` while accepting new runs, `503 Service Unavailable`
/// once SIGTERM drain begins so Kubernetes stops routing new runs here while
/// in-flight turns finish.
async fn runner_readyz(State(app): State<App>) -> Response {
    if app.pool.is_draining() {
        (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(json!({
                "bootId": app.pool.boot_id,
                "ready": false,
                "draining": true
            })),
        )
            .into_response()
    } else {
        (
            StatusCode::OK,
            Json(json!({
                "bootId": app.pool.boot_id,
                "ready": true
            })),
        )
            .into_response()
    }
}

fn located(app: &App, run: &Run) -> Json<Value> {
    Json(json!({
        "bootId": app.pool.boot_id,
        "path": format!("/a2a/{}/{}", run.workload, run.secret),
        "capabilities": [daimyo_launcher::SCOPED_GIT_WRITES_CAPABILITY],
        "runnerName": app.pool.name,
    }))
}

async fn start(State(app): State<App>, Json(spec): Json<LaunchSpec>) -> Response {
    let workload = spec.target.workload.to_string();
    let started = std::time::Instant::now();
    match app.pool.create(spec).await {
        Ok(run) => {
            tracing::info!(%workload, prepare_ms = started.elapsed().as_millis() as u64, "run created");
            (StatusCode::CREATED, located(&app, &run)).into_response()
        }
        Err(error @ CreateError::Full(_)) | Err(error @ CreateError::Draining) => {
            problem(StatusCode::SERVICE_UNAVAILABLE, error)
        }
        Err(CreateError::Restore { container, detail }) => (
            StatusCode::UNPROCESSABLE_ENTITY,
            Json(json!({ "error": detail, "restore": container })),
        )
            .into_response(),
        Err(error @ CreateError::NoComponent(_)) => problem(StatusCode::CONFLICT, error),
        Err(error @ CreateError::Invalid(_)) => problem(StatusCode::BAD_REQUEST, error),
        Err(error @ CreateError::Prepare(_)) => {
            tracing::warn!(%workload, %error, "a run could not be prepared");
            problem(StatusCode::INTERNAL_SERVER_ERROR, error)
        }
    }
}

/// The run of `workload`, or `410 Gone`: a per-run route on a run this
/// runner does not hold (it was finished, or the runner restarted). A file
/// route's `404` then always means a missing path.
async fn run_of(app: &App, workload: &str) -> Result<Arc<Run>, Response> {
    app.pool
        .get(workload)
        .await
        .ok_or_else(|| problem(StatusCode::GONE, format!("no run {workload}")))
}

/// `GET /v1/runs/{workload}`: `404` when the run is not here, which is how
/// `locate` learns the run is gone.
async fn locate(State(app): State<App>, Path(workload): Path<String>) -> Response {
    match app.pool.get(&workload).await {
        Some(run) => located(&app, &run).into_response(),
        None => problem(StatusCode::NOT_FOUND, format!("no run {workload}")),
    }
}

async fn finish(State(app): State<App>, Path(workload): Path<String>) -> StatusCode {
    app.pool.remove(&workload).await;
    StatusCode::NO_CONTENT
}

async fn read_grants(State(app): State<App>, Path(workload): Path<String>) -> Response {
    match run_of(&app, &workload).await {
        Ok(run) => Json(run.grants.current().file.clone()).into_response(),
        Err(response) => response,
    }
}

async fn replace_grants(
    State(app): State<App>,
    Path(workload): Path<String>,
    Json(grants): Json<GrantsFile>,
) -> Response {
    match run_of(&app, &workload).await {
        Ok(run) => {
            // The run knows the agent even for sessions launched by an older server.
            let required = grants.git_restrictions();
            let kind = grants.workload.kind();
            run.grants.replace(grants);
            if !required.is_empty() {
                tracing::info!(
                    agent = %run.agent_name(),
                    workload_kind = kind.as_str(),
                    workload_id = %run.workload,
                    runner = %app.pool.boot_id,
                    restrictions = %restriction_names(&required),
                    "restricted git grant admitted"
                );
            }
            StatusCode::NO_CONTENT.into_response()
        }
        Err(response) => response,
    }
}

#[derive(Deserialize)]
struct ExecBody {
    args: Vec<String>,
}

async fn exec(
    State(app): State<App>,
    Path(workload): Path<String>,
    Json(body): Json<ExecBody>,
) -> Response {
    match run_of(&app, &workload).await {
        Ok(run) => Json(files::exec(&run, &body.args).await).into_response(),
        Err(response) => response,
    }
}

async fn inputs(
    State(app): State<App>,
    Path(workload): Path<String>,
    Json(raw): Json<serde_json::Value>,
) -> Response {
    let payload = match daimyo_sidecar::inputs::InputsPayload::parse_value(raw) {
        Ok(payload) => payload,
        Err(error) => return problem(StatusCode::BAD_REQUEST, error),
    };
    let run = match run_of(&app, &workload).await {
        Ok(run) => run,
        Err(response) => return response,
    };
    if !payload.files.is_empty() || payload.prune_stale {
        run.mark_workspace_mutated();
    }
    match files::fetch_inputs_payload(&run.dirs.work, &payload).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(error @ FileError::Invalid(_)) => problem(StatusCode::BAD_GATEWAY, error),
        Err(error) => file_error(error),
    }
}

fn file_error(error: FileError) -> Response {
    match error {
        FileError::NotFound(_) => problem(StatusCode::NOT_FOUND, error),
        FileError::Invalid(_) => problem(StatusCode::UNPROCESSABLE_ENTITY, error),
        FileError::Io(_) => problem(StatusCode::INTERNAL_SERVER_ERROR, error),
    }
}

async fn read_file(
    State(app): State<App>,
    Path((workload, path)): Path<(String, String)>,
) -> Response {
    let run = match run_of(&app, &workload).await {
        Ok(run) => run,
        Err(response) => return response,
    };
    match files::read(&run, &path).await {
        Ok(bytes) => bytes.into_response(),
        Err(error) => file_error(error),
    }
}

async fn write_file(
    State(app): State<App>,
    Path((workload, path)): Path<(String, String)>,
    body: Bytes,
) -> Response {
    let run = match run_of(&app, &workload).await {
        Ok(run) => run,
        Err(response) => return response,
    };
    match files::write(&run, &path, body).await {
        Ok(()) => StatusCode::NO_CONTENT.into_response(),
        Err(error) => file_error(error),
    }
}

#[derive(Deserialize)]
struct ListQuery {
    path: Option<String>,
    #[serde(default)]
    recursive: bool,
}

async fn list(
    State(app): State<App>,
    Path(workload): Path<String>,
    Query(query): Query<ListQuery>,
) -> Response {
    let run = match run_of(&app, &workload).await {
        Ok(run) => run,
        Err(response) => return response,
    };
    match files::list(&run, query.path.as_deref(), query.recursive).await {
        Ok(entries) => Json(entries).into_response(),
        Err(error) => file_error(error),
    }
}

#[derive(Deserialize)]
struct ArchiveQuery {
    path: Option<String>,
}

async fn archive(
    State(app): State<App>,
    Path(workload): Path<String>,
    Query(query): Query<ArchiveQuery>,
) -> Response {
    let run = match run_of(&app, &workload).await {
        Ok(run) => run,
        Err(response) => return response,
    };
    match files::archive(&run, query.path.as_deref()).await {
        Ok(bytes) => ([(header::CONTENT_TYPE, "application/x-tar")], bytes).into_response(),
        Err(error) => file_error(error),
    }
}

/// The run behind an A2A URL, when its secret matches.
async fn agent_run(app: &App, workload: &str, secret: &str) -> Option<Arc<Run>> {
    app.pool
        .get(workload)
        .await
        .filter(|run| constant_time_eq(run.secret.as_bytes(), secret.as_bytes()))
}

async fn readyz(
    State(app): State<App>,
    Path((workload, secret)): Path<(String, String)>,
) -> StatusCode {
    match agent_run(&app, &workload, &secret).await {
        Some(_) => StatusCode::OK,
        None => StatusCode::NOT_FOUND,
    }
}

async fn status(
    State(app): State<App>,
    Path((workload, secret)): Path<(String, String)>,
) -> Response {
    match agent_run(&app, &workload, &secret).await {
        Some(run) => {
            Json(json!({"state": if run.busy().await { "busy" } else { "idle" }})).into_response()
        }
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn card(
    State(app): State<App>,
    Path((workload, secret)): Path<(String, String)>,
) -> Response {
    let Some(run) = agent_run(&app, &workload, &secret).await else {
        return StatusCode::NOT_FOUND.into_response();
    };
    Json(AgentCard {
        protocol_version: "0.3.0".to_owned(),
        name: run.agent_name(),
        description: "A molecule agent: one wasm instance per task or turn.".to_owned(),
        url: format!("/a2a/{workload}/{secret}"),
        preferred_transport: Some("JSONRPC".to_owned()),
        version: env!("CARGO_PKG_VERSION").to_owned(),
        capabilities: AgentCapabilities {
            streaming: Some(true),
            push_notifications: None,
            state_transition_history: None,
        },
        default_input_modes: vec!["application/json".to_owned()],
        default_output_modes: vec!["application/json".to_owned()],
        skills: run
            .operations()
            .into_iter()
            .map(|name| AgentSkill {
                id: name.clone(),
                name,
                description: String::new(),
                tags: Vec::new(),
                examples: None,
                input_modes: None,
                output_modes: None,
            })
            .collect(),
        supports_authenticated_extended_card: None,
        security_schemes: None,
        security: None,
    })
    .into_response()
}

enum Reply {
    Json(Value),
    Stream(BoxStream<'static, StreamResult>),
}

enum RpcError {
    OkStatus(JsonRpcError),
    Conflict(JsonRpcError),
    ServiceUnavailable(JsonRpcError),
    /// The run is being cut: answered as a run this runner no longer holds.
    Gone,
}

impl From<JsonRpcError> for RpcError {
    fn from(error: JsonRpcError) -> Self {
        Self::OkStatus(error)
    }
}

async fn rpc(
    State(app): State<App>,
    Path((workload, secret)): Path<(String, String)>,
    headers: HeaderMap,
    body: String,
) -> Response {
    let Some(run) = agent_run(&app, &workload, &secret).await else {
        return StatusCode::NOT_FOUND.into_response();
    };
    let request = match parse_rpc_request(&headers, &body) {
        Ok(request) => request,
        Err(response) => return response,
    };
    let id = request.id.clone();
    let params = request.params.as_ref();
    let reply: Result<Reply, RpcError> = match request.method.as_str() {
        METHOD_MESSAGE_STREAM => match decode_params::<MessageSendParams>(params) {
            Ok(params) => run
                .start_turn(params.message)
                .await
                .map(|(replay, live)| {
                    let tail = match live {
                        Some(receiver) => live_stream(receiver, LagPolicy::Close),
                        None => stream::empty().boxed(),
                    };
                    Reply::Stream(stream::iter(replay).chain(tail).boxed())
                })
                .map_err(task_error),
            Err(err) => Err(RpcError::OkStatus(err)),
        },
        "daimyo/steer" => match decode_params::<Steer>(params) {
            Ok(params) => run
                .steer(
                    &params.task_id,
                    params.message_id,
                    &params.operation,
                    params.input,
                )
                .await
                .map(|state| Reply::Json(json!({"state": state})))
                .map_err(task_error),
            Err(err) => Err(RpcError::OkStatus(err)),
        },
        METHOD_TASKS_GET => match decode_params::<TaskQueryParams>(params) {
            Ok(params) => run
                .task(&params.id)
                .await
                .map(task_json)
                .map_err(task_error),
            Err(err) => Err(RpcError::OkStatus(err)),
        },
        METHOD_TASKS_CANCEL => match decode_params::<TaskIdParams>(params) {
            Ok(params) => run
                .cancel(&params.id)
                .await
                .map(task_json)
                .map_err(task_error),
            Err(err) => Err(RpcError::OkStatus(err)),
        },
        METHOD_TASKS_RESUBSCRIBE => match decode_params::<TaskIdParams>(params) {
            Ok(params) => run
                .resubscribe(&params.id)
                .await
                .map(|(replay, live)| {
                    let tail = match live {
                        Some(receiver) => live_stream(receiver, LagPolicy::Close),
                        None => stream::empty().boxed(),
                    };
                    Reply::Stream(stream::iter(replay).chain(tail).boxed())
                })
                .map_err(task_error),
            Err(err) => Err(RpcError::OkStatus(err)),
        },
        "daimyo/jobs" => match decode_params::<JobControl>(params) {
            Ok(control) => job_control(&run, control)
                .await
                .map(Reply::Json)
                .map_err(|message| {
                    RpcError::OkStatus(JsonRpcError::new(CODE_INVALID_PARAMS, message))
                }),
            Err(err) => Err(RpcError::OkStatus(err)),
        },
        _ => Err(RpcError::OkStatus(JsonRpcError::new(
            CODE_METHOD_NOT_FOUND,
            "method not found",
        ))),
    };
    match reply {
        Ok(Reply::Json(value)) => json_rpc(JsonRpcResponse::success(id, value)),
        Ok(Reply::Stream(events)) => sse(id, events),
        Err(RpcError::OkStatus(error)) => json_rpc(JsonRpcResponse::<Value>::failure(id, error)),
        Err(RpcError::Conflict(error)) => (
            StatusCode::CONFLICT,
            Json(JsonRpcResponse::<Value>::failure(id, error)),
        )
            .into_response(),
        Err(RpcError::ServiceUnavailable(error)) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(JsonRpcResponse::<Value>::failure(id, error)),
        )
            .into_response(),
        Err(RpcError::Gone) => StatusCode::NOT_FOUND.into_response(),
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct Steer {
    task_id: String,
    message_id: String,
    operation: String,
    input: Value,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct JobControl {
    action: String,
    generation: String,
    #[serde(default)]
    job_id: Option<String>,
    #[serde(default)]
    cursor: Option<u64>,
    #[serde(default)]
    limit: Option<u64>,
    /// Stable control id. Stop is idempotent under it.
    #[serde(default)]
    request_id: Option<String>,
}

async fn job_control(run: &crate::run::Run, control: JobControl) -> Result<Value, String> {
    tracing::debug!(
        action = %control.action,
        request_id = ?control.request_id,
        "job control"
    );
    let expected = run
        .generation()
        .ok_or_else(|| "this run has no job generation".to_string())?;
    if control.generation != expected {
        return Err("stale job generation".to_string());
    }
    match control.action.as_str() {
        "list" => {
            Ok(json!({ "backgroundJobs": run.job_capability(), "jobs": run.list_jobs().await }))
        }
        "output" => {
            let id = control
                .job_id
                .ok_or_else(|| "jobId is required".to_string())?;
            let output = run
                .job_output(
                    &id,
                    control.cursor.unwrap_or(0),
                    control.limit.unwrap_or(65_536),
                )
                .await
                .ok_or_else(|| "job not found".to_string())?;
            serde_json::to_value(output).map_err(|error| error.to_string())
        }
        "stop" => {
            let id = control
                .job_id
                .ok_or_else(|| "jobId is required".to_string())?;
            let job = run
                .stop_job(&id)
                .await
                .ok_or_else(|| "job not found".to_string())?;
            serde_json::to_value(job).map_err(|error| error.to_string())
        }
        other => Err(format!("unknown job action {other}")),
    }
}

fn task_json(task: daimyo_a2a::Task) -> Reply {
    Reply::Json(serde_json::to_value(task).expect("a task is JSON"))
}

fn task_error(error: RunError) -> RpcError {
    match error {
        RunError::NotFound => {
            RpcError::OkStatus(JsonRpcError::new(CODE_TASK_NOT_FOUND, "task not found"))
        }
        RunError::NotCancelable => RpcError::OkStatus(JsonRpcError::new(
            CODE_TASK_NOT_CANCELABLE,
            "task cannot be canceled",
        )),
        RunError::Cut => RpcError::Gone,
        RunError::NotSteerable => RpcError::OkStatus(JsonRpcError::new(
            -32003,
            "task is not steerable for this operation",
        )),
        RunError::Draining => RpcError::ServiceUnavailable(JsonRpcError {
            code: CODE_RUNNER_DRAINING,
            message: "the runner is draining and not accepting new turns".to_owned(),
            data: Some(json!({ "reason": "draining" })),
        }),
        RunError::Conflict(message) => {
            RpcError::Conflict(JsonRpcError::new(CODE_INVALID_PARAMS, message))
        }
        RunError::Invalid(message) => {
            RpcError::OkStatus(JsonRpcError::new(CODE_INVALID_PARAMS, message))
        }
    }
}
#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::path::PathBuf;
    use std::sync::Arc;

    use axum::body::Body;
    use axum::http::{Method, Request, StatusCode, header};
    use daimyo_a2a::{CODE_INVALID_PARAMS, METHOD_MESSAGE_STREAM};
    use daimyo_launcher::{LaunchSpec, LaunchTarget, Runtime};
    use daimyo_types::crd::Resources;
    use daimyo_types::grants::GrantsFile;
    use daimyo_types::ids::{AgentName, OrgName, ProjectName, SessionId};
    use daimyo_types::workload::Workload;
    use serde_json::{Value, json};
    use sha2::{Digest, Sha256};
    use tower::ServiceExt;

    use super::{App, JobControl, router};
    use crate::config::{CacheConfig, RunnerConfig};
    use crate::pool::Pool;

    const EMPTY_COMPONENT_WASM: &[u8] = &[0x00, 0x61, 0x73, 0x6d, 0x0d, 0x00, 0x01, 0x00];

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(tag: &str) -> Self {
            let path = std::env::temp_dir()
                .join(format!("daimyo-mol-api-{tag}-{}", ulid::Ulid::generate()));
            std::fs::create_dir_all(&path).unwrap();
            Self(path)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    fn test_app(tmp: &TempDir) -> (App, String) {
        let components_dir = tmp.0.join("components");
        let agents_dir = components_dir.join("agents");
        std::fs::create_dir_all(&agents_dir).unwrap();
        std::fs::write(agents_dir.join("agent.wasm"), EMPTY_COMPONENT_WASM).unwrap();
        let digest = hex::encode(Sha256::digest(EMPTY_COMPONENT_WASM));
        let image = format!("molecule-agent@sha256:{digest}");

        let config = RunnerConfig {
            listen: "127.0.0.1:0".parse().unwrap(),
            metrics_addr: None,
            name: "test-runner".to_owned(),
            components: components_dir,
            runs: tmp.0.join("runs"),
            token_file: tmp.0.join("unused"),
            max_runs: 4,
            context_window: 128_000,
            spawn_max_depth: 3,
            spawn_max_concurrency: 4,
            drain_timeout_secs: 10,
            max_run_disk_bytes: 0,
            max_total_memory_bytes: 0,
            mounts: Vec::new(),
            cache: CacheConfig::default(),
        };
        let pool = Arc::new(Pool::load(&config).unwrap());
        (
            App {
                pool,
                token: Arc::from("test-runner-token"),
            },
            image,
        )
    }

    fn test_spec(image: &str) -> LaunchSpec {
        let session = SessionId::generate();
        let workload = Workload::Session(session);
        LaunchSpec {
            runtime: Runtime::Molecule,
            target: LaunchTarget {
                org: OrgName::new("personal").unwrap(),
                project: ProjectName::new("proj").unwrap(),
                agent: AgentName::new("orion").unwrap(),
                workload: workload.clone(),
            },
            image: image.to_owned(),
            resources: serde_json::from_value::<Resources>(json!({
                "cpu": "1",
                "memory": "1Gi",
                "workspace": "1Gi"
            }))
            .unwrap(),
            env: BTreeMap::new(),
            grants: GrantsFile::new(workload, Vec::new()),
            config_bundle: json!({
                "harness": {
                    "kind": "molecule",
                    "model": "moira/strong",
                    "operations": [{ "name": "chat", "structured": false }]
                }
            }),
            deadline: chrono::Utc::now() + chrono::TimeDelta::minutes(5),
            sidecar_image: "sidecar@sha256:0000".to_owned(),
            namespace: "personal-tasks".to_owned(),
            restore: None,
            journal_restore: None,
            files: None,
            memory_fetch: None,
            workspace_readonly_in_sidecar: false,
            readonly_input_slots: Vec::new(),
            workspace: daimyo_launcher::WorkspaceVolume::default(),
            mounts: Vec::new(),
            cache_affinity: None,
        }
    }

    #[test]
    fn stop_control_decodes_for_the_live_generation() {
        // Services are plain command jobs with mode=service; control needs
        // no service verb, only the generation-fenced stop.
        let control: JobControl = serde_json::from_value(serde_json::json!({
            "action": "stop",
            "generation": "gen-1",
            "jobId": "job-1",
            "requestId": "req-1"
        }))
        .expect("control");
        assert_eq!(control.action, "stop");
        assert_eq!(control.generation, "gen-1");
        assert_eq!(control.job_id.as_deref(), Some("job-1"));
    }

    #[tokio::test]
    async fn readyz_returns_503_during_drain_while_healthz_stays_200() {
        let tmp = TempDir::new("readyz");
        let (app, image) = test_app(&tmp);
        let svc = router(app.clone());

        let resp = svc
            .clone()
            .oneshot(Request::get("/readyz").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::OK);

        app.pool.begin_drain();

        let resp = svc
            .clone()
            .oneshot(Request::get("/readyz").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(resp.status(), StatusCode::SERVICE_UNAVAILABLE);

        let health = svc
            .clone()
            .oneshot(Request::get("/healthz").body(Body::empty()).unwrap())
            .await
            .unwrap();
        assert_eq!(health.status(), StatusCode::OK);

        let create_resp = svc
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/runs")
                    .header(header::AUTHORIZATION, "Bearer test-runner-token")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(serde_json::to_vec(&test_spec(&image)).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(create_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
    }

    #[tokio::test]
    async fn start_and_locate_return_runner_name() {
        let tmp = TempDir::new("runner-name");
        let (app, image) = test_app(&tmp);
        let expected_name = app.pool.name.clone();
        let spec = test_spec(&image);
        let workload = spec.target.workload.to_string();
        let svc = router(app);

        let create_resp = svc
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/runs")
                    .header(header::AUTHORIZATION, "Bearer test-runner-token")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(serde_json::to_vec(&spec).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(create_resp.status(), StatusCode::CREATED);
        let created: Value = serde_json::from_slice(
            &axum::body::to_bytes(create_resp.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(created["runnerName"], expected_name);

        let get_resp = svc
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(format!("/v1/runs/{workload}"))
                    .header(header::AUTHORIZATION, "Bearer test-runner-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(get_resp.status(), StatusCode::OK);
        let got: Value = serde_json::from_slice(
            &axum::body::to_bytes(get_resp.into_body(), 1024 * 1024)
                .await
                .unwrap(),
        )
        .unwrap();
        assert_eq!(got["runnerName"], expected_name);
    }

    #[tokio::test]
    async fn message_stream_conflicting_payload_returns_409_and_duplicate_replays() {
        let tmp = TempDir::new("idempotency");
        let (app, image) = test_app(&tmp);
        let run = app.pool.create(test_spec(&image)).await.unwrap();
        let a2a_path = format!("/a2a/{}/{}", run.workload, run.secret);
        let svc = router(app);

        let task_id = daimyo_types::ids::TaskId::generate();
        let revision = daimyo_types::ids::RevisionId::from_number(1).unwrap();
        let deadline = chrono::Utc::now() + chrono::TimeDelta::minutes(5);
        let rpc_body = |msg_id: &str, text: &str| {
            let tm = daimyo_types::contract::TaskMessage {
                operation: daimyo_types::ids::OperationName::new("chat").unwrap(),
                input: json!({ "prompt": text }),
                task: daimyo_types::contract::TaskContext {
                    id: task_id.clone(),
                    org: daimyo_types::ids::OrgName::new("personal").unwrap(),
                    project: daimyo_types::ids::ProjectName::new("proj").unwrap(),
                    agent: daimyo_types::ids::AgentName::new("orion").unwrap(),
                    revision: revision.clone(),
                    config_version: 1,
                    deadline,
                    trigger: daimyo_types::task::TriggerInfo::new(
                        daimyo_types::task::TriggerKind::Api,
                        "user",
                    ),
                    session: None,
                    resume: None,
                    model: None,
                    reasoning_effort: None,
                    attribution: std::collections::BTreeMap::new(),
                },
            };
            serde_json::to_string(&json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": METHOD_MESSAGE_STREAM,
                "params": {
                    "message": daimyo_a2a::Message::user_data(msg_id, &tm).unwrap()
                }
            }))
            .unwrap()
        };

        let send_rpc = |body: String| {
            let svc = svc.clone();
            let uri = a2a_path.clone();
            async move {
                svc.oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri(uri)
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(body))
                        .unwrap(),
                )
                .await
                .unwrap()
            }
        };

        // First delivery: starts a turn and streams SSE events.
        let r1 = send_rpc(rpc_body("deliv-1", "hello")).await;
        assert_eq!(r1.status(), StatusCode::OK);
        let b1 = axum::body::to_bytes(r1.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let s1 = String::from_utf8(b1.to_vec()).unwrap();
        assert!(s1.contains("data:"), "expected SSE stream, got {s1}");

        // Exact duplicate delivery_id + payload: replays the same task without minting a new one.
        let r2 = send_rpc(rpc_body("deliv-1", "hello")).await;
        assert_eq!(r2.status(), StatusCode::OK);
        let b2 = axum::body::to_bytes(r2.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let s2 = String::from_utf8(b2.to_vec()).unwrap();
        assert_eq!(
            s1, s2,
            "duplicate delivery must replay identical task stream"
        );

        // Conflicting payload under the same delivery_id: HTTP 409 + JSON-RPC INVALID_PARAMS.
        let r3 = send_rpc(rpc_body("deliv-1", "different prompt")).await;
        assert_eq!(r3.status(), StatusCode::CONFLICT);
        let b3 = axum::body::to_bytes(r3.into_body(), 1024 * 1024)
            .await
            .unwrap();
        let err_json: Value = serde_json::from_slice(&b3).unwrap();
        assert_eq!(
            err_json["error"]["code"].as_i64(),
            Some(CODE_INVALID_PARAMS)
        );
    }

    #[tokio::test]
    async fn draining_rejects_fresh_turn_but_preserves_duplicate_stream_cancel_and_delete() {
        let tmp = TempDir::new("drain-rpc");
        let (app, image) = test_app(&tmp);
        let run = app.pool.create(test_spec(&image)).await.unwrap();
        let workload = run.workload.clone();
        let a2a_path = format!("/a2a/{}/{}", run.workload, run.secret);
        let svc = router(app.clone());

        let task_id = daimyo_types::ids::TaskId::generate();
        let revision = daimyo_types::ids::RevisionId::from_number(1).unwrap();
        let deadline = chrono::Utc::now() + chrono::TimeDelta::minutes(5);
        let make_msg = |msg_id: &str, text: &str| {
            let tm = daimyo_types::contract::TaskMessage {
                operation: daimyo_types::ids::OperationName::new("chat").unwrap(),
                input: json!({ "prompt": text }),
                task: daimyo_types::contract::TaskContext {
                    id: task_id.clone(),
                    org: daimyo_types::ids::OrgName::new("personal").unwrap(),
                    project: daimyo_types::ids::ProjectName::new("proj").unwrap(),
                    agent: daimyo_types::ids::AgentName::new("orion").unwrap(),
                    revision: revision.clone(),
                    config_version: 1,
                    deadline,
                    trigger: daimyo_types::task::TriggerInfo::new(
                        daimyo_types::task::TriggerKind::Api,
                        "user",
                    ),
                    session: None,
                    resume: None,
                    model: None,
                    reasoning_effort: None,
                    attribution: std::collections::BTreeMap::new(),
                },
            };
            daimyo_a2a::Message::user_data(msg_id, &tm).unwrap()
        };
        let send_rpc = |body: Value| {
            let svc = svc.clone();
            let uri = a2a_path.clone();
            async move {
                svc.oneshot(
                    Request::builder()
                        .method(Method::POST)
                        .uri(uri)
                        .header(header::CONTENT_TYPE, "application/json")
                        .body(Body::from(serde_json::to_string(&body).unwrap()))
                        .unwrap(),
                )
                .await
                .unwrap()
            }
        };

        // Pre-populate an active task as if it were admitted before drain started.
        let existing_msg = make_msg("deliv-existing", "in-flight");
        let existing_data = existing_msg
            .parts
            .iter()
            .find_map(daimyo_a2a::Part::data_value)
            .unwrap()
            .clone();
        let existing_hash = crate::run::canonical_json_hash(&Value::Object(existing_data));
        let (active_id, cancel_rx) = run
            .insert_active_test_task("deliv-existing", existing_hash)
            .await;

        app.pool.begin_drain();

        // 1. Fresh turn on existing run is atomically rejected with 503 + typed draining code.
        let fresh_msg = make_msg("deliv-fresh", "new turn");
        let fresh_resp = send_rpc(json!({
            "jsonrpc": "2.0",
            "id": 1,
            "method": METHOD_MESSAGE_STREAM,
            "params": { "message": fresh_msg }
        }))
        .await;
        assert_eq!(fresh_resp.status(), StatusCode::SERVICE_UNAVAILABLE);
        let fresh_body = axum::body::to_bytes(fresh_resp.into_body(), 64 * 1024)
            .await
            .unwrap();
        let fresh_json: Value = serde_json::from_slice(&fresh_body).unwrap();
        assert_eq!(
            fresh_json["error"]["code"].as_i64(),
            Some(super::CODE_RUNNER_DRAINING)
        );
        assert_eq!(fresh_json["error"]["data"]["reason"], "draining");

        // 2. Duplicate delivery lookup still replays even while draining.
        let dup_resp = send_rpc(json!({
            "jsonrpc": "2.0",
            "id": 2,
            "method": METHOD_MESSAGE_STREAM,
            "params": { "message": existing_msg }
        }))
        .await;
        assert_eq!(dup_resp.status(), StatusCode::OK);
        let (dup_events, dup_live) = run.start_turn(existing_msg).await.unwrap();
        assert!(!dup_events.is_empty());
        assert!(dup_live.is_some());

        // 3. Streaming (`tasks/resubscribe`) and reads (`tasks/get`) still succeed while draining.
        let (resub_events, resub_live) = run.resubscribe(&active_id).await.unwrap();
        assert!(!resub_events.is_empty());
        assert!(resub_live.is_some());
        let get_resp = send_rpc(json!({
            "jsonrpc": "2.0",
            "id": 3,
            "method": daimyo_a2a::METHOD_TASKS_GET,
            "params": { "id": active_id }
        }))
        .await;
        assert_eq!(get_resp.status(), StatusCode::OK);
        let get_body = axum::body::to_bytes(get_resp.into_body(), 64 * 1024)
            .await
            .unwrap();
        let get_json: Value = serde_json::from_slice(&get_body).unwrap();
        assert_eq!(get_json["result"]["id"], active_id);

        // 4. Cancellation (`tasks/cancel`) still succeeds and signals the running task.
        let cancel_resp = send_rpc(json!({
            "jsonrpc": "2.0",
            "id": 4,
            "method": daimyo_a2a::METHOD_TASKS_CANCEL,
            "params": { "id": active_id }
        }))
        .await;
        assert_eq!(cancel_resp.status(), StatusCode::OK);
        assert!(*cancel_rx.borrow(), "tasks/cancel must signal cancel watch");

        // 5. Cleanup (`DELETE /v1/runs/{workload}`) still succeeds while draining.
        let del_resp = svc
            .oneshot(
                Request::builder()
                    .method(Method::DELETE)
                    .uri(format!("/v1/runs/{workload}"))
                    .header(header::AUTHORIZATION, "Bearer test-runner-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(del_resp.status(), StatusCode::NO_CONTENT);
        assert!(app.pool.get(&workload).await.is_none());
    }

    #[tokio::test]
    async fn run_responses_advertise_scoped_git_writes_capability() {
        let tmp = TempDir::new("capabilities");
        let (app, image) = test_app(&tmp);
        let spec = test_spec(&image);
        let workload = spec.target.workload.to_string();
        let svc = router(app);

        let create_resp = svc
            .clone()
            .oneshot(
                Request::builder()
                    .method(Method::POST)
                    .uri("/v1/runs")
                    .header(header::AUTHORIZATION, "Bearer test-runner-token")
                    .header(header::CONTENT_TYPE, "application/json")
                    .body(Body::from(serde_json::to_vec(&spec).unwrap()))
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(create_resp.status(), StatusCode::CREATED);
        let created_bytes = axum::body::to_bytes(create_resp.into_body(), 64 * 1024)
            .await
            .unwrap();
        let created: daimyo_launcher::RunInfo = serde_json::from_slice(&created_bytes).unwrap();
        assert!(created.supports_scoped_git());
        assert_eq!(
            created.capabilities,
            vec![daimyo_launcher::SCOPED_GIT_WRITES_CAPABILITY.to_owned()]
        );

        let get_resp = svc
            .oneshot(
                Request::builder()
                    .method(Method::GET)
                    .uri(format!("/v1/runs/{workload}"))
                    .header(header::AUTHORIZATION, "Bearer test-runner-token")
                    .body(Body::empty())
                    .unwrap(),
            )
            .await
            .unwrap();
        assert_eq!(get_resp.status(), StatusCode::OK);
        let located_bytes = axum::body::to_bytes(get_resp.into_body(), 64 * 1024)
            .await
            .unwrap();
        let located: daimyo_launcher::RunInfo = serde_json::from_slice(&located_bytes).unwrap();
        assert!(located.supports_scoped_git());
        assert_eq!(located.capabilities, created.capabilities);
    }
}
