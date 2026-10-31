//! The runner's HTTP surface (SPEC-0003 §4.3): the engine's API under
//! `/v1`, bearer-authenticated, and each run's A2A agent under
//! `/a2a/{workload}/{secret}`, where the secret is the capability.

use std::convert::Infallible;
use std::sync::Arc;
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::{Path, Query, Request, State};
use axum::http::{HeaderMap, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use daimyo_a2a::{
    AgentCapabilities, AgentCard, AgentSkill, CODE_INVALID_PARAMS, CODE_INVALID_REQUEST,
    CODE_METHOD_NOT_FOUND, CODE_TASK_NOT_CANCELABLE, CODE_TASK_NOT_FOUND, JsonRpcError,
    JsonRpcRequest, JsonRpcResponse, METHOD_MESSAGE_STREAM, METHOD_TASKS_CANCEL, METHOD_TASKS_GET,
    METHOD_TASKS_RESUBSCRIBE, MessageSendParams, StreamResult, TaskIdParams, TaskQueryParams,
};
use daimyo_launcher::LaunchSpec;
use daimyo_types::grants::GrantsFile;
use futures::StreamExt;
use futures::stream::{self, BoxStream};
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::sync::broadcast;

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

async fn healthz(State(app): State<App>) -> Json<Value> {
    Json(json!({ "bootId": app.pool.boot_id, "agents": app.pool.agent_digests() }))
}

fn located(app: &App, run: &Run) -> Json<Value> {
    Json(json!({
        "bootId": app.pool.boot_id,
        "path": format!("/a2a/{}/{}", run.workload, run.secret),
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
        Err(error @ CreateError::Full(_)) => problem(StatusCode::SERVICE_UNAVAILABLE, error),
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
            run.grants.replace(grants);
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
    Json(files): Json<Vec<daimyo_sidecar::inputs::InputFile>>,
) -> Response {
    let run = match run_of(&app, &workload).await {
        Ok(run) => run,
        Err(response) => return response,
    };
    match files::fetch_inputs(&run.dirs.work, &files).await {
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

async fn rpc(
    State(app): State<App>,
    Path((workload, secret)): Path<(String, String)>,
    headers: HeaderMap,
    body: String,
) -> Response {
    let Some(run) = agent_run(&app, &workload, &secret).await else {
        return StatusCode::NOT_FOUND.into_response();
    };
    if !headers
        .get(header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .starts_with("application/json")
    {
        return json_rpc(JsonRpcResponse::<Value>::failure(
            Value::Null,
            JsonRpcError::new(
                CODE_INVALID_REQUEST,
                "content type must be application/json",
            ),
        ));
    }
    let request = match serde_json::from_str::<JsonRpcRequest<Value>>(&body) {
        Ok(request) if request.jsonrpc == "2.0" && !request.method.is_empty() => request,
        _ => {
            return json_rpc(JsonRpcResponse::<Value>::failure(
                Value::Null,
                JsonRpcError::new(CODE_INVALID_REQUEST, "invalid request"),
            ));
        }
    };
    let id = request.id.clone();
    let params = request.params.as_ref();
    let reply = match request.method.as_str() {
        METHOD_MESSAGE_STREAM => match decode::<MessageSendParams>(params) {
            Ok(params) => run
                .start_turn(params.message)
                .await
                .map(|receiver| Reply::Stream(live_stream(receiver)))
                .map_err(task_error),
            Err(message) => Err(rpc_error(message)),
        },
        METHOD_TASKS_GET => match decode::<TaskQueryParams>(params) {
            Ok(params) => run
                .task(&params.id)
                .await
                .map(task_json)
                .map_err(task_error),
            Err(message) => Err(rpc_error(message)),
        },
        METHOD_TASKS_CANCEL => match decode::<TaskIdParams>(params) {
            Ok(params) => run
                .cancel(&params.id)
                .await
                .map(task_json)
                .map_err(task_error),
            Err(message) => Err(rpc_error(message)),
        },
        METHOD_TASKS_RESUBSCRIBE => match decode::<TaskIdParams>(params) {
            Ok(params) => run
                .resubscribe(&params.id)
                .await
                .map(|(replay, live)| {
                    let tail = match live {
                        Some(receiver) => live_stream(receiver),
                        None => stream::empty().boxed(),
                    };
                    Reply::Stream(stream::iter(replay).chain(tail).boxed())
                })
                .map_err(task_error),
            Err(message) => Err(rpc_error(message)),
        },
        "daimyo/jobs" => match decode::<JobControl>(params) {
            Ok(control) => job_control(&run, control)
                .await
                .map(Reply::Json)
                .map_err(rpc_error),
            Err(message) => Err(rpc_error(message)),
        },
        _ => Err(JsonRpcError::new(CODE_METHOD_NOT_FOUND, "method not found")),
    };
    match reply {
        Ok(Reply::Json(value)) => json_rpc(JsonRpcResponse::success(id, value)),
        Ok(Reply::Stream(events)) => sse(id, events),
        Err(error) => json_rpc(JsonRpcResponse::<Value>::failure(id, error)),
    }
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

fn decode<T: serde::de::DeserializeOwned>(value: Option<&Value>) -> Result<T, String> {
    let value = value.ok_or("missing params")?;
    serde_json::from_value(value.clone()).map_err(|error| error.to_string())
}

fn rpc_error(message: String) -> JsonRpcError {
    JsonRpcError::new(CODE_INVALID_PARAMS, message)
}

fn task_error(error: RunError) -> JsonRpcError {
    match error {
        RunError::NotFound => JsonRpcError::new(CODE_TASK_NOT_FOUND, "task not found"),
        RunError::NotCancelable => {
            JsonRpcError::new(CODE_TASK_NOT_CANCELABLE, "task cannot be canceled")
        }
        RunError::Invalid(message) => JsonRpcError::new(CODE_INVALID_PARAMS, message),
    }
}

fn live_stream(receiver: broadcast::Receiver<StreamResult>) -> BoxStream<'static, StreamResult> {
    stream::unfold((receiver, false), |(mut receiver, done)| async move {
        if done {
            return None;
        }
        match receiver.recv().await {
            Ok(event) => {
                let last = matches!(&event, StreamResult::StatusUpdate(update) if update.is_final);
                Some((event, (receiver, last)))
            }
            // A receiver that fell behind lost durable events it cannot get
            // back here: end the stream, so the engine resubscribes and
            // replays the task's recorded events instead.
            Err(broadcast::error::RecvError::Lagged(_) | broadcast::error::RecvError::Closed) => {
                None
            }
        }
    })
    .boxed()
}

fn sse(id: Value, events: BoxStream<'static, StreamResult>) -> Response {
    let frames = events.map(move |result| {
        let response = JsonRpcResponse::success(id.clone(), result);
        Ok::<_, Infallible>(
            Event::default()
                .json_data(response)
                .unwrap_or_else(|_| Event::default().comment("unserializable")),
        )
    });
    Sse::new(frames)
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
        .into_response()
}

fn json_rpc<T: serde::Serialize>(response: JsonRpcResponse<T>) -> Response {
    (
        StatusCode::OK,
        [(header::CONTENT_TYPE, "application/json")],
        Json(response),
    )
        .into_response()
}
#[cfg(test)]
mod tests {
    use super::JobControl;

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
}
