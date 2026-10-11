//! Durable task acceptance (§8.7): a pod deleted mid-task resumes from the
//! journal within `maxResumes` and completes; `onLost: fail` keeps today's
//! `lost`; an exhausted budget ends `lost`.
//!
//! These need the dev stack: `scripts/dev-native.sh up`, then
//! `DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo
//! DAIMYO_TEST_S3_URL=http://127.0.0.1:9000 cargo test -p daimyo-engine --test durable`.
//! The journal the engine reads at resume is planted in the dev bucket, the
//! bytes a real sidecar would have streamed.

use std::convert::Infallible;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use async_trait::async_trait;
use axum::http::{HeaderMap, StatusCode};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Json, Router};
use chrono::Utc;
use daimyo_a2a::{
    JsonRpcError, JsonRpcRequest, JsonRpcResponse, Message, MessageSendParams, Part, Role,
    StreamResult, Task, TaskState as A2aTaskState, TaskStatus, TaskStatusUpdateEvent,
};
use daimyo_archive::journal::{MANIFEST_KEY, Manifest};
use daimyo_authz::Authorizer;
use daimyo_broker::{Broker, BrokerConfig, ModelKeyRequest, ModelKeys, S3Upstream, StaticSecrets};
use daimyo_config::{CompiledOperation, CompiledRevision};
use daimyo_engine::{Admission, AuthzSource, CreateTask, Engine, EngineConfig};
use daimyo_identity::{LocalSigner, Signer, TaskTokenIssuer};
use daimyo_launcher::{Backend, Handle, LaunchError, LaunchSpec};
use daimyo_store::tasks::{self, TaskRow};
use daimyo_store::{Store, task_events};
use daimyo_types::contract::TaskMessage;
use daimyo_types::crd::{
    ConfigRef, DurabilitySpec, GrantSpec, ModelGrant, OnLost, OrgSpec, Quotas, Resources,
};
use daimyo_types::events::TASK_RESUMED_V1;
use daimyo_types::grants::{GrantsFile, SecretString};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, TaskId};
use daimyo_types::principal::Principal;
use daimyo_types::task::{FailureReason, TaskState, TriggerInfo, TriggerKind};
use futures::StreamExt;
use serde_json::{Value, json};
use tokio::task::JoinHandle;
use tokio_util::sync::CancellationToken;
use url::Url;

/// The org every test runs in.
const ORG: &str = "seven30";
/// The project the test agent belongs to.
const PROJECT: &str = "marrow";
/// The durable agent.
const AGENT: &str = "marrow";
/// The dev bucket the planted journal lives in.
const BUCKET: &str = "daimyo-dev";

/// The A2A `kind` discriminators, which `daimyo-a2a` keeps private.
const KIND_MESSAGE: &str = "message";
const KIND_STATUS_UPDATE: &str = "status-update";
const KIND_TASK: &str = "task";

fn base_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL")
        .unwrap_or_else(|_| panic!("DAIMYO_TEST_DATABASE_URL is not set; start the dev stack"))
}

/// Rewrites a `postgres://user:pass@host:port/db` URL for another role and database.
fn url_for(base: &str, role: &str, database: &str) -> String {
    let (scheme, rest) = base.split_once("://").expect("url with scheme");
    let (creds, tail) = rest.split_once('@').expect("url with credentials");
    let password = creds.split_once(':').map(|(_, p)| p).unwrap_or("daimyo");
    let (hostport, _) = tail.split_once('/').unwrap_or((tail, ""));
    format!("{scheme}://{role}:{password}@{hostport}/{database}")
}

/// The database name at the end of a URL.
fn db_name(url: &str) -> String {
    url.rsplit('/').next().unwrap_or("daimyo").to_owned()
}

/// A model gateway that records nothing; the durable tests never read spend.
struct SilentKeys {
    next: AtomicU64,
}

#[async_trait]
impl ModelKeys for SilentKeys {
    async fn create(&self, _req: ModelKeyRequest) -> daimyo_broker::Result<(String, SecretString)> {
        Ok((
            format!("key-{}", self.next.fetch_add(1, Ordering::SeqCst)),
            SecretString::new("sk-test"),
        ))
    }
    async fn delete(&self, _key_id: &str) -> daimyo_broker::Result<()> {
        Ok(())
    }
    async fn spend(&self, _key_id: &str) -> daimyo_broker::Result<Option<f64>> {
        Ok(Some(0.0))
    }
}

/// The baseline authorizer, as the other engine tests run it.
struct BaselineAuthz(Arc<Authorizer>);

#[async_trait]
impl AuthzSource for BaselineAuthz {
    async fn authorizer(
        &self,
        _org: &OrgName,
    ) -> Result<Arc<Authorizer>, daimyo_types::problem::Problem> {
        Ok(self.0.clone())
    }
}

/// One spawned agent instance and how to stop it abruptly.
struct Instance {
    url: Url,
    server: JoinHandle<()>,
    /// Cancelling this ends the stalled stream: axum keeps serving an open
    /// connection after the listener task is aborted, so the death of a pod
    /// is the stream ending, not the server task.
    stop: CancellationToken,
}

/// The agent the durable tests run.
///
/// The first instance emits a text event and a tool call, then stalls: the
/// shape of a pod that dies mid-turn. An instance whose message carries
/// `task.resume` completes instead, echoing the input — unless the input
/// says `always-crash`, which stalls every instance so a test can spend the
/// whole resume budget.
async fn spawn_agent(seen: Arc<Mutex<Vec<TaskMessage>>>) -> Instance {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
        .await
        .expect("bind");
    let port = listener.local_addr().expect("local addr").port();
    let url: Url = format!("http://127.0.0.1:{port}").parse().expect("url");
    let stop = CancellationToken::new();
    let server = {
        let stop = stop.clone();
        tokio::spawn(async move {
            axum::serve(listener, router(seen, stop)).await.ok();
        })
    };
    Instance { url, server, stop }
}

fn router(seen: Arc<Mutex<Vec<TaskMessage>>>, stop: CancellationToken) -> Router {
    Router::new()
        .route("/readyz", get(|| async { StatusCode::OK }))
        .route(
            "/",
            post(move |headers: HeaderMap, body: String| {
                rpc(seen.clone(), stop.clone(), headers, body)
            }),
        )
}

async fn rpc(
    seen: Arc<Mutex<Vec<TaskMessage>>>,
    stop: CancellationToken,
    headers: HeaderMap,
    body: String,
) -> Response {
    if !headers
        .get(axum::http::header::CONTENT_TYPE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .starts_with("application/json")
    {
        return failure(Value::Null, -32600, "content type must be application/json");
    }
    let Ok(request) = serde_json::from_str::<JsonRpcRequest<Value>>(&body) else {
        return failure(Value::Null, -32600, "invalid request");
    };
    let Ok(params) =
        serde_json::from_value::<MessageSendParams>(request.params.clone().unwrap_or(Value::Null))
    else {
        return failure(request.id.clone(), -32602, "invalid params");
    };
    let Some(data) = params
        .message
        .parts
        .iter()
        .find_map(Part::data_value)
        .cloned()
    else {
        return failure(request.id.clone(), -32602, "message needs one data part");
    };
    let Ok(message) = serde_json::from_value::<TaskMessage>(Value::Object(data)) else {
        return failure(request.id.clone(), -32602, "task message did not decode");
    };
    seen.lock().expect("lock").push(message.clone());
    let resumed = message.task.resume.is_some();
    let always_crash = message.input.get("mode").and_then(Value::as_str) == Some("always-crash");
    sse(
        request.id,
        events(resumed && !always_crash, message.input, stop),
    )
}

/// The stream one instance produces.
///
/// A stalling instance ends its stream with a tool call whose result never
/// comes — the journal's interrupted call. A completing instance answers
/// with the input echoed back plus `resumed: true`.
fn events(
    completes: bool,
    input: Value,
    stop: CancellationToken,
) -> futures::stream::BoxStream<'static, StreamResult> {
    let task_id = format!("task-durable-{}", ulid::Ulid::generate());
    let opening = StreamResult::Task(Task {
        kind: KIND_TASK.to_owned(),
        id: task_id.clone(),
        context_id: "ctx".to_owned(),
        status: TaskStatus {
            state: A2aTaskState::Submitted,
            message: None,
            timestamp: None,
        },
        history: None,
        artifacts: None,
        metadata: None,
    });
    let working = status_event(
        &task_id,
        A2aTaskState::Working,
        json!({"type": "text", "text": "thinking"}),
        false,
    );
    if !completes {
        let stalled = status_event(
            &task_id,
            A2aTaskState::Working,
            json!({"type": "tool_call", "id": "t1", "name": "shell", "args": {"command": "true"}, "server": "tools"}),
            false,
        );
        return futures::stream::iter([opening, working, stalled])
            .chain(futures::stream::unfold(stop, |stop| async move {
                stop.cancelled().await;
                None::<(StreamResult, CancellationToken)>
            }))
            .boxed();
    }
    let terminal = status_event(
        &task_id,
        A2aTaskState::Completed,
        json!({"result": {"echo": input, "resumed": true}}),
        true,
    );
    futures::stream::iter([opening, working, terminal]).boxed()
}

/// One `status-update` event whose data part is a contract event (§13.4).
fn status_event(task_id: &str, state: A2aTaskState, data: Value, is_final: bool) -> StreamResult {
    StreamResult::StatusUpdate(TaskStatusUpdateEvent {
        kind: KIND_STATUS_UPDATE.to_owned(),
        task_id: task_id.to_owned(),
        context_id: "ctx".to_owned(),
        status: TaskStatus {
            state,
            message: Some(Message {
                kind: KIND_MESSAGE.to_owned(),
                message_id: format!("msg-{task_id}"),
                role: Role::Agent,
                parts: vec![Part::data(data).expect("data part")],
                context_id: Some("ctx".to_owned()),
                task_id: Some(task_id.to_owned()),
                metadata: None,
                extensions: Vec::new(),
                reference_task_ids: Vec::new(),
            }),
            timestamp: None,
        },
        is_final,
        metadata: None,
    })
}

fn failure(id: Value, code: i64, message: &str) -> Response {
    (
        StatusCode::OK,
        [(axum::http::header::CONTENT_TYPE, "application/json")],
        Json(JsonRpcResponse::<Value>::failure(
            id,
            JsonRpcError::new(code, message),
        )),
    )
        .into_response()
}

fn sse(id: Value, events: impl futures::Stream<Item = StreamResult> + Send + 'static) -> Response {
    let stream = events.enumerate().flat_map(move |(index, item)| {
        let payload = serde_json::to_string(&JsonRpcResponse::success(id.clone(), item))
            .expect("stream result serializes");
        let chunk = Event::default()
            .event("message")
            .id(index.to_string())
            .data(payload);
        futures::stream::iter(vec![Ok::<_, Infallible>(chunk)])
    });
    Sse::new(stream)
        .keep_alive(KeepAlive::new().interval(Duration::from_secs(15)))
        .into_response()
}

/// A backend of scripted agents a test can kill mid-stream (§8.7).
///
/// `kill` aborts the agent's server — dropping its open stream — and forgets
/// the instance, so `locate` reports the pod gone exactly as a deleted pod
/// does. The grants and the launch specs stay readable: a resume reads the
/// minted grants back and the test inspects every launch.
#[derive(Default)]
struct DurableBackend {
    /// The messages every agent instance received.
    seen: Arc<Mutex<Vec<TaskMessage>>>,
    agents: Mutex<std::collections::HashMap<String, Instance>>,
    grants: Mutex<std::collections::HashMap<String, GrantsFile>>,
    specs: Mutex<std::collections::HashMap<String, Vec<LaunchSpec>>>,
    /// Killed instances a deleted pod still answers for: the URL and the checks left.
    dying: Mutex<std::collections::HashMap<String, (Url, u32)>>,
}

impl DurableBackend {
    fn new(seen: Arc<Mutex<Vec<TaskMessage>>>) -> Arc<Self> {
        Arc::new(Self {
            seen,
            ..Default::default()
        })
    }

    /// Kills `task`'s instance: the stream drops and `locate` reports it gone.
    fn kill(&self, task: &str) {
        let instance = self.agents.lock().expect("backend lock").remove(task);
        if let Some(instance) = instance {
            instance.stop.cancel();
            instance.server.abort();
        }
    }

    /// Kills `task`'s instance as a deleted pod dies: the stream drops at once, but
    /// `locate` keeps reporting the instance for the next `polls` checks, as a
    /// terminating pod does until its containers exit.
    fn kill_terminating(&self, task: &str, polls: u32) {
        let url = self
            .agents
            .lock()
            .expect("backend lock")
            .get(task)
            .map(|instance| instance.url.clone());
        if let Some(url) = url {
            self.dying
                .lock()
                .expect("backend lock")
                .insert(task.to_owned(), (url, polls));
        }
        self.kill(task);
    }

    /// Every launch spec `task` was started with, oldest first.
    fn specs(&self, task: &str) -> Vec<LaunchSpec> {
        self.specs
            .lock()
            .expect("backend lock")
            .get(task)
            .cloned()
            .unwrap_or_default()
    }
}

fn task_of(handle: &Handle) -> Result<String, LaunchError> {
    handle
        .0
        .get("task")
        .and_then(|value| value.as_str())
        .map(str::to_owned)
        .ok_or_else(|| LaunchError::Handle("fake handle has no task".to_owned()))
}

#[async_trait]
impl Backend for DurableBackend {
    async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
        let seen = Arc::clone(&self.seen);
        let instance = spawn_agent(seen).await;
        let task = spec.task.id.to_string();
        let url = instance.url.clone();
        self.agents
            .lock()
            .expect("backend lock")
            .insert(task.clone(), instance);
        self.grants
            .lock()
            .expect("backend lock")
            .insert(task.clone(), spec.grants.clone());
        self.specs
            .lock()
            .expect("backend lock")
            .entry(task.clone())
            .or_default()
            .push(spec.clone());
        Ok((Handle(serde_json::json!({ "task": task, "url": url })), url))
    }

    async fn read_grants(&self, handle: &Handle) -> Result<GrantsFile, LaunchError> {
        let task = task_of(handle)?;
        self.grants
            .lock()
            .expect("backend lock")
            .get(&task)
            .cloned()
            .ok_or_else(|| LaunchError::Handle(format!("task {task} has no grants")))
    }

    async fn locate(&self, handle: &Handle) -> Result<Option<Url>, LaunchError> {
        let task = task_of(handle)?;
        if let Some(instance) = self.agents.lock().expect("backend lock").get(&task) {
            return Ok(Some(instance.url.clone()));
        }
        // A killed pod that is still terminating answers until its checks run out.
        match self.dying.lock().expect("backend lock").get_mut(&task) {
            Some((url, polls)) if *polls > 0 => {
                *polls -= 1;
                Ok(Some(url.clone()))
            }
            _ => Ok(None),
        }
    }

    async fn finish(&self, handle: &Handle) -> Result<(), LaunchError> {
        let task = task_of(handle)?;
        if let Some(instance) = self.agents.lock().expect("backend lock").remove(&task) {
            instance.stop.cancel();
            instance.server.abort();
        }
        Ok(())
    }

    async fn exec_in_sidecar(
        &self,
        _handle: &Handle,
        _args: &[String],
        _timeout: Duration,
    ) -> Result<std::process::Output, LaunchError> {
        Err(LaunchError::Handle(
            "the durable backend has no sidecar".to_owned(),
        ))
    }

    async fn replace_grants(
        &self,
        handle: &Handle,
        grants: &GrantsFile,
    ) -> Result<(), LaunchError> {
        let task = task_of(handle)?;
        self.grants
            .lock()
            .expect("backend lock")
            .insert(task, grants.clone());
        Ok(())
    }
}

/// The seeded database, engine dependencies and recorder one test runs on.
struct Rig {
    _db: daimyo_store::TestDatabase,
    store: Store,
    backend: Arc<DurableBackend>,
    seen: Arc<Mutex<Vec<TaskMessage>>>,
    org: OrgName,
    project: ProjectName,
}

impl Rig {
    /// Seeds the org (with the dev bucket) and the durable agent.
    async fn new(durability: Option<DurabilitySpec>) -> Self {
        let _ = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::WARN)
            .with_test_writer()
            .try_init();
        let db = daimyo_store::TestDatabase::create(&base_url())
            .await
            .expect("create test database");
        let owner_url = db.url.clone();
        let store = Store::connect(
            &url_for(&owner_url, "daimyo_api", &db_name(&owner_url)),
            &owner_url,
        )
        .await
        .expect("connect");
        let db = db.with_pools(&store);
        let org = OrgName::new(ORG).unwrap();
        let project = ProjectName::new(PROJECT).unwrap();
        let spec = serde_json::to_value(OrgSpec {
            issuers: Vec::new(),
            namespaces: daimyo_types::crd::Namespaces {
                config: "org-seven30".to_owned(),
                tasks: "seven30-tasks".to_owned(),
            },
            quotas: Quotas {
                concurrent_tasks: None,
                concurrent_sandboxes: None,
                concurrent_sessions: None,
            },
            budget: Default::default(),
            storage: daimyo_types::crd::Storage {
                bucket: BUCKET.to_owned(),
            },
            secrets: daimyo_types::crd::Secrets {
                openbao_path: "orgs/seven30".to_owned(),
            },
            webhooks: Vec::new(),
            git: None,
            tool_policies: Vec::new(),
        })
        .unwrap();
        let mut tx = store.engine_tx().await.expect("tx");
        daimyo_store::orgs::upsert(&mut tx, ORG, &spec, 1)
            .await
            .expect("org");
        seed_agent(&mut tx, &org, &project, durability).await;
        tx.commit().await.expect("seed");
        let seen: Arc<Mutex<Vec<TaskMessage>>> = Arc::new(Mutex::new(Vec::new()));
        Self {
            _db: db,
            store,
            backend: DurableBackend::new(Arc::clone(&seen)),
            seen,
            org,
            project,
        }
    }

    /// Engine dependencies with a broker that can build journal sinks.
    fn deps(&self, lease_ttl: Duration) -> Arc<daimyo_engine::EngineDeps> {
        let storage = daimyo_archive::StorageConfig::from_env();
        let signer: Arc<dyn Signer> = Arc::new(LocalSigner::generate([self.org.clone()]));
        let issuer = Arc::new(TaskTokenIssuer::new(
            Url::parse("https://daimyo.test").expect("url"),
            signer,
        ));
        let broker = Arc::new(Broker::new(
            Arc::new(SilentKeys {
                next: AtomicU64::new(1),
            }),
            issuer,
            BrokerConfig {
                litellm_upstream: Url::parse("http://litellm.test").expect("url"),
                api_upstream: Url::parse("http://daimyo.test").expect("url"),
                git_upstream: Url::parse("http://git.test").expect("url"),
                tool_approval_timeout_secs: 0,
                storage: Some(S3Upstream {
                    endpoint: storage.endpoint.parse().expect("endpoint"),
                    access_key_id: storage.access_key_id,
                    secret_access_key: storage.secret_access_key,
                    region: storage.region,
                }),
            },
            Arc::new(StaticSecrets::new()),
        ));
        let authorizer = Arc::new(Authorizer::new(&[]).expect("baseline policies load"));
        Arc::new(daimyo_engine::EngineDeps {
            store: self.store.share(),
            backend: self.backend.clone(),
            broker,
            archive: Some(Arc::new(daimyo_archive::TaskArchive::new(
                daimyo_archive::ObjectStores::new(&daimyo_archive::StorageConfig::from_env()),
            ))),
            metrics: daimyo_engine::Metrics::new(),
            a2a_http: reqwest::Client::new(),
            authz: Arc::new(BaselineAuthz(authorizer)),
            cfg: EngineConfig {
                replica_id: format!("test-{}", ulid::Ulid::generate()),
                lease_ttl,
                lease_renew: lease_ttl / 4,
                cancel_grace: Duration::from_millis(500),
                poll_interval: Duration::from_millis(20),
                adoption_interval: Duration::from_millis(20),
                ..EngineConfig::default()
            },
            sandbox: None,
            workflow: None,
        })
    }

    fn principal(&self) -> Principal {
        Principal::User {
            org: self.org.clone(),
            id: "shdrch".to_owned(),
            groups: Vec::new(),
        }
    }

    fn request(&self, input: Value) -> CreateTask {
        CreateTask {
            org: self.org.clone(),
            project: self.project.clone(),
            agent: AgentName::new(AGENT).unwrap(),
            operation: OperationName::new("say").unwrap(),
            input,
            endpoint: None,
            idempotency_key: ulid::Ulid::generate().to_string(),
            trigger: TriggerInfo::new(TriggerKind::Api, "user:shdrch"),
            deadline: None,
            request_id: None,
            files: Vec::new(),
            outcome: None,
        }
    }

    async fn row(&self, task: &TaskId) -> TaskRow {
        let mut tx = self.store.engine_tx().await.expect("tx");
        let row = tasks::get(&mut tx, task).await.expect("get").expect("row");
        let _ = tx.commit().await;
        row
    }

    async fn wait_for_state(&self, task: &TaskId, state: TaskState) -> TaskRow {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let row = self.row(task).await;
            if row.state == state {
                return row;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "task {task} never reached {state:?}: stuck in {:?}",
                row.state
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    async fn terminal(&self, task: &TaskId) -> TaskRow {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let row = self.row(task).await;
            if row.state.is_terminal() {
                return row;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "task {task} never terminated: stuck in {:?}",
                row.state
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn events(&self, task: &TaskId) -> Vec<daimyo_store::task_events::EventRow> {
        let mut tx = self.store.engine_tx().await.expect("tx");
        let rows = task_events::list_after(&mut tx, task, None, 200)
            .await
            .expect("events");
        let _ = tx.commit().await;
        rows
    }

    fn seen(&self) -> Vec<TaskMessage> {
        self.seen.lock().expect("seen").clone()
    }
}

/// Seeds the agent, its revision and its `stable` endpoint.
async fn seed_agent(
    conn: &mut sqlx::PgConnection,
    org: &OrgName,
    project: &ProjectName,
    durability: Option<DurabilitySpec>,
) {
    let compiled = CompiledRevision {
        image: "registry.gitlab.home.shdr.ch/seven30/marrow@sha256:4f".to_owned(),
        harness: None,
        contract: "v1".to_owned(),
        operations: vec![CompiledOperation {
            name: OperationName::new("say").unwrap(),
            input_schema: json!({"type": "object"}),
            output_schema: json!({"type": "object", "required": ["echo"]}),
            deadline: None,
        }],
        resources: Resources {
            cpu: "1".to_owned(),
            memory: "2Gi".to_owned(),
            workspace: "4Gi".to_owned(),
        },
        grants: vec![GrantSpec {
            name: "models".to_owned(),
            model: Some(ModelGrant {
                models: vec!["marrow-author".to_owned()],
                budget_usd: Some(5.0),
            }),
            git: None,
            http: None,
            mcp: None,
            s3: None,
        }],
        sandboxes: Vec::new(),
        calls: Vec::new(),
        durability,
        tool_policies: None,
        config: Some(ConfigRef {
            bundle: "marrow".to_owned(),
            version: 7,
        }),
        config_contents: json!({"prompt": "be useful"}),
        content_hash: format!("hash-{AGENT}"),
        memory: Vec::new(),
    };
    let compiled = serde_json::to_value(&compiled).expect("compiled revision serializes");
    daimyo_store::agents::upsert(
        conn,
        org.as_str(),
        project.as_str(),
        AGENT,
        &json!({}),
        1,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .expect("agent");
    daimyo_store::revisions::insert(conn, org.as_str(), AGENT, "r-1", "hash-marrow", &compiled)
        .await
        .expect("revision");
    daimyo_store::revisions::set_ready(conn, org.as_str(), AGENT, "r-1", true, &json!([]))
        .await
        .expect("ready");
    daimyo_store::endpoints::upsert(conn, org.as_str(), AGENT, "stable", "r-1", None, None)
        .await
        .expect("endpoint");
}

/// Plants the journal a real sidecar would have streamed before the crash:
/// a manifest whose last segment ends on a tool call with no result.
async fn plant_journal(row: &TaskRow) -> String {
    plant_journal_segments(
        row,
        &[vec![
            json!({"sequence": 1, "event": {"type": "text", "text": "thinking"}}),
            json!({"sequence": 2, "event": {"type": "tool_call", "id": "t1", "name": "shell", "args": {"command": "true"}, "server": "tools"}}),
        ]],
    )
    .await
}

/// Plants a journal of one event segment per element of `segments`; each
/// element holds that segment's `{sequence, event}` lines.
async fn plant_journal_segments(row: &TaskRow, segments: &[Vec<Value>]) -> String {
    plant_journal_holding(row, segments, &[]).await
}

/// Plants the journal of `segments` like [`plant_journal_segments`], except
/// that the segments whose indices are in `held` are named by the manifest but
/// not stored: a read of one finds nothing until [`store_segment`] writes it.
async fn plant_journal_holding(row: &TaskRow, segments: &[Vec<Value>], held: &[usize]) -> String {
    let prefix =
        daimyo_archive::journal::task_prefix(&row.project, &row.agent, &row.id, row.created_at);
    let stores = daimyo_archive::ObjectStores::new(&daimyo_archive::StorageConfig::from_env());
    let mut planted = Vec::new();
    for (index, lines) in segments.iter().enumerate() {
        let first = lines[0]["sequence"].as_u64().expect("a sequence");
        let last = lines[lines.len() - 1]["sequence"]
            .as_u64()
            .expect("a sequence");
        if !held.contains(&index) {
            store_segment(&prefix, lines).await;
        }
        planted.push(daimyo_archive::journal::Segment {
            key: segment_key(&prefix, first),
            first_sequence: first,
            last_sequence: last,
            turn: None,
        });
    }
    let manifest = Manifest {
        version: 1,
        last_sequence: planted.last().map_or(0, |segment| segment.last_sequence),
        segments: planted,
        chains: vec![daimyo_archive::journal::Chain {
            generation: 1,
            base: daimyo_archive::journal::StateObject {
                key: format!("{prefix}state/base-1.tar.zst"),
                bytes: 1,
                sha256: "00".to_owned(),
                turn: None,
                deleted: Vec::new(),
            },
            increments: Vec::new(),
        }],
        updated: Utc::now().to_rfc3339(),
    };
    daimyo_archive::journal::write_object(
        &stores,
        BUCKET,
        &format!("{prefix}{MANIFEST_KEY}"),
        bytes::Bytes::from(serde_json::to_vec(&manifest).expect("manifest")),
    )
    .await
    .expect("manifest stored");
    prefix
}

/// The key of the journal segment whose first event has sequence `first`.
fn segment_key(prefix: &str, first: u64) -> String {
    format!("{prefix}events-{first:012}.jsonl")
}

/// Stores one segment's `{sequence, event}` lines under `prefix`.
async fn store_segment(prefix: &str, lines: &[Value]) {
    let stores = daimyo_archive::ObjectStores::new(&daimyo_archive::StorageConfig::from_env());
    let first = lines[0]["sequence"].as_u64().expect("a sequence");
    let body = lines
        .iter()
        .map(|line| format!("{line}\n"))
        .collect::<String>();
    daimyo_archive::journal::write_object(
        &stores,
        BUCKET,
        &segment_key(prefix, first),
        bytes::Bytes::from(body),
    )
    .await
    .expect("segment stored");
}

/// One journal segment whose only event is a `tool_call` with no result.
fn open_call_segment() -> Vec<Value> {
    vec![
        json!({"sequence": 1, "event": {"type": "tool_call", "id": "t1", "name": "shell", "args": {"command": "true"}}}),
    ]
}

fn resume_durable(max_resumes: Option<u8>) -> Option<DurabilitySpec> {
    Some(DurabilitySpec {
        on_lost: OnLost::Resume,
        max_resumes,
    })
}

/// A pod deleted mid-task resumes from the journal and completes (§8.7).
#[tokio::test]
async fn a_pod_deleted_mid_task_resumes_and_completes() {
    let rig = Rig::new(resume_durable(Some(3))).await;
    let deps = rig.deps(Duration::from_secs(30));
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &rig.principal(),
            &rig.request(json!({"opportunity": "0550"})),
        )
        .await
        .expect("admitted");
    // The journal the crashed pod streamed, planted before the engine runs.
    let row = rig.row(&created.id).await;
    let prefix = plant_journal(&row).await;

    let shutdown = CancellationToken::new();
    let engine = {
        let deps = deps.clone();
        let token = shutdown.clone();
        tokio::spawn(async move { Engine::new(deps).run(token).await })
    };
    rig.wait_for_state(&created.id, TaskState::Running).await;
    // The pod dies mid-turn.
    rig.backend.kill(created.id.as_str());
    let row = rig.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    assert_eq!(
        row.state,
        TaskState::Succeeded,
        "the resumed task completes"
    );
    assert_eq!(row.resumes_used, 1, "one resume was spent");
    assert_eq!(
        row.result.as_ref().and_then(|result| result.get("resumed")),
        Some(&json!(true)),
        "the answer came from the resumed instance"
    );

    // The resume was recorded as its own event.
    let events = rig.events(&created.id).await;
    let resumed = events
        .iter()
        .find(|event| event.event.r#type == TASK_RESUMED_V1)
        .expect("a daimyo.task.resumed.v1 event");
    assert_eq!(resumed.event.data["attempt"], json!(1));

    // The first instance saw no resume; the second saw the journal's recovery
    // point: the last committed sequence, the interrupted call and where the
    // journal lives.
    let seen = rig.seen();
    assert_eq!(seen.len(), 2, "exactly two instances ran");
    assert!(seen[0].task.resume.is_none(), "the first launch is fresh");
    let resume = seen[1].task.resume.as_ref().expect("the resume context");
    assert_eq!(resume.last_event, 2);
    assert_eq!(resume.journal, prefix);
    let [interrupted] = resume.interrupted.as_slice() else {
        panic!("one call was in flight: {:?}", resume.interrupted);
    };
    assert_eq!(interrupted.id, "t1");
    assert_eq!(interrupted.name, "shell");
    assert_eq!(interrupted.server.as_deref(), Some("tools"));

    // The relaunched pod restores the chain and journals on: the sink
    // continues the sequence and arms the replay guard with the same call.
    let specs = rig.backend.specs(created.id.as_str());
    assert_eq!(specs.len(), 2);
    let relaunched = &specs[1];
    let restore = relaunched
        .journal_restore
        .as_ref()
        .expect("the resume presigns the chain");
    assert_eq!(
        restore.objects.len(),
        1,
        "one presigned GET for the chain's base"
    );
    assert!(
        relaunched.workspace_readonly_in_sidecar,
        "the journalling sidecar reads the workspace"
    );
    let sink = relaunched
        .grants
        .journal
        .as_ref()
        .expect("the relaunched pod journals");
    assert_eq!(
        sink.start_sequence, 3,
        "the sequence continues without gaps"
    );
    assert_eq!(sink.prefix, prefix);
    let [guard] = sink.resume_guard.as_slice() else {
        panic!("the guard is armed with the call: {:?}", sink.resume_guard);
    };
    assert_eq!(guard.id, "t1");
    // The first launch already journalled, from sequence 1.
    let first_sink = specs[0]
        .grants
        .journal
        .as_ref()
        .expect("a durable task journals from its first launch");
    assert_eq!(first_sink.start_sequence, 1);
}

/// A pod lost with several calls open resumes with every one of them guarded,
/// across the journal's segments: a call a later segment's `tool_result`
/// answers is closed, and the others are named (§8.7).
#[tokio::test]
async fn a_resume_guards_every_call_left_open() {
    let rig = Rig::new(resume_durable(Some(3))).await;
    let deps = rig.deps(Duration::from_secs(30));
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &rig.principal(),
            &rig.request(json!({"opportunity": "0550"})),
        )
        .await
        .expect("admitted");
    let row = rig.row(&created.id).await;
    let prefix = plant_journal_segments(
        &row,
        &[
            vec![
                json!({"sequence": 1, "event": {"type": "tool_call", "id": "t1", "name": "shell", "args": {"command": "true"}, "server": "tools"}}),
                json!({"sequence": 2, "event": {"type": "tool_call", "id": "t2", "name": "deploy", "args": {"target": "prod"}, "server": "tools"}}),
            ],
            vec![
                json!({"sequence": 3, "event": {"type": "tool_result", "id": "t2", "ok": true, "summary": "deployed"}}),
                json!({"sequence": 4, "event": {"type": "tool_call", "id": "t3", "name": "shell", "args": {"command": "true"}, "server": "tools"}}),
            ],
        ],
    )
    .await;

    let shutdown = CancellationToken::new();
    let engine = {
        let deps = deps.clone();
        let token = shutdown.clone();
        tokio::spawn(async move { Engine::new(deps).run(token).await })
    };
    rig.wait_for_state(&created.id, TaskState::Running).await;
    rig.backend.kill(created.id.as_str());
    let row = rig.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    assert_eq!(
        row.state,
        TaskState::Succeeded,
        "the resumed task completes"
    );

    let seen = rig.seen();
    let resume = seen[1].task.resume.as_ref().expect("the resume context");
    assert_eq!(resume.last_event, 4);
    assert_eq!(resume.journal, prefix);
    let named: Vec<&str> = resume
        .interrupted
        .iter()
        .map(|call| call.id.as_str())
        .collect();
    assert_eq!(
        named,
        ["t1", "t3"],
        "the calls left open are named in order"
    );

    let specs = rig.backend.specs(created.id.as_str());
    let sink = specs[1]
        .grants
        .journal
        .as_ref()
        .expect("the relaunched pod journals");
    let guarded: Vec<&str> = sink
        .resume_guard
        .iter()
        .map(|call| call.id.as_str())
        .collect();
    assert_eq!(
        guarded,
        ["t1", "t3"],
        "the replay guard arms every open call"
    );
    assert_eq!(
        sink.start_sequence, 5,
        "the sequence continues after the last segment"
    );
}

/// A pod still terminating when its stream drops is waited for: the engine
/// resumes the task once the instance is gone, rather than ending it `lost` on
/// the first check that still finds the pod (§8.7).
#[tokio::test]
async fn a_terminating_pod_is_waited_for_before_the_resume() {
    let rig = Rig::new(resume_durable(Some(3))).await;
    let deps = rig.deps(Duration::from_secs(30));
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &rig.principal(),
            &rig.request(json!({"opportunity": "0550"})),
        )
        .await
        .expect("admitted");
    let row = rig.row(&created.id).await;
    plant_journal(&row).await;
    let shutdown = CancellationToken::new();
    let engine = {
        let deps = deps.clone();
        let token = shutdown.clone();
        tokio::spawn(async move { Engine::new(deps).run(token).await })
    };
    rig.wait_for_state(&created.id, TaskState::Running).await;
    // The stream drops, and the pod answers the backend for six more checks: far
    // more than the engine makes without waiting for the pod to exit.
    rig.backend.kill_terminating(created.id.as_str(), 6);
    let row = rig.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    assert_eq!(
        row.state,
        TaskState::Succeeded,
        "the resumed task completes"
    );
    assert_eq!(row.resumes_used, 1, "one resume was spent");
    assert_eq!(
        rig.backend.specs(created.id.as_str()).len(),
        2,
        "exactly two instances ran"
    );
}

/// `onLost: fail` — the default — keeps today's `lost` (§8.5, §8.7).
#[tokio::test]
async fn on_lost_fail_keeps_the_task_lost() {
    let rig = Rig::new(Some(DurabilitySpec {
        on_lost: OnLost::Fail,
        max_resumes: None,
    }))
    .await;
    let deps = rig.deps(Duration::from_secs(30));
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &rig.principal(),
            &rig.request(json!({"opportunity": "0550"})),
        )
        .await
        .expect("admitted");
    let shutdown = CancellationToken::new();
    let engine = {
        let deps = deps.clone();
        let token = shutdown.clone();
        tokio::spawn(async move { Engine::new(deps).run(token).await })
    };
    rig.wait_for_state(&created.id, TaskState::Running).await;
    rig.backend.kill(created.id.as_str());
    let row = rig.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    assert_eq!(row.state, TaskState::Lost);
    assert_eq!(row.failure_reason, Some(FailureReason::Lost));
    assert_eq!(row.resumes_used, 0, "a failing task spends no resume");
    assert_eq!(rig.seen().len(), 1, "the agent ran exactly once");
}

/// An agent without `durability` at all keeps `lost` too.
#[tokio::test]
async fn no_durability_keeps_the_task_lost() {
    let rig = Rig::new(None).await;
    let deps = rig.deps(Duration::from_secs(30));
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &rig.principal(),
            &rig.request(json!({"opportunity": "0550"})),
        )
        .await
        .expect("admitted");
    let shutdown = CancellationToken::new();
    let engine = {
        let deps = deps.clone();
        let token = shutdown.clone();
        tokio::spawn(async move { Engine::new(deps).run(token).await })
    };
    rig.wait_for_state(&created.id, TaskState::Running).await;
    rig.backend.kill(created.id.as_str());
    let row = rig.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    assert_eq!(row.state, TaskState::Lost);
    assert_eq!(row.resumes_used, 0);
    // A non-durable task never journalled.
    let specs = rig.backend.specs(created.id.as_str());
    assert!(specs[0].grants.journal.is_none());
}

/// Past `maxResumes` the task ends `lost` instead of resuming again (§8.7).
#[tokio::test]
async fn an_exhausted_budget_ends_lost() {
    let rig = Rig::new(resume_durable(Some(1))).await;
    let deps = rig.deps(Duration::from_secs(30));
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &rig.principal(),
            &rig.request(json!({"mode": "always-crash"})),
        )
        .await
        .expect("admitted");
    let shutdown = CancellationToken::new();
    let engine = {
        let deps = deps.clone();
        let token = shutdown.clone();
        tokio::spawn(async move { Engine::new(deps).run(token).await })
    };
    rig.wait_for_state(&created.id, TaskState::Running).await;
    // The first pod dies; the task resumes within its budget of one.
    rig.backend.kill(created.id.as_str());
    // Wait for the resume: the second launch is recorded before it stalls.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        if rig.backend.specs(created.id.as_str()).len() >= 2 {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "the task never resumed"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let row = rig.row(&created.id).await;
    assert_eq!(row.resumes_used, 1, "the first loss was resumed");
    assert_eq!(row.state, TaskState::Running, "the resumed instance runs");
    // The resumed pod dies too: the budget of one is spent, so the task ends.
    rig.backend.kill(created.id.as_str());
    let row = rig.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    assert_eq!(row.state, TaskState::Lost);
    assert_eq!(row.failure_reason, Some(FailureReason::Lost));
    assert_eq!(row.resumes_used, 1, "no resume past the budget");
    assert_eq!(rig.seen().len(), 2, "exactly two instances ran");
}

/// A journal segment the manifest names that no read finds ends the task
/// `lost` with the journal's message, not resumed: the calls it held are
/// unknown to the replay guard, so none of them may run again (§8.7).
#[tokio::test]
async fn an_unreadable_journal_segment_ends_the_task_lost() {
    let rig = Rig::new(resume_durable(Some(3))).await;
    let deps = rig.deps(Duration::from_secs(30));
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &rig.principal(),
            &rig.request(json!({"opportunity": "0550"})),
        )
        .await
        .expect("admitted");
    let row = rig.row(&created.id).await;
    plant_journal_holding(&row, &[open_call_segment()], &[0]).await;
    let shutdown = CancellationToken::new();
    let engine = {
        let deps = deps.clone();
        let token = shutdown.clone();
        tokio::spawn(async move { Engine::new(deps).run(token).await })
    };
    rig.wait_for_state(&created.id, TaskState::Running).await;
    rig.backend.kill(created.id.as_str());
    let row = rig.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    assert_eq!(row.state, TaskState::Lost);
    assert_eq!(row.failure_reason, Some(FailureReason::Lost));
    assert_eq!(
        row.failure_message.as_deref(),
        Some("the journal could not be read to guard interrupted calls; not resumed"),
    );
    assert_eq!(rig.seen().len(), 1, "the agent ran exactly once");
}

/// A journal read that fails once is retried, and the resume goes on from the
/// journal (§8.7). The segment is stored shortly after the pod is gone, so the
/// first read misses it and a retry, within the backoff, finds it.
#[tokio::test]
async fn a_transient_journal_read_failure_is_retried_then_resumes() {
    let rig = Rig::new(resume_durable(Some(3))).await;
    let deps = rig.deps(Duration::from_secs(30));
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &rig.principal(),
            &rig.request(json!({"opportunity": "0550"})),
        )
        .await
        .expect("admitted");
    let row = rig.row(&created.id).await;
    let segment = open_call_segment();
    let prefix = plant_journal_holding(&row, std::slice::from_ref(&segment), &[0]).await;
    let shutdown = CancellationToken::new();
    let engine = {
        let deps = deps.clone();
        let token = shutdown.clone();
        tokio::spawn(async move { Engine::new(deps).run(token).await })
    };
    rig.wait_for_state(&created.id, TaskState::Running).await;
    rig.backend.kill(created.id.as_str());
    let late = tokio::spawn(async move {
        tokio::time::sleep(Duration::from_millis(100)).await;
        store_segment(&prefix, &segment).await;
    });
    let row = rig.terminal(&created.id).await;
    late.await.expect("the segment is stored");
    shutdown.cancel();
    engine.await.expect("engine stops");
    assert_eq!(
        row.state,
        TaskState::Succeeded,
        "the resumed task completes"
    );
    let seen = rig.seen();
    assert_eq!(seen.len(), 2, "the agent ran again after the resume");
    let resume = seen[1].task.resume.as_ref().expect("the resume context");
    assert_eq!(resume.last_event, 1);
    let named: Vec<&str> = resume
        .interrupted
        .iter()
        .map(|call| call.id.as_str())
        .collect();
    assert_eq!(named, ["t1"], "the call the crash interrupted is named");
}
