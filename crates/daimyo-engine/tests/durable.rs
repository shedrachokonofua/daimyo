//! Durable task and session acceptance (§8.7, §11a): a pod deleted mid-task resumes from the
//! journal within `maxResumes` and completes; `onLost: fail` keeps today's
//! `lost`; an exhausted budget ends `lost`.
//!
//! These need the dev stack: `scripts/dev-native.sh up`, then
//! `DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo
//! DAIMYO_TEST_S3_URL=http://127.0.0.1:9000 cargo test -p daimyo-engine --test durable`.
//! The journal the engine reads at resume is planted in the dev bucket, the
//! bytes a real sidecar would have streamed.
mod support;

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
use daimyo_engine::session::{CreateSession, SendMessage, SessionEngine, Sessions};
use daimyo_engine::{Admission, AuthzSource, CreateTask, Engine, EngineConfig};
use daimyo_identity::{LocalSigner, Signer, TaskTokenIssuer};
use daimyo_launcher::{Backend, Handle, LaunchError, LaunchSpec, Runtime};
use daimyo_store::tasks::{self, TaskRow};
use daimyo_store::{Store, task_events};
use daimyo_types::contract::TaskMessage;
use daimyo_types::crd::{
    ConfigRef, DurabilitySpec, GrantSpec, HarnessKind, ModelGrant, OnLost, OrgSpec, Quotas,
    Resources, SessionsSpec,
};
use daimyo_types::events::TASK_RESUMED_V1;
use daimyo_types::grants::{GrantsFile, SecretString};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, SessionId, TaskId};
use daimyo_types::principal::Principal;
use daimyo_types::session::SessionState;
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
    async fn user_spend(&self, _user_id: &str) -> daimyo_broker::Result<Option<f64>> {
        Ok(None)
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
    let grading = message.operation.as_str() == "grade";
    let feedback = message.input.get("feedback").is_some();
    let grade = grading.then(|| {
        let passed = message.input["result"]["echo"].get("feedback").is_some();
        json!({"passed": passed, "criteria": [{"name": "feedback applied", "passed": passed}]})
    });
    sse(
        request.id,
        events(
            (resumed
                || feedback
                || grading
                || message.input.get("mode").and_then(Value::as_str) == Some("echo"))
                && !always_crash,
            message.input,
            message.task.session.map(|session| session.turn),
            grade,
            stop,
        ),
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
    turn: Option<u32>,
    result: Option<Value>,
    stop: CancellationToken,
) -> futures::stream::BoxStream<'static, StreamResult> {
    let task_id = format!(
        "task-durable-{}-{}",
        turn.unwrap_or(0),
        ulid::Ulid::generate()
    );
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
        json!({"result": result.unwrap_or_else(|| json!({"echo": input, "resumed": true}))}),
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
    clock: Arc<SigningClock>,
    /// The messages every agent instance received.
    seen: Arc<Mutex<Vec<TaskMessage>>>,
    agents: Mutex<std::collections::HashMap<String, Instance>>,
    grants: Mutex<std::collections::HashMap<String, GrantsFile>>,
    specs: Mutex<std::collections::HashMap<String, Vec<LaunchSpec>>>,
    /// Every `spec.image` passed to `start`, including rejected attempts.
    attempted_images: Mutex<Vec<String>>,
    /// Agent components rejected with `LaunchError::MissingComponent`.
    missing_components: Mutex<std::collections::HashSet<String>>,
    /// Killed instances a deleted pod still answers for: the URL and the checks left.
    dying: Mutex<std::collections::HashMap<String, (Url, u32)>>,
    fail_starts: AtomicU64,
    /// Locates that fail once each: a supervisor reading the instance errors.
    fail_locates: AtomicU64,
    fail_finishes: AtomicU64,
    failed_starts: AtomicU64,
    hold_starts: AtomicU64,
    start_entered: tokio::sync::Notify,
    start_release: tokio::sync::Notify,
    hold_registered_starts: AtomicU64,
    start_registered: tokio::sync::Notify,
    registered_release: tokio::sync::Notify,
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

    fn reject_missing_component(&self, image: impl Into<String>) {
        self.missing_components
            .lock()
            .expect("backend lock")
            .insert(image.into());
    }

    fn attempted_images(&self) -> Vec<String> {
        self.attempted_images.lock().expect("backend lock").clone()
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
        if self.clock.fail_at.load(Ordering::SeqCst) != 0 && self.clock.refuse(spec) {
            return Err(LaunchError::Capacity("quota exceeded".into()));
        }
        self.attempted_images
            .lock()
            .expect("backend lock")
            .push(spec.image.clone());
        if self
            .missing_components
            .lock()
            .expect("backend lock")
            .contains(&spec.image)
        {
            return Err(LaunchError::MissingComponent {
                task: spec.target.workload.to_string(),
                component: spec.image.clone(),
                timeout: Duration::ZERO,
                detail: format!(
                    "no molecule runner holds the agent component {}",
                    spec.image
                ),
            });
        }
        if self
            .fail_starts
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok()
        {
            self.failed_starts.fetch_add(1, Ordering::SeqCst);
            return Err(LaunchError::Handle("scripted relaunch failure".to_owned()));
        }
        if self
            .hold_starts
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok()
        {
            self.start_entered.notify_one();
            self.start_release.notified().await;
        }
        let seen = Arc::clone(&self.seen);
        let instance = spawn_agent(seen).await;
        let task = spec.target.workload.to_string();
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
        if self
            .hold_registered_starts
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok()
        {
            self.start_registered.notify_one();
            self.registered_release.notified().await;
        }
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
        if self
            .fail_locates
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok()
        {
            return Err(LaunchError::Handle("scripted locate failure".to_owned()));
        }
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
        if self
            .fail_finishes
            .fetch_update(Ordering::SeqCst, Ordering::SeqCst, |left| {
                left.checked_sub(1)
            })
            .is_ok()
        {
            return Err(LaunchError::Handle("scripted finish failure".to_owned()));
        }
        let task = task_of(handle)?;
        if let Some(instance) = self.agents.lock().expect("backend lock").remove(&task) {
            instance.stop.cancel();
            instance.server.abort();
        }
        Ok(())
    }

    async fn exec_in_sidecar(
        &self,
        handle: &Handle,
        args: &[String],
        _timeout: Duration,
    ) -> Result<std::process::Output, LaunchError> {
        if args.first().map(String::as_str) == Some("snapshot") {
            let task = task_of(handle)?;
            if !self
                .agents
                .lock()
                .expect("backend lock")
                .contains_key(&task)
            {
                return Err(LaunchError::Handle("snapshot pod is gone".to_owned()));
            }
            // Match FakeBackend's snapshot response. Revision-cycle tests
            // restore the planted journal, not an uploaded workspace archive.
            return Ok(std::process::Output {
                status: std::process::ExitStatus::default(),
                stdout: br#"{"bytes":0,"sha256":"e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"}"#.to_vec(),
                stderr: Vec::new(),
            });
        }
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
    cleanup: support::CleanupFixture,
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
        Self::new_with_harness(durability, None).await
    }

    /// Seeds the org and the durable agent with an explicit harness kind.
    async fn new_with_harness(
        durability: Option<DurabilitySpec>,
        harness: Option<HarnessKind>,
    ) -> Self {
        let _ = tracing_subscriber::fmt()
            .with_env_filter("warn,daimyo_engine::session=debug")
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
            external_agents: Default::default(),
            token_exchange: Vec::new(),
            litellm: None,
            lease_groups: Default::default(),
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
            kubernetes: None,
        })
        .unwrap();
        let mut tx = store.engine_tx().await.expect("tx");
        daimyo_store::orgs::upsert(&mut tx, ORG, &spec, 1)
            .await
            .expect("org");
        seed_agent(&mut tx, &org, &project, durability, harness).await;
        tx.commit().await.expect("seed");
        let seen: Arc<Mutex<Vec<TaskMessage>>> = Arc::new(Mutex::new(Vec::new()));
        let cleanup = support::CleanupFixture::new(
            support::cleanup_enabled(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        )
        .await;
        Self {
            cleanup,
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
        self.deps_with_molecule_component(lease_ttl, None)
    }

    fn deps_with_molecule_component(
        &self,
        lease_ttl: Duration,
        molecule_agent_component: Option<&str>,
    ) -> Arc<daimyo_engine::EngineDeps> {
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
                model_gateway: None,
                api_upstream: Url::parse("http://daimyo.test").expect("url"),
                git_upstream: Url::parse("http://git.test").expect("url"),
                git_admin_token_secret: None,
                git_identity_email_domain: None,
                tool_approval_timeout_secs: 0,
                call_deadline_default: daimyo_engine::EngineConfig::default().deadline_default,
                agent_call_limits: Default::default(),
                deskplane_release_url: self.cleanup.release_url(),
                storage: Some(S3Upstream {
                    endpoint: storage.endpoint.parse().expect("endpoint"),
                    access_key_id: storage.access_key_id,
                    secret_access_key: storage.secret_access_key,
                    region: storage.region,
                }),
            },
            Arc::new(StaticSecrets::new()),
        ));
        self.cleanup
            .start_worker(broker.clone(), self.store.share());
        let authorizer = Arc::new(Authorizer::new(&[]).expect("baseline policies load"));
        let cfg = EngineConfig {
            replica_id: format!("test-{}", ulid::Ulid::generate()),
            lease_ttl,
            lease_renew: lease_ttl / 4,
            cancel_grace: Duration::from_millis(500),
            poll_interval: Duration::from_millis(20),
            adoption_interval: Duration::from_millis(20),
            molecule_agent_component: molecule_agent_component.map(str::to_owned),
            ..EngineConfig::default()
        };
        let search =
            daimyo_engine::postgres_search_backend(self.store.share(), broker.clone(), &cfg);
        Arc::new(daimyo_engine::EngineDeps {
            store: self.store.share(),
            live: None,
            backend: self.backend.clone(),
            broker,
            archive: Some(Arc::new(daimyo_archive::TaskArchive::new(
                daimyo_archive::ObjectStores::new(&daimyo_archive::StorageConfig::from_env()),
            ))),
            metrics: daimyo_engine::Metrics::new(),
            a2a_http: reqwest::Client::new(),
            authz: Arc::new(BaselineAuthz(authorizer)),
            cfg,
            sandbox: None,
            workflow: None,
            search,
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
            memory: Vec::new(),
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
            background: false,
            parent_tool_call_id: None,
            model: None,
            reasoning_effort: None,
            ..Default::default()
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
            if tokio::time::Instant::now() >= deadline {
                self.report_stuck(&row).await;
                panic!("task {task} never terminated: stuck in {:?}", row.state);
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    /// Prints what the engine left behind for a turn that never ended. The
    /// engine's own steps are in the captured log above it.
    async fn report_stuck(&self, turn: &TaskRow) {
        eprintln!(
            "turn {}: state={:?} a2a_task_id={:?} resumes_used={} backend_handle={:?}",
            turn.id, turn.state, turn.a2a_task_id, turn.resumes_used, turn.backend_handle
        );
        if let Some(session) = &turn.session_id {
            let mut tx = self.store.engine_tx().await.expect("tx");
            let row: Value = sqlx::query_scalar(
                "SELECT jsonb_build_object('state', state, 'pod_handle', pod_handle, \
                 'pod_revision', pod_revision, 'grants_revision', grants_revision, \
                 'lease_owner', lease_owner, 'lease_expires_at', lease_expires_at, \
                 'now', now()) FROM sessions WHERE id = $1",
            )
            .bind(session)
            .fetch_one(&mut *tx)
            .await
            .expect("session row");
            eprintln!("session {session}: {row}");
        }
        for event in self.events(&turn.id.parse().expect("task id")).await {
            eprintln!(
                "event {}: {} {}",
                event.sequence, event.event.r#type, event.event.data
            );
        }
        eprintln!("deliveries: {}", self.seen().len());
        let specs = self.backend.specs.lock().expect("backend lock").clone();
        for (instance, specs) in specs {
            eprintln!("launched pod specs of {instance}: {specs:#?}");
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
    harness: Option<HarnessKind>,
) {
    let config_contents = if harness == Some(HarnessKind::Molecule) {
        json!({
            "harness": {
                "kind": "molecule",
                "model": "marrow-author",
                "operations": [{"name": "say"}]
            }
        })
    } else {
        json!({"prompt": "be useful"})
    };
    let compiled = CompiledRevision {
        requirements: Vec::new(),
        session_machine: None,
        trust: Default::default(),
        image: "registry.gitlab.home.shdr.ch/seven30/marrow@sha256:4f".to_owned(),
        harness,
        harness_image_custom: false,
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
            requests: None,
        },
        grants: vec![GrantSpec {
            name: "models".to_owned(),
            model: Some(ModelGrant {
                models: vec!["marrow-author".to_owned()],
                budget_usd: Some(5.0),
                gateway: false,
            }),
            git: None,
            http: None,
            mcp: None,
            s3: None,
            tunnel: None,
            kubernetes: None,
        }],
        sandboxes: Vec::new(),
        calls: vec!["grader.grade".to_owned()],
        durability,
        tool_policies: None,
        config: Some(ConfigRef {
            bundle: "marrow".to_owned(),
            version: 7,
        }),
        config_contents,
        content_hash: format!("hash-{AGENT}"),
        memory: Vec::new(),
        mounts: Vec::new(),
        git_author: None,
    };
    daimyo_store::agents::upsert(
        conn,
        org.as_str(),
        project.as_str(),
        AGENT,
        &serde_json::to_value(daimyo_types::crd::AgentSpec {
            requirements: Vec::new(),
            trust: Default::default(),
            project: project.clone(),
            description: None,
            contract: compiled.contract.clone(),
            image: Some(compiled.image.clone()),
            harness: None,
            resources: compiled.resources.clone(),
            operations: Vec::new(),
            config: compiled.config.clone(),
            grants: Vec::new(),
            sandboxes: Vec::new(),
            calls: Vec::new(),
            durability: compiled.durability,
            triggers: Vec::new(),
            schedules: Vec::new(),
            endpoints: Default::default(),
            sessions: Some(SessionsSpec {
                enabled: true,
                idle_ttl: Some(daimyo_types::crd::Duration::parse("600s").unwrap()),
                max_lifetime: Some(daimyo_types::crd::Duration::parse("86400s").unwrap()),
                background_jobs: false,
                budget_usd: None,
                machine: None,
            }),
            memory: Vec::new(),
            mounts: Vec::new(),
            git: None,
        })
        .expect("session-enabled agent spec"),
        1,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .expect("agent");
    daimyo_store::revisions::insert(
        conn,
        org.as_str(),
        AGENT,
        "r-1",
        "hash-marrow",
        &serde_json::to_value(&compiled).expect("compiled revision serializes"),
    )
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
    let mut indexed = Manifest::default();
    for (index, lines) in segments.iter().enumerate() {
        let first = lines[0]["sequence"].as_u64().expect("a sequence");
        let last = lines[lines.len() - 1]["sequence"]
            .as_u64()
            .expect("a sequence");
        let mut key = segment_key(&prefix, first);
        if held.is_empty() {
            key.push_str(".zst");
            let body = lines
                .iter()
                .map(|line| format!("{line}\n"))
                .collect::<String>();
            let packed = zstd::encode_all(body.as_bytes(), 3).unwrap();
            daimyo_archive::journal::write_object(&stores, BUCKET, &key, packed.into())
                .await
                .unwrap();
            indexed.index_calls(
                &key,
                &serde_json::from_value::<Vec<_>>(json!(lines)).unwrap(),
            );
        } else if !held.contains(&index) {
            store_segment(&prefix, lines).await;
        }
        planted.push(daimyo_archive::journal::Segment {
            key,
            first_sequence: first,
            last_sequence: last,
            turn: None,
        });
    }
    let manifest = Manifest {
        version: 1,
        last_sequence: planted.last().map_or(0, |segment| segment.last_sequence),
        open_calls: indexed.open_calls,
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
    deleted_task_resumes_and_completes(false).await;
}

#[tokio::test]
async fn a_resume_cleanup_failure_does_not_spend_another_resume() {
    deleted_task_resumes_and_completes(true).await;
}

async fn deleted_task_resumes_and_completes(fail_cleanup: bool) {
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
    if fail_cleanup {
        rig.backend.fail_finishes.store(1, Ordering::SeqCst);
    }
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

/// A task that ends while its replacement pod comes up gets no newer claim, so
/// the supervisor that started the pod removes it.
#[tokio::test]
async fn a_task_that_ends_while_it_resumes_leaves_no_pod() {
    let rig = Rig::new(resume_durable(Some(3))).await;
    let deps = rig.deps(Duration::from_secs(30));
    let created = Admission::new(deps.clone())
        .create_task(
            &rig.principal(),
            &rig.request(json!({"opportunity": "0550"})),
        )
        .await
        .expect("admitted");
    plant_journal(&rig.row(&created.id).await).await;
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let engine = tokio::spawn(async move { Engine::new(deps).run(token).await });
    rig.wait_for_state(&created.id, TaskState::Running).await;
    rig.backend
        .hold_registered_starts
        .store(1, Ordering::SeqCst);
    rig.backend.kill(created.id.as_str());
    let patience = Duration::from_secs(30);
    tokio::time::timeout(patience, rig.backend.start_registered.notified())
        .await
        .expect("the replacement pod is up");
    // Settling an ended task clears the lost pod's handle, so only the
    // supervisor that started the replacement still knows about it.
    let mut tx = rig.store.engine_tx().await.expect("tx");
    sqlx::query(
        "UPDATE tasks SET state = 'canceled', failure_reason = 'canceled', ended_at = now(), \
         backend_handle = NULL, lease_owner = NULL, lease_expires_at = NULL WHERE id = $1",
    )
    .bind(created.id.as_str())
    .execute(&mut *tx)
    .await
    .expect("ended");
    tx.commit().await.expect("commit");
    let up = || {
        let agents = rig.backend.agents.lock().expect("backend lock");
        agents.contains_key(created.id.as_str())
    };
    assert!(up(), "the replacement pod runs when the task ends");
    rig.backend.registered_release.notify_one();
    tokio::time::timeout(patience, async {
        while up() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("the replacement pod is removed");
    shutdown.cancel();
    engine.await.expect("engine stops");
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
    rig.wait_delivery(&created.id, 1).await;
    // The first pod dies; the task resumes within its budget of one.
    rig.backend.kill(created.id.as_str());
    // A registered launch has not necessarily received the task yet.
    rig.wait_delivery(&created.id, 2).await;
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

impl Rig {
    fn session_request(&self, message: Option<Value>) -> CreateSession {
        CreateSession {
            memory: Vec::new(),
            org: self.org.clone(),
            project: self.project.clone(),
            agent: AgentName::new(AGENT).unwrap(),
            operation: OperationName::new("say").unwrap(),
            endpoint: None,
            idle_ttl: None,
            max_lifetime: None,
            message,
            idempotency_key: ulid::Ulid::generate().to_string(),
            trigger: TriggerKind::Api,
            outcome: None,
            key: None,
            on_closed: daimyo_types::session::SessionClosedPolicy::Recreate,
            ..Default::default()
        }
    }

    async fn session_row(&self, id: &SessionId) -> daimyo_store::sessions::SessionRow {
        let mut tx = self.store.engine_tx().await.expect("tx");
        let row = daimyo_store::sessions::get(&mut tx, id)
            .await
            .expect("session")
            .expect("session row");
        tx.commit().await.expect("commit");
        row
    }

    async fn wait_session(&self, id: &SessionId, state: SessionState) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            let row = self.session_row(id).await;
            if row.state == state {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "session stuck in {:?}",
                row.state
            );
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    // The mock sees a POST before the engine records the first stream event.
    // A pod lost in that gap gets a fresh delivery instead of a resume.
    async fn wait_for_accepted_turn(&self, id: &TaskId) {
        let row = self.wait_for_state(id, TaskState::Running).await;
        assert!(row.a2a_task_id.is_some(), "the turn has an agent task ID");
        self.wait_delivery(id, 1).await;
    }

    async fn wait_delivery(&self, id: &TaskId, count: usize) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
        loop {
            if self
                .seen()
                .iter()
                .filter(|message| &message.task.id == id)
                .count()
                >= count
            {
                return;
            }
            assert!(tokio::time::Instant::now() < deadline, "turn not delivered");
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    }

    async fn send_turn(&self, service: &Sessions, id: &SessionId, input: Value) -> TaskId {
        service
            .send(
                &self.principal(),
                id,
                &SendMessage {
                    input,
                    interrupt: false,
                    steer: None,
                    idempotency_key: ulid::Ulid::generate().to_string(),
                    trigger: TriggerKind::Api,
                    files: Vec::new(),
                    outcome: None,
                    ..Default::default()
                },
            )
            .await
            .expect("queued turn")
            .task
            .id
    }
}

fn start_session_engine(
    deps: Arc<daimyo_engine::EngineDeps>,
) -> (JoinHandle<()>, CancellationToken) {
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    (
        tokio::spawn(async move { SessionEngine::new(deps).run(token).await }),
        shutdown,
    )
}

/// Prior-turn open calls must not become replay guards for the interrupted turn.
async fn plant_session_journal(id: &SessionId, current_turn: u32) -> String {
    let prefix = daimyo_archive::journal::session_prefix(PROJECT, AGENT, id.as_str());
    let stores = daimyo_archive::ObjectStores::new(&daimyo_archive::StorageConfig::from_env());
    let segments = [
        (
            1,
            vec![
                json!({"sequence": 1, "event": {"type": "tool_call", "id": "earlier", "name": "shell", "args": {}, "server": "tools"}}),
            ],
        ),
        (
            current_turn,
            vec![
                json!({"sequence": 2, "event": {"type": "tool_call", "id": "current-a", "name": "shell", "args": {"command": "true"}, "server": "tools"}}),
                json!({"sequence": 3, "event": {"type": "tool_call", "id": "closed", "name": "deploy", "args": {}, "server": "tools"}}),
            ],
        ),
        (
            current_turn,
            vec![
                json!({"sequence": 4, "event": {"type": "tool_result", "id": "closed", "ok": true, "summary": "done"}}),
                json!({"sequence": 5, "event": {"type": "tool_call", "id": "current-b", "name": "deploy", "args": {"target": "prod"}, "server": "tools"}}),
            ],
        ),
    ];
    let mut planted = Vec::new();
    for (turn, mut lines) in segments {
        for line in &mut lines {
            line["turn"] = json!(turn);
        }
        let first = lines[0]["sequence"].as_u64().unwrap();
        let last = lines.last().unwrap()["sequence"].as_u64().unwrap();
        let key = format!("{prefix}events-{first:012}.jsonl");
        let body = lines
            .iter()
            .map(|line| format!("{line}\n"))
            .collect::<String>();
        daimyo_archive::journal::write_object(&stores, BUCKET, &key, bytes::Bytes::from(body))
            .await
            .expect("session segment");
        planted.push(daimyo_archive::journal::Segment {
            key,
            first_sequence: first,
            last_sequence: last,
            turn: Some(turn),
        });
    }
    let manifest = Manifest {
        version: 1,
        last_sequence: 5,
        open_calls: None,
        segments: planted,
        chains: vec![daimyo_archive::journal::Chain {
            generation: 1,
            base: daimyo_archive::journal::StateObject {
                key: format!("{prefix}state/base-1.tar.zst"),
                bytes: 1,
                sha256: "00".to_owned(),
                turn: Some(1),
                deleted: Vec::new(),
            },
            increments: vec![daimyo_archive::journal::StateObject {
                key: format!("{prefix}state/increment-2.tar.zst"),
                bytes: 1,
                sha256: "01".to_owned(),
                turn: Some(current_turn),
                deleted: Vec::new(),
            }],
        }],
        updated: Utc::now().to_rfc3339(),
    };
    daimyo_archive::journal::write_object(
        &stores,
        BUCKET,
        &format!("{prefix}{MANIFEST_KEY}"),
        bytes::Bytes::from(serde_json::to_vec(&manifest).unwrap()),
    )
    .await
    .expect("session manifest");
    prefix
}

async fn session_resume_completes(fail_relaunch_once: bool) {
    let rig = Rig::new(resume_durable(Some(3))).await;
    let deps = rig.deps(Duration::from_secs(30));
    let service = Sessions::new(deps.clone());
    let created = service
        .create(&rig.principal(), &rig.session_request(None))
        .await
        .expect("session");
    let first = rig
        .send_turn(&service, &created.id, json!({"mode": "echo", "turn": 1}))
        .await;
    let (engine, shutdown) = start_session_engine(deps);
    assert_eq!(rig.terminal(&first).await.state, TaskState::Succeeded);
    let interrupted = rig
        .send_turn(&service, &created.id, json!({"turn": 2}))
        .await;
    rig.wait_for_accepted_turn(&interrupted).await;
    let prefix = plant_session_journal(&created.id, 2).await;
    let next = rig
        .send_turn(&service, &created.id, json!({"mode": "echo", "turn": 3}))
        .await;
    assert_eq!(
        rig.row(&next).await.state,
        TaskState::Pending,
        "next turn cannot run concurrently"
    );
    if fail_relaunch_once {
        rig.backend.fail_starts.store(1, Ordering::SeqCst);
    }
    rig.backend.kill(created.id.as_str());
    let finished = rig.terminal(&interrupted).await;
    assert_eq!(finished.state, TaskState::Succeeded);
    assert_eq!(finished.resumes_used, 1);
    assert_eq!(
        finished.result.as_ref().unwrap()["echo"],
        json!({"turn": 2})
    );
    assert_eq!(rig.terminal(&next).await.state, TaskState::Succeeded);
    rig.wait_session(&created.id, SessionState::Hot).await;
    shutdown.cancel();
    engine.await.expect("session engine stops");

    let seen = rig.seen();
    assert_eq!(
        seen.len(),
        4,
        "first, interrupted, resumed and next deliveries only"
    );
    let turns: Vec<_> = seen
        .iter()
        .map(|message| message.task.session.as_ref().unwrap().turn)
        .collect();
    assert_eq!(turns, [1, 2, 2, 3]);
    assert!(
        seen[2].task.session.as_ref().unwrap().resumed,
        "the interrupted same turn carries the resumed session context"
    );
    assert!(
        !seen[3].task.session.as_ref().unwrap().resumed,
        "the queued next turn starts normally on the now-hot pod"
    );
    assert_eq!(seen[1].task.id, interrupted);
    assert_eq!(
        seen[2].task.id, interrupted,
        "resume does not create a new task"
    );
    assert_eq!(seen[3].task.id, next);
    assert!(seen[0].task.resume.is_none());
    assert!(seen[1].task.resume.is_none());
    assert!(
        seen[3].task.resume.is_none(),
        "resume context is not leaked into the next turn"
    );
    let resume = seen[2].task.resume.as_ref().expect("resume context");
    assert_eq!(resume.last_event, 5);
    assert_eq!(resume.journal, prefix);
    assert_eq!(
        resume
            .interrupted
            .iter()
            .map(|call| call.id.as_str())
            .collect::<Vec<_>>(),
        ["current-a", "current-b"]
    );
    assert_eq!(resume.interrupted[0].args, json!({"command": "true"}));
    assert_eq!(resume.interrupted[1].args, json!({"target": "prod"}));
    assert!(
        resume
            .interrupted
            .iter()
            .all(|call| call.server.as_deref() == Some("tools"))
    );
    let events = rig.events(&interrupted).await;
    let resumed: Vec<_> = events
        .iter()
        .filter(|event| event.event.r#type == TASK_RESUMED_V1)
        .collect();
    assert_eq!(resumed.len(), 1);
    assert_eq!(resumed[0].event.data["attempt"], json!(1));
    let specs = rig.backend.specs(created.id.as_str());
    assert_eq!(specs.len(), 2, "next turn reuses the hot resumed pod");
    let restore = specs[1].journal_restore.as_ref().expect("restore chain");
    assert_eq!(restore.objects.len(), 2);
    assert!(
        restore
            .manifest
            .path()
            .ends_with(&format!("{prefix}{MANIFEST_KEY}")),
        "restore manifest belongs to this session journal"
    );
    assert!(
        restore.objects[0]
            .path()
            .ends_with(&format!("{prefix}state/base-1.tar.zst")),
        "the restore chain starts with the session base"
    );
    assert!(
        restore.objects[1]
            .path()
            .ends_with(&format!("{prefix}state/increment-2.tar.zst")),
        "the restore chain applies the increment after the base"
    );
    assert!(specs[1].workspace_readonly_in_sidecar);
    let sink = specs[1].grants.journal.as_ref().expect("journal sink");
    assert_eq!(sink.prefix, prefix);
    assert_eq!(sink.start_sequence, 6);
    assert_eq!(sink.resume_guard, resume.interrupted);
    assert_eq!(
        rig.backend.failed_starts.load(Ordering::SeqCst),
        u64::from(fail_relaunch_once)
    );
}

#[tokio::test]
async fn a_session_pod_deleted_mid_turn_resumes_same_task_and_serializes_next_turn() {
    session_resume_completes(false).await;
}

#[tokio::test]
async fn a_session_relaunch_failure_retries_the_persisted_resume_intent_once() {
    session_resume_completes(true).await;
}

#[tokio::test]
async fn an_upgraded_session_resumes_on_its_pod_revision_then_cycles_the_queued_turn() {
    upgraded_session_resume_revision(false, false).await;
}

#[tokio::test]
async fn an_upgraded_session_adopted_after_pod_loss_keeps_its_resume_revision() {
    upgraded_session_resume_revision(true, false).await;
}

#[tokio::test]
async fn an_upgraded_session_relaunch_retry_keeps_its_resume_revision() {
    upgraded_session_resume_revision(false, true).await;
}

async fn upgraded_session_resume_revision(restart: bool, fail_relaunch_once: bool) {
    let rig = Rig::new(resume_durable(Some(3))).await;
    let mut tx = rig.store.engine_tx().await.expect("tx");
    seed_grader(&mut tx, &rig.org, &rig.project).await;
    tx.commit().await.expect("grader seeded");
    let deps = rig.deps(Duration::from_secs(2));
    let service = Sessions::new(deps.clone());
    let created = service
        .create(&rig.principal(), &rig.session_request(None))
        .await
        .expect("session");
    let interrupted = rig
        .send_turn(&service, &created.id, json!({"turn": 1}))
        .await;
    let (engine, shutdown) = start_session_engine(deps.clone());
    rig.wait_for_accepted_turn(&interrupted).await;
    plant_session_journal(&created.id, 1).await;
    let (engine, shutdown) = if restart {
        shutdown.cancel();
        engine.await.expect("session engine stops");
        (None, None)
    } else {
        (Some(engine), Some(shutdown))
    };
    let mut tx = rig.store.engine_tx().await.expect("tx");
    sqlx::query("INSERT INTO revisions (org_id, agent, id, content_hash, compiled, ready) SELECT org_id, agent, 'r-2', 'new-hash', jsonb_set(jsonb_set(compiled, '{image}', '\"registry.example/marrow@sha256:new\"'), '{calls}', '[]'), ready FROM revisions WHERE org_id = $1 AND agent = $2 AND id = 'r-1'")
        .bind(ORG).bind(AGENT).execute(&mut *tx).await.expect("new revision");
    daimyo_store::endpoints::upsert(&mut tx, ORG, AGENT, "stable", "r-2", None, None)
        .await
        .expect("endpoint upgraded");
    tx.commit().await.expect("revision seeded");
    service
        .upgrade(&rig.principal(), &created.id)
        .await
        .expect("upgraded");
    let next = rig
        .send_turn(&service, &created.id, json!({"mode": "echo", "turn": 2}))
        .await;
    assert_eq!(rig.row(&next).await.state, TaskState::Pending);
    if fail_relaunch_once {
        rig.backend.fail_starts.store(1, Ordering::SeqCst);
    }
    rig.backend.kill(created.id.as_str());
    let (engine, shutdown) = match (engine, shutdown) {
        (Some(engine), Some(shutdown)) => (engine, shutdown),
        _ => start_session_engine(deps),
    };
    assert_eq!(rig.terminal(&interrupted).await.state, TaskState::Succeeded);
    assert_eq!(rig.terminal(&next).await.state, TaskState::Succeeded);
    shutdown.cancel();
    engine.await.expect("session engine stops");

    let seen = rig.seen();
    assert_eq!(seen.len(), 3, "original, resumed, queued deliveries only");
    assert_eq!(seen[0].task.revision.as_str(), "r-1");
    assert_eq!(seen[1].task.id, interrupted);
    assert!(seen[1].task.resume.is_some());
    assert_eq!(
        seen[1].task.revision.as_str(),
        "r-1",
        "resume context names its compiled revision"
    );
    assert_eq!(seen[2].task.id, next);
    assert_eq!(seen[2].task.revision.as_str(), "r-2");
    assert!(seen[2].task.resume.is_none());
    let specs = rig.backend.specs(created.id.as_str());
    assert_eq!(
        specs.len(),
        3,
        "resume old bundle, then cycle for fresh work"
    );
    assert_eq!(specs[1].image, specs[0].image);
    assert_eq!(specs[2].image, "registry.example/marrow@sha256:new");
    assert!(
        !specs[0].grants.calls.is_empty(),
        "old revision resolves grader.grade"
    );
    assert_eq!(
        specs[1].grants.calls, specs[0].grants.calls,
        "MintContext resolves the resumed revision's calls"
    );
    assert!(
        specs[2].grants.calls.is_empty(),
        "fresh turn uses new revision's grants"
    );
}

#[tokio::test]
async fn a_legacy_session_with_unknown_pod_revision_can_resume_a_durable_turn() {
    let rig = Rig::new(resume_durable(Some(3))).await;
    let deps = rig.deps(Duration::from_secs(2));
    let service = Sessions::new(deps.clone());
    let created = service
        .create(&rig.principal(), &rig.session_request(None))
        .await
        .expect("session");
    let turn = rig
        .send_turn(&service, &created.id, json!({"turn": 1}))
        .await;
    let (engine, shutdown) = start_session_engine(deps.clone());
    rig.wait_for_accepted_turn(&turn).await;
    shutdown.cancel();
    engine.await.expect("session engine stops");
    let mut tx = rig.store.engine_tx().await.expect("tx");
    sqlx::query("UPDATE sessions SET pod_revision = NULL WHERE id = $1")
        .bind(created.id.as_str())
        .execute(&mut *tx)
        .await
        .expect("legacy pod");
    tx.commit().await.expect("legacy revision cleared");
    rig.backend.kill(created.id.as_str());
    let (engine, shutdown) = start_session_engine(deps);
    assert_eq!(rig.terminal(&turn).await.state, TaskState::Succeeded);
    shutdown.cancel();
    engine.await.expect("session engine stops");
    let seen = rig.seen();
    assert_eq!(seen.len(), 2, "only the original turn and its resume");
    assert_eq!(seen[1].task.id, turn);
    assert!(seen[1].task.resume.is_some());
    assert_eq!(seen[1].task.revision.as_str(), "r-1");
    let mut tx = rig.store.engine_tx().await.expect("tx");
    let revision: Option<String> =
        sqlx::query_scalar("SELECT pod_revision FROM sessions WHERE id = $1")
            .bind(created.id.as_str())
            .fetch_one(&mut *tx)
            .await
            .expect("replacement revision");
    assert_eq!(
        revision.as_deref(),
        Some("r-1"),
        "replacement records a valid revision, not the cycle sentinel"
    );
}

/// A delivered turn whose pod goes while the adopting replica is reattaching
/// to its agent task is not left `running` with no pod: the vanished pod
/// stages the durable resume, and the supervisor relaunches for it instead of
/// taking the session cold (§8.7, §11a.2). Before the fix the staged resume
/// was stranded: the session went cold under it and the turn stayed `running`
/// until its deadline, with no pod to redeliver it to.
#[tokio::test]
async fn a_running_turn_whose_pod_vanishes_on_reattach_resumes_instead_of_stranding() {
    let rig = Rig::new(resume_durable(Some(3))).await;
    let deps = rig.deps(Duration::from_secs(30));
    let service = Sessions::new(deps.clone());
    let created = service
        .create(&rig.principal(), &rig.session_request(None))
        .await
        .expect("session");
    let turn = rig
        .send_turn(&service, &created.id, json!({"turn": 1}))
        .await;
    let (engine, shutdown) = start_session_engine(deps.clone());
    rig.wait_for_accepted_turn(&turn).await;
    // The replica stops mid-turn; the pod outlives it, so the next holder
    // adopts the running turn and reattaches to its stream (§8.5).
    shutdown.cancel();
    engine.await.expect("session engine stops");
    // The pod dies as a deleted pod does: its stream is gone, and `locate`
    // answers once more — the adoption's own check — before reporting it
    // gone. The reattach then fails against the closed port, and the confirm
    // that follows finds no pod: the vanished-pod path, not a supervision
    // error.
    rig.backend.kill_terminating(created.id.as_str(), 1);

    let (engine, shutdown) = start_session_engine(deps);
    let finished = rig.terminal(&turn).await;
    let row = rig.session_row(&created.id).await;
    shutdown.cancel();
    engine.await.expect("session engine stops");

    assert_eq!(
        finished.state,
        TaskState::Succeeded,
        "a running turn must not outlive its pod: {finished:?}"
    );
    assert_eq!(finished.resumes_used, 1, "the resume spent one attempt");
    assert_eq!(
        row.state,
        SessionState::Hot,
        "a staged resume keeps the session hot for its replacement pod"
    );
    assert!(
        row.pod_handle.is_some(),
        "the replacement pod is the session's: {row:?}"
    );
    let seen = rig.seen();
    assert_eq!(seen.len(), 2, "the original delivery and its resume only");
    assert_eq!(seen[1].task.id, turn, "the same turn is redelivered");
    assert!(
        seen[1].task.resume.is_some(),
        "the redelivery carries the resume context"
    );
    assert_eq!(
        rig.backend.specs(created.id.as_str()).len(),
        2,
        "one replacement pod"
    );
}

#[tokio::test]
async fn a_session_resume_budget_exhausted_ends_lost_and_cold_without_a_third_pod() {
    let rig = Rig::new(resume_durable(Some(1))).await;
    let deps = rig.deps(Duration::from_secs(30));
    let service = Sessions::new(deps.clone());
    let created = service
        .create(&rig.principal(), &rig.session_request(None))
        .await
        .expect("session");
    let task = rig
        .send_turn(&service, &created.id, json!({"mode": "always-crash"}))
        .await;
    let (engine, shutdown) = start_session_engine(deps);
    rig.wait_for_accepted_turn(&task).await;
    plant_session_journal(&created.id, 1).await;
    rig.backend.kill(created.id.as_str());
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while rig.seen().len() < 2 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "resumed turn was not delivered"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    rig.backend.kill(created.id.as_str());
    let row = rig.terminal(&task).await;
    assert_eq!(row.state, TaskState::Lost);
    assert_eq!(row.resumes_used, 1);
    rig.wait_session(&created.id, SessionState::Cold).await;
    shutdown.cancel();
    engine.await.expect("session engine stops");
    assert_eq!(rig.backend.specs(created.id.as_str()).len(), 2);
    assert_eq!(rig.seen().len(), 2);
    assert_eq!(
        rig.events(&task)
            .await
            .iter()
            .filter(|event| event.event.r#type == TASK_RESUMED_V1)
            .count(),
        1
    );
    assert!(rig.session_row(&created.id).await.pod_handle.is_none());
}

#[tokio::test]
async fn session_on_lost_fail_and_no_durability_leave_the_turn_lost_and_session_cold() {
    for durability in [
        Some(DurabilitySpec {
            on_lost: OnLost::Fail,
            max_resumes: Some(3),
        }),
        None,
    ] {
        let rig = Rig::new(durability).await;
        let deps = rig.deps(Duration::from_secs(30));
        let service = Sessions::new(deps.clone());
        let created = service
            .create(&rig.principal(), &rig.session_request(None))
            .await
            .expect("session");
        let task = rig
            .send_turn(&service, &created.id, json!({"turn": 1}))
            .await;
        let (engine, shutdown) = start_session_engine(deps);
        rig.wait_for_accepted_turn(&task).await;
        rig.backend.kill(created.id.as_str());
        let row = rig.terminal(&task).await;
        assert_eq!(row.state, TaskState::Lost);
        assert_eq!(row.resumes_used, 0);
        rig.wait_session(&created.id, SessionState::Cold).await;
        shutdown.cancel();
        engine.await.expect("session engine stops");
        assert_eq!(rig.backend.specs(created.id.as_str()).len(), 1);
        assert_eq!(rig.seen().len(), 1);
        assert!(
            !rig.events(&task)
                .await
                .iter()
                .any(|event| event.event.r#type == TASK_RESUMED_V1)
        );
        assert!(rig.session_row(&created.id).await.pod_handle.is_none());
    }
}

/// A replica can die after committing the recovery intent but before creating
/// its replacement pod. Adoption must finish that same intent, not spend twice.
#[tokio::test]
async fn a_session_replica_crash_during_relaunch_adopts_the_same_resume_intent() {
    let rig = Rig::new(resume_durable(Some(3))).await;
    let deps = rig.deps(Duration::from_secs(2));
    let service = Sessions::new(deps.clone());
    let created = service
        .create(&rig.principal(), &rig.session_request(None))
        .await
        .expect("session");
    let task = rig
        .send_turn(&service, &created.id, json!({"turn": 1}))
        .await;
    let (engine, shutdown) = start_session_engine(deps);
    rig.wait_for_accepted_turn(&task).await;
    let prefix = plant_session_journal(&created.id, 1).await;
    rig.backend.hold_starts.store(1, Ordering::SeqCst);
    rig.backend.kill(created.id.as_str());
    tokio::time::timeout(
        Duration::from_secs(30),
        rig.backend.start_entered.notified(),
    )
    .await
    .expect("replacement start reached the barrier");
    let intent = rig.row(&task).await;
    assert_eq!(intent.state, TaskState::Running);
    assert_eq!(intent.resumes_used, 1);
    assert!(
        intent.a2a_task_id.is_none(),
        "old A2A task id is cleared before relaunch"
    );
    assert!(rig.session_row(&created.id).await.pod_handle.is_none());
    assert_eq!(
        rig.backend.specs(created.id.as_str()).len(),
        1,
        "no replacement pod started yet"
    );
    assert_eq!(
        rig.events(&task)
            .await
            .iter()
            .filter(|event| event.event.r#type == TASK_RESUMED_V1)
            .count(),
        1
    );

    // Dropping the replica's JoinSet aborts the blocked supervisor as a crash
    // would. The replacement replica has a distinct id and adopts its lease.
    engine.abort();
    assert!(
        engine
            .await
            .expect_err("replica was aborted")
            .is_cancelled()
    );
    shutdown.cancel();
    rig.backend.start_release.notify_one();
    let (replacement, replacement_shutdown) =
        start_session_engine(rig.deps(Duration::from_secs(2)));
    let row = rig.terminal(&task).await;
    assert_eq!(row.state, TaskState::Succeeded);
    assert_eq!(row.resumes_used, 1);
    rig.wait_session(&created.id, SessionState::Hot).await;
    replacement_shutdown.cancel();
    replacement.await.expect("replacement engine stops");
    let seen = rig.seen();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0].task.id, task);
    assert_eq!(seen[1].task.id, task);
    let resume = seen[1]
        .task
        .resume
        .as_ref()
        .expect("adopted resume context");
    assert_eq!(resume.journal, prefix);
    assert_eq!(resume.last_event, 5);
    assert_eq!(
        rig.backend.specs(created.id.as_str()).len(),
        2,
        "only one replacement pod launched"
    );
    let resumed = rig
        .events(&task)
        .await
        .into_iter()
        .filter(|event| event.event.r#type == TASK_RESUMED_V1)
        .collect::<Vec<_>>();
    assert_eq!(resumed.len(), 1);
    assert_eq!(resumed[0].event.data["attempt"], json!(1));
}

/// A newly opened turn can lose its pod before the sidecar's first journal
/// flush; recovery still continues the turn with an empty recovery point.
#[tokio::test]
async fn a_session_pod_lost_before_its_first_journal_flush_resumes_the_same_task() {
    let rig = Rig::new(resume_durable(Some(3))).await;
    let deps = rig.deps(Duration::from_secs(30));
    let service = Sessions::new(deps.clone());
    let created = service
        .create(&rig.principal(), &rig.session_request(None))
        .await
        .expect("session");
    let task = rig
        .send_turn(&service, &created.id, json!({"turn": 1}))
        .await;
    let (engine, shutdown) = start_session_engine(deps);
    rig.wait_for_accepted_turn(&task).await;
    // Deliberately do not plant a manifest or saved workspace.
    rig.backend.kill(created.id.as_str());
    let row = rig.terminal(&task).await;
    assert_eq!(row.state, TaskState::Succeeded);
    assert_eq!(row.resumes_used, 1);
    rig.wait_session(&created.id, SessionState::Hot).await;
    shutdown.cancel();
    engine.await.expect("session engine stops");
    let seen = rig.seen();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[0].task.id, task);
    assert_eq!(seen[1].task.id, task);
    assert!(seen[0].task.resume.is_none());
    let resume = seen[1]
        .task
        .resume
        .as_ref()
        .expect("empty recovery context");
    assert_eq!(resume.last_event, 0);
    assert!(resume.interrupted.is_empty());
    let prefix = daimyo_archive::journal::session_prefix(PROJECT, AGENT, created.id.as_str());
    assert_eq!(resume.journal, prefix);
    let specs = rig.backend.specs(created.id.as_str());
    assert_eq!(specs.len(), 2);
    assert!(specs[1].journal_restore.is_none());
    assert!(specs[1].restore.is_none());
    let sink = specs[1].grants.journal.as_ref().expect("new journal sink");
    assert_eq!(sink.prefix, prefix);
    assert_eq!(sink.start_sequence, 1);
    assert!(sink.resume_guard.is_empty());
    let resumed = rig
        .events(&task)
        .await
        .into_iter()
        .filter(|event| event.event.r#type == TASK_RESUMED_V1)
        .collect::<Vec<_>>();
    assert_eq!(resumed.len(), 1);
    assert_eq!(resumed[0].event.data["attempt"], json!(1));
}

/// Closing a session while its replacement pod starts must not resurrect the
/// canceled turn or retain the newly launched pod.
#[tokio::test]
async fn closing_a_session_during_resume_launch_does_not_redeliver_the_canceled_turn() {
    let rig = Rig::new(resume_durable(Some(3))).await;
    let deps = rig.deps(Duration::from_secs(30));
    let service = Sessions::new(deps.clone());
    let created = service
        .create(&rig.principal(), &rig.session_request(None))
        .await
        .expect("session");
    let task = rig
        .send_turn(&service, &created.id, json!({"turn": 1}))
        .await;
    let (engine, shutdown) = start_session_engine(deps);
    rig.wait_for_accepted_turn(&task).await;
    plant_session_journal(&created.id, 1).await;
    rig.backend.hold_starts.store(1, Ordering::SeqCst);
    rig.backend.kill(created.id.as_str());
    tokio::time::timeout(
        Duration::from_secs(30),
        rig.backend.start_entered.notified(),
    )
    .await
    .expect("replacement start reached the barrier");
    assert_eq!(rig.row(&task).await.resumes_used, 1);
    let closed = service
        .close(&rig.principal(), &created.id)
        .await
        .expect("closed while starting");
    assert_eq!(closed.state, SessionState::Closed);
    assert_eq!(rig.terminal(&task).await.state, TaskState::Canceled);
    rig.backend.start_release.notify_one();
    // Wait for both the actual replacement launch and its disposal, so an
    // assertion cannot pass just because the blocked launch has not run yet.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    loop {
        let launched = rig.backend.specs(created.id.as_str()).len() == 2;
        let gone = !rig
            .backend
            .agents
            .lock()
            .expect("backend lock")
            .contains_key(created.id.as_str());
        if launched && gone {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "closed session retained its replacement pod"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    shutdown.cancel();
    engine.await.expect("session engine stops");
    let row = rig.row(&task).await;
    assert_eq!(row.state, TaskState::Canceled);
    assert_eq!(row.resumes_used, 1);
    let session = rig.session_row(&created.id).await;
    assert_eq!(session.state, SessionState::Closed);
    assert!(session.pod_handle.is_none());
    assert_eq!(rig.seen().len(), 1, "the canceled turn was never resent");
    assert_eq!(rig.backend.specs(created.id.as_str()).len(), 2);
    assert_eq!(
        rig.events(&task)
            .await
            .iter()
            .filter(|event| event.event.r#type == TASK_RESUMED_V1)
            .count(),
        1
    );
}

async fn seed_grader(conn: &mut sqlx::PgConnection, org: &OrgName, project: &ProjectName) {
    let compiled = daimyo_config::CompiledRevision {
        requirements: Vec::new(),
        session_machine: None,
        trust: Default::default(),
        image: "registry.example/grader@sha256:4f".to_owned(),
        harness: None,
        harness_image_custom: false,
        contract: "v1".to_owned(),
        operations: vec![CompiledOperation {
            name: OperationName::new("grade").unwrap(),
            input_schema: json!({"type": "object"}),
            output_schema: json!({"type": "object", "required": ["passed", "criteria"]}),
            deadline: None,
        }],
        resources: Resources {
            cpu: "1".into(),
            memory: "2Gi".into(),
            workspace: "4Gi".into(),
            requests: None,
        },
        grants: Vec::new(),
        sandboxes: Vec::new(),
        calls: Vec::new(),
        tool_policies: None,
        durability: None,
        config: Some(ConfigRef {
            bundle: "marrow".into(),
            version: 7,
        }),
        config_contents: json!({}),
        content_hash: "hash-grader".into(),
        memory: Vec::new(),
        mounts: Vec::new(),
        git_author: None,
    };
    daimyo_store::agents::upsert(
        conn,
        org.as_str(),
        project.as_str(),
        "grader",
        &json!({}),
        1,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .expect("grader agent");
    daimyo_store::revisions::insert(
        conn,
        org.as_str(),
        "grader",
        "r-1",
        "hash-grader",
        &serde_json::to_value(&compiled).unwrap(),
    )
    .await
    .expect("grader revision");
    daimyo_store::revisions::set_ready(conn, org.as_str(), "grader", "r-1", true, &json!([]))
        .await
        .expect("grader ready");
    daimyo_store::endpoints::upsert(conn, org.as_str(), "grader", "stable", "r-1", None, None)
        .await
        .expect("grader endpoint");
}

#[tokio::test]
async fn a_resumed_session_turn_outcome_retry_does_not_repeat_task_resume() {
    let rig = Rig::new(resume_durable(Some(3))).await;
    let mut tx = rig.store.engine_tx().await.expect("tx");
    seed_grader(&mut tx, &rig.org, &rig.project).await;
    tx.commit().await.expect("grader seeded");
    let mut deps = rig.deps(Duration::from_secs(30));
    Arc::get_mut(&mut deps).expect("unshared deps").authz = Arc::new(BaselineAuthz(Arc::new(
        Authorizer::new(&[("org-task-invoke".to_owned(),
            "permit(principal is Task, action == Action::\"agent::invoke\", resource is Operation);".to_owned())])
            .expect("grader invocation policy"),
    )));
    let service = Sessions::new(deps.clone());
    let mut request = rig.session_request(None);
    request.max_lifetime = Some(Duration::from_secs(3600));
    let created = service
        .create(&rig.principal(), &request)
        .await
        .expect("session");
    let task = service
        .send(
            &rig.principal(),
            &created.id,
            &SendMessage {
                input: json!({"turn": 1}),
                interrupt: false,
                steer: None,
                idempotency_key: ulid::Ulid::generate().to_string(),
                trigger: TriggerKind::Api,
                files: Vec::new(),
                outcome: Some(daimyo_types::outcome::ResolvedOutcome {
                    rubric: "apply grader feedback".to_owned(),
                    grader: daimyo_types::outcome::GraderRef {
                        project: rig.project.clone(),
                        agent: AgentName::new("grader").unwrap(),
                        operation: OperationName::new("grade").unwrap(),
                    },
                    max_iterations: 3,
                    iteration: 0,
                    caller: None,
                    progress_before: 0,
                }),
                ..Default::default()
            },
        )
        .await
        .expect("outcome turn queued")
        .task
        .id;
    let (session_engine, shutdown) = start_session_engine(deps.clone());
    let task_shutdown = CancellationToken::new();
    let task_token = task_shutdown.clone();
    let task_engine = tokio::spawn(async move { Engine::new(deps).run(task_token).await });
    rig.wait_for_accepted_turn(&task).await;
    plant_session_journal(&created.id, 1).await;
    rig.backend.kill(created.id.as_str());
    let row = rig.terminal(&task).await;
    assert_eq!(row.state, TaskState::Succeeded, "{:?}", row.failure_message);
    assert_eq!(row.resumes_used, 1);
    rig.wait_session(&created.id, SessionState::Hot).await;
    shutdown.cancel();
    task_shutdown.cancel();
    session_engine.await.expect("session engine stops");
    task_engine.await.expect("task engine stops");
    let messages = rig
        .seen()
        .into_iter()
        .filter(|message| message.task.id == task)
        .collect::<Vec<_>>();
    assert_eq!(
        messages.len(),
        3,
        "fresh delivery, recovery and outcome feedback delivery"
    );
    assert!(messages[0].task.resume.is_none());
    assert!(messages[1].task.resume.is_some());
    assert!(
        messages[2].task.resume.is_none(),
        "ACK consumed the durable recovery context"
    );
    assert!(
        messages[2].input.get("feedback").is_some(),
        "the third delivery is an outcome retry"
    );
    assert_eq!(
        rig.backend.specs(created.id.as_str()).len(),
        2,
        "outcome retry stays in recovered pod"
    );
    let resumed = rig
        .events(&task)
        .await
        .into_iter()
        .filter(|event| event.event.r#type == TASK_RESUMED_V1)
        .collect::<Vec<_>>();
    assert_eq!(resumed.len(), 1);
    assert_eq!(resumed[0].event.data["attempt"], json!(1));
    let mut tx = rig.store.engine_tx().await.expect("tx");
    let grades = daimyo_store::grades::list(&mut tx, &task)
        .await
        .expect("grades");
    tx.commit().await.expect("commit");
    assert_eq!(grades.len(), 2);
    assert!(!grades[0].passed);
    assert!(grades[1].passed);
}

/// Models the crash window after pod registration but before saving the exact
/// delivery message: the next replica rebuilds recovery context on the live pod.
#[tokio::test]
async fn a_live_session_replacement_before_message_save_rebuilds_resume_on_adoption() {
    let rig = Rig::new(resume_durable(Some(3))).await;
    let deps = rig.deps(Duration::from_secs(2));
    let service = Sessions::new(deps.clone());
    let created = service
        .create(&rig.principal(), &rig.session_request(None))
        .await
        .expect("session");
    let task = rig
        .send_turn(&service, &created.id, json!({"turn": 1}))
        .await;
    let (engine, shutdown) = start_session_engine(deps);
    rig.wait_for_accepted_turn(&task).await;
    let prefix = plant_session_journal(&created.id, 1).await;
    rig.backend
        .hold_registered_starts
        .store(1, Ordering::SeqCst);
    rig.backend.kill(created.id.as_str());
    tokio::time::timeout(
        Duration::from_secs(30),
        rig.backend.start_registered.notified(),
    )
    .await
    .expect("replacement pod is live at the registration barrier");
    let specs = rig.backend.specs(created.id.as_str());
    assert_eq!(specs.len(), 2);
    let url = rig
        .backend
        .agents
        .lock()
        .expect("backend lock")
        .get(created.id.as_str())
        .expect("live replacement")
        .url
        .clone();
    let handle = json!({"task": created.id.as_str(), "url": url});
    // The backend barrier precedes returning the handle. Persist its captured
    // handle explicitly to model the supervisor's committed registration,
    // leaving its exact-message save and acknowledgement unexecuted.
    let mut tx = rig.store.engine_tx().await.expect("tx");
    daimyo_store::sessions::set_pod_handle(&mut tx, &created.id, Some(&handle))
        .await
        .expect("register live replacement");
    daimyo_store::sessions::set_grants_expires_at(
        &mut tx,
        &created.id,
        Some(Utc::now() + chrono::Duration::hours(1)),
    )
    .await
    .expect("registered grants expiry");
    tx.commit().await.expect("registration committed");
    let intent = rig.row(&task).await;
    assert_eq!(intent.state, TaskState::Running);
    assert_eq!(intent.resumes_used, 1);
    assert!(intent.a2a_task_id.is_none());
    assert_eq!(
        rig.seen().len(),
        1,
        "no delivery reached the live replacement yet"
    );
    engine.abort();
    assert!(
        engine
            .await
            .expect_err("replica was aborted")
            .is_cancelled()
    );
    shutdown.cancel();
    rig.backend.registered_release.notify_one();
    assert!(
        rig.backend
            .locate(&Handle(handle))
            .await
            .expect("locate")
            .is_some()
    );
    let (replacement, replacement_shutdown) =
        start_session_engine(rig.deps(Duration::from_secs(2)));
    let row = rig.terminal(&task).await;
    assert_eq!(row.state, TaskState::Succeeded, "{:?}", row.failure_message);
    assert_eq!(row.resumes_used, 1);
    rig.wait_session(&created.id, SessionState::Hot).await;
    replacement_shutdown.cancel();
    replacement.await.expect("replacement replica stops");
    let seen = rig.seen();
    assert_eq!(seen.len(), 2);
    assert_eq!(seen[1].task.id, task);
    let resume = seen[1]
        .task
        .resume
        .as_ref()
        .expect("rebuilt recovery context");
    assert_eq!(resume.last_event, 5);
    assert_eq!(resume.journal, prefix);
    assert_eq!(
        resume.interrupted,
        specs[1]
            .grants
            .journal
            .as_ref()
            .expect("recovery sink")
            .resume_guard,
        "adoption preserves the entire interrupted call list"
    );
    assert_eq!(
        rig.backend.specs(created.id.as_str()).len(),
        2,
        "adoption reuses the live replacement"
    );
    let resumed = rig
        .events(&task)
        .await
        .into_iter()
        .filter(|event| event.event.r#type == TASK_RESUMED_V1)
        .collect::<Vec<_>>();
    assert_eq!(resumed.len(), 1);
    assert_eq!(resumed[0].event.data["attempt"], json!(1));
}

/// Plants a session journal whose manifest names a segment that was never
/// stored, so no read of it succeeds.
async fn plant_unreadable_session_journal(id: &SessionId) {
    let prefix = daimyo_archive::journal::session_prefix(PROJECT, AGENT, id.as_str());
    let stores = daimyo_archive::ObjectStores::new(&daimyo_archive::StorageConfig::from_env());
    let manifest = Manifest {
        version: 1,
        last_sequence: 1,
        open_calls: None,
        segments: vec![daimyo_archive::journal::Segment {
            key: segment_key(&prefix, 1),
            first_sequence: 1,
            last_sequence: 1,
            turn: Some(1),
        }],
        chains: Vec::new(),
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
}

/// A durable session turn whose journal cannot be read ends `lost` with the
/// journal's message, exactly as a task's would: the calls it held are unknown
/// to the replay guard, so it is never delivered again. With nothing queued
/// the session goes cold and no replacement pod starts (§8.7, D-K2-4).
#[tokio::test]
async fn an_unreadable_session_journal_ends_the_turn_lost_and_the_session_cold() {
    let rig = Rig::new(resume_durable(Some(3))).await;
    let deps = rig.deps(Duration::from_secs(30));
    let service = Sessions::new(deps.clone());
    let created = service
        .create(&rig.principal(), &rig.session_request(None))
        .await
        .expect("session");
    let task = rig
        .send_turn(&service, &created.id, json!({"turn": 1}))
        .await;
    let (engine, shutdown) = start_session_engine(deps);
    rig.wait_for_accepted_turn(&task).await;
    plant_unreadable_session_journal(&created.id).await;
    rig.backend.kill(created.id.as_str());
    let row = rig.terminal(&task).await;
    rig.wait_session(&created.id, SessionState::Cold).await;
    shutdown.cancel();
    engine.await.expect("session engine stops");
    assert_eq!(row.state, TaskState::Lost);
    assert_eq!(row.failure_reason, Some(FailureReason::Lost));
    assert_eq!(
        row.failure_message.as_deref(),
        Some("the journal could not be read to guard interrupted calls; not resumed"),
    );
    assert_eq!(
        rig.seen().len(),
        1,
        "the lost turn was never delivered again"
    );
    assert_eq!(
        rig.backend.specs(created.id.as_str()).len(),
        1,
        "no replacement pod starts for a turn that cannot resume"
    );
    assert!(rig.session_row(&created.id).await.pod_handle.is_none());
}

/// Starts an engine over `deps` on its own task.
fn spawn_engine(deps: Arc<daimyo_engine::EngineDeps>) -> (JoinHandle<()>, CancellationToken) {
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let handle = tokio::spawn(async move { Engine::new(deps).run(token).await });
    (handle, shutdown)
}

/// Moves `task`'s deadline into the past, as if its time ran out unattended.
async fn move_deadline_into_the_past(rig: &Rig, task: &TaskId) {
    let mut tx = rig.store.engine_tx().await.expect("tx");
    sqlx::query("UPDATE tasks SET deadline = now() - interval '1 minute' WHERE id = $1")
        .bind(task.as_str())
        .execute(&mut *tx)
        .await
        .expect("deadline moved");
    tx.commit().await.expect("commit");
}

/// A relaunch that fails to start is a pod loss at once: the replacement pod
/// vanishes before it is ready, the task resumes again within its budget and
/// completes (§8.7).
#[tokio::test]
async fn a_replacement_pod_lost_before_ready_resumes_again_within_budget() {
    let rig = Rig::new(resume_durable(Some(2))).await;
    let deps = rig.deps(Duration::from_secs(30));
    let created = Admission::new(deps.clone())
        .create_task(
            &rig.principal(),
            &rig.request(json!({"opportunity": "0550"})),
        )
        .await
        .expect("admitted");
    let (engine, shutdown) = spawn_engine(deps);
    rig.wait_for_state(&created.id, TaskState::Running).await;
    rig.backend.fail_starts.store(1, Ordering::SeqCst);
    rig.backend.kill(created.id.as_str());
    let row = rig.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    assert_eq!(
        rig.backend.failed_starts.load(Ordering::SeqCst),
        1,
        "the first relaunch failed to start"
    );
    assert_eq!(
        row.state,
        TaskState::Succeeded,
        "the second relaunch completes"
    );
    assert_eq!(row.resumes_used, 2, "the failed relaunch spent a resume");
}

/// The same loss at budget: the task ends `lost` at once, and the message
/// names the relaunch that failed.
#[tokio::test]
async fn a_replacement_pod_lost_before_ready_at_budget_ends_lost_naming_the_relaunch() {
    let rig = Rig::new(resume_durable(Some(1))).await;
    let deps = rig.deps(Duration::from_secs(30));
    let created = Admission::new(deps.clone())
        .create_task(
            &rig.principal(),
            &rig.request(json!({"opportunity": "0550"})),
        )
        .await
        .expect("admitted");
    let (engine, shutdown) = spawn_engine(deps);
    rig.wait_for_state(&created.id, TaskState::Running).await;
    rig.backend.fail_starts.store(1, Ordering::SeqCst);
    rig.backend.kill(created.id.as_str());
    let started = tokio::time::Instant::now();
    let row = rig.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");
    assert!(
        started.elapsed() < Duration::from_secs(10),
        "the loss is settled within seconds, not after a readiness timeout"
    );
    assert_eq!(row.state, TaskState::Lost);
    assert_eq!(row.failure_reason, Some(FailureReason::Lost));
    assert_eq!(row.resumes_used, 1, "no resume past the budget");
    assert!(
        row.failure_message.as_deref().is_some_and(
            |message| message.contains("relaunch") && message.contains("failed to start")
        ),
        "{:?}",
        row.failure_message
    );
}

/// An adopter whose supervision errors ends its supervisor without a terminal
/// state. Its lease is released at once, so the same replica adopts the task
/// again and supervises it: the cancel sent afterwards settles it (§8.5).
#[tokio::test]
async fn a_supervisor_that_errors_releases_the_task_for_readoption() {
    let rig = Rig::new(resume_durable(Some(1))).await;
    let deps = rig.deps(Duration::from_millis(600));
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &rig.principal(),
            &rig.request(json!({"opportunity": "0550"})),
        )
        .await
        .expect("admitted");
    let (first, _) = spawn_engine(deps.clone());
    rig.wait_for_state(&created.id, TaskState::Running).await;
    first.abort();
    // The adopter's first look at the live instance fails.
    rig.backend.fail_locates.store(1, Ordering::SeqCst);
    let (second, second_shutdown) = spawn_engine(deps);
    let deadline = tokio::time::Instant::now() + Duration::from_secs(30);
    while rig.backend.fail_locates.load(Ordering::SeqCst) > 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the adopter never read the instance"
        );
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    admission
        .cancel(&rig.principal(), &created.id, None)
        .await
        .expect("cancel");
    let row = rig.terminal(&created.id).await;
    second_shutdown.cancel();
    second.await.expect("engine stops");
    assert_eq!(
        row.state,
        TaskState::Canceled,
        "the readopted task is supervised"
    );
}

/// A durable task left `running` by a replica that died: nothing renews its
/// lease, the lease runs out, and its deadline has passed. The same replica
/// adopts it back. Returns the settled row.
async fn settle_orphaned_task(cancel: bool, pod_gone: bool) -> TaskRow {
    let rig = Rig::new(resume_durable(Some(1))).await;
    let deps = rig.deps(Duration::from_millis(600));
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &rig.principal(),
            &rig.request(json!({"opportunity": "0550"})),
        )
        .await
        .expect("admitted");
    let (first, _) = spawn_engine(deps.clone());
    rig.wait_for_state(&created.id, TaskState::Running).await;
    first.abort();
    if cancel {
        admission
            .cancel(&rig.principal(), &created.id, None)
            .await
            .expect("cancel requested");
    }
    move_deadline_into_the_past(&rig, &created.id).await;
    if pod_gone {
        rig.backend.kill(created.id.as_str());
    }
    let (second, second_shutdown) = spawn_engine(deps);
    let row = rig.terminal(&created.id).await;
    second_shutdown.cancel();
    second.await.expect("engine stops");
    row
}

/// The prod state: running, lease expired, cancel requested, deadline passed,
/// pod gone. Adoption settles it `canceled`, since a cancel was requested.
#[tokio::test]
async fn an_expired_lease_with_a_cancel_and_a_passed_deadline_settles_canceled() {
    let row = settle_orphaned_task(true, true).await;
    assert_eq!(row.state, TaskState::Canceled);
    assert_eq!(row.failure_reason, Some(FailureReason::Canceled));
}

/// Running, lease expired, deadline passed, no cancel, pod gone: nobody
/// supervises it, so adoption ends it `timed_out`.
#[tokio::test]
async fn an_unsupervised_running_task_past_its_deadline_times_out() {
    let row = settle_orphaned_task(false, true).await;
    assert_eq!(row.state, TaskState::TimedOut);
    assert_eq!(row.failure_reason, Some(FailureReason::Timeout));
}

/// The same with the instance still answering: the adopter's supervision
/// reaches the passed deadline and ends the task `timed_out`.
#[tokio::test]
async fn an_unsupervised_running_task_with_a_live_pod_past_its_deadline_times_out() {
    let row = settle_orphaned_task(false, false).await;
    assert_eq!(row.state, TaskState::TimedOut);
    assert_eq!(row.failure_reason, Some(FailureReason::Timeout));
}

/// The same prod state with the instance still answering: the adopter's
/// supervision meets the passed deadline and the cancel requested, and the
/// task settles `canceled`, since a cancel was requested (§8.5).
#[tokio::test]
async fn an_expired_lease_with_a_cancel_and_a_passed_deadline_settles_canceled_with_a_live_pod() {
    let row = settle_orphaned_task(true, false).await;
    assert_eq!(row.state, TaskState::Canceled);
    assert_eq!(row.failure_reason, Some(FailureReason::Canceled));
}

/// A durable Molecule one-shot task lost mid-run relaunches on `Runtime::Molecule`
/// with a presigned journal restore, armed replay guard, and `task.resume`, then completes (§8.7).
#[tokio::test]
async fn molecule_task_deleted_mid_run_resumes_and_completes() {
    let rig = Rig::new_with_harness(resume_durable(Some(3)), Some(HarnessKind::Molecule)).await;
    let deps = rig.deps(Duration::from_secs(30));
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &rig.principal(),
            &rig.request(json!({"opportunity": "molecule-0550"})),
        )
        .await
        .expect("admitted");
    let row = rig.row(&created.id).await;
    let prefix = plant_journal(&row).await;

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

    assert_eq!(row.state, TaskState::Succeeded);
    assert_eq!(row.resumes_used, 1);

    let events = rig.events(&created.id).await;
    assert!(
        events
            .iter()
            .any(|event| event.event.r#type == TASK_RESUMED_V1),
        "a daimyo.task.resumed.v1 event must be emitted"
    );

    let specs = rig.backend.specs(created.id.as_str());
    assert_eq!(specs.len(), 2);
    assert_eq!(specs[0].runtime, Runtime::Molecule);
    assert_eq!(specs[1].runtime, Runtime::Molecule);
    assert_eq!(
        specs[0]
            .grants
            .journal
            .as_ref()
            .expect("first journal")
            .start_sequence,
        1
    );
    let restore = specs[1]
        .journal_restore
        .as_ref()
        .expect("relaunch carries journal_restore");
    assert_eq!(restore.objects.len(), 1);
    let sink = specs[1].grants.journal.as_ref().expect("second journal");
    assert_eq!(sink.start_sequence, 3);
    assert_eq!(sink.prefix, prefix);
    assert_eq!(sink.resume_guard.len(), 1);
    assert_eq!(sink.resume_guard[0].id, "t1");

    let seen = rig.seen();
    assert_eq!(seen.len(), 2);
    assert!(seen[0].task.resume.is_none());
    let resume = seen[1].task.resume.as_ref().expect("resume context");
    assert_eq!(resume.last_event, 2);
    assert_eq!(resume.journal, prefix);
    assert_eq!(resume.interrupted.len(), 1);
}

/// A durable Molecule session whose runner disappears mid-turn relaunches on
/// `Runtime::Molecule`, restores its journal, resumes the interrupted turn, and
/// delivers queued turns afterwards without leaking `task.resume` (§8.7, §11a).
#[tokio::test]
async fn molecule_session_turn_deleted_mid_run_resumes_and_completes() {
    let rig = Rig::new_with_harness(resume_durable(Some(3)), Some(HarnessKind::Molecule)).await;
    let deps = rig.deps(Duration::from_secs(30));
    let service = Sessions::new(deps.clone());
    let created = service
        .create(&rig.principal(), &rig.session_request(None))
        .await
        .expect("session");
    let first = rig
        .send_turn(&service, &created.id, json!({"mode": "echo", "turn": 1}))
        .await;
    let (engine, shutdown) = start_session_engine(deps);
    assert_eq!(rig.terminal(&first).await.state, TaskState::Succeeded);

    let interrupted = rig
        .send_turn(&service, &created.id, json!({"turn": 2}))
        .await;
    rig.wait_for_accepted_turn(&interrupted).await;
    let prefix = plant_session_journal(&created.id, 2).await;
    let next = rig
        .send_turn(&service, &created.id, json!({"mode": "echo", "turn": 3}))
        .await;

    rig.backend.kill(created.id.as_str());
    let finished = rig.terminal(&interrupted).await;
    assert_eq!(finished.state, TaskState::Succeeded);
    assert_eq!(finished.resumes_used, 1);
    assert_eq!(rig.terminal(&next).await.state, TaskState::Succeeded);
    rig.wait_session(&created.id, SessionState::Hot).await;
    shutdown.cancel();
    engine.await.expect("session engine stops");

    let specs = rig.backend.specs(created.id.as_str());
    assert_eq!(specs.len(), 2);
    assert_eq!(specs[0].runtime, Runtime::Molecule);
    assert_eq!(specs[1].runtime, Runtime::Molecule);
    assert!(specs[1].journal_restore.is_some());
    let sink = specs[1].grants.journal.as_ref().expect("resumed journal");
    assert_eq!(sink.prefix, prefix);
    assert_eq!(sink.start_sequence, 6);
    assert_eq!(
        sink.resume_guard
            .iter()
            .map(|call| call.id.as_str())
            .collect::<Vec<_>>(),
        ["current-a", "current-b"]
    );

    let seen = rig.seen();
    assert_eq!(seen.len(), 4);
    assert!(seen[2].task.resume.is_some());
    assert!(seen[3].task.resume.is_none());
}

/// A Molecule session pinned to a retired agent component falls back to the
/// server's current pool component once no runner holds the retired digest.
#[tokio::test]
async fn molecule_session_falls_back_from_retired_component_to_current_pool_component() {
    let rig = Rig::new_with_harness(resume_durable(Some(3)), Some(HarnessKind::Molecule)).await;
    let retired = "registry.gitlab.home.shdr.ch/seven30/marrow@sha256:4f";
    let current =
        "molecule-agent@sha256:bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb";
    rig.backend.reject_missing_component(retired);

    let deps = rig.deps_with_molecule_component(Duration::from_secs(30), Some(current));
    let service = Sessions::new(deps.clone());
    let created = service
        .create(&rig.principal(), &rig.session_request(None))
        .await
        .expect("session");
    let turn = rig
        .send_turn(&service, &created.id, json!({"mode": "echo", "turn": 1}))
        .await;
    let (engine, shutdown) = start_session_engine(deps);
    let finished = rig.terminal(&turn).await;
    shutdown.cancel();
    engine.await.expect("session engine stops");

    assert_eq!(finished.state, TaskState::Succeeded);
    assert_eq!(rig.backend.attempted_images(), vec![retired, current]);
    let specs = rig.backend.specs(created.id.as_str());
    assert_eq!(specs.len(), 1);
    assert_eq!(specs[0].runtime, Runtime::Molecule);
    assert_eq!(specs[0].image, current);
}

/// When the pool is missing the *current* molecule component itself, the
/// session does not loop or silently substitute — it fails `start` naming it.
#[tokio::test]
async fn molecule_session_fails_when_current_component_is_missing_from_all_runners() {
    let rig = Rig::new_with_harness(resume_durable(Some(3)), Some(HarnessKind::Molecule)).await;
    let current = "registry.gitlab.home.shdr.ch/seven30/marrow@sha256:4f";
    rig.backend.reject_missing_component(current);

    let deps = rig.deps_with_molecule_component(Duration::from_secs(30), Some(current));
    let service = Sessions::new(deps.clone());
    let created = service
        .create(&rig.principal(), &rig.session_request(None))
        .await
        .expect("session");
    let turn = rig
        .send_turn(&service, &created.id, json!({"mode": "echo", "turn": 1}))
        .await;
    let (engine, shutdown) = start_session_engine(deps);
    let finished = rig.terminal(&turn).await;
    shutdown.cancel();
    engine.await.expect("session engine stops");

    assert_eq!(finished.state, TaskState::Failed);
    assert_eq!(finished.failure_reason, Some(FailureReason::Start));
    assert!(
        finished
            .failure_message
            .as_deref()
            .unwrap_or("")
            .contains("no molecule runner holds"),
        "unexpected failure message: {:?}",
        finished.failure_message
    );
    assert!(rig.backend.specs(created.id.as_str()).is_empty());
}

/// A one-shot Molecule task whose revision pins a retired agent component also
/// falls back cleanly to the server's current pool component.
#[tokio::test]
async fn molecule_task_falls_back_from_retired_component_to_current_pool_component() {
    let rig = Rig::new_with_harness(resume_durable(Some(3)), Some(HarnessKind::Molecule)).await;
    let retired = "registry.gitlab.home.shdr.ch/seven30/marrow@sha256:4f";
    let current =
        "molecule-agent@sha256:cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc";
    rig.backend.reject_missing_component(retired);

    let deps = rig.deps_with_molecule_component(Duration::from_secs(30), Some(current));
    let admission = Admission::new(deps.clone());
    let created = admission
        .create_task(
            &rig.principal(),
            &rig.request(json!({"mode": "echo", "opportunity": "retired-component"})),
        )
        .await
        .expect("admitted");

    let shutdown = CancellationToken::new();
    let engine = {
        let deps = deps.clone();
        let token = shutdown.clone();
        tokio::spawn(async move { Engine::new(deps).run(token).await })
    };
    let row = rig.terminal(&created.id).await;
    shutdown.cancel();
    engine.await.expect("engine stops");

    assert_eq!(row.state, TaskState::Succeeded);
    assert_eq!(rig.backend.attempted_images(), vec![retired, current]);
    let specs = rig.backend.specs(created.id.as_str());
    assert_eq!(specs.len(), 1);
    assert_eq!(specs[0].runtime, Runtime::Molecule);
    assert_eq!(specs[0].image, current);
}

/// A capacity refusal advances the storage clock by twelve minutes without
/// delaying the supervisor's lease or the task deadline.
#[derive(Default)]
struct SigningClock {
    now: AtomicU64,
    fail_at: AtomicU64,
    attempts: Mutex<Vec<(u64, LaunchSpec)>>,
}

#[async_trait]
impl daimyo_engine::files::LaunchSigner for SigningClock {
    async fn get(&self, bucket: &str, key: &str, ttl: Duration) -> Result<Url, String> {
        let now = self.now.load(Ordering::SeqCst);
        if now >= self.fail_at.load(Ordering::SeqCst) {
            return Err("storage signer unavailable".into());
        }
        Url::parse(&format!(
            "https://storage.example/{bucket}/{key}?issued={now}&ttl={}",
            ttl.as_secs()
        ))
        .map_err(|err| err.to_string())
    }
}

impl SigningClock {
    fn refuse(&self, spec: &LaunchSpec) -> bool {
        let mut attempts = self.attempts.lock().unwrap();
        attempts.push((self.now.load(Ordering::SeqCst), spec.clone()));
        if attempts.len().is_multiple_of(3) {
            return false;
        }
        self.now.fetch_add(720, Ordering::SeqCst);
        true
    }
}

fn check_window(url: &Url, start: u64) {
    let values: std::collections::HashMap<_, _> = url.query_pairs().collect();
    let issued: u64 = values["issued"].parse().unwrap();
    let ttl: u64 = values["ttl"].parse().unwrap();
    assert_eq!(ttl, 600);
    assert!(
        issued <= start && start + 300 <= issued + ttl,
        "link issued at {issued} cannot cover start at {start}"
    );
    assert_eq!(issued, start);
}

async fn launch_with_clock(
    fail_at: u64,
) -> (
    Rig,
    TaskId,
    String,
    JoinHandle<daimyo_engine::supervisor::SuperviseOutcome>,
) {
    let rig = Rig::new(resume_durable(Some(1))).await;
    let clock = rig.backend.clock.clone();
    clock.fail_at.store(fail_at, Ordering::SeqCst);
    let deps = rig.deps(Duration::from_secs(30));
    let mut request = rig.request(json!({"opportunity":"0550"}));
    let key = format!("users/shdrch/{}", ulid::Ulid::generate());
    let stores = daimyo_archive::ObjectStores::new(&daimyo_archive::StorageConfig::from_env());
    daimyo_archive::journal::write_object(
        &stores,
        BUCKET,
        &key,
        bytes::Bytes::from_static(b"input"),
    )
    .await
    .unwrap();
    let mut tx = rig.store.engine_tx().await.unwrap();
    daimyo_store::files::insert(
        &mut tx,
        ORG,
        &daimyo_store::files::NewFile {
            key: key.clone(),
            owner: "shdrch".into(),
            project: None,
            content_type: None,
            expires_at: None,
        },
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    request.files.push(daimyo_types::files::FileInput {
        key: Some(key),
        path: "note.txt".into(),
        ..Default::default()
    });
    let task = Admission::new(deps.clone())
        .create_task(&rig.principal(), &request)
        .await
        .unwrap()
        .id;
    let prefix = plant_journal(&rig.row(&task).await).await;
    let owner = format!("test#{}", ulid::Ulid::generate());
    let mut tx = rig.store.engine_tx().await.unwrap();
    use daimyo_store::memory;
    memory::ensure_store(&mut tx, ORG, "notes", PROJECT, "shdrch")
        .await
        .unwrap();
    memory::attach(&mut tx, ORG, "task", task.as_str(), "notes", "read", None)
        .await
        .unwrap();
    memory::put_version(
        &mut tx,
        ORG,
        "notes",
        &memory::NewVersion {
            path: "fact.md".into(),
            namespace: String::new(),
            sha256: Some("a".repeat(64)),
            size_bytes: 1,
            deleted: false,
            task_id: None,
            session_id: None,
            author: "shdrch".into(),
        },
    )
    .await
    .unwrap();
    let claims = tasks::claim_admitted(
        &mut tx,
        &owner,
        Utc::now() + chrono::Duration::seconds(30),
        1,
        &[],
    )
    .await
    .unwrap();
    assert_eq!(claims[0].task, task);
    tx.commit().await.unwrap();
    let run = tokio::spawn(daimyo_engine::supervisor::supervise_with_signer(
        deps,
        task.clone(),
        owner,
        CancellationToken::new(),
        None,
        clock,
    ));
    (rig, task, prefix, run)
}

#[tokio::test]
async fn launch_links_cover_every_capacity_retry_and_durable_resume() {
    let (rig, task, prefix, run) = launch_with_clock(u64::MAX).await;
    rig.wait_for_state(&task, TaskState::Running).await;
    rig.backend.kill(task.as_str());
    let row = rig.terminal(&task).await;
    run.await.unwrap();
    assert_eq!(row.state, TaskState::Succeeded);
    let attempts = rig.backend.clock.attempts.lock().unwrap();
    assert_eq!(attempts.len(), 6);
    for (start, spec) in &attempts[..3] {
        let files: Value = serde_json::from_str(spec.files.as_ref().unwrap()).unwrap();
        assert_eq!(files[0]["path"], "note.txt");
        let url = Url::parse(files[0]["url"].as_str().unwrap()).unwrap();
        assert_eq!(
            url.path(),
            format!("/{BUCKET}/{}", row.files[0]["key"].as_str().unwrap())
        );
        let memory: Value = serde_json::from_str(spec.memory_fetch.as_ref().unwrap()).unwrap();
        let document = Url::parse(memory[0]["url"].as_str().unwrap()).unwrap();
        let version = daimyo_types::memory::version_key("notes", &"a".repeat(64));
        assert_eq!(document.path(), format!("/{BUCKET}/{version}"));
        assert_eq!(spec.grants.memory, attempts[0].1.grants.memory);
        check_window(&document, *start);
        check_window(&url, *start);
    }
    for (start, spec) in &attempts[3..] {
        let chain = spec.journal_restore.as_ref().unwrap();
        assert_eq!(
            chain.manifest.path(),
            format!("/{BUCKET}/{prefix}{MANIFEST_KEY}")
        );
        check_window(&chain.manifest, *start);
        assert_eq!(chain.objects.len(), 1);
        assert_eq!(
            chain.objects[0].path(),
            format!("/{BUCKET}/{prefix}state/base-1.tar.zst")
        );
        check_window(&chain.objects[0], *start);
    }
}

#[tokio::test]
async fn launch_links_signing_failure_stops_the_third_start() {
    let (rig, task, _, run) = launch_with_clock(1440).await;
    let row = rig.terminal(&task).await;
    run.await.unwrap();
    assert_eq!(row.failure_reason, Some(FailureReason::Start));
    assert_eq!(row.state, TaskState::Failed);
    assert!(
        row.failure_message
            .unwrap()
            .contains("storage signer unavailable")
    );
    assert_eq!(rig.backend.clock.attempts.lock().unwrap().len(), 2);
    assert!(rig.backend.specs(task.as_str()).is_empty());
}

#[tokio::test]
async fn launch_links_failed_resume_signature_never_starts_an_empty_workspace() {
    let (rig, task, _, run) = launch_with_clock(2160).await;
    rig.wait_for_state(&task, TaskState::Running).await;
    rig.backend.kill(task.as_str());
    let row = rig.terminal(&task).await;
    run.await.unwrap();
    assert_eq!(row.state, TaskState::Lost);
    assert_eq!(row.failure_reason, Some(FailureReason::Lost));
    assert!(
        row.failure_message
            .unwrap()
            .contains("storage signer unavailable")
    );
    assert_eq!(rig.backend.clock.attempts.lock().unwrap().len(), 4);
    assert_eq!(rig.backend.specs(task.as_str()).len(), 1);
}
