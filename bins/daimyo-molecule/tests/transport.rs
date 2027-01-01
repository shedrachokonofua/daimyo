//! End-to-end transport tests for runner cut reports, journal durability,
//! unreachable confirmation, duplicate delivery, and cross-side task ID logs.
//!
//! Each test runs the real `daimyo_molecule::api::router` on a loopback TCP
//! socket, drives it with the real `MoleculeBackend`, `A2aClient`, and
//! `daimyo-engine` supervision against real PostgreSQL (`DAIMYO_TEST_DATABASE_URL`),
//! and uses the real `molecule-agent` component (`MOLECULE_REQUIRE_COMPONENTS=1`
//! fails instead of skipping in CI).

mod support;

use std::collections::HashMap;
use std::net::SocketAddr;
use std::path::PathBuf;
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use async_trait::async_trait;
use axum::body::Bytes;
use axum::extract::{Path as AxumPath, Request, State};
use axum::http::{Method, StatusCode, header};
use axum::middleware::{self, Next};
use axum::response::{IntoResponse, Response};
use axum::routing::{post, put};
use axum::{Json, Router};
use daimyo_a2a::{
    JsonRpcRequest, JsonRpcResponse, StreamResult, Task, TaskState as A2aTaskState, TaskStatus,
    TaskStatusUpdateEvent,
};
use daimyo_archive::{ObjectStores, StorageConfig, TaskArchive};
use daimyo_authz::Authorizer;
use daimyo_broker::{Broker, BrokerConfig, ModelKeyRequest, ModelKeys, S3Upstream, StaticSecrets};
use daimyo_config::{CompiledOperation, CompiledRevision};
use daimyo_engine::session::{CreateSession, SessionEngine, Sessions};
use daimyo_engine::{
    Admission, AuthzSource, CreateTask, Engine, EngineConfig, EngineDeps, Metrics,
};
use daimyo_identity::{LocalSigner, Signer, TaskTokenIssuer};
use daimyo_launcher::{
    Backend, Handle, LaunchError, LaunchSpec, MoleculeBackend, MoleculeHandle, MoleculeRunners,
};
use daimyo_molecule::api::{App, router};
use daimyo_store::{Store, TestDatabase, sessions, task_events, tasks};
use daimyo_types::crd::{
    ConfigRef, DurabilitySpec, GrantSpec, HarnessKind, McpGrant, ModelGrant, Namespaces, OnLost,
    OrgSpec, Quotas, Resources, Secrets, SessionsSpec, Storage,
};
use daimyo_types::events::TASK_RESUMED_V1;
use daimyo_types::grants::{GrantsFile, SecretString};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, SessionId, TaskId};
use daimyo_types::interruption::InterruptionCause;
use daimyo_types::principal::Principal;
use daimyo_types::session::SessionClosedPolicy;
use daimyo_types::task::{FailureReason, TaskState, TriggerInfo, TriggerKind};
use daimyo_types::tool_policy::McpTool;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use sqlx::Connection as _;
use sqlx::postgres::PgConnection;
use tokio::io::copy_bidirectional;
use tokio::net::{TcpListener, TcpStream};
use tokio::task::AbortHandle;
use tokio_util::sync::CancellationToken;
use url::Url;

const ORG: &str = "cut-org";
const PROJECT: &str = "web";
const AGENT: &str = "worker";
const BUCKET: &str = "daimyo-dev";
const RUNNER_NAME: &str = "daimyo-molecule-1";
const TOKEN: &str = "transport-test-token";
const CALL: &str = "mcp__daimyo__call_tool";

fn base_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL").unwrap_or_else(|_| {
        panic!("DAIMYO_TEST_DATABASE_URL is not set; start Postgres or run in CI")
    })
}

fn url_for(base: &str, role: &str, database: &str) -> String {
    let (scheme, rest) = base.split_once("://").expect("scheme");
    let (creds, tail) = rest.split_once('@').expect("credentials");
    let password = creds.split_once(':').map(|(_, p)| p).unwrap_or("daimyo");
    let (hostport, _) = tail.split_once('/').unwrap_or((tail, ""));
    format!("{scheme}://{role}:{password}@{hostport}/{database}")
}

fn script(messages: &[Value]) -> support::Reply {
    let last_user = messages
        .iter()
        .rposition(|message| message["role"] == "user")
        .unwrap_or_default();
    let prompt = messages[last_user]["content"].to_string();
    let answered = messages[last_user..]
        .iter()
        .filter(|message| message["role"] == "tool")
        .count();
    let word = |after: &str| {
        let rest = prompt.split_once(after)?.1;
        let end = rest
            .find(|c: char| !c.is_ascii_alphanumeric() && c != '-' && c != '_')
            .unwrap_or(rest.len());
        Some(rest[..end].to_owned())
    };
    if answered > 0 {
        return support::Reply::Text("finished");
    }
    if let Some(key) = word("hang ") {
        support::Reply::Call(
            CALL,
            json!({"server": "fake", "tool": "hang", "arguments": {"key": key}}),
        )
    } else {
        support::Reply::Text("finished")
    }
}

#[derive(Default)]
struct SilentKeys(AtomicUsize);

#[async_trait]
impl ModelKeys for SilentKeys {
    async fn create(&self, _req: ModelKeyRequest) -> daimyo_broker::Result<(String, SecretString)> {
        let n = self.0.fetch_add(1, Ordering::SeqCst) + 1;
        Ok((
            format!("key-{n}"),
            SecretString::new(format!("sk-test-{n}")),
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

struct Baseline(Arc<Authorizer>);

#[async_trait]
impl AuthzSource for Baseline {
    async fn authorizer(
        &self,
        _org: &OrgName,
    ) -> Result<Arc<Authorizer>, daimyo_types::problem::Problem> {
        Ok(self.0.clone())
    }
}

/// Minimal in-memory path-style S3 server for journal sync/restore testing.
#[derive(Clone)]
struct FakeS3 {
    url: String,
    objects: Arc<Mutex<HashMap<String, Vec<u8>>>>,
    put_log: Arc<Mutex<Vec<(String, Instant)>>>,
    hang_puts: Arc<AtomicBool>,
    put_started: Arc<AtomicUsize>,
    lose_segments: Arc<AtomicBool>,
}

impl FakeS3 {
    async fn start() -> Self {
        let objects = Arc::new(Mutex::new(HashMap::new()));
        let put_log = Arc::new(Mutex::new(Vec::new()));
        let hang_puts = Arc::new(AtomicBool::new(false));
        let put_started = Arc::new(AtomicUsize::new(0));
        let lose_segments = Arc::new(AtomicBool::new(false));
        let state = (
            objects.clone(),
            put_log.clone(),
            hang_puts.clone(),
            put_started.clone(),
            lose_segments.clone(),
        );
        let app = Router::new()
            .route(
                "/{bucket}/{*key}",
                put(s3_put).get(s3_get).head(s3_head).delete(s3_delete),
            )
            .with_state(state);
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind s3");
        let addr = listener.local_addr().expect("s3 addr");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        Self {
            url: format!("http://{addr}"),
            objects,
            put_log,
            hang_puts,
            put_started,
            lose_segments,
        }
    }

    fn set_hang_puts(&self, hang: bool) {
        self.hang_puts.store(hang, Ordering::SeqCst);
    }

    fn keys(&self) -> Vec<String> {
        let objects = self.objects.lock().expect("lock");
        let mut keys: Vec<_> = objects.keys().cloned().collect();
        keys.sort();
        keys
    }

    fn puts_after(&self, since: Instant) -> Vec<String> {
        self.put_log
            .lock()
            .expect("lock")
            .iter()
            .filter(|(_, at)| *at > since)
            .map(|(k, _)| k.clone())
            .collect()
    }
}

type S3State = (
    Arc<Mutex<HashMap<String, Vec<u8>>>>,
    Arc<Mutex<Vec<(String, Instant)>>>,
    Arc<AtomicBool>,
    Arc<AtomicUsize>,
    Arc<AtomicBool>,
);

const LAST_MODIFIED: &str = "Wed, 23 Dec 2026 16:58:11 GMT";

fn etag_of(bytes: &[u8]) -> String {
    format!("\"{}\"", hex::encode(Sha256::digest(bytes)))
}

async fn s3_put(
    State((objects, put_log, hang_puts, put_started, _)): State<S3State>,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
    body: Bytes,
) -> Response {
    put_started.fetch_add(1, Ordering::SeqCst);
    if hang_puts.load(Ordering::SeqCst) {
        tokio::time::sleep(Duration::from_secs(60)).await;
    }
    let etag = etag_of(&body);
    let full = format!("{bucket}/{key}");
    objects
        .lock()
        .expect("lock")
        .insert(full.clone(), body.to_vec());
    put_log.lock().expect("lock").push((full, Instant::now()));
    (StatusCode::OK, [(header::ETAG, etag)]).into_response()
}

async fn s3_get(
    State((objects, _, _, _, lose_segments)): State<S3State>,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
) -> Response {
    if lose_segments.load(Ordering::SeqCst) && key.contains("/journal/events-") {
        return StatusCode::NOT_FOUND.into_response();
    }
    let full = format!("{bucket}/{key}");
    match objects.lock().expect("lock").get(&full).cloned() {
        Some(bytes) => {
            let etag = etag_of(&bytes);
            let len = bytes.len().to_string();
            (
                StatusCode::OK,
                [
                    (header::CONTENT_LENGTH, len),
                    (header::ETAG, etag),
                    (header::LAST_MODIFIED, LAST_MODIFIED.to_owned()),
                ],
                bytes,
            )
                .into_response()
        }
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn s3_head(
    State((objects, _, _, _, _)): State<S3State>,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
) -> Response {
    let full = format!("{bucket}/{key}");
    match objects.lock().expect("lock").get(&full) {
        Some(bytes) => {
            let etag = etag_of(bytes);
            let len = bytes.len().to_string();
            (
                StatusCode::OK,
                [
                    (header::CONTENT_LENGTH, len),
                    (header::ETAG, etag),
                    (header::LAST_MODIFIED, LAST_MODIFIED.to_owned()),
                ],
            )
                .into_response()
        }
        None => StatusCode::NOT_FOUND.into_response(),
    }
}

async fn s3_delete(
    State((objects, _, _, _, _)): State<S3State>,
    AxumPath((bucket, key)): AxumPath<(String, String)>,
) -> Response {
    let full = format!("{bucket}/{key}");
    objects.lock().expect("lock").remove(&full);
    StatusCode::NO_CONTENT.into_response()
}

/// Controllable TCP relay so tests can sever an active SSE connection before a cut.
#[derive(Clone)]
struct Relay {
    port: u16,
    conns: Arc<Mutex<Vec<AbortHandle>>>,
}

impl Relay {
    async fn start(upstream: SocketAddr) -> Self {
        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind relay");
        let port = listener.local_addr().expect("relay addr").port();
        let conns = Arc::new(Mutex::new(Vec::new()));
        let conns_bg = conns.clone();
        tokio::spawn(async move {
            while let Ok((mut client, _)) = listener.accept().await {
                let conns_bg = conns_bg.clone();
                let handle = tokio::spawn(async move {
                    if let Ok(mut server) = TcpStream::connect(upstream).await {
                        let _ = copy_bidirectional(&mut client, &mut server).await;
                    }
                })
                .abort_handle();
                conns_bg.lock().expect("lock").push(handle);
            }
        });
        Self { port, conns }
    }

    fn disconnect_all(&self) {
        for handle in self.conns.lock().expect("lock").drain(..) {
            handle.abort();
        }
    }
}

/// Records every `DELETE /v1/runs/{workload}` observed by the runner router,
/// whether the run directory still existed on disk at arrival, and any DB snapshot.
#[derive(Clone, Default)]
struct DeleteEvents(Arc<Mutex<Vec<DeleteObserved>>>);

#[derive(Clone, Debug)]
struct DeleteObserved {
    workload: String,
    dir_existed_before_delete: bool,
    reason_committed_before_delete: bool,
}

impl DeleteEvents {
    fn for_workload(&self, workload: &str) -> Vec<DeleteObserved> {
        self.0
            .lock()
            .expect("lock")
            .iter()
            .filter(|ev| ev.workload == workload)
            .cloned()
            .collect()
    }
}

/// Wraps the real `MoleculeBackend` solely to capture every handle returned by `start`,
/// and optionally skip the first `DELETE` while blocking relaunch to simulate a crash
/// between committing `resumed` and deleting the cut run.
struct ObservingBackend {
    inner: MoleculeBackend,
    replacement: Arc<Mutex<Option<Arc<MoleculeBackend>>>>,
    handles: Arc<Mutex<Vec<MoleculeHandle>>>,
    skip_first_finish: Arc<AtomicBool>,
    skipped_finish: Arc<AtomicBool>,
    block_second_start: Arc<tokio::sync::Notify>,
    second_start_gated: Arc<AtomicBool>,
}

#[async_trait]
impl Backend for ObservingBackend {
    async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
        let is_relaunch = !self.handles.lock().expect("lock").is_empty();
        if self.second_start_gated.load(Ordering::SeqCst) && is_relaunch {
            self.block_second_start.notified().await;
            return Err(LaunchError::Handle(
                "simulated crash before second launch".to_owned(),
            ));
        }
        let replacement = if is_relaunch {
            self.replacement.lock().expect("lock").clone()
        } else {
            None
        };
        let (handle, url) = match replacement.as_deref() {
            Some(backend) => backend.start(spec).await?,
            None => self.inner.start(spec).await?,
        };
        let parsed = MoleculeHandle::from_json(&handle.0)?;
        self.handles.lock().expect("lock").push(parsed);
        Ok((handle, url))
    }
    async fn locate(&self, handle: &Handle) -> Result<Option<Url>, LaunchError> {
        self.inner.locate(handle).await
    }
    async fn finish(&self, handle: &Handle) -> Result<(), LaunchError> {
        if self.skip_first_finish.swap(false, Ordering::SeqCst) {
            self.skipped_finish.store(true, Ordering::SeqCst);
            return Err(LaunchError::Handle(
                "simulated crash before DELETE".to_owned(),
            ));
        }
        self.inner.finish(handle).await
    }
    async fn exec_in_sidecar(
        &self,
        handle: &Handle,
        args: &[String],
        timeout: Duration,
    ) -> Result<std::process::Output, LaunchError> {
        self.inner.exec_in_sidecar(handle, args, timeout).await
    }
    async fn replace_grants(
        &self,
        handle: &Handle,
        grants: &GrantsFile,
    ) -> Result<(), LaunchError> {
        self.inner.replace_grants(handle, grants).await
    }
    async fn read_grants(&self, handle: &Handle) -> Result<GrantsFile, LaunchError> {
        self.inner.read_grants(handle).await
    }
}

#[derive(Clone, Default)]
struct RelaunchGate {
    hold_first: Arc<AtomicBool>,
    held: Arc<AtomicBool>,
    release: Arc<tokio::sync::Notify>,
    resumes: Arc<Mutex<Vec<bool>>>,
}

fn rpc_carries_resume(body: &Value) -> bool {
    body["params"]["message"]["parts"]
        .as_array()
        .is_some_and(|parts| {
            parts
                .iter()
                .any(|part| part["data"]["task"]["resume"].is_object())
        })
}

async fn intercept_relaunch_rpc(
    State(gate): State<RelaunchGate>,
    request: Request,
    next: Next,
) -> Response {
    if request.method() != Method::POST || !request.uri().path().starts_with("/a2a/") {
        return next.run(request).await;
    }
    let (parts, body) = request.into_parts();
    let bytes = axum::body::to_bytes(body, 4 * 1024 * 1024)
        .await
        .expect("rpc body");
    let parsed: Option<Value> = serde_json::from_slice(&bytes).ok();
    if let Some(body) = parsed
        && body["method"] == "message/stream"
    {
        let has_resume = rpc_carries_resume(&body);
        gate.resumes.lock().expect("lock").push(has_resume);
        if gate.hold_first.swap(false, Ordering::SeqCst) {
            gate.held.store(true, Ordering::SeqCst);
            gate.release.notified().await;
            return StatusCode::SERVICE_UNAVAILABLE.into_response();
        }
    }
    next.run(Request::from_parts(parts, axum::body::Body::from(bytes)))
        .await
}

#[derive(Clone)]
struct DeleteCheckState {
    owner_url: String,
    runs_dir: PathBuf,
    deletes: DeleteEvents,
    expected_cause: Arc<Mutex<Option<InterruptionCause>>>,
}

async fn check_delete_order(
    State(state): State<DeleteCheckState>,
    request: Request,
    next: Next,
) -> Response {
    let DeleteCheckState {
        owner_url,
        runs_dir,
        deletes,
        expected_cause,
    } = state;
    if request.method() == Method::DELETE
        && let Some(workload) = request.uri().path().strip_prefix("/v1/runs/")
        && !workload.contains('/')
    {
        let workload = workload.to_owned();
        let dir_existed = runs_dir.join(&workload).exists();
        let want = *expected_cause.lock().expect("lock");
        let mut reason_committed = true;
        if let Some(cause) = want {
            let mut conn = PgConnection::connect(&owner_url).await.expect("pg conn");
            let session_row = SessionId::new(workload.clone()).ok();
            let found = if let Some(sid) = session_row
                && let Ok(turns) = sessions::turns(&mut conn, &sid).await
                && !turns.is_empty()
            {
                let mut ok = false;
                for turn in turns {
                    if has_stored_reason(&mut conn, &turn, cause).await {
                        ok = true;
                    }
                }
                ok
            } else if let Ok(tid) = TaskId::new(workload.clone())
                && let Ok(Some(task)) = tasks::get(&mut conn, &tid).await
            {
                has_stored_reason(&mut conn, &task, cause).await
            } else {
                false
            };
            let _ = conn.close().await;
            reason_committed = found;
        }
        deletes.0.lock().expect("lock").push(DeleteObserved {
            workload,
            dir_existed_before_delete: dir_existed,
            reason_committed_before_delete: reason_committed,
        });
    }
    next.run(request).await
}

async fn has_stored_reason(
    conn: &mut PgConnection,
    task: &tasks::TaskRow,
    cause: InterruptionCause,
) -> bool {
    let prefix = match cause {
        InterruptionCause::RunnerUnreachable => "runner unreachable (runner ".to_owned(),
        other => format!("runner cut: {} (runner ", other.as_str()),
    };
    if task.state == TaskState::Lost
        && task
            .failure_message
            .as_deref()
            .is_some_and(|msg| msg.starts_with(&prefix))
    {
        return true;
    }
    if let Ok(tid) = task.task_id()
        && let Ok(events) = task_events::list_after(conn, &tid, None, i64::MAX).await
    {
        return events.iter().any(|ev| {
            ev.event.r#type == TASK_RESUMED_V1
                && ev.event.data["interruption"]["cause"] == cause.as_str()
        });
    }
    false
}

struct World {
    _db: TestDatabase,
    owner_url: String,
    deps: Arc<EngineDeps>,
    runner: support::Runner,
    relay: Relay,
    upstream: support::Upstream,
    s3: FakeS3,
    deletes: DeleteEvents,
    handles: Arc<Mutex<Vec<MoleculeHandle>>>,
    expected_cause: Arc<Mutex<Option<InterruptionCause>>>,
    skip_first_finish: Arc<AtomicBool>,
    skipped_finish: Arc<AtomicBool>,
    second_start_gated: Arc<AtomicBool>,
    replacement_backend: Arc<Mutex<Option<Arc<MoleculeBackend>>>>,
}

impl World {
    async fn new(max_run_disk_bytes: u64, durability: Option<DurabilitySpec>) -> Self {
        let (components, image) = support::agent().expect("molecule-agent component required");
        let runner = support::runner(components, RUNNER_NAME, max_run_disk_bytes);
        let upstream = support::Upstream::start(script).await;
        let s3 = FakeS3::start().await;

        let db = TestDatabase::create(&base_url()).await.expect("test db");
        let owner_url = db.url.clone();
        let store = Store::connect(
            &url_for(
                &owner_url,
                "daimyo_api",
                owner_url.rsplit('/').next().unwrap(),
            ),
            &owner_url,
        )
        .await
        .expect("store connect");
        let db = db.with_pools(&store);
        let org = OrgName::new(ORG).unwrap();
        let project = ProjectName::new(PROJECT).unwrap();
        seed_org_and_agent(&owner_url, &org, &project, image, &upstream.url, durability).await;

        let deletes = DeleteEvents::default();
        let expected_cause = Arc::new(Mutex::new(None));
        let mw_state = DeleteCheckState {
            owner_url: owner_url.clone(),
            runs_dir: runner.runs.clone(),
            deletes: deletes.clone(),
            expected_cause: expected_cause.clone(),
        };
        let app = router(App {
            pool: Arc::clone(&runner.pool),
            token: Arc::from(TOKEN),
        })
        .layer(middleware::from_fn_with_state(mw_state, check_delete_order));

        let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind runner");
        let runner_addr = listener.local_addr().expect("runner addr");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });

        let relay = Relay::start(runner_addr).await;
        let runners = MoleculeRunners::new("127.0.0.1".to_owned(), relay.port, TOKEN.to_owned());
        let handles = Arc::new(Mutex::new(Vec::new()));
        let skip_first_finish = Arc::new(AtomicBool::new(false));
        let skipped_finish = Arc::new(AtomicBool::new(false));
        let block_second_start = Arc::new(tokio::sync::Notify::new());
        let second_start_gated = Arc::new(AtomicBool::new(false));
        let replacement_backend = Arc::new(Mutex::new(None));
        let backend = Arc::new(ObservingBackend {
            inner: MoleculeBackend::new(runners),
            replacement: replacement_backend.clone(),
            handles: handles.clone(),
            skip_first_finish: skip_first_finish.clone(),
            skipped_finish: skipped_finish.clone(),
            block_second_start,
            second_start_gated: second_start_gated.clone(),
        });

        let signer: Arc<dyn Signer> = Arc::new(LocalSigner::generate([org.clone()]));
        let issuer = Arc::new(TaskTokenIssuer::new(
            Url::parse("https://daimyo.test").unwrap(),
            signer,
        ));
        let broker = Arc::new(Broker::new(
            Arc::new(SilentKeys::default()),
            issuer,
            BrokerConfig::new(
                Url::parse(&format!("{}/v1", upstream.url)).unwrap(),
                Url::parse(&upstream.url).unwrap(),
                Url::parse("http://git.test").unwrap(),
            )
            .with_storage(S3Upstream {
                endpoint: Url::parse(&s3.url).unwrap(),
                access_key_id: "minioadmin".to_owned(),
                secret_access_key: "minioadmin".to_owned(),
                region: "us-east-1".to_owned(),
            }),
            Arc::new(StaticSecrets::new()),
        ));
        let storage_cfg = StorageConfig {
            endpoint: s3.url.clone(),
            access_key_id: "minioadmin".to_owned(),
            secret_access_key: "minioadmin".to_owned(),
            region: "us-east-1".to_owned(),
        };
        let archive = Arc::new(TaskArchive::new(ObjectStores::new(&storage_cfg)));
        let cfg = EngineConfig {
            replica_id: format!("transport-{}", ulid::Ulid::generate()),
            lease_ttl: Duration::from_secs(30),
            lease_renew: Duration::from_secs(5),
            poll_interval: Duration::from_millis(20),
            ..EngineConfig::default()
        };
        let search = daimyo_engine::postgres_search_backend(store.share(), broker.clone(), &cfg);
        let deps = Arc::new(EngineDeps {
            store: store.share(),
            live: None,
            backend,
            broker,
            archive: Some(archive),
            metrics: Metrics::new(),
            a2a_http: reqwest::Client::new(),
            authz: Arc::new(Baseline(Arc::new(Authorizer::new(&[]).unwrap()))),
            cfg,
            sandbox: None,
            workflow: None,
            search,
        });
        Self {
            _db: db,
            owner_url,
            deps,
            runner,
            relay,
            upstream,
            s3,
            deletes,
            handles,
            expected_cause,
            skip_first_finish,
            skipped_finish,
            second_start_gated,
            replacement_backend,
        }
    }

    async fn start_replacement_runner(&self) -> (support::Runner, RelaunchGate) {
        let (components, _) = support::agent().expect("molecule-agent component required");
        let runner = support::runner(components, "daimyo-molecule-2", 0);
        let gate = RelaunchGate::default();
        let app = router(App {
            pool: Arc::clone(&runner.pool),
            token: Arc::from(TOKEN),
        })
        .layer(middleware::from_fn_with_state(
            gate.clone(),
            intercept_relaunch_rpc,
        ));
        let listener = TcpListener::bind("127.0.0.1:0")
            .await
            .expect("bind replacement runner");
        let addr = listener.local_addr().expect("replacement runner addr");
        tokio::spawn(async move {
            let _ = axum::serve(listener, app).await;
        });
        let backend = Arc::new(MoleculeBackend::new(MoleculeRunners::new(
            "127.0.0.1".to_owned(),
            addr.port(),
            TOKEN.to_owned(),
        )));
        *self.replacement_backend.lock().expect("lock") = Some(backend);
        (runner, gate)
    }

    async fn expire_lease(&self, task: &TaskId) {
        let mut conn = PgConnection::connect(&self.owner_url).await.expect("conn");
        let sql = "UPDATE tasks SET lease_expires_at = now() - interval '1 second' WHERE id = $1";
        sqlx::query(sql)
            .bind(task.as_str())
            .execute(&mut conn)
            .await
            .expect("expire lease");
        let _ = conn.close().await;
    }

    fn principal(&self) -> Principal {
        Principal::User {
            org: OrgName::new(ORG).unwrap(),
            id: "tester".to_owned(),
            groups: Vec::new(),
        }
    }

    async fn create_session(&self, prompt: &str) -> SessionId {
        let req = CreateSession {
            org: OrgName::new(ORG).unwrap(),
            project: ProjectName::new(PROJECT).unwrap(),
            agent: AgentName::new(AGENT).unwrap(),
            operation: OperationName::new("chat").unwrap(),
            message: Some(json!({"prompt": prompt})),
            idempotency_key: ulid::Ulid::generate().to_string(),
            trigger: TriggerKind::Api,
            on_closed: SessionClosedPolicy::Recreate,
            ..Default::default()
        };
        Sessions::new(self.deps.clone())
            .create(&self.principal(), &req)
            .await
            .expect("create session")
            .id
    }

    async fn create_task(&self, prompt: &str) -> TaskId {
        let req = CreateTask {
            org: OrgName::new(ORG).unwrap(),
            project: ProjectName::new(PROJECT).unwrap(),
            agent: AgentName::new(AGENT).unwrap(),
            operation: OperationName::new("chat").unwrap(),
            input: json!({"prompt": prompt}),
            idempotency_key: ulid::Ulid::generate().to_string(),
            trigger: TriggerInfo::new(TriggerKind::Api, "transport-test"),
            ..Default::default()
        };
        Admission::new(self.deps.clone())
            .create_task(&self.principal(), &req)
            .await
            .expect("create task")
            .id
    }

    async fn session_turns(&self, session: &SessionId) -> Vec<tasks::TaskRow> {
        let mut conn = PgConnection::connect(&self.owner_url).await.expect("conn");
        let rows = sessions::turns(&mut conn, session).await.expect("turns");
        let _ = conn.close().await;
        rows
    }

    async fn task_row(&self, task: &TaskId) -> tasks::TaskRow {
        let mut conn = PgConnection::connect(&self.owner_url).await.expect("conn");
        let row = tasks::get(&mut conn, task)
            .await
            .expect("get task")
            .expect("task row");
        let _ = conn.close().await;
        row
    }

    async fn wait_until_terminal(&self, task: &TaskId) -> tasks::TaskRow {
        let waited = tokio::time::timeout(Duration::from_secs(60), async {
            loop {
                let row = self.task_row(task).await;
                if row.state.is_terminal() {
                    return row;
                }
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });
        match waited.await {
            Ok(row) => row,
            Err(_) => {
                let (state, _) = self.diagnostic_state().await;
                let logs = support::failure_summary();
                panic!("timed out waiting for {task} to end\n{state}\n{logs}");
            }
        }
    }

    async fn resumed_events(&self, task: &TaskId) -> Vec<Value> {
        let mut conn = PgConnection::connect(&self.owner_url).await.expect("conn");
        let events = task_events::list_after(&mut conn, task, None, i64::MAX)
            .await
            .expect("events");
        let _ = conn.close().await;
        events
            .into_iter()
            .filter(|ev| ev.event.r#type == TASK_RESUMED_V1)
            .map(|ev| ev.event.data)
            .collect()
    }

    async fn diagnostic_state(&self) -> (String, bool) {
        let handles = self.handles.lock().expect("lock").len();
        let calls = self.upstream.calls();
        let hangs = self.upstream.hanging_keys();
        let unmatched = self.upstream.unmatched_routes();
        let deletes = self.deletes.0.lock().expect("lock").len();
        let mut lines = Vec::new();
        let mut any_terminal = false;
        if let Ok(mut conn) = PgConnection::connect(&self.owner_url).await {
            use sqlx::Row as _;
            let task_rows = sqlx::query(
                "SELECT id, state::text AS state, failure_reason::text AS failure_reason, \
                        failure_message \
                 FROM tasks ORDER BY created_at",
            )
            .fetch_all(&mut conn)
            .await;
            match task_rows {
                Ok(rows) => {
                    for row in rows {
                        let id: String = row.try_get("id").unwrap_or_default();
                        let state: String = row.try_get("state").unwrap_or_default();
                        if matches!(
                            state.as_str(),
                            "succeeded" | "failed" | "lost" | "canceled" | "timed_out"
                        ) {
                            any_terminal = true;
                        }
                        let reason: Option<String> =
                            row.try_get("failure_reason").unwrap_or_default();
                        let msg: Option<String> =
                            row.try_get("failure_message").unwrap_or_default();
                        lines.push(format!(
                            "task {id}: state={state} reason={reason:?} msg={msg:?}"
                        ));
                    }
                }
                Err(err) => lines.push(format!("task query failed: {err}")),
            }
            let _ = conn.close().await;
        } else {
            lines.push("db connect failed".to_owned());
        }
        lines.push(format!(
            "handles={handles} model_calls={calls} hang_calls={hangs:?} deletes={deletes}"
        ));
        if !unmatched.is_empty() {
            lines.push(format!("unmatched={unmatched:?}"));
        }
        (lines.join("\n"), any_terminal)
    }

    async fn wait_for(&self, what: &str, done: impl Fn() -> bool) {
        let waited = tokio::time::timeout(Duration::from_secs(60), async {
            while !done() {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        });
        if waited.await.is_err() {
            let (state, _) = self.diagnostic_state().await;
            let logs = support::failure_summary();
            panic!("timed out waiting for {what}\n{state}\n{logs}");
        }
    }

    async fn wait_until_hanging(&self, what: &str, done: impl Fn() -> bool) {
        let started = Instant::now();
        let mut last_check = Instant::now();
        while !done() {
            if last_check.elapsed() >= Duration::from_millis(200) {
                last_check = Instant::now();
                let (state, any_terminal) = self.diagnostic_state().await;
                if any_terminal {
                    let logs = support::failure_summary();
                    panic!("task ended before {what}\n{state}\n{logs}");
                }
            }
            if started.elapsed() >= Duration::from_secs(60) {
                let (state, _) = self.diagnostic_state().await;
                let logs = support::failure_summary();
                panic!("timed out waiting for {what}\n{state}\n{logs}");
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }
}

async fn seed_org_and_agent(
    owner_url: &str,
    org: &OrgName,
    project: &ProjectName,
    image: &str,
    upstream_url: &str,
    durability: Option<DurabilitySpec>,
) {
    let mut conn = PgConnection::connect(owner_url).await.expect("conn");
    let org_spec = serde_json::to_value(OrgSpec {
        external_agents: Default::default(),
        token_exchange: Vec::new(),
        litellm: None,
        lease_groups: Default::default(),
        issuers: Vec::new(),
        namespaces: Namespaces {
            config: "org-cut".to_owned(),
            tasks: "cut-tasks".to_owned(),
        },
        quotas: Quotas {
            concurrent_tasks: Some(10),
            concurrent_sandboxes: None,
            concurrent_sessions: Some(10),
        },
        budget: Default::default(),
        storage: Storage {
            bucket: BUCKET.to_owned(),
        },
        secrets: Secrets {
            openbao_path: "orgs/cut".to_owned(),
        },
        webhooks: Vec::new(),
        git: None,
        tool_policies: Vec::new(),
        kubernetes: None,
    })
    .unwrap();
    daimyo_store::orgs::upsert(&mut conn, org.as_str(), &org_spec, 1)
        .await
        .expect("org");

    let config_contents = json!({
        "harness": {
            "kind": "molecule",
            "model": "moira/strong",
            "systemPrompt": "Do as asked.",
            "tools": {"bash": true, "files": true, "web": false},
            "operations": [{"name": "chat", "structured": false}]
        }
    });
    let compiled = CompiledRevision {
        requirements: Vec::new(),
        session_machine: None,
        trust: Default::default(),
        image: image.to_owned(),
        harness: Some(HarnessKind::Molecule),
        harness_image_custom: false,
        tool_policies: None,
        contract: "v1".to_owned(),
        operations: vec![CompiledOperation {
            name: OperationName::new("chat").unwrap(),
            input_schema: json!({"type": "object"}),
            output_schema: json!({"type": "object"}),
            deadline: None,
        }],
        resources: Resources {
            cpu: "1".to_owned(),
            memory: "1Gi".to_owned(),
            workspace: "1Gi".to_owned(),
            requests: None,
        },
        grants: vec![
            GrantSpec {
                name: "models".to_owned(),
                model: Some(ModelGrant {
                    models: vec!["moira/strong".to_owned()],
                    budget_usd: Some(5.0),
                    gateway: false,
                }),
                git: None,
                http: None,
                mcp: None,
                s3: None,
                tunnel: None,
                kubernetes: None,
            },
            GrantSpec {
                name: "fake".to_owned(),
                model: None,
                git: None,
                http: None,
                mcp: Some(McpGrant {
                    optional: false,
                    on_demand: false,
                    url: format!("{upstream_url}/mcp").parse().unwrap(),
                    auth: None,
                    tools: Some(vec![McpTool::Plain("*".to_owned())]),
                    files: None,
                    events: None,
                }),
                s3: None,
                tunnel: None,
                kubernetes: None,
            },
        ],
        sandboxes: Vec::new(),
        calls: Vec::new(),
        durability,
        config: Some(ConfigRef {
            bundle: "worker".to_owned(),
            version: 1,
        }),
        config_contents,
        content_hash: "hash-worker".to_owned(),
        memory: Vec::new(),
        mounts: Vec::new(),
        git_author: None,
    };
    daimyo_store::agents::upsert(
        &mut conn,
        org.as_str(),
        project.as_str(),
        AGENT,
        &serde_json::to_value(daimyo_types::crd::AgentSpec {
            requirements: Vec::new(),
            trust: Default::default(),
            project: project.clone(),
            description: None,
            contract: "v1".to_owned(),
            image: Some(image.to_owned()),
            harness: None,
            resources: compiled.resources.clone(),
            operations: Vec::new(),
            config: compiled.config.clone(),
            grants: Vec::new(),
            sandboxes: Vec::new(),
            calls: Vec::new(),
            durability,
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
        .unwrap(),
        1,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .expect("agent");
    daimyo_store::revisions::insert(
        &mut conn,
        org.as_str(),
        AGENT,
        "r-1",
        "hash-worker",
        &serde_json::to_value(&compiled).unwrap(),
    )
    .await
    .expect("revision");
    daimyo_store::revisions::set_ready(&mut conn, org.as_str(), AGENT, "r-1", true, &json!([]))
        .await
        .expect("ready");
    daimyo_store::endpoints::upsert(&mut conn, org.as_str(), AGENT, "stable", "r-1", None, None)
        .await
        .expect("endpoint");
    let _ = conn.close().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn drain_timeout_cuts_two_busy_turns_concurrently_and_stores_reason_before_delete() {
    let logs = support::Logs::install(Duration::from_secs(60));
    let world = World::new(0, None).await;
    *world.expected_cause.lock().expect("lock") = Some(InterruptionCause::DrainTimeout);

    let shutdown = CancellationToken::new();
    let engine = SessionEngine::new(world.deps.clone());
    let loop_task = tokio::spawn(engine.run(shutdown.clone()));

    let s1 = world.create_session("hang d1").await;
    let s2 = world.create_session("hang d2").await;
    world
        .wait_until_hanging("both turns hanging", || {
            world.upstream.hanging("d1") && world.upstream.hanging("d2")
        })
        .await;

    // Launch persisted runnerName in MoleculeHandle.
    let handles = world.handles.lock().expect("lock").clone();
    assert_eq!(handles.len(), 2);
    for h in &handles {
        assert_eq!(h.runner_name.as_deref(), Some(RUNNER_NAME));
    }

    let drain_started = Instant::now();
    world.runner.pool.drain(Duration::from_millis(50)).await;
    assert!(
        drain_started.elapsed() < Duration::from_secs(20),
        "concurrent drain cut exceeded 20s budget: {:?}",
        drain_started.elapsed()
    );

    for sid in [&s1, &s2] {
        let wl = sid.to_string();
        let dels = world.deletes.for_workload(&wl);
        assert!(!dels.is_empty(), "expected DELETE for {wl}");
        assert!(
            dels[0].dir_existed_before_delete,
            "run dir removed before DELETE for {wl}"
        );
        assert!(
            dels[0].reason_committed_before_delete,
            "drain_timeout reason not committed before DELETE for {wl}"
        );
        assert!(
            !world.runner.runs.join(&wl).exists(),
            "run dir still exists for {wl}"
        );

        let turns = world.session_turns(sid).await;
        assert_eq!(turns.len(), 1);
        let turn = &turns[0];
        assert_eq!(turn.state, TaskState::Lost);
        let msg = turn.failure_message.as_deref().expect("failure_message");
        let prefix = format!("runner cut: drain_timeout (runner {RUNNER_NAME}, ");
        assert!(msg.starts_with(&prefix), "{msg}");
        let engine_id = turn.id.clone();
        let a2a_id = turn.a2a_task_id.clone().expect("a2a_task_id");
        assert_ne!(
            engine_id, a2a_id,
            "engine task_id and a2a_task_id must differ"
        );

        assert!(
            logs.lines("runner cut report").iter().any(|l| {
                l["task_id"] == engine_id.as_str()
                    && l["a2a_task_id"] == a2a_id.as_str()
                    && l["cause"] == "drain_timeout"
            }),
            "missing runner cut report log with engine task_id"
        );
        assert!(
            logs.lines("runner cut report acknowledged")
                .iter()
                .any(|l| {
                    l["task_id"] == engine_id.as_str() && l["a2a_task_id"] == a2a_id.as_str()
                }),
            "missing runner cut report acknowledged log"
        );
        assert!(
            logs.lines("run interruption stored").iter().any(|l| {
                l["task_id"] == engine_id.as_str()
                    && l["cause"] == "drain_timeout"
                    && l["runner"] == RUNNER_NAME
            }),
            "missing server run interruption stored log with engine task_id"
        );
    }

    shutdown.cancel();
    let _ = loop_task.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn disk_cap_cuts_busy_run_and_stores_reason_before_delete() {
    let _logs = support::Logs::install(Duration::from_secs(60));
    let world = World::new(1024, None).await;
    *world.expected_cause.lock().expect("lock") = Some(InterruptionCause::DiskCap);

    let shutdown = CancellationToken::new();
    let loop_task = tokio::spawn(SessionEngine::new(world.deps.clone()).run(shutdown.clone()));

    let sid = world.create_session("hang disk1").await;
    world
        .wait_until_hanging("turn hanging", || world.upstream.hanging("disk1"))
        .await;

    let wl = sid.to_string();
    std::fs::write(
        world.runner.runs.join(&wl).join("work/big.bin"),
        vec![b'x'; 4096],
    )
    .expect("write big file");
    world.runner.pool.check_disk_quotas().await;

    world
        .wait_for("turn marked lost", || {
            !world.deletes.for_workload(&wl).is_empty() && !world.runner.runs.join(&wl).exists()
        })
        .await;
    let dels = world.deletes.for_workload(&wl);
    assert!(dels[0].dir_existed_before_delete);
    assert!(dels[0].reason_committed_before_delete);
    let turn = &world.session_turns(&sid).await[0];
    assert_eq!(turn.state, TaskState::Lost);
    let prefix = format!("runner cut: disk_cap (runner {RUNNER_NAME}, ");
    assert!(
        turn.failure_message
            .as_deref()
            .is_some_and(|m| m.starts_with(&prefix)),
        "{:?}",
        turn.failure_message
    );

    shutdown.cancel();
    let _ = loop_task.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn disconnected_subscriber_resubscribes_and_replays_cut_report() {
    let _logs = support::Logs::install(Duration::from_secs(60));
    let world = World::new(0, None).await;
    *world.expected_cause.lock().expect("lock") = Some(InterruptionCause::DrainTimeout);

    let shutdown = CancellationToken::new();
    let loop_task = tokio::spawn(SessionEngine::new(world.deps.clone()).run(shutdown.clone()));

    let sid = world.create_session("hang replay1").await;
    world
        .wait_until_hanging("turn hanging", || world.upstream.hanging("replay1"))
        .await;

    // Sever the live SSE stream before the cut happens.
    world.relay.disconnect_all();
    world.runner.pool.drain(Duration::from_millis(50)).await;

    let wl = sid.to_string();
    let dels = world.deletes.for_workload(&wl);
    assert!(
        !dels.is_empty(),
        "server must resubscribe and DELETE cut run"
    );
    assert!(dels[0].dir_existed_before_delete);
    assert!(dels[0].reason_committed_before_delete);
    let turn = &world.session_turns(&sid).await[0];
    assert_eq!(turn.state, TaskState::Lost);
    let prefix = format!("runner cut: drain_timeout (runner {RUNNER_NAME}, ");
    assert!(
        turn.failure_message
            .as_deref()
            .is_some_and(|m| m.starts_with(&prefix)),
        "{:?}",
        turn.failure_message
    );

    shutdown.cancel();
    let _ = loop_task.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn hanging_journal_sync_reports_unsynced_within_8s_without_later_writes() {
    let logs = support::Logs::install(Duration::from_secs(60));
    let world = World::new(0, None).await;
    *world.expected_cause.lock().expect("lock") = Some(InterruptionCause::DrainTimeout);

    let shutdown = CancellationToken::new();
    let loop_task = tokio::spawn(SessionEngine::new(world.deps.clone()).run(shutdown.clone()));

    let sid = world.create_session("hang jsync1").await;
    world
        .wait_until_hanging("turn hanging", || world.upstream.hanging("jsync1"))
        .await;
    let turn_id = world.session_turns(&sid).await[0].id.clone();

    world.s3.set_hang_puts(true);
    // `begin_turn` and the tool-intent flush already synced earlier state, so
    // leave new workspace work for the cut's journal sync to upload.
    let wl = sid.to_string();
    std::fs::write(
        world.runner.runs.join(&wl).join("work/dirty.txt"),
        b"unsynced cut work",
    )
    .expect("write dirty file");
    let puts_before = world.s3.put_started.load(Ordering::SeqCst);
    let started = Instant::now();
    world.runner.pool.drain(Duration::from_millis(50)).await;
    let elapsed = started.elapsed();
    assert!(elapsed < Duration::from_secs(20), "took {elapsed:?}");

    let report_line = logs
        .lines("runner cut report")
        .into_iter()
        .find(|l| l["task_id"] == turn_id.as_str())
        .expect("runner cut report logged");
    assert_eq!(report_line["journal_synced"], json!(false));
    assert_eq!(report_line["cause"], "drain_timeout");

    // Verify the runner actually tried to write to the hanging journal sink
    // during the cut and completed zero writes after the cut abandoned it.
    assert!(
        world.s3.put_started.load(Ordering::SeqCst) > puts_before,
        "expected cut journal sync to attempt a PUT"
    );
    assert!(
        world.s3.puts_after(started).is_empty(),
        "abandoned sync wrote to journal after cut"
    );

    let dels = world.deletes.for_workload(&wl);
    assert!(!dels.is_empty());
    assert!(dels[0].dir_existed_before_delete);
    assert!(dels[0].reason_committed_before_delete);

    shutdown.cancel();
    let _ = loop_task.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unacknowledged_cut_removes_run_on_time_and_server_stores_unreachable() {
    let logs = support::Logs::install(Duration::from_secs(60));
    let world = World::new(0, None).await;

    let shutdown = CancellationToken::new();
    let loop_task = tokio::spawn(SessionEngine::new(world.deps.clone()).run(shutdown.clone()));

    let sid = world.create_session("hang unack1").await;
    world
        .wait_until_hanging("turn hanging", || world.upstream.hanging("unack1"))
        .await;
    let turn_id = world.session_turns(&sid).await[0].id.clone();

    // Stop the engine supervisor so no DELETE ever arrives.
    shutdown.cancel();
    let _ = loop_task.await;
    world.relay.disconnect_all();

    let started = Instant::now();
    world.runner.pool.drain(Duration::from_millis(50)).await;
    assert!(
        started.elapsed() < Duration::from_secs(20),
        "unacked cut exceeded 20s deadline: {:?}",
        started.elapsed()
    );
    assert!(!world.runner.runs.join(sid.to_string()).exists());
    assert!(
        logs.lines("runner cut report not acknowledged")
            .iter()
            .any(|l| l["task_id"] == turn_id.as_str()),
        "missing runner cut report not acknowledged log"
    );

    // Restart supervision against the same DB and runner: confirmed gone -> unreachable.
    let shutdown2 = CancellationToken::new();
    let loop_task2 = tokio::spawn(SessionEngine::new(world.deps.clone()).run(shutdown2.clone()));
    let mut waited = false;
    let prefix = format!("runner unreachable (runner {RUNNER_NAME}, ");
    for _ in 0..200 {
        let turn = &world.session_turns(&sid).await[0];
        if turn.state == TaskState::Lost {
            assert!(
                turn.failure_message
                    .as_deref()
                    .is_some_and(|m| m.starts_with(&prefix)),
                "{:?}",
                turn.failure_message
            );
            waited = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(waited, "server never recorded runner unreachable");
    shutdown2.cancel();
    let _ = loop_task2.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn durable_task_restarts_once_when_old_run_still_present() {
    run_durable_restart_case(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn durable_task_restarts_once_after_old_run_removed() {
    run_durable_restart_case(true).await;
}

async fn run_durable_restart_case(wait_for_run_removal: bool) {
    let logs = support::Logs::install(Duration::from_secs(60));
    let world = World::new(
        0,
        Some(DurabilitySpec {
            on_lost: OnLost::Resume,
            max_resumes: Some(1),
        }),
    )
    .await;
    // Relaunch must not depend on the draining runner.
    let (_replacement, gate) = world.start_replacement_runner().await;
    *world.expected_cause.lock().expect("lock") = Some(InterruptionCause::DrainTimeout);
    // Simulate a server crash right after committing `resumed` and before
    // `DELETE`: the first `finish` fails and the second `start` is held so
    // Postgres still points at the cut run with `durable_resume_pending`.
    world.skip_first_finish.store(true, Ordering::SeqCst);
    world.second_start_gated.store(true, Ordering::SeqCst);

    let shutdown1 = CancellationToken::new();
    let loop_task1 = tokio::spawn(Engine::new(world.deps.clone()).run(shutdown1.clone()));

    let tid = world.create_task("hang dur1").await;
    world
        .wait_until_hanging("durable task hanging", || world.upstream.hanging("dur1"))
        .await;

    let pool_drain = world.runner.pool.clone();
    let mut drain_task = Some(tokio::spawn(async move {
        pool_drain.drain(Duration::from_millis(50)).await;
    }));

    world
        .wait_for("first resume committed and DELETE skipped", || {
            world.skipped_finish.load(Ordering::SeqCst)
        })
        .await;
    let row = world.task_row(&tid).await;
    assert_eq!(row.resumes_used, 1);
    assert_eq!(
        row.backend_handle
            .as_ref()
            .and_then(|value| value.get("durable_resume_pending")),
        Some(&json!(true))
    );
    assert!(
        !world.s3.keys().is_empty(),
        "journal sink should hold pre-cut events"
    );
    let run_dir = world.runner.runs.join(tid.to_string());
    assert!(
        run_dir.exists(),
        "cut run must still exist while DELETE has not arrived"
    );

    // Abort supervisor 1 while `backend_handle` still holds the cut run and
    // `durable_resume_pending: true`.
    shutdown1.cancel();
    let _ = loop_task1.await;

    if wait_for_run_removal {
        // Crash case: the 18 s runner deadline removes the old run before
        // supervisor 2 adopts the expired lease.
        world
            .wait_for("cut run removed on deadline", || !run_dir.exists())
            .await;
        drain_task
            .take()
            .expect("drain task")
            .await
            .expect("drain task did not panic");
        assert!(
            logs.lines("runner cut report not acknowledged")
                .iter()
                .any(|l| l["task_id"] == tid.as_str()),
            "missing runner cut report not acknowledged log"
        );
    } else {
        assert!(run_dir.exists(), "old run must still be present");
    }

    world.expire_lease(&tid).await;
    world.second_start_gated.store(false, Ordering::SeqCst);
    let shutdown2 = CancellationToken::new();
    let loop_task2 = tokio::spawn(Engine::new(world.deps.clone()).run(shutdown2.clone()));

    world.upstream.release("dur1");
    let mut completed = false;
    for _ in 0..400 {
        let row = world.task_row(&tid).await;
        if row.state == TaskState::Succeeded {
            assert_eq!(
                row.resumes_used, 1,
                "duplicate cut report must restart once"
            );
            assert!(
                row.a2a_task_id.is_some(),
                "replacement must store new a2a_task_id"
            );
            assert!(
                row.backend_handle
                    .as_ref()
                    .and_then(|value| value.get("durable_resume_pending"))
                    .is_none(),
                "replacement handle must clear durable_resume_pending"
            );
            completed = true;
            break;
        }
        assert_ne!(
            row.state,
            TaskState::Lost,
            "pending resume exhausted max_resumes=1: {:?}",
            row.failure_message
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        completed,
        "durable task did not complete after pending resume recovery"
    );

    if !wait_for_run_removal {
        drain_task
            .take()
            .expect("drain task")
            .await
            .expect("drain task did not panic");
        let wl = tid.to_string();
        let dels = world.deletes.for_workload(&wl);
        assert!(!dels.is_empty());
        assert!(dels[0].dir_existed_before_delete);
        assert!(dels[0].reason_committed_before_delete);
    }

    let resumed = world.resumed_events(&tid).await;
    assert_eq!(resumed.len(), 1);
    assert_eq!(resumed[0]["attempt"], json!(1));
    assert_eq!(resumed[0]["interruption"]["cause"], "drain_timeout");
    assert_eq!(resumed[0]["interruption"]["runner"], RUNNER_NAME);
    let resumes = gate.resumes.lock().expect("lock").clone();
    assert!(
        !resumes.is_empty() && resumes.iter().all(|has| *has),
        "relaunch messages must carry resume: {resumes:?}"
    );

    shutdown2.cancel();
    let _ = loop_task2.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn durable_task_restarts_once_when_stopped_after_persist_handle_before_a2a_id() {
    let _logs = support::Logs::install(Duration::from_secs(60));
    let world = World::new(
        0,
        Some(DurabilitySpec {
            on_lost: OnLost::Resume,
            max_resumes: Some(1),
        }),
    )
    .await;
    let (_replacement, gate) = world.start_replacement_runner().await;
    gate.hold_first.store(true, Ordering::SeqCst);
    *world.expected_cause.lock().expect("lock") = Some(InterruptionCause::DrainTimeout);

    let shutdown1 = CancellationToken::new();
    let loop_task1 = tokio::spawn(Engine::new(world.deps.clone()).run(shutdown1.clone()));

    let tid = world.create_task("hang dur2").await;
    world
        .wait_until_hanging("durable task hanging", || world.upstream.hanging("dur2"))
        .await;

    let pool_drain = world.runner.pool.clone();
    let drain_task = tokio::spawn(async move {
        pool_drain.drain(Duration::from_millis(50)).await;
    });

    world
        .wait_for("first relaunch message reached replacement", || {
            gate.held.load(Ordering::SeqCst)
        })
        .await;
    let row = world.task_row(&tid).await;
    assert_eq!(row.resumes_used, 1);
    assert!(
        row.a2a_task_id.is_none(),
        "a2a_task_id must still be unset while first Started is held"
    );
    assert_eq!(
        row.backend_handle
            .as_ref()
            .and_then(|value| value.get("durable_resume_pending")),
        Some(&json!(true)),
        "durable_resume_pending must remain set until a2a_task_id is stored"
    );
    assert_eq!(
        row.backend_handle
            .as_ref()
            .and_then(|value| value.get("runnerName")),
        Some(&json!("daimyo-molecule-2")),
        "replacement handle must already be persisted"
    );
    assert_eq!(
        gate.resumes.lock().expect("lock").clone(),
        vec![true],
        "first relaunch message must carry resume"
    );

    // Abort supervisor 1 after persist_handle and before set_a2a_task_id.
    shutdown1.cancel();
    let _ = loop_task1.await;
    gate.release.notify_waiters();

    world.expire_lease(&tid).await;
    let shutdown2 = CancellationToken::new();
    let loop_task2 = tokio::spawn(Engine::new(world.deps.clone()).run(shutdown2.clone()));

    world.upstream.release("dur2");
    let mut completed = false;
    for _ in 0..400 {
        let row = world.task_row(&tid).await;
        if row.state == TaskState::Succeeded {
            assert_eq!(row.resumes_used, 1, "pending resume must restart once");
            assert!(
                row.a2a_task_id.is_some(),
                "replacement must store new a2a_task_id"
            );
            assert!(
                row.backend_handle
                    .as_ref()
                    .and_then(|value| value.get("durable_resume_pending"))
                    .is_none(),
                "set_a2a_task_id must clear durable_resume_pending"
            );
            completed = true;
            break;
        }
        assert_ne!(
            row.state,
            TaskState::Lost,
            "pending resume exhausted max_resumes=1: {:?}",
            row.failure_message
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        completed,
        "durable task did not complete after stop between persist_handle and a2a_task_id"
    );

    drain_task.await.expect("drain task did not panic");
    let resumed = world.resumed_events(&tid).await;
    assert_eq!(resumed.len(), 1);
    assert_eq!(resumed[0]["attempt"], json!(1));
    assert_eq!(resumed[0]["interruption"]["cause"], "drain_timeout");
    assert_eq!(resumed[0]["interruption"]["runner"], RUNNER_NAME);
    assert_eq!(
        gate.resumes.lock().expect("lock").clone(),
        vec![true, true],
        "both relaunch messages must carry resume"
    );

    shutdown2.cancel();
    let _ = loop_task2.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn non_durable_task_cut_ends_lost_without_a_relaunch() {
    let _logs = support::Logs::install(Duration::from_secs(60));
    let world = World::new(0, None).await;
    *world.expected_cause.lock().expect("lock") = Some(InterruptionCause::DrainTimeout);

    let shutdown = CancellationToken::new();
    let loop_task = tokio::spawn(Engine::new(world.deps.clone()).run(shutdown.clone()));

    let tid = world.create_task("hang nd1").await;
    world
        .wait_until_hanging("task hanging", || world.upstream.hanging("nd1"))
        .await;
    world.runner.pool.drain(Duration::from_millis(50)).await;

    let row = world.wait_until_terminal(&tid).await;
    assert_eq!(row.state, TaskState::Lost);
    let prefix = format!("runner cut: drain_timeout (runner {RUNNER_NAME}, ");
    let message = row.failure_message.expect("failure_message");
    assert!(message.starts_with(&prefix), "{message}");
    let dels = world.deletes.for_workload(tid.as_ref());
    assert!(dels[0].reason_committed_before_delete);
    assert_eq!(world.handles.lock().expect("lock").len(), 1);
    assert!(world.resumed_events(&tid).await.is_empty());

    shutdown.cancel();
    let _ = loop_task.await;
}

/// Cuts a durable run whose journal segments the server then cannot read: the
/// lost turn keeps both why the run went and why it was not resumed.
async fn run_unreadable_journal_case(session: bool) {
    let _logs = support::Logs::install(Duration::from_secs(60));
    let world = World::new(
        0,
        Some(DurabilitySpec {
            on_lost: OnLost::Resume,
            max_resumes: Some(1),
        }),
    )
    .await;
    let (_replacement, _gate) = world.start_replacement_runner().await;
    *world.expected_cause.lock().expect("lock") = Some(InterruptionCause::DrainTimeout);

    let shutdown = CancellationToken::new();
    let (loop_task, tid, key) = if session {
        let engine = SessionEngine::new(world.deps.clone());
        let loop_task = tokio::spawn(engine.run(shutdown.clone()));
        let sid = world.create_session("hang sj1").await;
        world
            .wait_until_hanging("turn hanging", || world.upstream.hanging("sj1"))
            .await;
        let tid = world.session_turns(&sid).await[0].id.clone();
        (loop_task, TaskId::new(tid).expect("turn id"), "sj1")
    } else {
        let engine = Engine::new(world.deps.clone());
        let loop_task = tokio::spawn(engine.run(shutdown.clone()));
        let tid = world.create_task("hang tj1").await;
        (loop_task, tid, "tj1")
    };
    world
        .wait_until_hanging("run hanging", || world.upstream.hanging(key))
        .await;

    world.s3.lose_segments.store(true, Ordering::SeqCst);
    world.runner.pool.drain(Duration::from_millis(50)).await;

    let row = world.wait_until_terminal(&tid).await;
    assert_eq!(row.state, TaskState::Lost);
    let message = row.failure_message.expect("failure_message");
    let prefix = format!("runner cut: drain_timeout (runner {RUNNER_NAME}, ");
    assert!(message.starts_with(&prefix), "{message}");
    assert!(
        message
            .ends_with("); the journal could not be read to guard interrupted calls; not resumed"),
        "{message}"
    );

    shutdown.cancel();
    let _ = loop_task.await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unreadable_journal_keeps_the_runner_reason_on_a_task() {
    run_unreadable_journal_case(false).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn unreadable_journal_keeps_the_runner_reason_on_a_session_turn() {
    run_unreadable_journal_case(true).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn plain_cancel_without_metadata_keeps_unasked_cancel_message() {
    let _logs = support::Logs::install(Duration::from_secs(60));
    let (components, image) = support::agent().expect("molecule-agent component required");
    let _runner = support::runner(components, RUNNER_NAME, 0);
    let db = TestDatabase::create(&base_url()).await.expect("test db");
    let owner_url = db.url.clone();
    let store = Store::connect(
        &url_for(
            &owner_url,
            "daimyo_api",
            owner_url.rsplit('/').next().unwrap(),
        ),
        &owner_url,
    )
    .await
    .expect("store connect");
    let _db = db.with_pools(&store);
    let org = OrgName::new(ORG).unwrap();
    let project = ProjectName::new(PROJECT).unwrap();
    seed_org_and_agent(&owner_url, &org, &project, image, "http://fake.test", None).await;

    // Serve a minimal A2A endpoint that emits a plain Canceled terminal with no metadata.
    let a2a_app = Router::new().route(
        "/a2a/{workload}/{secret}",
        post(
            |AxumPath((_wl, _sec)): AxumPath<(String, String)>,
             Json(req): Json<JsonRpcRequest<Value>>| async move {
                let task_id = "plain-cancel-a2a".to_owned();
                let ctx_id = "ctx-1".to_owned();
                let task_frame = JsonRpcResponse::success(
                    req.id.clone(),
                    StreamResult::Task(Task {
                        kind: "task".to_owned(),
                        id: task_id.clone(),
                        context_id: ctx_id.clone(),
                        status: TaskStatus {
                            state: A2aTaskState::Submitted,
                            message: None,
                            timestamp: None,
                        },
                        history: None,
                        artifacts: None,
                        metadata: None,
                    }),
                );
                let cancel_frame = JsonRpcResponse::success(
                    req.id,
                    StreamResult::StatusUpdate(TaskStatusUpdateEvent {
                        kind: "status-update".to_owned(),
                        task_id,
                        context_id: ctx_id,
                        status: TaskStatus {
                            state: A2aTaskState::Canceled,
                            message: None,
                            timestamp: None,
                        },
                        is_final: true,
                        metadata: None,
                    }),
                );
                let sse = format!(
                    "data: {}\n\ndata: {}\n\n",
                    serde_json::to_string(&task_frame).unwrap(),
                    serde_json::to_string(&cancel_frame).unwrap(),
                );
                ([(header::CONTENT_TYPE, "text/event-stream")], sse).into_response()
            },
        ),
    );
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    tokio::spawn(async move {
        let _ = axum::serve(listener, a2a_app).await;
    });

    struct PlainCancelBackend(SocketAddr);
    #[async_trait]
    impl Backend for PlainCancelBackend {
        async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
            let wl = spec.target.workload.to_string();
            let url = format!("http://{}/a2a/{wl}/sec", self.0);
            let handle = MoleculeHandle {
                runtime: daimyo_launcher::MOLECULE_RUNTIME.to_owned(),
                task: wl,
                runner: format!("http://{}", self.0),
                boot_id: "b1".to_owned(),
                url: url.clone(),
                runner_name: Some(RUNNER_NAME.to_owned()),
            };
            Ok((
                Handle(serde_json::to_value(&handle).unwrap()),
                Url::parse(&url).unwrap(),
            ))
        }
        async fn locate(&self, handle: &Handle) -> Result<Option<Url>, LaunchError> {
            let parsed = MoleculeHandle::from_json(&handle.0)?;
            Ok(Some(parsed.a2a_url()?))
        }
        async fn finish(&self, _handle: &Handle) -> Result<(), LaunchError> {
            Ok(())
        }
        async fn exec_in_sidecar(
            &self,
            _handle: &Handle,
            _args: &[String],
            _timeout: Duration,
        ) -> Result<std::process::Output, LaunchError> {
            Err(LaunchError::Handle("unused".to_owned()))
        }
        async fn replace_grants(
            &self,
            _handle: &Handle,
            _grants: &GrantsFile,
        ) -> Result<(), LaunchError> {
            Ok(())
        }
    }

    let signer: Arc<dyn Signer> = Arc::new(LocalSigner::generate([org.clone()]));
    let issuer = Arc::new(TaskTokenIssuer::new(
        Url::parse("https://daimyo.test").unwrap(),
        signer,
    ));
    let broker = Arc::new(Broker::new(
        Arc::new(SilentKeys::default()),
        issuer,
        BrokerConfig::new(
            Url::parse("http://models.test").unwrap(),
            Url::parse("http://api.test").unwrap(),
            Url::parse("http://git.test").unwrap(),
        ),
        Arc::new(StaticSecrets::new()),
    ));
    let cfg = EngineConfig {
        replica_id: format!("plain-{}", ulid::Ulid::generate()),
        lease_ttl: Duration::from_secs(30),
        lease_renew: Duration::from_secs(5),
        poll_interval: Duration::from_millis(20),
        ..EngineConfig::default()
    };
    let search = daimyo_engine::postgres_search_backend(store.share(), broker.clone(), &cfg);
    let deps = Arc::new(EngineDeps {
        store: store.share(),
        live: None,
        backend: Arc::new(PlainCancelBackend(addr)),
        broker,
        archive: None,
        metrics: Metrics::new(),
        a2a_http: reqwest::Client::new(),
        authz: Arc::new(Baseline(Arc::new(Authorizer::new(&[]).unwrap()))),
        cfg,
        sandbox: None,
        workflow: None,
        search,
    });
    let shutdown = CancellationToken::new();
    let loop_task = tokio::spawn(SessionEngine::new(deps.clone()).run(shutdown.clone()));
    let sid = Sessions::new(deps.clone())
        .create(
            &Principal::User {
                org,
                id: "tester".to_owned(),
                groups: Vec::new(),
            },
            &CreateSession {
                org: OrgName::new(ORG).unwrap(),
                project,
                agent: AgentName::new(AGENT).unwrap(),
                operation: OperationName::new("chat").unwrap(),
                message: Some(json!({"prompt": "hi"})),
                idempotency_key: ulid::Ulid::generate().to_string(),
                trigger: TriggerKind::Api,
                on_closed: SessionClosedPolicy::Recreate,
                ..Default::default()
            },
        )
        .await
        .expect("session")
        .id;

    let mut checked = false;
    for _ in 0..200 {
        let mut conn = PgConnection::connect(&owner_url).await.expect("conn");
        let turns = sessions::turns(&mut conn, &sid).await.expect("turns");
        let _ = conn.close().await;
        if let Some(turn) = turns.first()
            && turn.state == TaskState::Failed
        {
            assert_eq!(
                turn.failure_message.as_deref(),
                Some("the agent canceled the turn unasked")
            );
            assert_eq!(turn.failure_reason, Some(FailureReason::AgentError));
            checked = true;
            break;
        }
        tokio::time::sleep(Duration::from_millis(50)).await;
    }
    assert!(
        checked,
        "plain cancel did not end failed with unasked message"
    );
    shutdown.cancel();
    let _ = loop_task.await;
}
