#![allow(dead_code, unused_imports)]
mod support;

use std::collections::HashMap;
use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use daimyo_authz::Authorizer;
use daimyo_broker::{Broker, BrokerConfig, ModelKeyRequest, ModelKeys, StaticSecrets};
use daimyo_config::CompiledOperation;
use daimyo_engine::session::{CreateSession, SendMessage, SessionEngine, Sessions};
use daimyo_engine::{AuthzSource, EngineConfig, EngineDeps, Metrics};
use daimyo_identity::{LocalSigner, Signer, TaskTokenIssuer};
use daimyo_launcher::{Backend, FakeBackend, Handle, LaunchError, LaunchSpec};
use daimyo_store::Store;
use daimyo_types::crd::{
    ConfigRef, GrantSpec, ModelGrant, OrgSpec, Quotas, Resources, S3Access, S3Grant, S3Prefix,
    SessionsSpec,
};
use daimyo_types::events::CloudEvent;
use daimyo_types::grants::{IssuedGrant, SecretString};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, SessionId, TaskId};
use daimyo_types::memory::{MemoryAccess, MemoryMount};
use daimyo_types::principal::Principal;
use daimyo_types::problem::ProblemKind;
use daimyo_types::session::SessionState;
use daimyo_types::task::{FailureReason, TaskState};
use daimyo_types::workload::Workload;
use serde_json::{Value, json};
use sqlx::Connection;
use sqlx::postgres::PgConnection;
use tokio_util::sync::CancellationToken;
use url::Url;

const ORG: &str = "seven30";
const PROJECT: &str = "marrow";
const AGENT: &str = "marrow";

fn base_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL").unwrap_or_else(|_| {
        panic!("DAIMYO_TEST_DATABASE_URL is not set; start the dev stack with `task dev:up`")
    })
}

fn url_for(base: &str, role: &str, database: &str) -> String {
    let (scheme, rest) = base.split_once("://").expect("scheme");
    let (creds, tail) = rest.split_once('@').expect("credentials");
    let password = creds.split_once(':').map(|(_, p)| p).unwrap_or("daimyo");
    let (hostport, _) = tail.split_once('/').unwrap_or((tail, ""));
    format!("{scheme}://{role}:{password}@{hostport}/{database}")
}
/// Copies a migrated database and returns its owner URL plus the guard that
/// drops it when the test ends. Already migrated (copied from the template).
async fn fresh_database() -> (daimyo_store::TestDatabase, String) {
    let db = daimyo_store::TestDatabase::create(&base_url())
        .await
        .expect("create test database");
    let owner_url = db.url.clone();
    (db, owner_url)
}

/// A model gateway that counts what the broker mints and deletes: every
/// session grant set holds exactly one model key, so `created` counts mints.
#[derive(Default)]
struct Keys {
    created: std::sync::atomic::AtomicUsize,
    deleted: std::sync::Mutex<Vec<String>>,
}

impl Keys {
    /// Grant sets minted so far.
    fn created(&self) -> usize {
        self.created.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// Key ids deleted so far, oldest first.
    fn deleted(&self) -> Vec<String> {
        self.deleted.lock().expect("lock").clone()
    }
}

#[async_trait]
impl ModelKeys for Keys {
    async fn create(&self, _req: ModelKeyRequest) -> daimyo_broker::Result<(String, SecretString)> {
        let n = self
            .created
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst)
            + 1;
        Ok((
            format!("key-{n}"),
            SecretString::new(format!("sk-test-{n}")),
        ))
    }
    async fn delete(&self, key_id: &str) -> daimyo_broker::Result<()> {
        self.deleted.lock().expect("lock").push(key_id.to_owned());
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
struct Harness {
    cleanup: support::CleanupFixture,
    // Owns the test database: dropped (and the database with it) when the
    // test ends.
    _db: daimyo_store::TestDatabase,
    owner_url: String,
    deps: Arc<EngineDeps>,
    org: OrgName,
    /// The model gateway behind the harness broker, which `deps_with` shares.
    keys: Arc<Keys>,
}

impl Harness {
    async fn new(idle: Duration, lifetime: Duration, quota: u32) -> Self {
        Self::with_grants(idle, lifetime, quota, Vec::new()).await
    }

    /// A harness whose agent's revision carries `extra` grants after its
    /// model grant.
    async fn with_grants(
        idle: Duration,
        lifetime: Duration,
        quota: u32,
        extra: Vec<GrantSpec>,
    ) -> Self {
        Self::with_grants_and_mounts(idle, lifetime, quota, extra, Vec::new()).await
    }

    /// A harness whose agent's revision also carries `mounts` memory mounts
    /// (§11c.3).
    async fn with_grants_and_mounts(
        idle: Duration,
        lifetime: Duration,
        quota: u32,
        extra: Vec<GrantSpec>,
        mounts: Vec<MemoryMount>,
    ) -> Self {
        let (db, owner_url) = fresh_database().await;
        let store = Store::connect(
            &url_for(
                &owner_url,
                "daimyo_api",
                owner_url.rsplit('/').next().unwrap(),
            ),
            &owner_url,
        )
        .await
        .expect("connect");
        let db = db.with_pools(&store);
        let org = OrgName::new(ORG).unwrap();
        let project = ProjectName::new(PROJECT).unwrap();

        let mut spec = serde_json::to_value(OrgSpec {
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
                concurrent_tasks: Some(10),
                concurrent_sandboxes: None,
                concurrent_sessions: Some(quota),
            },
            budget: Default::default(),
            storage: daimyo_types::crd::Storage {
                bucket: "daimyo-seven30".to_owned(),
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
        if let Some(object) = spec.as_object_mut() {
            object.remove("git");
        }
        let mut conn = PgConnection::connect(&owner_url).await.expect("connect");
        daimyo_store::orgs::upsert(&mut conn, ORG, &spec, 1)
            .await
            .expect("org");
        seed(&mut conn, &org, &project, idle, lifetime, extra, mounts).await;
        conn.close().await.expect("close");

        let cleanup = support::CleanupFixture::new(
            support::cleanup_enabled(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        )
        .await;
        let signer: Arc<dyn Signer> = Arc::new(LocalSigner::generate([org.clone()]));
        let issuer = Arc::new(TaskTokenIssuer::new(
            Url::parse("https://daimyo.test").unwrap(),
            signer,
        ));
        let keys = Arc::new(Keys::default());
        let broker = Arc::new(Broker::new(
            keys.clone(),
            issuer,
            cleanup.configure(BrokerConfig::new(
                Url::parse("http://litellm.test").unwrap(),
                Url::parse("http://daimyo.test").unwrap(),
                Url::parse("http://git.test").unwrap(),
            )),
            Arc::new(StaticSecrets::new()),
        ));
        cleanup.start_worker(broker.clone(), store.share());
        let cfg = EngineConfig {
            replica_id: format!("test-{}", ulid::Ulid::generate()),
            lease_ttl: Duration::from_secs(30),
            lease_renew: Duration::from_secs(5),
            poll_interval: Duration::from_millis(20),
            ..EngineConfig::default()
        };
        let search = daimyo_engine::postgres_search_backend(store.share(), broker.clone(), &cfg);
        let deps = Arc::new(EngineDeps {
            store: store.share(),
            live: None,
            backend: Arc::new(FakeBackend::new()),
            broker,
            archive: None,
            metrics: Metrics::new(),
            a2a_http: reqwest::Client::new(),
            authz: Arc::new(Baseline(Arc::new(Authorizer::new(&[]).expect("baseline")))),
            cfg,
            sandbox: None,
            workflow: None,
            search,
        });
        Self {
            cleanup,
            _db: db,
            owner_url,
            deps,
            org,
            keys,
        }
    }

    fn sessions(&self) -> Sessions {
        Sessions::new(self.deps.clone())
    }

    fn principal(&self) -> Principal {
        Principal::User {
            org: self.org.clone(),
            id: "shdrch".to_owned(),
            groups: Vec::new(),
        }
    }

    fn create(&self, message: Option<Value>) -> CreateSession {
        CreateSession {
            memory: Vec::new(),
            org: self.org.clone(),
            project: ProjectName::new(PROJECT).unwrap(),
            agent: AgentName::new(AGENT).unwrap(),
            operation: OperationName::new("say").unwrap(),
            endpoint: None,
            idle_ttl: None,
            max_lifetime: None,
            message,
            idempotency_key: ulid::Ulid::generate().to_string(),
            trigger: daimyo_types::task::TriggerKind::Api,
            outcome: None,
            key: None,
            on_closed: daimyo_types::session::SessionClosedPolicy::Recreate,
            ..Default::default()
        }
    }

    async fn row(&self, id: &SessionId) -> daimyo_store::sessions::SessionRow {
        let mut conn = PgConnection::connect(&self.owner_url)
            .await
            .expect("connect");
        let row = daimyo_store::sessions::get(&mut conn, id)
            .await
            .expect("get")
            .expect("row");
        conn.close().await.expect("close");
        row
    }

    async fn turns(&self, id: &SessionId) -> Vec<daimyo_store::tasks::TaskRow> {
        let mut conn = PgConnection::connect(&self.owner_url)
            .await
            .expect("connect");
        let turns = daimyo_store::sessions::turns(&mut conn, id)
            .await
            .expect("turns");
        conn.close().await.expect("close");
        turns
    }

    async fn until(
        &self,
        id: &SessionId,
        state: SessionState,
    ) -> daimyo_store::sessions::SessionRow {
        for _ in 0..200 {
            let row = self.row(id).await;
            if row.state == state {
                return row;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!(
            "session {id} never reached {state:?}: {:?}",
            self.row(id).await.state
        )
    }
}

async fn seed(
    conn: &mut PgConnection,
    org: &OrgName,
    project: &ProjectName,
    idle: Duration,
    lifetime: Duration,
    extra: Vec<GrantSpec>,
    mounts: Vec<MemoryMount>,
) {
    let compiled = daimyo_config::CompiledRevision {
        requirements: Vec::new(),
        session_machine: None,
        trust: Default::default(),
        image: "registry.example/marrow@sha256:4f".to_owned(),
        harness: Some(daimyo_types::crd::HarnessKind::Omp),
        harness_image_custom: false,
        tool_policies: None,
        contract: "v1".to_owned(),
        operations: vec![CompiledOperation {
            name: OperationName::new("say").unwrap(),
            input_schema: json!({"type": "object"}),
            output_schema: json!({"type": "object"}),
            deadline: None,
        }],
        resources: Resources {
            cpu: "1".into(),
            memory: "2Gi".into(),
            workspace: "4Gi".into(),
            requests: None,
        },
        grants: [
            vec![GrantSpec {
                name: "models".into(),
                model: Some(ModelGrant {
                    models: vec!["marrow-author".into()],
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
            extra,
        ]
        .concat(),
        sandboxes: Vec::new(),
        // A turn's outcome grades through the grader as the turn's call
        // (§6.4, §7.3 rule 2).
        calls: vec!["grader.grade".to_owned()],
        durability: None,
        config: Some(ConfigRef {
            bundle: "marrow".into(),
            version: 7,
        }),
        config_contents: json!({}),
        content_hash: "hash".into(),
        memory: mounts,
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
            contract: "v1".into(),
            image: Some(compiled.image.clone()),
            harness: None,
            resources: compiled.resources.clone(),
            operations: Vec::new(),
            config: compiled.config.clone(),
            grants: Vec::new(),
            sandboxes: Vec::new(),
            calls: Vec::new(),
            durability: None,
            triggers: Vec::new(),
            schedules: Vec::new(),
            endpoints: Default::default(),
            sessions: Some(SessionsSpec {
                enabled: true,
                idle_ttl: Some(
                    daimyo_types::crd::Duration::parse(&format!("{}s", idle.as_secs())).unwrap(),
                ),
                max_lifetime: Some(
                    daimyo_types::crd::Duration::parse(&format!("{}s", lifetime.as_secs()))
                        .unwrap(),
                ),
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
        conn,
        org.as_str(),
        AGENT,
        "r-1",
        "hash",
        &serde_json::to_value(&compiled).unwrap(),
    )
    .await
    .expect("revision");
    daimyo_store::revisions::set_ready(conn, org.as_str(), AGENT, "r-1", true, &json!([]))
        .await
        .expect("ready");
    daimyo_store::endpoints::upsert(conn, org.as_str(), AGENT, "stable", "r-1", None, None)
        .await
        .expect("endpoint");
    seed_grader(conn, org, project).await;
}
/// Seeds the grader agent an outcome names (§6.4).
async fn seed_grader(conn: &mut PgConnection, org: &OrgName, project: &ProjectName) {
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

fn start(deps: Arc<EngineDeps>) -> (tokio::task::JoinHandle<()>, CancellationToken) {
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let handle = tokio::spawn(async move { SessionEngine::new(deps).run(token).await });
    (handle, shutdown)
}
/// A backend serving the scripted agent, whose mode comes from the turn input.
struct BlockingBackend {
    url: Url,
    alive: Arc<std::sync::atomic::AtomicBool>,
}

#[async_trait]
impl Backend for BlockingBackend {
    async fn start(&self, _spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
        self.alive.store(true, std::sync::atomic::Ordering::SeqCst);
        Ok((Handle(json!({"task": "blocked"})), self.url.clone()))
    }
    async fn locate(&self, _handle: &Handle) -> Result<Option<Url>, LaunchError> {
        Ok(self
            .alive
            .load(std::sync::atomic::Ordering::SeqCst)
            .then(|| self.url.clone()))
    }
    async fn finish(&self, _handle: &Handle) -> Result<(), LaunchError> {
        Ok(())
    }
    async fn exec_in_sidecar(
        &self,
        _handle: &Handle,
        _argv: &[String],
        _timeout: Duration,
    ) -> Result<std::process::Output, LaunchError> {
        Ok(std::process::Output {
            status: std::process::ExitStatus::default(),
            stdout: Vec::new(),
            stderr: Vec::new(),
        })
    }
    async fn replace_grants(
        &self,
        _handle: &Handle,
        _grants: &daimyo_types::grants::GrantsFile,
    ) -> Result<(), LaunchError> {
        Ok(())
    }
}
/// Waits up to 10 s until `pred` holds for one of the session's turns.
async fn until_turn(
    harness: &Harness,
    id: &SessionId,
    pred: impl Fn(&daimyo_store::tasks::TaskRow) -> bool,
) -> Vec<daimyo_store::tasks::TaskRow> {
    until_turn_within(harness, id, Duration::from_secs(10), pred).await
}

/// Waits up to `limit` until `pred` holds for one of the session's turns.
async fn until_turn_within(
    harness: &Harness,
    id: &SessionId,
    limit: Duration,
    pred: impl Fn(&daimyo_store::tasks::TaskRow) -> bool,
) -> Vec<daimyo_store::tasks::TaskRow> {
    until_turn_stage(harness, id, limit, "turn predicate", pred).await
}

async fn until_turn_stage(
    harness: &Harness,
    id: &SessionId,
    limit: Duration,
    stage: &str,
    pred: impl Fn(&daimyo_store::tasks::TaskRow) -> bool,
) -> Vec<daimyo_store::tasks::TaskRow> {
    let deadline = tokio::time::Instant::now() + limit;
    let mut last_turns = Vec::new();
    while tokio::time::Instant::now() < deadline {
        let mut conn = PgConnection::connect(&harness.owner_url).await.unwrap();
        let turns = daimyo_store::sessions::turns(&mut conn, id).await.unwrap();
        conn.close().await.unwrap();
        if turns.iter().any(&pred) {
            return turns;
        }
        last_turns = turns;
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    let row = harness.row(id).await;
    let turns: Vec<_> = last_turns
        .iter()
        .map(|turn| {
            (
                &turn.id,
                turn.input.get("n"),
                &turn.state,
                &turn.failure_reason,
                &turn.failure_message,
                &turn.a2a_task_id,
            )
        })
        .collect();
    panic!(
        "no turn matched at {stage} for {id}; turns (id, n, state, failure, message, a2a): {turns:?}; session: state={:?}, pod={:?}, lease_owner={:?}, lease_expires_at={:?}, grants_expires_at={:?}, snapshot_seq={}, last_activity_at={:?}",
        row.state,
        row.pod_handle,
        row.lease_owner,
        row.lease_expires_at,
        row.grants_expires_at,
        row.snapshot_seq,
        row.last_activity_at,
    )
}
/// Engine deps over the harness's store and broker with another backend,
/// under a fresh replica id. `archive` points the org at the dev bucket.
async fn deps_with(harness: &Harness, backend: Arc<dyn Backend>, archive: bool) -> Arc<EngineDeps> {
    deps_with_authz(harness, backend, archive, harness.deps.authz.clone()).await
}
/// [deps_with] over a chosen authz source.
async fn deps_with_authz(
    harness: &Harness,
    backend: Arc<dyn Backend>,
    archive: bool,
    authz: Arc<dyn AuthzSource>,
) -> Arc<EngineDeps> {
    let mut cfg = harness.deps.cfg.clone();
    cfg.replica_id = format!("replica-{}", ulid::Ulid::generate());
    // Cleanup doubles deliberately withhold the replacement launch until
    // their in-finish PUT returns; exercise a bounded wait, not 60 s.
    cfg.session_pod_wait = Duration::from_millis(50);
    let archive = if archive {
        let mut conn = PgConnection::connect(&harness.owner_url).await.unwrap();
        let row = daimyo_store::orgs::get(&mut conn, ORG)
            .await
            .unwrap()
            .unwrap();
        let mut spec = row.spec.clone();
        spec["storage"] = json!({"bucket": "daimyo-dev"});
        daimyo_store::orgs::upsert(&mut conn, ORG, &spec, 2)
            .await
            .unwrap();
        conn.close().await.unwrap();
        let stores = daimyo_archive::ObjectStores::new(&daimyo_archive::StorageConfig::from_env());
        Some(Arc::new(daimyo_archive::TaskArchive::new(stores)))
    } else {
        None
    };
    Arc::new(EngineDeps {
        store: harness.deps.store.share(),
        live: harness.deps.live.clone(),
        backend,
        broker: harness.deps.broker.clone(),
        archive,
        metrics: Metrics::new(),
        a2a_http: reqwest::Client::new(),
        authz,
        cfg,
        sandbox: None,
        workflow: None,
        search: harness.deps.search.clone(),
    })
}

async fn send(sessions: &Sessions, harness: &Harness, id: &SessionId, n: i64) {
    sessions
        .send(
            &harness.principal(),
            id,
            &SendMessage {
                input: json!({"n": n}),
                interrupt: false,
                steer: None,
                idempotency_key: format!("turn-{n}"),
                trigger: daimyo_types::task::TriggerKind::Api,
                files: Vec::new(),
                outcome: None,
                ..Default::default()
            },
        )
        .await
        .expect("queued");
}

use axum::response::{
    IntoResponse, Response,
    sse::{Event, Sse},
};
use axum::{
    Json, Router,
    extract::State,
    routing::{get, post},
};
use daimyo_a2a::{
    JsonRpcRequest, JsonRpcResponse, Message, MessageSendParams, Part, Role, StreamResult, Task,
    TaskState as A2aState, TaskStatus, TaskStatusUpdateEvent,
};
use futures::StreamExt;
use std::convert::Infallible;
use std::sync::Mutex;

#[derive(Clone)]
struct Runner {
    calls: Arc<Mutex<Vec<Value>>>,
    starts: Arc<Mutex<Vec<Value>>>,
    resumed: Arc<std::sync::atomic::AtomicUsize>,
    events: tokio::sync::broadcast::Sender<Option<StreamResult>>,
    history: Arc<Mutex<Vec<StreamResult>>>,
    alive: Arc<std::sync::atomic::AtomicBool>,
}

impl Runner {
    async fn spawn() -> (Self, Url) {
        let (events, _) = tokio::sync::broadcast::channel(16);
        let runner = Self {
            calls: Default::default(),
            starts: Default::default(),
            resumed: Default::default(),
            events,
            history: Default::default(),
            alive: Arc::new(std::sync::atomic::AtomicBool::new(true)),
        };
        let router = Router::new()
            .route("/readyz", get(|| async { axum::http::StatusCode::OK }))
            .route("/", post(runner_rpc))
            .with_state(runner.clone());
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap())
            .parse()
            .unwrap();
        tokio::spawn(async move { axum::serve(listener, router).await.unwrap() });
        (runner, url)
    }

    fn deliver(&self, message_id: &str) {
        let event = status(
            "runner-1",
            A2aState::Working,
            json!({"type":"checkpoint", "label":"steer_delivered", "state":{"messageId": message_id}}),
            false,
        );
        self.history.lock().unwrap().push(event.clone());
        self.events.send(Some(event)).unwrap();
    }

    fn finish(&self) {
        self.events
            .send(Some(status(
                "runner-1",
                A2aState::Completed,
                json!({"result": {"ok": true}}),
                true,
            )))
            .unwrap();
    }

    fn lose(&self) {
        self.alive.store(false, std::sync::atomic::Ordering::SeqCst);
        self.events.send(None).unwrap();
    }
}

fn status(id: &str, state: A2aState, data: Value, final_: bool) -> StreamResult {
    StreamResult::StatusUpdate(TaskStatusUpdateEvent {
        kind: "status-update".into(),
        task_id: id.into(),
        context_id: "ctx".into(),
        status: TaskStatus {
            state,
            message: Some(Message {
                kind: "message".into(),
                message_id: format!("event-{id}"),
                role: Role::Agent,
                parts: vec![Part::data(data).unwrap()],
                context_id: Some("ctx".into()),
                task_id: Some(id.into()),
                metadata: None,
                extensions: Vec::new(),
                reference_task_ids: Vec::new(),
            }),
            timestamp: None,
        },
        is_final: final_,
        metadata: None,
    })
}

async fn runner_rpc(
    State(runner): State<Runner>,
    Json(request): Json<JsonRpcRequest<Value>>,
) -> Response {
    if request.method == "daimyo/steer" {
        runner.calls.lock().unwrap().push(request.params.unwrap());
        return Json(JsonRpcResponse::success(
            request.id,
            json!({"state":"queued"}),
        ))
        .into_response();
    }
    let resume = request.method == daimyo_a2a::METHOD_TASKS_RESUBSCRIBE;
    let receiver = runner.events.subscribe();
    let mut replay = Vec::new();
    let mut hold = true;
    let task_id = if resume {
        runner
            .resumed
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        replay = runner.history.lock().unwrap().clone();
        "runner-1".to_owned()
    } else {
        let params: MessageSendParams = serde_json::from_value(request.params.unwrap()).unwrap();
        let data = params
            .message
            .parts
            .iter()
            .find_map(Part::data_value)
            .unwrap()
            .clone();
        let task: daimyo_types::contract::TaskMessage =
            serde_json::from_value(Value::Object(data)).unwrap();
        hold = task.input == json!({"n":9});
        let mut starts = runner.starts.lock().unwrap();
        starts.push(task.input);
        format!("runner-{}", starts.len())
    };
    let opening = StreamResult::Task(Task {
        kind: "task".into(),
        id: task_id.clone(),
        context_id: "ctx".into(),
        status: TaskStatus {
            state: A2aState::Submitted,
            message: None,
            timestamp: None,
        },
        history: None,
        artifacts: None,
        metadata: None,
    });
    let mut first = vec![opening];
    first.extend(replay);
    if task_id != "runner-1" && !hold {
        first.push(status(
            &task_id,
            A2aState::Completed,
            json!({"result":{"ok":true}}),
            true,
        ));
    }
    let stream = futures::stream::iter(first)
        .chain(futures::stream::unfold(
            receiver,
            |mut receiver| async move {
                receiver
                    .recv()
                    .await
                    .ok()
                    .flatten()
                    .map(|event| (event, receiver))
            },
        ))
        .map(move |item| {
            let payload =
                serde_json::to_string(&JsonRpcResponse::success(request.id.clone(), item)).unwrap();
            Ok::<_, Infallible>(Event::default().event("message").data(payload))
        });
    Sse::new(stream).into_response()
}

async fn wait_until(mut pred: impl FnMut() -> bool) {
    tokio::time::timeout(Duration::from_secs(10), async {
        while !pred() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("condition");
}

async fn steer_fixture() -> (
    Harness,
    Runner,
    Arc<EngineDeps>,
    Sessions,
    SessionId,
    tokio::task::JoinHandle<()>,
    CancellationToken,
) {
    let harness = Harness::new(Duration::from_secs(600), Duration::from_secs(86_400), 5).await;
    let (runner, url) = Runner::spawn().await;
    let backend = Arc::new(BlockingBackend {
        url,
        alive: runner.alive.clone(),
    });
    let deps = deps_with(&harness, backend, false).await;
    let sessions = Sessions::new(deps.clone());
    let created = sessions
        .create(&harness.principal(), &harness.create(Some(json!({"n":1}))))
        .await
        .unwrap();
    let (engine, shutdown) = start(deps.clone());
    until_turn(&harness, &created.id, |turn| {
        turn.state == TaskState::Running && turn.a2a_task_id.is_some()
    })
    .await;
    let mut conn = PgConnection::connect(&harness.owner_url).await.unwrap();
    sqlx::query("UPDATE sessions SET pod_handle = pod_handle || '{\"runtime\":\"molecule\"}'::jsonb WHERE id = $1")
        .bind(created.id.as_str()).execute(&mut conn).await.unwrap();
    (
        harness, runner, deps, sessions, created.id, engine, shutdown,
    )
}

fn steer_message() -> SendMessage {
    SendMessage {
        input: json!({"n":2}),
        interrupt: false,
        steer: None,
        idempotency_key: "steer-2".into(),
        trigger: daimyo_types::task::TriggerKind::Api,
        files: Vec::new(),
        outcome: None,
        ..Default::default()
    }
}

async fn steer_row(harness: &Harness, id: &SessionId) -> daimyo_store::session_steers::SteerRow {
    let mut conn = PgConnection::connect(&harness.owner_url).await.unwrap();
    daimyo_store::session_steers::get(&mut conn, id, "steer-2")
        .await
        .unwrap()
        .unwrap()
}

async fn wait_state(harness: &Harness, id: &SessionId, state: &str) {
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            if steer_row(harness, id).await.state == state {
                break;
            }
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
    })
    .await
    .expect("steer state");
}

#[tokio::test]
async fn running_turn_receives_one_steer_and_delivery_survives_replay() {
    let (h, runner, deps, sessions, id, engine, _shutdown) = steer_fixture().await;
    let first = sessions
        .send(&h.principal(), &id, &steer_message())
        .await
        .unwrap();
    let retry = sessions
        .send(&h.principal(), &id, &steer_message())
        .await
        .unwrap();
    assert_eq!(first.task.id, retry.task.id);
    wait_until(|| !runner.calls.lock().unwrap().is_empty()).await;
    wait_state(&h, &id, "queued").await;
    let row = steer_row(&h, &id).await;
    assert_eq!(
        *runner.calls.lock().unwrap(),
        vec![
            json!({"taskId":"runner-1", "messageId":row.message_id, "operation":"say", "input":{"n":2}})
        ]
    );
    runner.deliver(&row.message_id);
    wait_state(&h, &id, "delivered").await;
    engine.abort();
    let _ = engine.await;
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    sqlx::query("UPDATE sessions SET lease_expires_at = now() - interval '1 second' WHERE id = $1")
        .bind(id.as_str())
        .execute(&mut conn)
        .await
        .unwrap();
    let (engine, shutdown) = start(deps_with(&h, deps.backend.clone(), false).await);
    wait_until(|| runner.resumed.load(std::sync::atomic::Ordering::SeqCst) > 0).await;
    sessions
        .send(&h.principal(), &id, &steer_message())
        .await
        .unwrap();
    runner.finish();
    until_turn(&h, &id, |turn| turn.state.is_terminal()).await;
    assert_eq!(runner.calls.lock().unwrap().len(), 1);
    assert_eq!(h.turns(&id).await.len(), 1);
    shutdown.cancel();
    engine.await.unwrap();
}

#[tokio::test]
async fn queued_steer_becomes_one_next_turn() {
    let (h, runner, _deps, sessions, id, engine, shutdown) = steer_fixture().await;
    sessions
        .send(&h.principal(), &id, &steer_message())
        .await
        .unwrap();
    wait_state(&h, &id, "queued").await;
    runner.finish();
    let turns = until_turn(&h, &id, |turn| {
        turn.input == json!({"n":2}) && turn.state.is_terminal()
    })
    .await;
    assert_eq!(
        turns
            .iter()
            .filter(|turn| turn.input == json!({"n":2}))
            .count(),
        1
    );
    assert_eq!(
        runner
            .starts
            .lock()
            .unwrap()
            .iter()
            .filter(|input| **input == json!({"n":2}))
            .count(),
        1
    );
    assert_eq!(runner.calls.lock().unwrap().len(), 1);
    sessions
        .send(&h.principal(), &id, &steer_message())
        .await
        .unwrap();
    assert_eq!(h.turns(&id).await.len(), 2);
    shutdown.cancel();
    engine.await.unwrap();
}

#[tokio::test]
async fn restart_recovers_queued_steer_after_turn_was_persisted_terminal() {
    let (h, runner, deps, sessions, id, engine, _shutdown) = steer_fixture().await;
    let admitted = sessions
        .send(&h.principal(), &id, &steer_message())
        .await
        .unwrap();
    wait_state(&h, &id, "queued").await;
    engine.abort();
    let _ = engine.await;
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    sqlx::query("UPDATE tasks SET state = 'succeeded', ended_at = now() WHERE id = $1")
        .bind(admitted.task.id.as_str())
        .execute(&mut conn)
        .await
        .unwrap();
    sqlx::query("UPDATE sessions SET lease_expires_at = now() - interval '1 second' WHERE id = $1")
        .bind(id.as_str())
        .execute(&mut conn)
        .await
        .unwrap();
    let (engine, shutdown) = start(deps_with(&h, deps.backend.clone(), false).await);
    let turns = until_turn(&h, &id, |turn| {
        turn.input == json!({"n":2}) && turn.state.is_terminal()
    })
    .await;
    assert_eq!(
        turns
            .iter()
            .filter(|turn| turn.input == json!({"n":2}))
            .count(),
        1
    );
    assert_eq!(
        runner
            .starts
            .lock()
            .unwrap()
            .iter()
            .filter(|input| **input == json!({"n":2}))
            .count(),
        1
    );
    assert_eq!(runner.calls.lock().unwrap().len(), 1);
    sessions
        .send(&h.principal(), &id, &steer_message())
        .await
        .unwrap();
    assert_eq!(h.turns(&id).await.len(), 2);
    shutdown.cancel();
    engine.await.unwrap();
}

#[tokio::test]
async fn lost_runner_readmits_queued_steer_once() {
    let (h, runner, _deps, sessions, id, engine, shutdown) = steer_fixture().await;
    sessions
        .send(&h.principal(), &id, &steer_message())
        .await
        .unwrap();
    wait_state(&h, &id, "queued").await;
    runner.lose();
    let turns = until_turn(&h, &id, |turn| {
        turn.input == json!({"n":2}) && turn.state.is_terminal()
    })
    .await;
    assert_eq!(
        turns
            .iter()
            .filter(|turn| turn.input == json!({"n":2}))
            .count(),
        1
    );
    assert_eq!(
        runner
            .starts
            .lock()
            .unwrap()
            .iter()
            .filter(|input| **input == json!({"n":2}))
            .count(),
        1
    );
    assert_eq!(runner.calls.lock().unwrap().len(), 1);
    sessions
        .send(&h.principal(), &id, &steer_message())
        .await
        .unwrap();
    assert_eq!(h.turns(&id).await.len(), 2);
    shutdown.cancel();
    engine.await.unwrap();
}

#[tokio::test]
async fn different_operation_queues_without_steering() {
    let (h, runner, _deps, sessions, id, engine, shutdown) = steer_fixture().await;
    let op = OperationName::new("other").unwrap();
    sessions
        .send_for_operation(&h.principal(), &id, &steer_message(), &op)
        .await
        .unwrap();
    assert!(runner.calls.lock().unwrap().is_empty());
    runner.finish();
    let turns = until_turn(&h, &id, |turn| {
        turn.input == json!({"n":2}) && turn.state.is_terminal()
    })
    .await;
    assert_eq!(
        turns
            .iter()
            .filter(|turn| turn.input == json!({"n":2}))
            .count(),
        1
    );
    assert!(runner.calls.lock().unwrap().is_empty());
    shutdown.cancel();
    engine.await.unwrap();
}

#[tokio::test]
async fn fallback_keeps_parent_after_workload_ends() {
    let (h, runner, deps, _sessions, id, engine, shutdown) = steer_fixture().await;
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    sqlx::query(
        "UPDATE revisions SET compiled = jsonb_set(compiled, '{calls}', '[\"marrow.say\"]'::jsonb)",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    let policy = Authorizer::new(&[("workload-use".to_owned(),
        "permit(principal, action in [Action::\"session::create\", Action::\"session::use\"], resource);".to_owned())]).unwrap();
    let authz: Arc<dyn AuthzSource> = Arc::new(Baseline(Arc::new(policy)));
    let sessions = Sessions::new(deps_with_authz(&h, deps.backend.clone(), false, authz).await);
    let root = sessions
        .bind(
            &h.principal(),
            &SessionId::generate(),
            &h.create(Some(json!({"n":9}))),
        )
        .await
        .unwrap();
    let principal = Principal::Workload {
        trust: Default::default(),
        org: root.session.org.clone(),
        project: root.session.project.clone(),
        agent: root.session.agent.clone(),
        workload: Workload::Task(root.task.id.clone()),
        revision: root.session.revision.clone(),
        act: None,
        swarm: None,
    };
    sessions
        .send(&principal, &id, &steer_message())
        .await
        .unwrap();
    wait_state(&h, &id, "queued").await;
    sqlx::query("UPDATE tasks SET state = 'succeeded', ended_at = now() WHERE id = $1")
        .bind(root.task.id.as_str())
        .execute(&mut conn)
        .await
        .unwrap();
    runner.finish();
    let turns = until_turn(&h, &id, |turn| turn.input == json!({"n":2})).await;
    let fallback = turns
        .iter()
        .find(|turn| turn.input == json!({"n":2}))
        .unwrap();
    let fallback_id = fallback.task_id().unwrap();
    assert_eq!(
        daimyo_store::tasks::parent_link(&mut conn, &fallback_id)
            .await
            .unwrap(),
        Some((root.task.id, true))
    );
    assert_eq!(
        turns
            .iter()
            .filter(|turn| turn.input == json!({"n":2}))
            .count(),
        1
    );
    shutdown.cancel();
    engine.await.unwrap();
}

#[tokio::test]
async fn queued_steer_is_not_resent_after_supervisor_restart() {
    let (h, runner, deps, sessions, id, engine, _shutdown) = steer_fixture().await;
    sessions
        .send(&h.principal(), &id, &steer_message())
        .await
        .unwrap();
    wait_state(&h, &id, "queued").await;
    let row = steer_row(&h, &id).await;
    engine.abort();
    let _ = engine.await;
    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    sqlx::query("UPDATE sessions SET lease_expires_at = now() - interval '1 second' WHERE id = $1")
        .bind(id.as_str())
        .execute(&mut conn)
        .await
        .unwrap();
    let (engine, shutdown) = start(deps_with(&h, deps.backend.clone(), false).await);
    wait_until(|| runner.resumed.load(std::sync::atomic::Ordering::SeqCst) > 0).await;
    sessions
        .send(&h.principal(), &id, &steer_message())
        .await
        .unwrap();
    // Give the adopter multiple dispatch polls while the message remains queued.
    tokio::time::sleep(Duration::from_millis(750)).await;
    assert_eq!(runner.calls.lock().unwrap().len(), 1);
    runner.deliver(&row.message_id);
    wait_state(&h, &id, "delivered").await;
    runner.finish();
    until_turn(&h, &id, |turn| turn.state.is_terminal()).await;
    assert_eq!(h.turns(&id).await.len(), 1);
    shutdown.cancel();
    engine.await.unwrap();
}

#[tokio::test]
async fn explicit_steer_false_queues_new_turn_and_conflict_is_rejected() {
    let (h, runner, _deps, sessions, id, engine, shutdown) = steer_fixture().await;
    let view = sessions.get(&h.principal(), &id).await.unwrap();
    assert!(view.steer.supported);

    let mut both = steer_message();
    both.interrupt = true;
    both.steer = Some(true);
    let err = sessions.send(&h.principal(), &id, &both).await.unwrap_err();
    assert_eq!(err.kind, ProblemKind::InvalidInput);

    let mut queued_msg = steer_message();
    queued_msg.steer = Some(false);
    queued_msg.idempotency_key = "queue-2".into();
    let queued = sessions
        .send(&h.principal(), &id, &queued_msg)
        .await
        .unwrap();
    assert!(queued.steer.is_none());
    assert_eq!(queued.turn, 2);
    assert!(runner.calls.lock().unwrap().is_empty());

    runner.finish();
    let turns = until_turn(&h, &id, |turn| {
        turn.input == json!({"n":2}) && turn.state.is_terminal()
    })
    .await;
    assert_eq!(turns.len(), 2);
    assert!(runner.calls.lock().unwrap().is_empty());
    shutdown.cancel();
    engine.await.unwrap();
}

#[tokio::test]
async fn steer_turn_view_and_session_events_track_delivery_and_fallback() {
    let (h, runner, _deps, sessions, id, engine, shutdown) = steer_fixture().await;
    let first = sessions
        .send(&h.principal(), &id, &steer_message())
        .await
        .unwrap();
    let steer = first.steer.clone().expect("admitted steer metadata");
    assert_eq!(steer.target_turn, 1);
    assert_eq!(first.turn, 1);
    let retry = sessions
        .send(&h.principal(), &id, &steer_message())
        .await
        .unwrap();
    assert_eq!(retry.steer, Some(steer.clone()));

    wait_state(&h, &id, "queued").await;
    runner.deliver(&steer.message_id);
    wait_state(&h, &id, "delivered").await;

    let mut second_msg = steer_message();
    second_msg.input = json!({"n":3});
    second_msg.idempotency_key = "steer-3".into();
    let second = sessions
        .send(&h.principal(), &id, &second_msg)
        .await
        .unwrap();
    let second_steer = second.steer.clone().expect("second steer metadata");
    assert_eq!(second_steer.target_turn, 1);
    assert_ne!(second_steer.message_id, steer.message_id);

    // Let turn 1 finish before second_steer is delivered so it falls back to turn 2.
    runner.finish();
    until_turn(&h, &id, |turn| {
        turn.input == json!({"n":3}) && turn.state.is_terminal()
    })
    .await;

    // Retrying after fallback returns the fallback turn with steer == None.
    let after_fallback = sessions
        .send(&h.principal(), &id, &second_msg)
        .await
        .unwrap();
    assert!(after_fallback.steer.is_none());
    assert_eq!(after_fallback.turn, 2);

    let mut conn = PgConnection::connect(&h.owner_url).await.unwrap();
    let events = daimyo_store::sessions::log_after(&mut conn, &id, 0, 200)
        .await
        .unwrap();
    let admitted = events.iter().find(|e| {
        e.data.get("action").and_then(Value::as_str) == Some("steer_admitted")
            && e.data.get("messageId").and_then(Value::as_str) == Some(steer.message_id.as_str())
    });
    assert_eq!(
        admitted
            .and_then(|e| e.data.get("turn"))
            .and_then(Value::as_u64),
        Some(1)
    );
    let delivered = events.iter().find(|e| {
        e.data.get("action").and_then(Value::as_str) == Some("steer_delivered")
            && e.data.get("messageId").and_then(Value::as_str) == Some(steer.message_id.as_str())
    });
    assert_eq!(
        delivered
            .and_then(|e| e.data.get("turn"))
            .and_then(Value::as_u64),
        Some(1)
    );
    let fallback = events.iter().find(|e| {
        e.data.get("action").and_then(Value::as_str) == Some("steer_fallback")
            && e.data.get("messageId").and_then(Value::as_str)
                == Some(second_steer.message_id.as_str())
    });
    let fallback = fallback.expect("steer_fallback session event");
    assert_eq!(
        fallback.data.get("fallbackTurn").and_then(Value::as_u64),
        Some(2)
    );
    assert_eq!(fallback.data.get("input"), Some(&json!({"n":3})));

    shutdown.cancel();
    engine.await.unwrap();
}
