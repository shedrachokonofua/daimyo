//! Session engine tests (§11a, plan Task C).
//!
//! These need the dev stack, like the task engine tests: each one migrates its
//! own database and drives a [`FakeBackend`].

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
    ConfigRef, GrantSpec, ModelGrant, OrgSpec, Quotas, Resources, SessionsSpec,
};
use daimyo_types::events::CloudEvent;
use daimyo_types::grants::SecretString;
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, SessionId, TaskId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::ProblemKind;
use daimyo_types::session::SessionState;
use daimyo_types::task::{FailureReason, TaskState};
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

async fn fresh_database() -> String {
    let base = base_url();
    let name = format!(
        "daimyo_test_{}",
        ulid::Ulid::generate().to_string().to_lowercase()
    );
    let mut conn = PgConnection::connect(&base).await.expect("connect");
    sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
        .execute(&mut conn)
        .await
        .expect("create database");
    conn.close().await.expect("close");
    url_for(&base, "daimyo", &name)
}

struct Keys;

#[async_trait]
impl ModelKeys for Keys {
    async fn create(&self, _req: ModelKeyRequest) -> daimyo_broker::Result<(String, SecretString)> {
        Ok(("key-1".to_owned(), SecretString::new("sk-test")))
    }
    async fn delete(&self, _key_id: &str) -> daimyo_broker::Result<()> {
        Ok(())
    }
    async fn spend(&self, _key_id: &str) -> daimyo_broker::Result<Option<f64>> {
        Ok(Some(0.0))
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

/// One test's database and a session-enabled agent.
struct Harness {
    owner_url: String,
    deps: Arc<EngineDeps>,
    org: OrgName,
}

impl Harness {
    async fn new(idle: Duration, lifetime: Duration, quota: u32) -> Self {
        let owner_url = fresh_database().await;
        Store::migrate(&owner_url).await.expect("migrate");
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
        let org = OrgName::new(ORG).unwrap();
        let project = ProjectName::new(PROJECT).unwrap();

        let mut spec = serde_json::to_value(OrgSpec {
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
        })
        .unwrap();
        if let Some(object) = spec.as_object_mut() {
            object.remove("git");
        }
        let mut conn = PgConnection::connect(&owner_url).await.expect("connect");
        daimyo_store::orgs::upsert(&mut conn, ORG, &spec, 1)
            .await
            .expect("org");
        seed(&mut conn, &org, &project, idle, lifetime).await;
        conn.close().await.expect("close");

        let signer: Arc<dyn Signer> = Arc::new(LocalSigner::generate([org.clone()]));
        let issuer = Arc::new(TaskTokenIssuer::new(
            Url::parse("https://daimyo.test").unwrap(),
            signer,
        ));
        let broker = Arc::new(Broker::new(
            Arc::new(Keys),
            issuer,
            BrokerConfig::new(
                Url::parse("http://litellm.test").unwrap(),
                Url::parse("http://daimyo.test").unwrap(),
                Url::parse("http://git.test").unwrap(),
            ),
            Arc::new(StaticSecrets::new()),
        ));
        let deps = Arc::new(EngineDeps {
            store: store.share(),
            backend: Arc::new(FakeBackend::new()),
            broker,
            archive: None,
            metrics: Metrics::new(),
            a2a_http: reqwest::Client::new(),
            authz: Arc::new(Baseline(Arc::new(Authorizer::new(&[]).expect("baseline")))),
            cfg: EngineConfig {
                replica_id: format!("test-{}", ulid::Ulid::generate()),
                lease_ttl: Duration::from_secs(30),
                lease_renew: Duration::from_secs(5),
                poll_interval: Duration::from_millis(20),
                ..EngineConfig::default()
            },
            sandbox: None,
            workflow: None,
        });
        Self {
            owner_url,
            deps,
            org,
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
            org: self.org.clone(),
            project: ProjectName::new(PROJECT).unwrap(),
            agent: AgentName::new(AGENT).unwrap(),
            operation: OperationName::new("say").unwrap(),
            endpoint: None,
            idle_ttl: None,
            max_lifetime: None,
            message,
            idempotency_key: ulid::Ulid::generate().to_string(),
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
) {
    let compiled = daimyo_config::CompiledRevision {
        image: "registry.example/marrow@sha256:4f".to_owned(),
        harness: None,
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
        },
        grants: vec![GrantSpec {
            name: "models".into(),
            model: Some(ModelGrant {
                models: vec!["marrow-author".into()],
                budget_usd: Some(5.0),
            }),
            git: None,
            http: None,
            mcp: None,
        }],
        sandboxes: Vec::new(),
        calls: Vec::new(),
        config: Some(ConfigRef {
            bundle: "marrow".into(),
            version: 7,
        }),
        config_contents: json!({}),
        content_hash: "hash".into(),
    };
    daimyo_store::agents::upsert(
        conn,
        org.as_str(),
        project.as_str(),
        AGENT,
        &serde_json::to_value(daimyo_types::crd::AgentSpec {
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
            triggers: Vec::new(),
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
            }),
        })
        .unwrap(),
        1,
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
}

fn start(deps: Arc<EngineDeps>) -> (tokio::task::JoinHandle<()>, CancellationToken) {
    let shutdown = CancellationToken::new();
    let token = shutdown.clone();
    let handle = tokio::spawn(async move { SessionEngine::new(deps).run(token).await });
    (handle, shutdown)
}

#[tokio::test]
async fn create_makes_a_hot_session_and_three_turns_share_its_context() {
    let harness = Harness::new(Duration::from_secs(600), Duration::from_secs(86_400), 5).await;
    let sessions = harness.sessions();
    let principal = harness.principal();
    let created = sessions
        .create(&principal, &harness.create(Some(json!({"n": 1}))))
        .await
        .expect("created");
    assert_eq!(created.state, SessionState::Hot);
    assert_eq!(created.revision.to_string(), "r-1");

    let (engine, shutdown) = start(harness.deps.clone());
    for n in [2, 3] {
        sessions
            .send(
                &principal,
                &created.id,
                &SendMessage {
                    input: json!({"n": n}),
                    interrupt: false,
                    idempotency_key: n.to_string(),
                },
            )
            .await
            .expect("queued");
    }
    // The turns run in order against the one pod; each carries the session id.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let turns = {
        let mut conn = PgConnection::connect(&harness.owner_url).await.unwrap();
        let rows = daimyo_store::sessions::turns(&mut conn, &created.id)
            .await
            .unwrap();
        conn.close().await.unwrap();
        rows
    };
    assert_eq!(turns.len(), 3, "three turns were queued");
    assert!(
        turns
            .iter()
            .all(|turn| turn.session_id.as_deref() == Some(created.id.as_str()))
    );
    shutdown.cancel();
    engine.await.expect("stops");
}

#[tokio::test]
async fn a_second_hot_session_past_the_quota_is_rejected() {
    let harness = Harness::new(Duration::from_secs(600), Duration::from_secs(86_400), 1).await;
    let sessions = harness.sessions();
    let principal = harness.principal();
    sessions
        .create(&principal, &harness.create(None))
        .await
        .expect("first");
    let error = sessions
        .create(&principal, &harness.create(None))
        .await
        .expect_err("capped");
    assert_eq!(error.kind, ProblemKind::QuotaExceeded);
    assert_eq!(
        error.extra.get("limit").and_then(|value| value.as_str()),
        Some("sessions")
    );
}

#[tokio::test]
async fn closing_a_session_ends_it() {
    let harness = Harness::new(Duration::from_secs(600), Duration::from_secs(86_400), 5).await;
    let sessions = harness.sessions();
    let principal = harness.principal();
    let created = sessions
        .create(&principal, &harness.create(None))
        .await
        .expect("created");
    let closed = sessions
        .close(&principal, &created.id)
        .await
        .expect("closed");
    assert_eq!(closed.state, SessionState::Closed);
    let error = sessions
        .send(
            &principal,
            &created.id,
            &SendMessage {
                input: json!({}),
                interrupt: false,
                idempotency_key: "x".into(),
            },
        )
        .await
        .expect_err("closed");
    assert_eq!(error.kind, ProblemKind::Conflict);
}

#[tokio::test]
async fn closing_an_unsupervised_hot_session_deletes_its_pod_and_ends_its_turns() {
    let harness = Harness::new(Duration::from_secs(600), Duration::from_secs(86_400), 5).await;
    let backend = Arc::new(FakeBackend::new());
    let deps = deps_with(&harness, backend.clone(), false).await;
    let sessions = Sessions::new(deps.clone());
    let principal = harness.principal();
    let created = sessions
        .create(
            &principal,
            &harness.create(Some(json!({"sleepMs": 30_000, "n": 1}))),
        )
        .await
        .expect("created");
    send(&sessions, &harness, &created.id, 2).await;
    // The engine starts the pod and the first turn, then goes away: the
    // session stays hot with a pod, a running turn and a queued one.
    let (engine, shutdown) = start(deps);
    until_turn(&harness, &created.id, |turn| {
        numbered(turn, 1) && turn.state == TaskState::Running
    })
    .await;
    shutdown.cancel();
    engine.await.expect("stops");
    let handle = harness.row(&created.id).await.pod_handle.expect("a pod");

    let closed = sessions
        .close(&principal, &created.id)
        .await
        .expect("closed");
    assert_eq!(closed.state, SessionState::Closed);
    assert_eq!(
        backend.locate(&Handle(handle)).await.unwrap(),
        None,
        "the closing call deleted the pod"
    );
    let row = harness.row(&created.id).await;
    assert!(row.pod_handle.is_none(), "{row:?}");
    let mut conn = PgConnection::connect(&harness.owner_url).await.unwrap();
    let turns = daimyo_store::sessions::turns(&mut conn, &created.id)
        .await
        .unwrap();
    conn.close().await.unwrap();
    assert_eq!(turns.len(), 2);
    for turn in &turns {
        assert_eq!(turn.state, TaskState::Canceled, "{turn:?}");
    }
}

#[tokio::test]
async fn closing_a_hot_session_saves_its_workspace() {
    let harness = Harness::new(Duration::from_secs(600), Duration::from_secs(86_400), 5).await;
    let backend = Arc::new(FakeBackend::new());
    let deps = deps_with(&harness, backend.clone(), true).await;
    let sessions = Sessions::new(deps.clone());
    let principal = harness.principal();
    let created = sessions
        .create(&principal, &harness.create(Some(json!({"n": 1}))))
        .await
        .expect("created");
    let (engine, shutdown) = start(deps);
    until_turn(&harness, &created.id, |turn| {
        numbered(turn, 1) && turn.state.is_terminal()
    })
    .await;
    let handle = harness.row(&created.id).await.pod_handle.expect("a pod");

    sessions
        .close(&principal, &created.id)
        .await
        .expect("closed");
    let row = harness.row(&created.id).await;
    shutdown.cancel();
    engine.await.expect("stops");
    assert!(
        row.workspace_ref.is_some(),
        "close saved the workspace: {row:?}"
    );
    assert!(
        backend
            .execs()
            .iter()
            .any(|(_, argv)| argv[0] == daimyo_launcher::SIDECAR_BIN && argv[1] == "snapshot"),
        "{:?}",
        backend.execs()
    );
    assert_eq!(backend.locate(&Handle(handle)).await.unwrap(), None);
}

#[tokio::test]
async fn upgrade_pins_the_current_revision_for_the_next_cold_start() {
    let harness = Harness::new(Duration::from_secs(600), Duration::from_secs(86_400), 5).await;
    let sessions = harness.sessions();
    let principal = harness.principal();
    let created = sessions
        .create(&principal, &harness.create(None))
        .await
        .expect("created");
    assert_eq!(created.revision.to_string(), "r-1");
    let upgraded = sessions
        .upgrade(&principal, &created.id)
        .await
        .expect("upgraded");
    // No newer revision exists, so the pin stays; the call is still allowed.
    assert_eq!(upgraded.revision.to_string(), "r-1");
}

#[tokio::test]
async fn an_idle_session_goes_cold() {
    let harness = Harness::new(Duration::from_secs(1), Duration::from_secs(86_400), 5).await;
    let sessions = harness.sessions();
    let created = sessions
        .create(&harness.principal(), &harness.create(None))
        .await
        .expect("created");
    let (engine, shutdown) = start(harness.deps.clone());
    let row = harness.until(&created.id, SessionState::Cold).await;
    assert!(row.pod_handle.is_none(), "the pod is finished");
    shutdown.cancel();
    engine.await.expect("stops");
}

#[tokio::test]
async fn a_session_past_its_lifetime_closes() {
    let harness = Harness::new(Duration::from_secs(600), Duration::from_secs(1), 5).await;
    let created = harness
        .sessions()
        .create(&harness.principal(), &harness.create(None))
        .await
        .expect("created");
    let (engine, shutdown) = start(harness.deps.clone());
    harness.until(&created.id, SessionState::Closed).await;
    shutdown.cancel();
    engine.await.expect("stops");
}

#[tokio::test]
async fn an_interrupt_cancels_the_running_turn() {
    let harness = Harness::new(Duration::from_secs(600), Duration::from_secs(86_400), 5).await;
    let sessions = harness.sessions();
    let principal = harness.principal();
    let created = sessions
        .create(&principal, &harness.create(Some(json!({"sleepMs": 5000}))))
        .await
        .expect("created");
    let (engine, shutdown) = start(harness.deps.clone());
    for _ in 0..40 {
        let mut conn = PgConnection::connect(&harness.owner_url).await.unwrap();
        let turns = daimyo_store::sessions::turns(&mut conn, &created.id)
            .await
            .unwrap();
        conn.close().await.unwrap();
        if turns
            .iter()
            .any(|turn| turn.state == daimyo_types::task::TaskState::Running)
        {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    sessions
        .send(
            &principal,
            &created.id,
            &SendMessage {
                input: json!({"n": 2}),
                interrupt: true,
                idempotency_key: "next".into(),
            },
        )
        .await
        .expect("interrupts");
    tokio::time::sleep(Duration::from_secs(3)).await;
    let mut conn = PgConnection::connect(&harness.owner_url).await.unwrap();
    let turns = daimyo_store::sessions::turns(&mut conn, &created.id)
        .await
        .unwrap();
    conn.close().await.unwrap();
    assert!(
        turns
            .iter()
            .any(|turn| turn.state == daimyo_types::task::TaskState::Canceled),
        "the running turn was canceled: {turns:?}"
    );
    shutdown.cancel();
    engine.await.expect("stops");
}

#[tokio::test]
async fn a_turn_running_when_its_replica_dies_ends_lost_on_adoption() {
    let harness = Harness::new(Duration::from_secs(600), Duration::from_secs(86_400), 5).await;
    let backend = Arc::new(FakeBackend::new());
    let first = deps_with(&harness, backend.clone(), false).await;
    let sessions = Sessions::new(first.clone());
    let created = sessions
        .create(
            &harness.principal(),
            &harness.create(Some(json!({"sleepMs": 30_000, "n": 1}))),
        )
        .await
        .expect("created");
    let (engine, _shutdown) = start(first);
    until_turn(&harness, &created.id, |turn| {
        numbered(turn, 1) && turn.state == TaskState::Running
    })
    .await;
    // The replica dies mid-turn: no shutdown, no lease release. Its lease
    // then runs out.
    engine.abort();
    let _ = engine.await;
    let mut conn = PgConnection::connect(&harness.owner_url).await.unwrap();
    sqlx::query("UPDATE sessions SET lease_expires_at = now() - interval '1 second' WHERE id = $1")
        .bind(created.id.as_str())
        .execute(&mut conn)
        .await
        .unwrap();
    conn.close().await.unwrap();

    // Another replica adopts the session; the pod is still there.
    let second = deps_with(&harness, backend, false).await;
    let (engine, shutdown) = start(second);
    until_turn(&harness, &created.id, |turn| {
        numbered(turn, 1) && turn.state.is_terminal()
    })
    .await;
    send(&sessions, &harness, &created.id, 2).await;
    let turns = until_turn(&harness, &created.id, |turn| {
        numbered(turn, 2) && turn.state.is_terminal()
    })
    .await;
    shutdown.cancel();
    engine.await.expect("stops");
    let first = turns.iter().find(|turn| numbered(turn, 1)).unwrap();
    let second = turns.iter().find(|turn| numbered(turn, 2)).unwrap();
    assert_eq!(first.state, TaskState::Lost, "{first:?}");
    assert_eq!(first.failure_reason, Some(FailureReason::Lost), "{first:?}");
    assert_eq!(second.state, TaskState::Succeeded, "{second:?}");
}

#[tokio::test]
async fn a_crashed_engine_is_adopted() {
    let harness = Harness::new(Duration::from_secs(600), Duration::from_secs(86_400), 5).await;
    let created = harness
        .sessions()
        .create(&harness.principal(), &harness.create(None))
        .await
        .expect("created");
    let (engine, shutdown) = start(harness.deps.clone());
    tokio::time::sleep(Duration::from_millis(300)).await;
    shutdown.cancel();
    engine.await.expect("stops");
    // The lease died with the replica. A second replica adopts the session.
    let mut cfg = harness.deps.cfg.clone();
    cfg.replica_id = format!("adopt-{}", ulid::Ulid::generate());
    let deps = Arc::new(EngineDeps {
        store: harness.deps.store.share(),
        backend: harness.deps.backend.clone(),
        broker: harness.deps.broker.clone(),
        archive: None,
        metrics: Metrics::new(),
        a2a_http: reqwest::Client::new(),
        authz: harness.deps.authz.clone(),
        cfg,
        sandbox: None,
        workflow: None,
    });
    let (engine, shutdown) = start(deps);
    tokio::time::sleep(Duration::from_millis(500)).await;
    let row = harness.row(&created.id).await;
    assert_eq!(row.state, SessionState::Hot, "adoption keeps the session");
    shutdown.cancel();
    engine.await.expect("stops");
}

#[path = "agent.rs"]
mod agent;

/// A backend that records every launch spec and every agent message.
struct RecordingBackend {
    inner: FakeBackend,
    specs: std::sync::Mutex<Vec<LaunchSpec>>,
    seen: std::sync::Arc<std::sync::Mutex<Vec<daimyo_types::contract::TaskMessage>>>,
}

impl RecordingBackend {
    fn new() -> Arc<Self> {
        Arc::new(Self {
            inner: FakeBackend::new(),
            specs: std::sync::Mutex::new(Vec::new()),
            seen: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
        })
    }

    fn specs(&self) -> Vec<LaunchSpec> {
        self.specs.lock().expect("lock").clone()
    }

    fn messages(&self) -> Vec<daimyo_types::contract::TaskMessage> {
        self.seen.lock().expect("lock").clone()
    }
}

#[async_trait]
impl Backend for RecordingBackend {
    async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
        self.specs.lock().expect("lock").push(spec.clone());
        let (agent, seen) =
            agent::ScriptedAgent::spawn_recording(std::sync::Arc::clone(&self.seen)).await;
        let _ = seen;
        let (handle, _url) = self.inner.start(spec).await?;
        Ok((handle, agent.url().clone()))
    }
    async fn locate(&self, handle: &Handle) -> Result<Option<Url>, LaunchError> {
        self.inner.locate(handle).await
    }
    async fn finish(&self, handle: &Handle) -> Result<(), LaunchError> {
        self.inner.finish(handle).await
    }
    async fn exec_in_sidecar(
        &self,
        handle: &Handle,
        argv: &[String],
    ) -> Result<std::process::Output, LaunchError> {
        self.inner.exec_in_sidecar(handle, argv).await
    }
}

/// A backend serving the scripted agent, whose mode comes from the turn input.
struct BlockingBackend {
    url: Url,
}

#[async_trait]
impl Backend for BlockingBackend {
    async fn start(&self, _spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
        Ok((Handle(json!({"task": "blocked"})), self.url.clone()))
    }
    async fn locate(&self, _handle: &Handle) -> Result<Option<Url>, LaunchError> {
        Ok(Some(self.url.clone()))
    }
    async fn finish(&self, _handle: &Handle) -> Result<(), LaunchError> {
        Ok(())
    }
    async fn exec_in_sidecar(
        &self,
        _handle: &Handle,
        _argv: &[String],
    ) -> Result<std::process::Output, LaunchError> {
        Ok(std::process::Output {
            status: std::process::ExitStatus::default(),
            stdout: Vec::new(),
            stderr: Vec::new(),
        })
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
    let deadline = tokio::time::Instant::now() + limit;
    while tokio::time::Instant::now() < deadline {
        let mut conn = PgConnection::connect(&harness.owner_url).await.unwrap();
        let turns = daimyo_store::sessions::turns(&mut conn, id).await.unwrap();
        conn.close().await.unwrap();
        if turns.iter().any(&pred) {
            return turns;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    panic!("no turn matched")
}

#[tokio::test]
async fn a_message_sent_during_a_turn_runs_after_it() {
    let harness = Harness::new(Duration::from_secs(600), Duration::from_secs(86_400), 5).await;
    let sessions = harness.sessions();
    let principal = harness.principal();
    let created = sessions
        .create(
            &principal,
            &harness.create(Some(json!({"sleepMs": 1500, "n": 1}))),
        )
        .await
        .expect("created");
    let (engine, shutdown) = start(harness.deps.clone());
    until_turn(&harness, &created.id, |turn| {
        turn.state == daimyo_types::task::TaskState::Running
    })
    .await;
    sessions
        .send(
            &principal,
            &created.id,
            &SendMessage {
                input: json!({"n": 2}),
                interrupt: false,
                idempotency_key: "second".into(),
            },
        )
        .await
        .expect("queued");
    let turns = until_turn(&harness, &created.id, |turn| {
        turn.input.get("n").and_then(Value::as_i64) == Some(2) && turn.state.is_terminal()
    })
    .await;
    let order: Vec<_> = turns
        .iter()
        .map(|turn| turn.input.get("n").and_then(Value::as_i64))
        .collect();
    assert_eq!(order, vec![Some(1), Some(2)], "turns ran in queue order");
    shutdown.cancel();
    engine.await.expect("stops");
}

#[tokio::test]
async fn a_blocked_turn_ends_awaiting_input_and_the_reply_is_the_next_turn() {
    let harness = Harness::new(Duration::from_secs(600), Duration::from_secs(86_400), 5).await;
    let agent = agent::ScriptedAgent::spawn().await;
    let mut cfg = harness.deps.cfg.clone();
    cfg.replica_id = format!("blocked-{}", ulid::Ulid::generate());
    let deps = Arc::new(EngineDeps {
        store: harness.deps.store.share(),
        backend: Arc::new(BlockingBackend {
            url: agent.url().clone(),
        }),
        broker: harness.deps.broker.clone(),
        archive: None,
        metrics: Metrics::new(),
        a2a_http: reqwest::Client::new(),
        authz: harness.deps.authz.clone(),
        cfg,
        sandbox: None,
        workflow: None,
    });
    let sessions = Sessions::new(deps.clone());
    let principal = harness.principal();
    let created = sessions
        .create(
            &principal,
            &harness.create(Some(json!({"mode": "blocked"}))),
        )
        .await
        .expect("created");
    let (engine, shutdown) = start(deps);
    let turns = until_turn(&harness, &created.id, |turn| turn.state.is_terminal()).await;
    assert_eq!(turns[0].state, daimyo_types::task::TaskState::NeedsReview);
    assert_eq!(
        turns[0]
            .blocked
            .as_ref()
            .and_then(|b| b.get("reason"))
            .and_then(Value::as_str),
        Some("awaiting_input")
    );
    sessions
        .send(
            &principal,
            &created.id,
            &SendMessage {
                input: json!({"mode": "echo"}),
                interrupt: false,
                idempotency_key: "reply".into(),
            },
        )
        .await
        .expect("the reply is the next turn");
    let turns = until_turn(&harness, &created.id, |turn| {
        turn.input.get("mode").and_then(Value::as_str) == Some("echo") && turn.state.is_terminal()
    })
    .await;
    assert_eq!(turns.len(), 2, "the reply ran as the next turn");
    shutdown.cancel();
    engine.await.expect("stops");
}

#[tokio::test]
async fn a_cold_session_resumes_with_checkpoint_and_history() {
    let harness = Harness::new(Duration::from_secs(1), Duration::from_secs(86_400), 5).await;
    let stores = daimyo_archive::ObjectStores::new(&daimyo_archive::StorageConfig::from_env());
    let backend = RecordingBackend::new();
    let mut cfg = harness.deps.cfg.clone();
    cfg.replica_id = format!("resume-{}", ulid::Ulid::generate());
    let deps = Arc::new(EngineDeps {
        store: harness.deps.store.share(),
        backend: backend.clone(),
        broker: harness.deps.broker.clone(),
        archive: Some(Arc::new(daimyo_archive::TaskArchive::new(stores))),
        metrics: Metrics::new(),
        a2a_http: reqwest::Client::new(),
        authz: harness.deps.authz.clone(),
        cfg,
        sandbox: None,
        workflow: None,
    });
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

    let sessions = Sessions::new(deps.clone());
    let principal = harness.principal();
    let created = sessions
        .create(&principal, &harness.create(Some(json!({"n": 1}))))
        .await
        .expect("created");
    let mut conn = PgConnection::connect(&harness.owner_url).await.unwrap();
    daimyo_store::sessions::set_checkpoint(
        &mut conn,
        &created.id,
        &json!({"label": "noted", "state": {"count": 1}}),
    )
    .await
    .unwrap();
    // Bulk history past the 256 KiB resume cap: 300 finished turns with 2 KiB
    // inputs each. The resume must drop the oldest first.
    let mut conn = PgConnection::connect(&harness.owner_url).await.unwrap();
    let bulk = "x".repeat(2048);
    for n in 0..300 {
        let id = ulid::Ulid::generate().to_string();
        sqlx::query(sqlx::AssertSqlSafe(
            "INSERT INTO tasks (id, org_id, project, agent, operation, revision, state, input, trigger, principal, deadline, session_id, created_at) \
             VALUES ($1, 'seven30', 'marrow', 'marrow', 'say', 'r-1', 'succeeded', $2, '{\"kind\":\"api\",\"by\":\"user:shdrch\"}', 'user:shdrch', now() + interval '1 day', $3, now() - (interval '1 second' * $4))".to_owned(),
        ))
        .bind(&id)
        .bind(json!({"pad": bulk}))
        .bind(created.id.as_str())
        .bind(n + 10)
        .execute(&mut conn)
        .await
        .unwrap();
    }
    conn.close().await.unwrap();

    let (engine, shutdown) = start(deps.clone());
    harness.until(&created.id, SessionState::Cold).await;
    shutdown.cancel();
    engine.await.expect("stops");

    sessions
        .send(
            &principal,
            &created.id,
            &SendMessage {
                input: json!({"n": 2}),
                interrupt: false,
                idempotency_key: "resume".into(),
            },
        )
        .await
        .expect("resumed");
    let (engine, shutdown) = start(deps);
    until_turn(&harness, &created.id, |turn| {
        turn.input.get("n").and_then(Value::as_i64) == Some(2) && turn.state.is_terminal()
    })
    .await;
    shutdown.cancel();
    engine.await.expect("stops");

    let launches: Vec<_> = backend
        .specs()
        .into_iter()
        .filter(|spec| spec.restore.is_some())
        .collect();
    assert_eq!(launches.len(), 1, "the resume launch carried a restore URL");
    let resumed: Vec<_> = backend
        .messages()
        .into_iter()
        .filter_map(|message| message.task.session)
        .filter(|session| session.resumed)
        .collect();
    assert_eq!(
        resumed.len(),
        1,
        "one turn after the resume carries resumed=true"
    );
    assert_eq!(
        resumed[0].checkpoint.as_ref().map(|c| c.label.as_str()),
        Some("noted")
    );
    assert!(
        resumed[0].history.is_some(),
        "a resume carries the transcript"
    );
    let history = resumed[0].history.clone().unwrap();
    let bytes = serde_json::to_vec(&history).unwrap().len();
    assert!(
        bytes <= 256 * 1024,
        "history is capped at 256 KiB, got {bytes}"
    );
    let kept_bulk = history
        .iter()
        .filter(|entry| {
            entry
                .input
                .as_ref()
                .is_some_and(|input| input.get("pad").is_some())
        })
        .count();
    assert!(
        kept_bulk < 300,
        "the oldest bulk turns were dropped first, kept {kept_bulk}"
    );
}

struct Spendthrift;

#[async_trait]
impl ModelKeys for Spendthrift {
    async fn create(&self, _req: ModelKeyRequest) -> daimyo_broker::Result<(String, SecretString)> {
        Ok(("key-9".to_owned(), SecretString::new("sk-test")))
    }
    async fn delete(&self, _key_id: &str) -> daimyo_broker::Result<()> {
        Ok(())
    }
    async fn spend(&self, _key_id: &str) -> daimyo_broker::Result<Option<f64>> {
        Ok(Some(100.0))
    }
}

#[tokio::test]
async fn a_turn_past_its_model_budget_fails() {
    let harness = Harness::new(Duration::from_secs(600), Duration::from_secs(86_400), 5).await;
    let signer: Arc<dyn Signer> = Arc::new(LocalSigner::generate([harness.org.clone()]));
    let issuer = Arc::new(TaskTokenIssuer::new(
        Url::parse("https://daimyo.test").unwrap(),
        signer,
    ));
    let broker = Arc::new(Broker::new(
        Arc::new(Spendthrift),
        issuer,
        BrokerConfig::new(
            Url::parse("http://litellm.test").unwrap(),
            Url::parse("http://daimyo.test").unwrap(),
            Url::parse("http://git.test").unwrap(),
        ),
        Arc::new(StaticSecrets::new()),
    ));
    let mut cfg = harness.deps.cfg.clone();
    cfg.replica_id = format!("budget-{}", ulid::Ulid::generate());
    let deps = Arc::new(EngineDeps {
        store: harness.deps.store.share(),
        backend: Arc::new(FakeBackend::new()),
        broker,
        archive: None,
        metrics: Metrics::new(),
        a2a_http: reqwest::Client::new(),
        authz: harness.deps.authz.clone(),
        cfg,
        sandbox: None,
        workflow: None,
    });
    let sessions = Sessions::new(deps.clone());
    let principal = harness.principal();
    let created = sessions
        .create(&principal, &harness.create(Some(json!({}))))
        .await
        .expect("created");
    let (engine, shutdown) = start(deps);
    let turns = until_turn(&harness, &created.id, |turn| turn.state.is_terminal()).await;
    assert_eq!(turns[0].state, daimyo_types::task::TaskState::Failed);
    assert_eq!(
        turns[0].failure_reason,
        Some(daimyo_types::task::FailureReason::Budget)
    );
    shutdown.cancel();
    engine.await.expect("stops");
}

#[tokio::test]
async fn the_event_stream_opens_on_a_queued_turn() {
    use futures::StreamExt;

    let harness = Harness::new(Duration::from_secs(600), Duration::from_secs(86_400), 5).await;
    let sessions = harness.sessions();
    let principal = harness.principal();
    // No supervisor tasks: the turn stays `pending` forever, so the stream can
    // only see it if queueing itself is observable.
    let created = sessions
        .create(&principal, &harness.create(Some(json!({"hello": "world"}))))
        .await
        .expect("created");

    let mut stream = Box::pin(daimyo_engine::session::session_event_stream(
        harness.deps.store.share(),
        created.id.clone(),
        None,
    ));
    let first = tokio::time::timeout(Duration::from_secs(10), stream.next())
        .await
        .expect("the stream yields promptly")
        .expect("the stream stays open")
        .expect("no stream error");
    assert_eq!(first.sequence, 1, "the stream opens at sequence 1");
    assert_eq!(first.r#type, daimyo_types::events::SESSION_V1);
    let second = tokio::time::timeout(Duration::from_secs(10), stream.next())
        .await
        .expect("the queued turn follows")
        .expect("the stream stays open")
        .expect("no stream error");
    assert_eq!(second.sequence, 2);
    assert_eq!(second.r#type, daimyo_types::events::TASK_STATE_V1);
    assert_eq!(
        second.data.get("state").and_then(|state| state.as_str()),
        Some("pending"),
        "a queued turn is visible before any supervisor drives it"
    );
}

/// Every event the session stream yields until it has been quiet for 2 s.
async fn replay(harness: &Harness, id: &SessionId, after: Option<i64>) -> Vec<CloudEvent> {
    use futures::StreamExt;

    let mut stream = Box::pin(daimyo_engine::session::session_event_stream(
        harness.deps.store.share(),
        id.clone(),
        after,
    ));
    let mut events = Vec::new();
    while let Ok(Some(item)) = tokio::time::timeout(Duration::from_secs(2), stream.next()).await {
        events.push(item.expect("no stream error"));
    }
    events
}

/// The session's turns, oldest first.
async fn turn_ids(harness: &Harness, id: &SessionId) -> Vec<TaskId> {
    let mut conn = PgConnection::connect(&harness.owner_url).await.unwrap();
    let turns = daimyo_store::sessions::turns(&mut conn, id).await.unwrap();
    conn.close().await.unwrap();
    turns.iter().map(|turn| turn.task_id().unwrap()).collect()
}

/// Appends progress events `{"i": i}` for `range` to a turn's task, as the
/// supervisor relays agent events.
async fn progress(harness: &Harness, task: &TaskId, range: std::ops::Range<i64>) {
    let mut conn = PgConnection::connect(&harness.owner_url).await.unwrap();
    for i in range {
        daimyo_store::task_events::append_progress(
            &mut conn,
            task,
            CloudEvent::new(
                format!("/orgs/{ORG}/projects/{PROJECT}"),
                format!("agents/{AGENT}/tasks/{task}"),
                daimyo_types::events::TASK_EVENT_V1,
                0,
                json!({"i": i}),
            ),
            "daimyo.seven30.tasks.test",
        )
        .await
        .unwrap();
    }
    conn.close().await.unwrap();
}

fn progress_index(event: &CloudEvent) -> Option<i64> {
    (event.r#type == daimyo_types::events::TASK_EVENT_V1)
        .then(|| event.data["i"].as_i64())
        .flatten()
}

#[tokio::test]
async fn the_session_stream_replays_in_order_with_stable_ids() {
    let harness = Harness::new(Duration::from_secs(600), Duration::from_secs(86_400), 5).await;
    let sessions = harness.sessions();
    let created = sessions
        .create(&harness.principal(), &harness.create(Some(json!({"n": 1}))))
        .await
        .expect("created");
    let first = turn_ids(&harness, &created.id).await.remove(0);
    // Twelve events, so a sequence compared as text ("10" < "2") would show.
    progress(&harness, &first, 0..12).await;
    send(&sessions, &harness, &created.id, 2).await;
    // Events of turn 1 that land after turn 2 queued follow it in the log.
    progress(&harness, &first, 12..14).await;
    let second = turn_ids(&harness, &created.id).await.remove(1);

    let events = replay(&harness, &created.id, None).await;
    let sequences: Vec<i64> = events.iter().map(|event| event.sequence).collect();
    assert_eq!(sequences, (1..=events.len() as i64).collect::<Vec<_>>());
    assert_eq!(events.len(), 17, "{events:#?}");

    // The session's creation comes first; its subject is the resource path.
    assert_eq!(events[0].r#type, daimyo_types::events::SESSION_V1);
    assert_eq!(events[0].data["state"], "hot");
    assert_eq!(
        events[0].subject,
        format!("agents/{AGENT}/sessions/{}", created.id)
    );
    // Each queued turn carries its turn number and names its task.
    for (index, turn, task) in [(1, 1, &first), (14, 2, &second)] {
        assert_eq!(events[index].data["state"], "pending");
        assert_eq!(events[index].data["turn"], turn);
        assert_eq!(
            events[index].subject,
            format!("agents/{AGENT}/tasks/{task}")
        );
    }
    let order: Vec<i64> = events.iter().filter_map(progress_index).collect();
    assert_eq!(
        order,
        (0..14).collect::<Vec<_>>(),
        "turn events keep their order"
    );
    assert_eq!(progress_index(&events[13]), Some(11));
    assert_eq!(progress_index(&events[15]), Some(12));

    // A second read returns the same events: same ids, same times.
    let again = replay(&harness, &created.id, None).await;
    let key = |events: &[CloudEvent]| {
        events
            .iter()
            .map(|event| (event.id.clone(), event.time, event.sequence))
            .collect::<Vec<_>>()
    };
    assert_eq!(key(&again), key(&events));
    // A resume starts right after the event it names.
    let resumed = replay(&harness, &created.id, Some(5)).await;
    assert_eq!(key(&resumed), key(&events[5..]));
}

#[tokio::test]
async fn a_live_session_stream_delivers_every_event_then_ends_on_close() {
    use futures::StreamExt;

    let harness = Harness::new(Duration::from_secs(600), Duration::from_secs(86_400), 5).await;
    let sessions = harness.sessions();
    let created = sessions
        .create(&harness.principal(), &harness.create(Some(json!({"n": 1}))))
        .await
        .expect("created");
    let task = turn_ids(&harness, &created.id).await.remove(0);
    let mut stream = Box::pin(daimyo_engine::session::session_event_stream(
        harness.deps.store.share(),
        created.id.clone(),
        None,
    ));
    let mut seen = Vec::new();
    for _ in 0..2 {
        seen.push(
            tokio::time::timeout(Duration::from_secs(10), stream.next())
                .await
                .expect("the replay")
                .expect("open")
                .expect("no error"),
        );
    }
    progress(&harness, &task, 0..20).await;
    sessions
        .close(&harness.principal(), &created.id)
        .await
        .expect("closed");
    while let Some(item) = tokio::time::timeout(Duration::from_secs(10), stream.next())
        .await
        .expect("the stream ends after the close")
    {
        seen.push(item.expect("no error"));
    }
    let order: Vec<i64> = seen.iter().filter_map(progress_index).collect();
    assert_eq!(order, (0..20).collect::<Vec<_>>(), "every live event, once");
    let last = seen.last().expect("events");
    assert_eq!(last.r#type, daimyo_types::events::SESSION_V1);
    assert_eq!(last.data["state"], "closed");
    // The session's own events carry increasing per-session sequences.
    assert!(last.sequence > seen[0].sequence);
    let sequences: Vec<i64> = seen.iter().map(|event| event.sequence).collect();
    assert_eq!(sequences, (1..=seen.len() as i64).collect::<Vec<_>>());
}

#[tokio::test]
async fn a_closed_session_is_archived_with_its_transcript() {
    use object_store::ObjectStoreExt as _;

    let harness = Harness::new(Duration::from_secs(600), Duration::from_secs(86_400), 5).await;
    let deps = deps_with(&harness, Arc::new(FakeBackend::new()), true).await;
    let sessions = Sessions::new(deps.clone());
    let created = sessions
        .create(&harness.principal(), &harness.create(Some(json!({"n": 1}))))
        .await
        .expect("created");
    let task = turn_ids(&harness, &created.id).await.remove(0);
    progress(&harness, &task, 0..3).await;
    sessions
        .close(&harness.principal(), &created.id)
        .await
        .expect("closed");

    let row = harness.row(&created.id).await;
    let prefix = format!(
        "sessions/{PROJECT}/{AGENT}/{}/{}",
        row.created_at.format("%Y/%m"),
        created.id
    );
    let store = daimyo_archive::ObjectStores::new(&daimyo_archive::StorageConfig::from_env())
        .for_bucket("daimyo-dev")
        .expect("store");
    let read = |name: &'static str| {
        let store = store.clone();
        let key = format!("{prefix}/{name}");
        async move {
            store
                .get(&object_store::path::Path::from(key))
                .await
                .expect("the archive object exists")
                .bytes()
                .await
                .expect("body")
        }
    };
    let record: Value = serde_json::from_slice(&read("session.json").await).unwrap();
    assert_eq!(record["session"], created.id.to_string());
    assert_eq!(record["state"], "closed");
    assert_eq!(record["turns"][0]["turn"], 1);
    assert_eq!(record["turns"][0]["task"], task.to_string());
    assert_eq!(record["turns"][0]["state"], "canceled");

    let transcript: Vec<CloudEvent> = String::from_utf8(read("transcript.jsonl").await.to_vec())
        .unwrap()
        .lines()
        .map(|line| serde_json::from_str(line).unwrap())
        .collect();
    let streamed = replay(&harness, &created.id, None).await;
    assert_eq!(transcript, streamed, "the transcript is the session stream");
    assert_eq!(transcript.last().unwrap().data["state"], "closed");
}

#[allow(dead_code)]
fn _backend_trait_is_used(backend: &dyn Backend, spec: &LaunchSpec) -> Option<Handle> {
    let _ = (backend, spec, LaunchError::Handle(String::new()));
    None
}

/// Engine deps over the harness's store and broker with another backend,
/// under a fresh replica id. `archive` points the org at the dev bucket.
async fn deps_with(harness: &Harness, backend: Arc<dyn Backend>, archive: bool) -> Arc<EngineDeps> {
    let mut cfg = harness.deps.cfg.clone();
    cfg.replica_id = format!("replica-{}", ulid::Ulid::generate());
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
        backend,
        broker: harness.deps.broker.clone(),
        archive,
        metrics: Metrics::new(),
        a2a_http: reqwest::Client::new(),
        authz: harness.deps.authz.clone(),
        cfg,
        sandbox: None,
        workflow: None,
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
                idempotency_key: format!("turn-{n}"),
            },
        )
        .await
        .expect("queued");
}

fn numbered(turn: &daimyo_store::tasks::TaskRow, n: i64) -> bool {
    turn.input.get("n").and_then(Value::as_i64) == Some(n)
}

#[tokio::test]
async fn going_cold_runs_the_sidecar_binary_by_its_absolute_path() {
    let harness = Harness::new(Duration::from_secs(1), Duration::from_secs(86_400), 5).await;
    let backend = Arc::new(FakeBackend::new());
    let deps = deps_with(&harness, backend.clone(), true).await;
    let created = Sessions::new(deps.clone())
        .create(&harness.principal(), &harness.create(None))
        .await
        .expect("created");
    let (engine, shutdown) = start(deps);
    let row = harness.until(&created.id, SessionState::Cold).await;
    shutdown.cancel();
    engine.await.expect("stops");

    let execs = backend.execs();
    assert_eq!(execs.len(), 1, "{execs:?}");
    let argv = &execs[0].1;
    assert_eq!(argv[0], daimyo_launcher::SIDECAR_BIN, "{argv:?}");
    assert_eq!(argv[1], "snapshot", "{argv:?}");
    assert!(row.workspace_ref.is_some(), "the snapshot was recorded");
}

#[tokio::test]
async fn a_session_that_went_cold_is_supervised_again_by_the_same_engine() {
    let harness = Harness::new(Duration::from_secs(1), Duration::from_secs(86_400), 5).await;
    let sessions = harness.sessions();
    let created = sessions
        .create(&harness.principal(), &harness.create(Some(json!({"n": 1}))))
        .await
        .expect("created");
    let (engine, shutdown) = start(harness.deps.clone());
    harness.until(&created.id, SessionState::Cold).await;

    // The same engine, still running, must pick the warmed session up.
    send(&sessions, &harness, &created.id, 2).await;
    let turns = until_turn(&harness, &created.id, |turn| {
        numbered(turn, 2) && turn.state.is_terminal()
    })
    .await;
    shutdown.cancel();
    engine.await.expect("stops");
    let second = turns.iter().find(|turn| numbered(turn, 2)).unwrap();
    assert_eq!(second.state, TaskState::Succeeded, "{second:?}");
}

/// How [`FlakyBackend`] misbehaves.
#[derive(Clone, Copy)]
enum Flake {
    /// Every start is refused until [`FlakyBackend::free_quota`], as a full
    /// ResourceQuota refuses a pod.
    QuotaRejected,
    /// The first start hands back an address nothing listens on, so the
    /// supervisor's first turn fails mid-flight.
    Unreachable,
    /// The first sidecar exec fails, as a snapshot can.
    SnapshotFails,
    /// This replica cannot reach its pods at all: every start hands back a
    /// dead address and every locate fails.
    Partitioned,
}

/// A [`FakeBackend`] that fails as [`Flake`] says, then behaves.
struct FlakyBackend {
    inner: FakeBackend,
    flake: Flake,
    flaked: std::sync::atomic::AtomicBool,
    execs: std::sync::atomic::AtomicUsize,
    quota_full: std::sync::atomic::AtomicBool,
    starts: std::sync::atomic::AtomicUsize,
}

impl FlakyBackend {
    fn new(flake: Flake) -> Arc<Self> {
        Arc::new(Self {
            inner: FakeBackend::new(),
            flake,
            flaked: std::sync::atomic::AtomicBool::new(false),
            execs: std::sync::atomic::AtomicUsize::new(0),
            quota_full: std::sync::atomic::AtomicBool::new(true),
            starts: std::sync::atomic::AtomicUsize::new(0),
        })
    }

    /// Lets [`Flake::QuotaRejected`] starts through from now on.
    fn free_quota(&self) {
        self.quota_full
            .store(false, std::sync::atomic::Ordering::SeqCst);
    }

    /// How many starts were asked for.
    fn starts(&self) -> usize {
        self.starts.load(std::sync::atomic::Ordering::SeqCst)
    }

    /// True exactly once, for the first call of the flaky kind.
    fn flakes_now(&self, kind: Flake) -> bool {
        std::mem::discriminant(&self.flake) == std::mem::discriminant(&kind)
            && !self.flaked.swap(true, std::sync::atomic::Ordering::SeqCst)
    }
}

#[async_trait]
impl Backend for FlakyBackend {
    async fn start(&self, spec: &LaunchSpec) -> Result<(Handle, Url), LaunchError> {
        self.starts
            .fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if matches!(self.flake, Flake::QuotaRejected)
            && self.quota_full.load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(LaunchError::Handle(
                "pods \"task-x\" is forbidden: exceeded quota: qa-tasks, requested: requests.cpu=1"
                    .to_owned(),
            ));
        }
        let (handle, url) = self.inner.start(spec).await?;
        let partitioned = matches!(self.flake, Flake::Partitioned);
        if partitioned || self.flakes_now(Flake::Unreachable) {
            let closed = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
            let port = closed.local_addr().unwrap().port();
            drop(closed);
            return Ok((
                handle,
                Url::parse(&format!("http://127.0.0.1:{port}/")).unwrap(),
            ));
        }
        Ok((handle, url))
    }
    async fn locate(&self, handle: &Handle) -> Result<Option<Url>, LaunchError> {
        if matches!(self.flake, Flake::Partitioned) {
            return Err(LaunchError::Handle("apiserver unreachable".to_owned()));
        }
        self.inner.locate(handle).await
    }
    async fn finish(&self, handle: &Handle) -> Result<(), LaunchError> {
        self.inner.finish(handle).await
    }
    async fn exec_in_sidecar(
        &self,
        handle: &Handle,
        argv: &[String],
    ) -> Result<std::process::Output, LaunchError> {
        self.execs.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        if self.flakes_now(Flake::SnapshotFails) {
            return Err(LaunchError::Handle(
                "sidecar exited 1: upload refused".to_owned(),
            ));
        }
        self.inner.exec_in_sidecar(handle, argv).await
    }
}

#[tokio::test]
async fn a_failed_snapshot_is_retried_and_the_session_still_goes_cold() {
    let harness = Harness::new(Duration::from_secs(1), Duration::from_secs(86_400), 5).await;
    let backend = FlakyBackend::new(Flake::SnapshotFails);
    let deps = deps_with(&harness, backend.clone(), true).await;
    let created = Sessions::new(deps.clone())
        .create(&harness.principal(), &harness.create(None))
        .await
        .expect("created");
    let (engine, shutdown) = start(deps);
    let row = harness.until(&created.id, SessionState::Cold).await;
    shutdown.cancel();
    engine.await.expect("stops");
    assert_eq!(
        backend.execs.load(std::sync::atomic::Ordering::SeqCst),
        2,
        "the failed snapshot was retried once"
    );
    assert!(row.pod_handle.is_none(), "the pod is finished");
    assert!(row.workspace_ref.is_some(), "the retry saved the workspace");
}

#[tokio::test]
async fn a_supervisor_that_fails_mid_turn_lets_the_next_poll_run_the_queued_turn() {
    let harness = Harness::new(Duration::from_secs(600), Duration::from_secs(86_400), 5).await;
    let backend = FlakyBackend::new(Flake::Unreachable);
    let deps = deps_with(&harness, backend, false).await;
    let sessions = Sessions::new(deps.clone());
    let created = sessions
        .create(&harness.principal(), &harness.create(Some(json!({"n": 1}))))
        .await
        .expect("created");
    send(&sessions, &harness, &created.id, 2).await;
    let (engine, shutdown) = start(deps);
    let turns = until_turn(&harness, &created.id, |turn| {
        numbered(turn, 2) && turn.state.is_terminal()
    })
    .await;
    shutdown.cancel();
    engine.await.expect("stops");
    let first = turns.iter().find(|turn| numbered(turn, 1)).unwrap();
    let second = turns.iter().find(|turn| numbered(turn, 2)).unwrap();
    assert_eq!(
        first.state,
        TaskState::Lost,
        "the orphaned turn ends: {first:?}"
    );
    assert_eq!(second.state, TaskState::Succeeded, "{second:?}");
    assert_eq!(harness.row(&created.id).await.state, SessionState::Hot);
}

#[tokio::test]
async fn a_second_engine_supervises_a_session_whose_supervisor_failed() {
    let harness = Harness::new(Duration::from_secs(600), Duration::from_secs(86_400), 5).await;
    // Replica A launches the pod but can never reach it; replica B can.
    let first = deps_with(&harness, FlakyBackend::new(Flake::Partitioned), false).await;
    let second = deps_with(&harness, Arc::new(FakeBackend::new()), false).await;
    let sessions = Sessions::new(first.clone());
    let created = sessions
        .create(&harness.principal(), &harness.create(Some(json!({"n": 1}))))
        .await
        .expect("created");
    send(&sessions, &harness, &created.id, 2).await;
    let (engine_a, shutdown_a) = start(first);
    until_turn(&harness, &created.id, |turn| {
        numbered(turn, 1) && turn.state == TaskState::Starting
    })
    .await;
    let (engine_b, shutdown_b) = start(second);
    let turns = until_turn(&harness, &created.id, |turn| {
        numbered(turn, 2) && turn.state.is_terminal()
    })
    .await;
    shutdown_a.cancel();
    shutdown_b.cancel();
    engine_a.await.expect("stops");
    engine_b.await.expect("stops");
    let first = turns.iter().find(|turn| numbered(turn, 1)).unwrap();
    let second = turns.iter().find(|turn| numbered(turn, 2)).unwrap();
    assert_eq!(first.state, TaskState::Lost, "{first:?}");
    assert_eq!(second.state, TaskState::Succeeded, "{second:?}");
}

#[tokio::test]
async fn a_pod_the_quota_refuses_is_retried_until_it_starts() {
    let harness = Harness::new(Duration::from_secs(600), Duration::from_secs(86_400), 5).await;
    let backend = FlakyBackend::new(Flake::QuotaRejected);
    let deps = deps_with(&harness, backend.clone(), false).await;
    let created = Sessions::new(deps.clone())
        .create(&harness.principal(), &harness.create(Some(json!({"n": 1}))))
        .await
        .expect("created");
    let (engine, shutdown) = start(deps);
    tokio::time::sleep(Duration::from_millis(150)).await;
    backend.free_quota();
    let turns = until_turn(&harness, &created.id, |turn| {
        numbered(turn, 1) && turn.state.is_terminal()
    })
    .await;
    shutdown.cancel();
    engine.await.expect("stops");
    let first = turns.iter().find(|turn| numbered(turn, 1)).unwrap();
    assert_eq!(first.state, TaskState::Succeeded, "{first:?}");
    assert!(backend.starts() > 1, "the refused start was retried");
}

#[tokio::test]
async fn a_quota_that_stays_full_fails_the_turn_and_the_next_message_retries() {
    let harness = Harness::new(Duration::from_secs(600), Duration::from_secs(86_400), 5).await;
    let backend = FlakyBackend::new(Flake::QuotaRejected);
    let deps = deps_with(&harness, backend.clone(), false).await;
    let sessions = Sessions::new(deps.clone());
    let created = sessions
        .create(&harness.principal(), &harness.create(Some(json!({"n": 1}))))
        .await
        .expect("created");
    let (engine, shutdown) = start(deps);
    // Ten refused starts with a doubling backoff from the 20 ms poll.
    let turns = until_turn_within(&harness, &created.id, Duration::from_secs(40), |turn| {
        numbered(turn, 1) && turn.state.is_terminal()
    })
    .await;
    let first = turns.iter().find(|turn| numbered(turn, 1)).unwrap();
    assert_eq!(first.state, TaskState::Failed, "{first:?}");
    assert_eq!(
        first.failure_reason,
        Some(FailureReason::Start),
        "{first:?}"
    );
    assert_eq!(backend.starts(), 10, "every attempt was a start");
    let row = harness.until(&created.id, SessionState::Cold).await;
    assert!(
        row.pod_handle.is_none() && row.lease_owner.is_none(),
        "{row:?}"
    );

    // The quota freed up: the next message warms the session and runs.
    backend.free_quota();
    send(&sessions, &harness, &created.id, 2).await;
    let turns = until_turn(&harness, &created.id, |turn| {
        numbered(turn, 2) && turn.state.is_terminal()
    })
    .await;
    shutdown.cancel();
    engine.await.expect("stops");
    let second = turns.iter().find(|turn| numbered(turn, 2)).unwrap();
    assert_eq!(second.state, TaskState::Succeeded, "{second:?}");
}
