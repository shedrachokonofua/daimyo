//! Session engine tests (§11a, plan Task C).
//!
//! These need the dev stack, like the run engine tests: each one migrates its
//! own database and drives a [`FakeBackend`].

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use daimyo_authz::Authorizer;
use daimyo_broker::{Broker, BrokerConfig, ModelKeyRequest, ModelKeys, StaticSecrets};
use daimyo_config::CompiledOperation;
use daimyo_engine::session::{CreateSession, SendMessage, SessionEngine, Sessions};
use daimyo_engine::{AuthzSource, EngineConfig, EngineDeps, Metrics};
use daimyo_identity::{LocalSigner, RunTokenIssuer, Signer};
use daimyo_launcher::{Backend, FakeBackend, Handle, LaunchError, LaunchSpec};
use daimyo_store::Store;
use daimyo_types::crd::{ConfigRef, GrantSpec, ModelGrant, OrgSpec, Quotas, Resources, SessionsSpec};
use daimyo_types::grants::SecretString;
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, SessionId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::ProblemKind;
use daimyo_types::session::SessionState;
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
    let name = format!("daimyo_test_{}", ulid::Ulid::generate().to_string().to_lowercase());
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
    async fn authorizer(&self, _org: &OrgName) -> Result<Arc<Authorizer>, daimyo_types::problem::Problem> {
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
            &url_for(&owner_url, "daimyo_api", owner_url.rsplit('/').next().unwrap()),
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
                runs: "seven30-runs".to_owned(),
            },
            quotas: Quotas { concurrent_runs: Some(10), concurrent_sandboxes: None, concurrent_sessions: Some(quota) },
            budget: Default::default(),
            storage: daimyo_types::crd::Storage { bucket: "daimyo-seven30".to_owned() },
            secrets: daimyo_types::crd::Secrets { openbao_path: "orgs/seven30".to_owned() },
            webhooks: Vec::new(),
            git: None,
        })
        .unwrap();
        if let Some(object) = spec.as_object_mut() {
            object.remove("git");
        }
        let mut conn = PgConnection::connect(&owner_url).await.expect("connect");
        daimyo_store::orgs::upsert(&mut conn, ORG, &spec, 1).await.expect("org");
        seed(&mut conn, &org, &project, idle, lifetime).await;
        conn.close().await.expect("close");

        let signer: Arc<dyn Signer> = Arc::new(LocalSigner::generate([org.clone()]));
        let issuer = Arc::new(RunTokenIssuer::new(Url::parse("https://daimyo.test").unwrap(), signer));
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
        Self { owner_url, deps, org }
    }

    fn sessions(&self) -> Sessions {
        Sessions::new(self.deps.clone())
    }

    fn principal(&self) -> Principal {
        Principal::User { org: self.org.clone(), id: "shdrch".to_owned(), groups: Vec::new() }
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
        let mut conn = PgConnection::connect(&self.owner_url).await.expect("connect");
        let row = daimyo_store::sessions::get(&mut conn, id).await.expect("get").expect("row");
        conn.close().await.expect("close");
        row
    }

    async fn until(&self, id: &SessionId, state: SessionState) -> daimyo_store::sessions::SessionRow {
        for _ in 0..200 {
            let row = self.row(id).await;
            if row.state == state {
                return row;
            }
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
        panic!("session {id} never reached {state:?}: {:?}", self.row(id).await.state)
    }
}

async fn seed(conn: &mut PgConnection, org: &OrgName, project: &ProjectName, idle: Duration, lifetime: Duration) {
    let compiled = daimyo_config::CompiledRevision {
        image: "registry.example/marrow@sha256:4f".to_owned(),
        contract: "v1".to_owned(),
        operations: vec![CompiledOperation {
            name: OperationName::new("say").unwrap(),
            input_schema: json!({"type": "object"}),
            output_schema: json!({"type": "object"}),
            deadline: None,
        }],
        resources: Resources { cpu: "1".into(), memory: "2Gi".into(), workspace: "4Gi".into() },
        grants: vec![GrantSpec {
            name: "models".into(),
            model: Some(ModelGrant { models: vec!["marrow-author".into()], budget_usd: Some(5.0) }),
            git: None,
            http: None,
        }],
        sandboxes: Vec::new(),
        calls: Vec::new(),
        config: ConfigRef { bundle: "marrow".into(), version: 7 },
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
            image: compiled.image.clone(),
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
                idle_ttl: Some(daimyo_types::crd::Duration::parse(&format!("{}s", idle.as_secs())).unwrap()),
                max_lifetime: Some(daimyo_types::crd::Duration::parse(&format!("{}s", lifetime.as_secs())).unwrap()),
            }),
        })
        .unwrap(),
        1,
    )
    .await
    .expect("agent");
    daimyo_store::revisions::insert(conn, org.as_str(), AGENT, "r-1", "hash", &serde_json::to_value(&compiled).unwrap())
        .await
        .expect("revision");
    daimyo_store::revisions::set_ready(conn, org.as_str(), AGENT, "r-1", true, &json!([])).await.expect("ready");
    daimyo_store::endpoints::upsert(conn, org.as_str(), AGENT, "stable", "r-1", None, None).await.expect("endpoint");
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
            .send(&principal, &created.id, &SendMessage { input: json!({"n": n}), interrupt: false, idempotency_key: n.to_string() })
            .await
            .expect("queued");
    }
    // The turns run in order against the one pod; each carries the session id.
    tokio::time::sleep(Duration::from_secs(3)).await;
    let turns = {
        let mut conn = PgConnection::connect(&harness.owner_url).await.unwrap();
        let rows = daimyo_store::sessions::turns(&mut conn, &created.id).await.unwrap();
        conn.close().await.unwrap();
        rows
    };
    assert_eq!(turns.len(), 3, "three turns were queued");
    assert!(turns.iter().all(|turn| turn.session_id.as_deref() == Some(created.id.as_str())));
    shutdown.cancel();
    engine.await.expect("stops");
}

#[tokio::test]
async fn a_second_hot_session_past_the_quota_is_rejected() {
    let harness = Harness::new(Duration::from_secs(600), Duration::from_secs(86_400), 1).await;
    let sessions = harness.sessions();
    let principal = harness.principal();
    sessions.create(&principal, &harness.create(None)).await.expect("first");
    let error = sessions.create(&principal, &harness.create(None)).await.expect_err("capped");
    assert_eq!(error.kind, ProblemKind::QuotaExceeded);
    assert_eq!(error.extra.get("limit").and_then(|value| value.as_str()), Some("sessions"));
}

#[tokio::test]
async fn closing_a_session_ends_it() {
    let harness = Harness::new(Duration::from_secs(600), Duration::from_secs(86_400), 5).await;
    let sessions = harness.sessions();
    let principal = harness.principal();
    let created = sessions.create(&principal, &harness.create(None)).await.expect("created");
    let closed = sessions.close(&principal, &created.id).await.expect("closed");
    assert_eq!(closed.state, SessionState::Closed);
    let error = sessions
        .send(&principal, &created.id, &SendMessage { input: json!({}), interrupt: false, idempotency_key: "x".into() })
        .await
        .expect_err("closed");
    assert_eq!(error.kind, ProblemKind::Conflict);
}

#[tokio::test]
async fn upgrade_pins_the_current_revision_for_the_next_cold_start() {
    let harness = Harness::new(Duration::from_secs(600), Duration::from_secs(86_400), 5).await;
    let sessions = harness.sessions();
    let principal = harness.principal();
    let created = sessions.create(&principal, &harness.create(None)).await.expect("created");
    assert_eq!(created.revision.to_string(), "r-1");
    let upgraded = sessions.upgrade(&principal, &created.id).await.expect("upgraded");
    // No newer revision exists, so the pin stays; the call is still allowed.
    assert_eq!(upgraded.revision.to_string(), "r-1");
}

#[tokio::test]
async fn an_idle_session_goes_cold() {
    let harness = Harness::new(Duration::from_secs(1), Duration::from_secs(86_400), 5).await;
    let sessions = harness.sessions();
    let created = sessions.create(&harness.principal(), &harness.create(None)).await.expect("created");
    let (engine, shutdown) = start(harness.deps.clone());
    let row = harness.until(&created.id, SessionState::Cold).await;
    assert!(row.pod_handle.is_none(), "the pod is finished");
    shutdown.cancel();
    engine.await.expect("stops");
}

#[tokio::test]
async fn a_session_past_its_lifetime_closes() {
    let harness = Harness::new(Duration::from_secs(600), Duration::from_secs(1), 5).await;
    let created = harness.sessions().create(&harness.principal(), &harness.create(None)).await.expect("created");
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
        let turns = daimyo_store::sessions::turns(&mut conn, &created.id).await.unwrap();
        conn.close().await.unwrap();
        if turns.iter().any(|turn| turn.state == daimyo_types::run::RunState::Running) {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    sessions
        .send(&principal, &created.id, &SendMessage { input: json!({"n": 2}), interrupt: true, idempotency_key: "next".into() })
        .await
        .expect("interrupts");
    tokio::time::sleep(Duration::from_secs(3)).await;
    let mut conn = PgConnection::connect(&harness.owner_url).await.unwrap();
    let turns = daimyo_store::sessions::turns(&mut conn, &created.id).await.unwrap();
    conn.close().await.unwrap();
    assert!(turns.iter().any(|turn| turn.state == daimyo_types::run::RunState::Canceled), "the running turn was canceled: {turns:?}");
    shutdown.cancel();
    engine.await.expect("stops");
}

#[tokio::test]
async fn a_crashed_engine_is_adopted() {
    let harness = Harness::new(Duration::from_secs(600), Duration::from_secs(86_400), 5).await;
    let created = harness.sessions().create(&harness.principal(), &harness.create(None)).await.expect("created");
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

#[allow(dead_code)]
fn _backend_trait_is_used(backend: &dyn Backend, spec: &LaunchSpec) -> Option<Handle> {
    let _ = (backend, spec, LaunchError::Handle(String::new()));
    None
}
