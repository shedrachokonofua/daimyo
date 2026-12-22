//! Memory store route tests (§11c.3).
//!
//! The fixture serves the same in-process OIDC issuer, store and engine the
//! API tests use, so the memory routes exercise the engine's store, version
//! and Cedar paths end to end. A task token's pinned revision carries the
//! memory mounts, so a read-only mount refuses writes exactly as the engine's
//! policy promises.
use std::collections::BTreeMap;
use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use axum::{Router, routing::get};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use daimyo_api::{ApiState, BaselineAuthz, router};
use daimyo_broker::{Broker, BrokerConfig, LiteLlm, StaticSecrets};
use daimyo_engine::{EngineConfig, EngineDeps};
use daimyo_events::{NatsConfig, NatsConn, NatsRouter};
use daimyo_identity::{LocalSigner, Signer, TaskClaims, TaskTokenIssuer};
use daimyo_launcher::FakeBackend;
use daimyo_store::Store;
use daimyo_types::crd::{AgentSpec, ConfigRef, OperationSpec, Resources, SchemaRef};
use daimyo_types::grants::SecretString;
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, TaskId};
use daimyo_types::memory::{MemoryAccess, MemoryMount};
use daimyo_types::principal::Actor;
use daimyo_types::task::{TriggerInfo, TriggerKind};
use http_body_util::BodyExt;
use p256::ecdsa::SigningKey;
use serde_json::{Value, json};
use tower::ServiceExt;
use url::Url;

/// The org the fixtures use.
const ORG: &str = "seven30";
/// A second org, so the fixture's signer covers a cross-org world.
const OTHER: &str = "other";
/// The project the agents belong to.
const PROJECT: &str = "marrow";
/// The agent with a read-only memory mount.
const AGENT: &str = "echo";
/// The operation the fixture's agents run.
const OPERATION: &str = "say";
/// The project of a custom dreamer a dream may name as its `agent`.
const DREAMER_PROJECT: &str = "dreamer";
/// The custom dreamer agent a dream names in the request.
const CUSTOM_DREAMER: &str = "custom-dreamer";
/// The model the fixture's built-in dreamer runs on (`[memory] dreamerModel`).
const DREAMER_MODEL: &str = "moira/flash";
/// The operation the dreamer runs.
const DREAM_OPERATION: &str = "dream";
/// The public base URL the API believes it serves.
const BASE_URL: &str = "http://127.0.0.1:8080";

/// The engine's config for the fixture: the built-in dreamer runs
/// `dreamer_model`, and the built-in observer `observer_model`, through a
/// pinned claude-code harness image (§11c.3). Recall embeds a question after
/// [`QUERY_PREFIX`] and orders its candidates with [`KeywordEmbedder`]'s
/// reranker, which keeps the order it is given unless a passage carries
/// [`RERANK_MARK`].
fn engine_config(dreamer_model: Option<&str>, observer_model: Option<&str>) -> EngineConfig {
    EngineConfig {
        memory_dreamer_model: dreamer_model.map(str::to_owned),
        memory_dreamer_budget_usd: 0.25,
        memory_observer_model: observer_model.map(str::to_owned),
        memory_embedding_query_prefix: Some(QUERY_PREFIX.to_owned()),
        memory_rerank_model: Some("test-reranker".to_owned()),
        dreamer_image: Some(format!(
            "registry.example/daimyo-harness-claude-code@sha256:{}",
            "a".repeat(64)
        )),
        ..EngineConfig::default()
    }
}

/// What the fixture's recall puts before a question it embeds.
const QUERY_PREFIX: &str = "asked: ";

/// A passage that carries this word is what the fixture's reranker puts
/// first.
const RERANK_MARK: &str = "pangolin";

/// A word a test puts in a question to find it among the texts
/// [`KeywordEmbedder`] was asked to embed, recorded in [`EMBEDDED`].
const TRACE_MARK: &str = "zebrafinch";

/// The texts holding [`TRACE_MARK`] that [`KeywordEmbedder`] has embedded.
static EMBEDDED: std::sync::Mutex<Vec<String>> = std::sync::Mutex::new(Vec::new());

/// The admin URL of the dev PostgreSQL.
fn database_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL")
        .unwrap_or_else(|_| "postgres://daimyo:daimyo@localhost:5432/daimyo".to_owned())
}

/// The NATS URL of the dev cluster.
fn nats_url() -> String {
    std::env::var("DAIMYO_TEST_NATS_URL").unwrap_or_else(|_| "nats://localhost:4222".to_owned())
}

/// The API pool's URL of the test database.
fn api_url(database: &str) -> String {
    database.replace("daimyo:daimyo@", "daimyo_api:daimyo@")
}

/// The engine pool's URL of the test database.
fn engine_url(database: &str) -> String {
    database.replace("daimyo:daimyo@", "daimyo_engine:daimyo@")
}

/// A launcher that refuses every task: these tests never drive workflows.
struct RefusingLauncher;

#[async_trait::async_trait]
impl daimyo_workflow::TaskLauncher for RefusingLauncher {
    async fn start_task(
        &self,
        _principal: &daimyo_types::principal::Principal,
        _req: daimyo_workflow::CreateTaskRequest,
    ) -> Result<daimyo_workflow::TaskRef, daimyo_types::problem::Problem> {
        Err(daimyo_types::problem::Problem::new(
            daimyo_types::problem::ProblemKind::Unavailable,
        ))
    }
    async fn task_state(
        &self,
        _run: &TaskId,
    ) -> Result<daimyo_workflow::TaskSnapshot, daimyo_types::problem::Problem> {
        Err(daimyo_types::problem::Problem::new(
            daimyo_types::problem::ProblemKind::Unavailable,
        ))
    }
    async fn cancel_task(
        &self,
        _principal: &daimyo_types::principal::Principal,
        _task: &TaskId,
    ) -> Result<(), daimyo_types::problem::Problem> {
        Err(daimyo_types::problem::Problem::new(
            daimyo_types::problem::ProblemKind::Unavailable,
        ))
    }
}

/// Workflow dependencies over `store` with the refusing launcher.
fn workflow_deps(store: &Store) -> Arc<daimyo_workflow::WorkflowDeps> {
    Arc::new(daimyo_workflow::WorkflowDeps {
        store: store.share(),
        tasks: Arc::new(RefusingLauncher),
        replica_id: "memory-test".to_owned(),
        secrets: Arc::new(daimyo_broker::StaticSecrets::new()),
        http: daimyo_workflow::default_call_http_client(),
        task_issuer: None,
    })
}

/// An in-process OIDC issuer that signs ES256 user tokens.
struct TestIssuer {
    /// The issuer's base URL.
    base: Url,
    /// The signing key.
    key: SigningKey,
}

/// The state the test issuer's handlers share.
struct IssuerState {
    /// The signing key the JWKS is derived from.
    key: SigningKey,
    /// The issuer URL the discovery document publishes.
    issuer: Url,
}

/// Serves the discovery document.
async fn discovery(
    axum::extract::State(state): axum::extract::State<Arc<IssuerState>>,
) -> axum::Json<Value> {
    let issuer = state.issuer.as_str().trim_end_matches('/');
    axum::Json(json!({ "issuer": issuer, "jwks_uri": format!("{issuer}/jwks.json") }))
}

/// Serves the JWKS.
async fn jwks(
    axum::extract::State(state): axum::extract::State<Arc<IssuerState>>,
) -> axum::Json<Value> {
    let point = state.key.verifying_key().to_sec1_point(false);
    axum::Json(json!({
        "keys": [{
            "kty": "EC",
            "crv": "P-256",
            "kid": "test",
            "alg": "ES256",
            "use": "sig",
            "x": URL_SAFE_NO_PAD.encode(point.x().unwrap()),
            "y": URL_SAFE_NO_PAD.encode(point.y().unwrap()),
        }]
    }))
}

impl TestIssuer {
    /// Spawns the issuer on a loopback port.
    async fn spawn() -> Self {
        use p256::elliptic_curve::Generate;
        let key = p256::ecdsa::SigningKey::generate();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("the issuer binds");
        let base = Url::parse(&format!(
            "http://127.0.0.1:{}",
            listener.local_addr().unwrap().port()
        ))
        .unwrap();
        let state = Arc::new(IssuerState {
            key: key.clone(),
            issuer: base.clone(),
        });
        let app = Router::new()
            .route("/.well-known/openid-configuration", get(discovery))
            .route("/jwks.json", get(jwks))
            .with_state(state);
        tokio::spawn(async move {
            axum::serve(listener, app).await.expect("the issuer serves");
        });
        Self { base, key }
    }

    /// The issuer URL.
    fn url(&self) -> &Url {
        &self.base
    }

    /// Mints a token for `user` with `groups`.
    fn token(&self, user: &str, groups: &[&str]) -> String {
        let header = URL_SAFE_NO_PAD.encode(
            serde_json::to_vec(&json!({"alg": "ES256", "typ": "JWT", "kid": "test"})).unwrap(),
        );
        let payload = URL_SAFE_NO_PAD.encode(
            serde_json::to_vec(&json!({
                "iss": self.base.as_str(),
                "aud": "daimyo",
                "sub": format!("user:{user}"),
                "preferred_username": user,
                "exp": chrono::Utc::now().timestamp() + 600,
                "groups": groups,
            }))
            .unwrap(),
        );
        let signing_input = format!("{header}.{payload}");
        let signature: p256::ecdsa::Signature =
            p256::ecdsa::signature::Signer::sign(&self.key, signing_input.as_bytes());
        format!(
            "{signing_input}.{}",
            URL_SAFE_NO_PAD.encode(signature.to_bytes())
        )
    }
}

/// The fixture's default signer: a local key for each test org.
fn default_signer() -> Arc<dyn Signer> {
    Arc::new(LocalSigner::generate([
        OrgName::new(ORG).unwrap(),
        OrgName::new(OTHER).unwrap(),
    ]))
}

/// A test fixture: a router, a store and a token minter.
struct Fixture {
    /// The axum router under test.
    app: Router,
    /// The store the fixture migrated.
    store: Store,
    /// The test issuer the fixture's user tokens come from.
    issuer: TestIssuer,
    /// The task-token issuer the fixture's task tokens come from.
    task_issuer: Arc<TaskTokenIssuer>,
    /// The engine the router runs over, for the loops a test drives directly.
    engine: Arc<EngineDeps>,
}

/// A deterministic embedder for the indexer tests. A text is placed on one of
/// three axes by the concept it names, so a query finds a document by meaning
/// and not by any word the two share.
struct KeywordEmbedder;

/// While set, [`KeywordEmbedder`] fails for a text that holds
/// [`OUTAGE_MARK`], the way an unreachable embedder does. Only the test that
/// sets it writes the mark, so the tests beside it are not touched.
static EMBEDDER_OUTAGE: std::sync::atomic::AtomicBool = std::sync::atomic::AtomicBool::new(false);

/// The word a text carries to be caught by [`EMBEDDER_OUTAGE`].
const OUTAGE_MARK: &str = "quokka-outage";

#[async_trait::async_trait]
impl daimyo_broker::Embedder for KeywordEmbedder {
    async fn embed(&self, _model: &str, input: &[String]) -> daimyo_broker::Result<Vec<Vec<f32>>> {
        if EMBEDDER_OUTAGE.load(std::sync::atomic::Ordering::SeqCst)
            && input.iter().any(|text| text.contains(OUTAGE_MARK))
        {
            return Err(daimyo_broker::BrokerError::Model(
                "the embedder is unreachable".to_owned(),
            ));
        }
        EMBEDDED.lock().expect("the record is not poisoned").extend(
            input
                .iter()
                .filter(|text| text.contains(TRACE_MARK))
                .cloned(),
        );
        Ok(input
            .iter()
            .map(|text| {
                let text = text.to_lowercase();
                let mut axis = vec![0.0_f32; 3];
                if ["deploy", "rollout", "release", "ship"]
                    .iter()
                    .any(|word| text.contains(word))
                {
                    axis[0] = 1.0;
                } else if ["billing", "invoice"]
                    .iter()
                    .any(|word| text.contains(word))
                {
                    axis[1] = 1.0;
                } else {
                    axis[2] = 1.0;
                }
                axis
            })
            .collect())
    }

    /// Keeps the order it is given, except that a passage carrying
    /// [`RERANK_MARK`] goes first.
    async fn rerank(
        &self,
        _model: &str,
        _query: &str,
        documents: &[String],
    ) -> daimyo_broker::Result<Vec<f64>> {
        Ok(documents
            .iter()
            .enumerate()
            .map(|(index, document)| {
                if document.contains(RERANK_MARK) {
                    1000.0
                } else {
                    -(index as f64)
                }
            })
            .collect())
    }
}

impl Fixture {
    /// Builds a fixture over a fresh database, authorizing with the baseline.
    async fn new() -> Self {
        Self::build(Arc::new(BaselineAuthz), Some(DREAMER_MODEL), None).await
    }

    /// Builds a fixture over a fresh database with no `[memory] dreamerModel`.
    async fn without_dreamer_model() -> Self {
        Self::build(Arc::new(BaselineAuthz), None, None).await
    }

    /// Builds a fixture over a fresh database whose server also names a
    /// `[memory] observerModel`.
    async fn with_observer() -> Self {
        Self::build(
            Arc::new(BaselineAuthz),
            Some(DREAMER_MODEL),
            Some(DREAMER_MODEL),
        )
        .await
    }

    /// Builds a fixture over a fresh database whose engine authorizes with
    /// `authz`.
    async fn with_authz(authz: Arc<dyn daimyo_engine::AuthzSource>) -> Self {
        Self::build(authz, Some(DREAMER_MODEL), None).await
    }

    /// Builds a fixture over a fresh database whose dreamer runs on
    /// `dreamer_model` and whose observer on `observer_model` (`None` leaves
    /// the built-in agent unconfigured).
    async fn build(
        authz: Arc<dyn daimyo_engine::AuthzSource>,
        dreamer_model: Option<&str>,
        observer_model: Option<&str>,
    ) -> Self {
        let admin = database_url();
        let database = daimyo_store::create_test_database(&admin)
            .await
            .expect("a test database is created");
        Store::migrate(&database).await.expect("migrations apply");
        let store = Store::connect(&api_url(&database), &engine_url(&database))
            .await
            .expect("the store connects");
        let issuer = TestIssuer::spawn().await;
        let signer = default_signer();
        let task_issuer = Arc::new(TaskTokenIssuer::new(
            Url::parse(BASE_URL).unwrap(),
            signer.clone(),
        ));
        seed(&store, issuer.url()).await;
        let nats = NatsRouter::connect(&NatsConfig {
            default: NatsConn {
                url: nats_url(),
                auth: daimyo_events::NatsAuth::None,
                tls: daimyo_events::NatsTls::from_test_env(),
            },
            orgs: Default::default(),
            streams: Default::default(),
        })
        .await
        .expect("nats connects");
        let broker = Arc::new(
            Broker::new(
                Arc::new(LiteLlm::new(
                    Url::parse("http://127.0.0.1:4000").unwrap(),
                    SecretString::new("sk-dev-placeholder-not-used"),
                )),
                task_issuer.clone(),
                BrokerConfig::new(
                    Url::parse("http://127.0.0.1:4000").unwrap(),
                    Url::parse(BASE_URL).unwrap(),
                    Url::parse("https://gitlab.home.shdr.ch").unwrap(),
                ),
                Arc::new(StaticSecrets::new()),
            )
            .with_embedder(Arc::new(KeywordEmbedder)),
        );
        let cfg = engine_config(dreamer_model, observer_model);
        let search = daimyo_engine::postgres_search_backend(store.share(), broker.clone(), &cfg);
        let deps = Arc::new(EngineDeps {
            store: store.share(),
            live: None,
            backend: Arc::new(FakeBackend::new()),
            broker,
            archive: Some(Arc::new(daimyo_archive::TaskArchive::new(
                daimyo_archive::ObjectStores::new(&daimyo_archive::StorageConfig::from_env()),
            ))),
            metrics: daimyo_engine::Metrics::new(),
            a2a_http: reqwest::Client::new(),
            authz,
            cfg,
            sandbox: None,
            workflow: None,
            search,
        });
        let kube = kube::Client::try_from(kube::Config::new("http://127.0.0.1:1".parse().unwrap()))
            .expect("a client that is never used for pod work");
        let sandbox = Arc::new(daimyo_sandbox::SandboxService::with_policies(
            kube,
            store.share(),
            daimyo_sandbox::SandboxConfig::default(),
            Arc::new(sandbox_policies()),
        ));
        let state = ApiState::new(
            deps.clone(),
            signer,
            nats,
            Url::parse(BASE_URL).unwrap(),
            sandbox,
            daimyo_api::WorkflowSetup {
                deps: workflow_deps(&store),
                authz: Arc::new(BaselineAuthz),
                secrets: Arc::new(StaticSecrets::new()),
            },
            None,
        )
        .await
        .expect("the api state builds");
        Self {
            app: router(state),
            store,
            issuer,
            task_issuer,
            engine: deps,
        }
    }

    /// Sends `request` and returns the response.
    async fn call(&self, request: Request<Body>) -> axum::response::Response {
        self.app
            .clone()
            .oneshot(request)
            .await
            .expect("the router answers")
    }

    /// A user token for `user`.
    fn token(&self, user: &str) -> String {
        self.issuer.token(user, &[])
    }

    /// A task token running `operation` for `agent` in `project`.
    async fn task_token(&self, project: &str, agent: &str, operation: &str) -> String {
        self.task_token_holding(project, agent, operation, &[])
            .await
    }

    /// A task token for a task whose caller attached `stores`, each with
    /// `read` or `write` (SPEC-0004): the rows a create with `memory` writes.
    async fn task_token_holding(
        &self,
        project: &str,
        agent: &str,
        operation: &str,
        stores: &[(&str, &str)],
    ) -> String {
        let task = TaskId::generate();
        let mut tx = self.store.engine_tx().await.expect("a transaction");
        for (store, access) in stores {
            daimyo_store::memory::attach(&mut tx, ORG, "task", task.as_str(), store, access, None)
                .await
                .expect("the attachment is recorded");
        }
        tx.commit().await.expect("the transaction commits");
        self.task_issuer
            .issue(TaskClaims {
                trust: Default::default(),
                org: OrgName::new(ORG).unwrap(),
                project: ProjectName::new(project).unwrap(),
                agent: AgentName::new(agent).unwrap(),
                workload: daimyo_types::workload::Workload::Task(task),
                revision: RevisionId::from_number(1).unwrap(),
                operation: OperationName::new(operation).unwrap(),
                trigger: TriggerInfo::new(TriggerKind::Api, "user:alice"),
                aud: "daimyo".to_owned(),
                exp: chrono::Utc::now() + chrono::Duration::minutes(10),
                act: Some(Actor::new("user:alice", None)),
                swarm: None,
            })
            .await
            .expect("a task token is issued")
    }
}

/// Permits every sandbox action for the fixture org, standing in for the org
/// `Policy` resources the baseline denies sandboxes without (§7.4).
fn sandbox_policies() -> daimyo_sandbox::StaticPolicies {
    daimyo_sandbox::StaticPolicies::empty()
        .with(
            ORG,
            "test-sandbox-create",
            r#"permit (principal, action == Action::"sandbox::create", resource is SandboxClass);"#,
        )
        .with(
            ORG,
            "test-sandbox-use",
            r#"permit (principal, action in [Action::"sandbox::use", Action::"sandbox::delete"], resource is Sandbox);"#,
        )
}

/// Writes the orgs, the project, the agents and their ready revisions.
async fn seed(store: &Store, issuer: &Url) {
    for org in [ORG, OTHER] {
        let name = OrgName::new(org).unwrap();
        let mut tx = store.org_tx(&name).await.expect("an org transaction");
        daimyo_store::orgs::upsert(
            &mut tx,
            org,
            &json!({
                "issuers": [{
                    "issuer": issuer.as_str(),
                    "audiences": ["daimyo"],
                    "principal": { "claim": "preferred_username", "prefix": "user:" },
                    "groups": { "claim": "groups" },
                }],
                "namespaces": { "config": format!("org-{org}"), "tasks": format!("{org}-tasks") },
                "quotas": { "concurrentTasks": 10 },
                "storage": { "bucket": "daimyo-dev" },
                "secrets": { "openbaoPath": format!("kv/daimyo/{org}") },
            }),
            1,
        )
        .await
        .expect("the org is written");
        tx.commit().await.expect("the org transaction commits");
    }
    let org = OrgName::new(ORG).unwrap();
    let mut tx = store.org_tx(&org).await.expect("an agent transaction");
    daimyo_store::projects::upsert(&mut tx, ORG, PROJECT, &json!({}), 1)
        .await
        .expect("the project is written");
    daimyo_store::projects::upsert(&mut tx, ORG, DREAMER_PROJECT, &json!({}), 1)
        .await
        .expect("the dreamer project is written");
    // Five agents: a read-only mount, a writable mount, a writable per-user
    // mount, a harbor mount the routes refuse, and a custom dreamer a dream may
    // name as its `agent`. The built-in dreamer has no agent object: it is
    // mirrored on the first dream (§11c.3).
    seed_agent(&mut tx, PROJECT, AGENT, OPERATION, &[read_mount("notes")]).await;
    seed_agent(
        &mut tx,
        PROJECT,
        "scribe",
        OPERATION,
        &[write_mount("notes")],
    )
    .await;
    seed_agent(&mut tx, PROJECT, "keeper", OPERATION, &[]).await;
    // An agent of marrow whose revision mounts a store of harbor: the routes
    // refuse it whatever its revision says, since a store is project-scoped.
    seed_agent(
        &mut tx,
        PROJECT,
        "harbor-scribe",
        OPERATION,
        &[write_mount("board")],
    )
    .await;
    seed_agent(
        &mut tx,
        DREAMER_PROJECT,
        CUSTOM_DREAMER,
        DREAM_OPERATION,
        &[write_mount("notes")],
    )
    .await;
    tx.commit().await.expect("the agent transaction commits");
}

/// Seeds one agent with a ready revision whose compiled form carries `mounts`.
async fn seed_agent(
    tx: &mut sqlx::PgConnection,
    project: &str,
    agent: &str,
    operation: &str,
    mounts: &[MemoryMount],
) {
    daimyo_store::agents::upsert(
        &mut *tx,
        ORG,
        project,
        agent,
        &serde_json::to_value(agent_spec(project, operation, mounts)).unwrap(),
        1,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .expect("the agent is written");
    daimyo_store::revisions::insert(
        &mut *tx,
        ORG,
        agent,
        "r-1",
        "hash",
        &compiled_revision(operation, mounts),
    )
    .await
    .expect("the revision is written");
    daimyo_store::revisions::set_ready(&mut *tx, ORG, agent, "r-1", true, &json!([]))
        .await
        .expect("the revision is ready");
    daimyo_store::endpoints::upsert(&mut *tx, ORG, agent, "stable", "r-1", None, None)
        .await
        .expect("the endpoint is written");
}

/// A read-only mount of `store`, listed in the agent's spec.
fn read_mount(store: &str) -> MemoryMount {
    MemoryMount {
        store: store.to_owned(),
        access: MemoryAccess::Read,
        instructions: Some("notes to read".to_owned()),
        description: None,
        scope: None,
    }
}

/// A writable mount of `store`, listed in the agent's spec.
fn write_mount(store: &str) -> MemoryMount {
    MemoryMount {
        store: store.to_owned(),
        access: MemoryAccess::Write,
        instructions: Some("notes to write".to_owned()),
        description: None,
        scope: None,
    }
}

/// The compiled revision the fixture stores, with `mounts` attached.
fn compiled_revision(operation: &str, mounts: &[MemoryMount]) -> Value {
    json!({
        "image": "registry.gitlab.home.shdr.ch/seven30/marrow@sha256:4f",
        "contract": "v1",
        "operations": [{
            "name": operation,
            "inputSchema": {
                "type": "object",
                "properties": { "text": { "type": "string" } },
            },
            "outputSchema": { "type": "object" },
        }],
        "resources": { "cpu": "1", "memory": "2Gi", "workspace": "4Gi" },
        "grants": [],
        "sandboxes": [],
        "calls": [],
        "config": { "bundle": "marrow", "version": 1 },
        "configContents": {},
        "contentHash": "hash",
        "memory": serde_json::to_value(mounts).unwrap(),
    })
}

/// The agent spec the fixture seeds.
fn agent_spec(project: &str, operation: &str, mounts: &[MemoryMount]) -> AgentSpec {
    AgentSpec {
        requirements: Vec::new(),
        trust: Default::default(),
        project: ProjectName::new(project).unwrap(),
        description: Some("An echo agent.".to_owned()),
        contract: "v1".to_owned(),
        image: Some("registry.gitlab.home.shdr.ch/seven30/marrow@sha256:4f".to_owned()),
        harness: None,
        resources: Resources {
            cpu: "1".to_owned(),
            memory: "2Gi".to_owned(),
            workspace: "4Gi".to_owned(),
            requests: None,
        },
        operations: vec![OperationSpec {
            name: OperationName::new(operation).unwrap(),
            input_schema: Some(SchemaRef::Inline(
                json!({
                    "type": "object",
                    "properties": { "text": { "type": "string" } },
                })
                .into(),
            )),
            output_schema: Some(SchemaRef::Inline(json!({ "type": "object" }).into())),
            deadline: None,
            prompt_template: None,
            harness: None,
        }],
        config: Some(ConfigRef {
            bundle: "marrow".to_owned(),
            version: 1,
        }),
        grants: Vec::new(),
        sandboxes: Vec::new(),
        calls: Vec::new(),
        triggers: Vec::new(),
        schedules: Vec::new(),
        endpoints: BTreeMap::new(),
        // An agent whose spec lists no store is the one a caller attaches a
        // person's store to (SPEC-0004). It serves sessions, so past
        // conversations can be filed with it.
        sessions: mounts
            .is_empty()
            .then(|| serde_json::from_value(json!({ "enabled": true })).unwrap()),
        durability: None,
        memory: mounts.to_vec(),
        mounts: Vec::new(),
        git: None,
    }
}

/// Builds a request with the given method, path, token and JSON body.
fn request(method: &str, path: &str, token: Option<&str>, body: Option<Value>) -> Request<Body> {
    let mut builder = Request::builder()
        .method(method)
        .uri(path)
        .header(header::CONTENT_TYPE, "application/json");
    if let Some(token) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    let body = body.map(|body| Body::from(serde_json::to_vec(&body).unwrap()));
    builder.body(body.unwrap_or_else(Body::empty)).unwrap()
}

/// Builds a request whose body is raw document text.
fn raw_request(method: &str, path: &str, token: &str, body: Vec<u8>) -> Request<Body> {
    Request::builder()
        .method(method)
        .uri(path)
        .header(header::CONTENT_TYPE, "text/plain; charset=utf-8")
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .body(Body::from(body))
        .unwrap()
}

/// Reads a response as JSON.
async fn json_body(response: axum::response::Response) -> Value {
    let bytes = response
        .into_body()
        .collect()
        .await
        .expect("the body is collected")
        .to_bytes();
    serde_json::from_slice(&bytes).expect("the body is JSON")
}

/// Reads a response body as bytes.
async fn raw_body(response: axum::response::Response) -> Vec<u8> {
    response
        .into_body()
        .collect()
        .await
        .expect("the body is collected")
        .to_bytes()
        .to_vec()
}

/// Asserts `response` is the RFC 9457 problem of `status` and `slug`.
async fn assert_problem(response: axum::response::Response, status: StatusCode, slug: &str) {
    assert_eq!(response.status(), status);
    assert_eq!(
        response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok()),
        Some("application/problem+json")
    );
    let body = json_body(response).await;
    assert_eq!(
        body.get("type").and_then(Value::as_str),
        Some(format!("https://daimyo.home.shdr.ch/errors/{slug}").as_str()),
        "{body}"
    );
    assert_eq!(
        body.get("status").and_then(Value::as_u64),
        Some(u64::from(status.as_u16()))
    );
}

/// The store route of `store`, with the org a user token must name.
fn store_url(store: &str) -> String {
    format!("/v1/memory-stores/{store}?org={ORG}")
}

/// The document route of `path` in `store`.
fn memory_url(store: &str, path: &str) -> String {
    format!("/v1/memory-stores/{store}/memories/{path}?org={ORG}")
}

/// Creates the store `name` in the fixture's project.
async fn create_store(fixture: &Fixture, token: &str, name: &str) -> Value {
    let created = fixture
        .call(request(
            "POST",
            &format!("/v1/orgs/{ORG}/memory-stores"),
            Some(token),
            Some(json!({ "name": name, "project": PROJECT })),
        ))
        .await;
    assert_eq!(created.status(), StatusCode::OK);
    json_body(created).await
}

/// Writes `text` at `path`, returning the document of the new version.
async fn write_doc(fixture: &Fixture, token: &str, store: &str, path: &str, text: &str) -> Value {
    let written = fixture
        .call(raw_request(
            "PUT",
            &memory_url(store, path),
            token,
            text.as_bytes().to_vec(),
        ))
        .await;
    assert_eq!(written.status(), StatusCode::OK);
    json_body(written).await
}

#[tokio::test]
async fn a_store_is_created_read_and_deleted() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let created = fixture
        .call(request(
            "POST",
            &format!("/v1/orgs/{ORG}/memory-stores"),
            Some(&token),
            Some(json!({
                "name": "scratch",
                "project": PROJECT,
                "description": "team notes",
                "search": false,
            })),
        ))
        .await;
    assert_eq!(created.status(), StatusCode::OK);
    let body = json_body(created).await;
    assert_eq!(body["name"], json!("scratch"), "{body}");
    assert_eq!(body["org"], json!(ORG), "{body}");
    assert_eq!(body["project"], json!(PROJECT), "{body}");
    assert_eq!(body["search"], json!(false), "{body}");
    assert_eq!(body["documents"], json!(0), "{body}");

    // A name the org already has is a conflict, not a takeover.
    let again = fixture
        .call(request(
            "POST",
            &format!("/v1/orgs/{ORG}/memory-stores"),
            Some(&token),
            Some(json!({ "name": "scratch", "project": PROJECT })),
        ))
        .await;
    assert_problem(again, StatusCode::CONFLICT, "conflict").await;

    let fetched = fixture
        .call(request("GET", &store_url("scratch"), Some(&token), None))
        .await;
    assert_eq!(fetched.status(), StatusCode::OK);
    let body = json_body(fetched).await;
    assert_eq!(body["createdBy"], json!("user:alice"), "{body}");
    assert_eq!(body["documents"], json!(0), "{body}");

    let listed = fixture
        .call(request(
            "GET",
            &format!("/v1/orgs/{ORG}/memory-stores"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(listed.status(), StatusCode::OK);
    let body = json_body(listed).await;
    assert_eq!(body["items"].as_array().expect("items").len(), 1, "{body}");
    assert_eq!(body["items"][0]["name"], json!("scratch"), "{body}");

    let deleted = fixture
        .call(request("DELETE", &store_url("scratch"), Some(&token), None))
        .await;
    assert_eq!(deleted.status(), StatusCode::NO_CONTENT);
    let gone = fixture
        .call(request("GET", &store_url("scratch"), Some(&token), None))
        .await;
    assert_problem(gone, StatusCode::NOT_FOUND, "not-found").await;
}

#[tokio::test]
async fn a_document_is_written_read_and_versioned() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    create_store(&fixture, &token, "notes").await;

    let first = write_doc(&fixture, &token, "notes", "todo.md", "first").await;
    assert_eq!(first["path"], json!("todo.md"), "{first}");
    assert_eq!(first["version"], json!(1), "{first}");

    let read = fixture
        .call(request(
            "GET",
            &memory_url("notes", "todo.md"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(read.status(), StatusCode::OK);
    assert_eq!(raw_body(read).await, b"first".to_vec());

    // A second write is version 2, and version 1 still reads back.
    let second = write_doc(&fixture, &token, "notes", "todo.md", "second").await;
    assert_eq!(second["version"], json!(2), "{second}");

    let old = fixture
        .call(request(
            "GET",
            &format!("{}&version=1", memory_url("notes", "todo.md")),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(old.status(), StatusCode::OK);
    assert_eq!(raw_body(old).await, b"first".to_vec());

    let versions = fixture
        .call(request(
            "GET",
            &format!("/v1/memory-stores/notes/versions?org={ORG}&path=todo.md"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(versions.status(), StatusCode::OK);
    let body = json_body(versions).await;
    let items = body["items"].as_array().expect("items");
    assert_eq!(items.len(), 2, "{body}");
    assert_eq!(items[0]["version"], json!(2), "{body}");
    assert_eq!(items[1]["version"], json!(1), "{body}");
    assert_eq!(body["nextCursor"], Value::Null, "{body}");
}

#[tokio::test]
async fn restore_records_a_new_version_of_the_old_content() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    create_store(&fixture, &token, "notes").await;
    write_doc(&fixture, &token, "notes", "todo.md", "first").await;
    write_doc(&fixture, &token, "notes", "todo.md", "second").await;

    let restored = fixture
        .call(request(
            "POST",
            &format!("/v1/memory-stores/notes/restore?org={ORG}"),
            Some(&token),
            Some(json!({ "path": "todo.md", "version": 1 })),
        ))
        .await;
    assert_eq!(restored.status(), StatusCode::OK);
    let body = json_body(restored).await;
    assert_eq!(
        body["version"],
        json!(3),
        "a restore records a new version: {body}"
    );

    let read = fixture
        .call(request(
            "GET",
            &memory_url("notes", "todo.md"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(raw_body(read).await, b"first".to_vec());

    // The history keeps every version: nothing was rewritten.
    let versions = fixture
        .call(request(
            "GET",
            &format!("/v1/memory-stores/notes/versions?org={ORG}&path=todo.md"),
            Some(&token),
            None,
        ))
        .await;
    let body = json_body(versions).await;
    assert_eq!(body["items"].as_array().expect("items").len(), 3, "{body}");
}

#[tokio::test]
async fn a_deleted_document_reads_as_gone() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    create_store(&fixture, &token, "notes").await;
    write_doc(&fixture, &token, "notes", "todo.md", "first").await;

    let deleted = fixture
        .call(request(
            "DELETE",
            &memory_url("notes", "todo.md"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(deleted.status(), StatusCode::NO_CONTENT);

    let gone = fixture
        .call(request(
            "GET",
            &memory_url("notes", "todo.md"),
            Some(&token),
            None,
        ))
        .await;
    assert_problem(gone, StatusCode::NOT_FOUND, "not-found").await;

    // The deletion is itself a version of the document's history.
    let versions = fixture
        .call(request(
            "GET",
            &format!("/v1/memory-stores/notes/versions?org={ORG}&path=todo.md"),
            Some(&token),
            None,
        ))
        .await;
    let body = json_body(versions).await;
    assert_eq!(body["items"].as_array().expect("items").len(), 2, "{body}");
    assert_eq!(body["items"][0]["deleted"], json!(true), "{body}");
}

#[tokio::test]
async fn memories_list_filters_and_pages() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    create_store(&fixture, &token, "notes").await;
    write_doc(&fixture, &token, "notes", "notes/alpha.md", "alpha").await;
    write_doc(&fixture, &token, "notes", "notes/beta.md", "beta").await;
    write_doc(&fixture, &token, "notes", "todo.md", "todo").await;

    let listed = fixture
        .call(request(
            "GET",
            &format!("/v1/memory-stores/notes/memories?org={ORG}"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(listed.status(), StatusCode::OK);
    let body = json_body(listed).await;
    assert_eq!(body["items"].as_array().expect("items").len(), 3, "{body}");

    let prefix = fixture
        .call(request(
            "GET",
            &format!("/v1/memory-stores/notes/memories?org={ORG}&path_prefix=notes"),
            Some(&token),
            None,
        ))
        .await;
    let body = json_body(prefix).await;
    assert_eq!(body["items"].as_array().expect("items").len(), 2, "{body}");

    // A page of one carries the cursor of the next.
    let page = fixture
        .call(request(
            "GET",
            &format!("/v1/memory-stores/notes/memories?org={ORG}&limit=1"),
            Some(&token),
            None,
        ))
        .await;
    let body = json_body(page).await;
    assert_eq!(body["items"].as_array().expect("items").len(), 1, "{body}");
    let cursor = body["nextCursor"].as_str().expect("nextCursor").to_owned();
    let next = fixture
        .call(request(
            "GET",
            &format!("/v1/memory-stores/notes/memories?org={ORG}&limit=1&cursor={cursor}"),
            Some(&token),
            None,
        ))
        .await;
    let body = json_body(next).await;
    let items = body["items"].as_array().expect("items");
    assert_eq!(items.len(), 1, "{body}");
    assert_eq!(items[0]["path"], json!("notes/beta.md"), "{body}");

    // `depth` folds the deeper documents into their directory.
    let folded = fixture
        .call(request(
            "GET",
            &format!("/v1/memory-stores/notes/memories?org={ORG}&depth=1"),
            Some(&token),
            None,
        ))
        .await;
    let body = json_body(folded).await;
    let items = body["items"].as_array().expect("items");
    assert_eq!(items.len(), 2, "{body}");
    assert_eq!(items[0]["path"], json!("notes/"), "{body}");
    assert_eq!(items[0]["dir"], json!(true), "{body}");
    assert_eq!(items[1]["path"], json!("todo.md"), "{body}");
}

/// Creates the store `name` owned by `owner` (a `sub` or a bare name), as
/// `token` (SPEC-0004).
async fn create_owned_store(fixture: &Fixture, token: &str, name: &str, owner: &str) -> Value {
    let created = fixture
        .call(request(
            "POST",
            &format!("/v1/orgs/{ORG}/memory-stores"),
            Some(token),
            Some(json!({ "name": name, "project": PROJECT, "owner": owner })),
        ))
        .await;
    assert_eq!(created.status(), StatusCode::OK);
    json_body(created).await
}

/// A person's memory is a store of its own (SPEC-0004): a store created with
/// an owner is that person's alone, whichever spelling of the person the
/// create names. Another person can neither read, list nor write it, nor
/// make a store in someone else's name, and the listing carries who wrote
/// each document, as its versions do.
#[tokio::test]
async fn a_store_with_an_owner_is_that_persons_alone() {
    let fixture = Fixture::new().await;
    let alice = fixture.token("alice");
    let bob = fixture.token("bob");
    // The sub spelling and the bare person name are one owner.
    let created = create_owned_store(&fixture, &alice, "notes-alice", "user:alice").await;
    assert_eq!(created["owner"], json!("alice"), "{created}");
    let written = fixture
        .call(raw_request(
            "PUT",
            &memory_url("notes-alice", "todo.md"),
            &alice,
            b"mine".to_vec(),
        ))
        .await;
    assert_eq!(written.status(), StatusCode::OK);
    let body = json_body(written).await;
    assert_eq!(body["author"], json!("user:alice"), "{body}");
    let edited = fixture
        .call(raw_request(
            "PUT",
            &memory_url("notes-alice", "todo.md"),
            &alice,
            b"mine again".to_vec(),
        ))
        .await;
    let body = json_body(edited).await;
    assert_eq!(body["version"], json!(2), "{body}");
    // The listing carries the attribution the versions do.
    let listed = fixture
        .call(request(
            "GET",
            &format!("/v1/memory-stores/notes-alice/memories?org={ORG}"),
            Some(&alice),
            None,
        ))
        .await;
    let body = json_body(listed).await;
    let items = body["items"].as_array().expect("items");
    assert_eq!(items.len(), 1, "{body}");
    assert_eq!(items[0]["path"], json!("todo.md"), "{body}");
    assert_eq!(items[0]["author"], json!("user:alice"), "{body}");
    assert_eq!(items[0]["taskId"], Value::Null, "{body}");
    assert_eq!(items[0]["sessionId"], Value::Null, "{body}");
    // Bob may neither read, list nor write alice's store.
    let read = fixture
        .call(request(
            "GET",
            &memory_url("notes-alice", "todo.md"),
            Some(&bob),
            None,
        ))
        .await;
    assert_problem(read, StatusCode::FORBIDDEN, "policy-denied").await;
    let listed = fixture
        .call(request(
            "GET",
            &format!("/v1/memory-stores/notes-alice/memories?org={ORG}"),
            Some(&bob),
            None,
        ))
        .await;
    assert_problem(listed, StatusCode::FORBIDDEN, "policy-denied").await;
    let theirs = fixture
        .call(raw_request(
            "PUT",
            &memory_url("notes-alice", "todo.md"),
            &bob,
            b"theirs".to_vec(),
        ))
        .await;
    assert_problem(theirs, StatusCode::FORBIDDEN, "policy-denied").await;
    // Nor may he make a store in her name.
    let squatted = fixture
        .call(request(
            "POST",
            &format!("/v1/orgs/{ORG}/memory-stores"),
            Some(&bob),
            Some(json!({ "name": "notes-alice-2", "project": PROJECT, "owner": "alice" })),
        ))
        .await;
    assert_problem(squatted, StatusCode::FORBIDDEN, "policy-denied").await;
    // Bob's own store is his, and alice's is untouched by it.
    create_owned_store(&fixture, &bob, "notes-bob", "bob").await;
    let own = fixture
        .call(raw_request(
            "PUT",
            &memory_url("notes-bob", "todo.md"),
            &bob,
            b"bob's".to_vec(),
        ))
        .await;
    let body = json_body(own).await;
    assert_eq!(body["version"], json!(1), "{body}");
    let listed = fixture
        .call(request(
            "GET",
            &format!("/v1/memory-stores/notes-alice/memories?org={ORG}"),
            Some(&alice),
            None,
        ))
        .await;
    let body = json_body(listed).await;
    let items = body["items"].as_array().expect("items");
    assert_eq!(items.len(), 1, "{body}");
    assert_eq!(items[0]["version"], json!(2), "{body}");
    // A request that still names a person inside a store is told the
    // parameter is gone, not served from the wrong place.
    let named = fixture
        .call(request(
            "GET",
            &format!("/v1/memory-stores/notes-alice/memories?org={ORG}&user=alice"),
            Some(&alice),
            None,
        ))
        .await;
    assert_problem(named, StatusCode::UNPROCESSABLE_ENTITY, "invalid-input").await;
}

/// The stores a task or a session of `kind` holds through an attachment.
async fn attached(
    fixture: &Fixture,
    kind: &str,
    id: &str,
) -> Vec<(String, String, Option<String>)> {
    let mut tx = fixture.store.engine_tx().await.expect("a transaction");
    daimyo_store::memory::attachments(&mut tx, ORG, kind, id)
        .await
        .expect("the attachments read")
        .into_iter()
        .map(|row| (row.store, row.access, row.instructions))
        .collect()
}

/// Whoever creates a session or a task names the stores it gets
/// (SPEC-0004): each must exist, belong to the agent's project and be the
/// caller's to attach with the access asked for. Nothing is created by
/// attaching, and a refused attachment creates no session.
#[tokio::test]
async fn a_caller_attaches_stores_when_it_creates_a_session_or_a_task() {
    let fixture = Fixture::new().await;
    let alice = fixture.token("alice");
    let bob = fixture.token("bob");
    create_store(&fixture, &alice, "notes").await;
    create_owned_store(&fixture, &alice, "notes-alice", "alice").await;
    let create = |token: String, key: &'static str, memory: Value| {
        let fixture = &fixture;
        async move {
            let mut request = request(
                "POST",
                &format!("/v1/orgs/{ORG}/projects/{PROJECT}/agents/keeper/sessions"),
                Some(&token),
                Some(json!({ "operation": OPERATION, "memory": memory })),
            );
            request
                .headers_mut()
                .insert("idempotency-key", key.parse().expect("a header value"));
            fixture.call(request).await
        }
    };

    // Her own store by name alone is attached with the most she may have,
    // and the shared one read-only with instructions, as she asked.
    let created = create(
        alice.clone(),
        "k-1",
        json!([
            "notes-alice",
            { "store": "notes", "access": "read", "instructions": "House rules." },
        ]),
    )
    .await;
    let status = created.status();
    let body = json_body(created).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let session = body["id"].as_str().expect("a session id").to_owned();
    assert_eq!(
        attached(&fixture, "session", &session).await,
        [
            (
                "notes".to_owned(),
                "read".to_owned(),
                Some("House rules.".to_owned())
            ),
            ("notes-alice".to_owned(), "write".to_owned(), None),
        ]
    );
    // What the session's pod may reach is exactly what it holds: it writes
    // her store through the sync, and the store it holds read-only refuses.
    let pod = session_token(&fixture, &session, "keeper", OPERATION).await;
    let sync = |store: &'static str| {
        let fixture = &fixture;
        let pod = pod.clone();
        async move {
            fixture
                .call(request(
                    "POST",
                    &format!("/v1/memory-stores/{store}:sync?org={ORG}"),
                    Some(&pod),
                    Some(json!({ "changes": [] })),
                ))
                .await
        }
    };
    assert_eq!(sync("notes-alice").await.status(), StatusCode::OK);
    let read_only = sync("notes").await;
    assert_problem(read_only, StatusCode::FORBIDDEN, "policy-denied").await;

    // Bob may not attach her store, with either access, and gets no session.
    for memory in [
        json!(["notes-alice"]),
        json!([{ "store": "notes-alice", "access": "read" }]),
    ] {
        let refused = create(bob.clone(), "k-2", memory).await;
        assert_problem(refused, StatusCode::FORBIDDEN, "policy-denied").await;
    }
    // A store nobody created is not found, and attaching did not create it.
    let missing = create(alice.clone(), "k-3", json!(["notes-nobody"])).await;
    assert_problem(missing, StatusCode::NOT_FOUND, "not-found").await;
    let absent = fixture
        .call(request(
            "GET",
            &store_url("notes-nobody"),
            Some(&alice),
            None,
        ))
        .await;
    assert_problem(absent, StatusCode::NOT_FOUND, "not-found").await;
    // A store named twice, or by a name that is no store name, is refused.
    for memory in [json!(["notes", "notes"]), json!(["Not A Store"])] {
        let refused = create(alice.clone(), "k-4", memory).await;
        assert_problem(refused, StatusCode::UNPROCESSABLE_ENTITY, "invalid-input").await;
    }

    // A task takes the same list.
    let mut request = request(
        "POST",
        &format!("/v1/orgs/{ORG}/projects/{PROJECT}/agents/keeper/operations/{OPERATION}/tasks"),
        Some(&alice),
        Some(json!({ "input": {}, "memory": ["notes-alice"] })),
    );
    request
        .headers_mut()
        .insert("idempotency-key", "k-5".parse().expect("a header value"));
    let created = fixture.call(request).await;
    let status = created.status();
    let body = json_body(created).await;
    assert!(status.is_success(), "{status}: {body}");
    let task = body["id"].as_str().expect("a task id").to_owned();
    assert_eq!(
        attached(&fixture, "task", &task).await,
        [("notes-alice".to_owned(), "write".to_owned(), None)]
    );
}

/// A task that a spec starts holds the stores that spec names for it
/// (SPEC-0004): nobody creates it with a request, so the declaration is the
/// grant, as the stores an agent's own spec lists are. The stores must still
/// exist, and one that does not stops the task from starting.
#[tokio::test]
async fn a_task_a_spec_starts_holds_the_stores_the_spec_names() {
    let fixture = Fixture::new().await;
    let alice = fixture.token("alice");
    create_store(&fixture, &alice, "notes").await;
    create_owned_store(&fixture, &alice, "notes-alice", "alice").await;
    let admission = daimyo_engine::Admission::new(fixture.engine.clone());
    // The principal a schedule fires as: a service, whom the baseline would
    // refuse a person's store if it asked to attach it.
    let principal = daimyo_types::principal::Principal::Service {
        org: OrgName::new(ORG).unwrap(),
        id: "schedule:keeper/nightly".to_owned(),
    };
    let request = |key: &str| daimyo_engine::CreateTask {
        memory: Vec::new(),
        org: OrgName::new(ORG).unwrap(),
        project: ProjectName::new(PROJECT).unwrap(),
        agent: AgentName::new("keeper").unwrap(),
        operation: OperationName::new(OPERATION).unwrap(),
        input: json!({}),
        endpoint: None,
        idempotency_key: key.to_owned(),
        trigger: TriggerInfo::new(TriggerKind::Schedule, "schedule:keeper/nightly"),
        deadline: None,
        request_id: None,
        files: Vec::new(),
        outcome: None,
        background: false,
        parent_tool_call_id: None,
        model: None,
        reasoning_effort: None,
        ..Default::default()
    };
    let mount = |store: &str, access: MemoryAccess| MemoryMount {
        store: store.to_owned(),
        access,
        instructions: Some("Nightly notes.".to_owned()),
        description: None,
        scope: None,
    };
    let declared = [
        mount("notes", MemoryAccess::Read),
        mount("notes-alice", MemoryAccess::Write),
    ];
    let created = admission
        .create_task_declared(&principal, &request("fire-1"), &declared)
        .await
        .expect("the task is created");
    assert_eq!(
        attached(&fixture, "task", created.id.as_str()).await,
        [
            (
                "notes".to_owned(),
                "read".to_owned(),
                Some("Nightly notes.".to_owned())
            ),
            (
                "notes-alice".to_owned(),
                "write".to_owned(),
                Some("Nightly notes.".to_owned())
            ),
        ]
    );
    // The same principal asking for her store in a request is refused: only
    // the declaration grants it.
    let mut asked = request("fire-2");
    asked.memory = vec![daimyo_types::memory::MemoryAttachment::Name(
        "notes-alice".to_owned(),
    )];
    let refused = admission
        .create_task(&principal, &asked)
        .await
        .expect_err("a service may not attach a person's store");
    assert_eq!(
        refused.kind,
        daimyo_types::problem::ProblemKind::PolicyDenied,
        "{refused:?}"
    );
    // A store nobody created stops the task: nothing is made up.
    let missing = admission
        .create_task_declared(
            &principal,
            &request("fire-3"),
            &[mount("notes-nobody", MemoryAccess::Read)],
        )
        .await
        .expect_err("a store that does not exist is not held");
    assert_eq!(
        missing.kind,
        daimyo_types::problem::ProblemKind::NotFound,
        "{missing:?}"
    );
    // Nor does a declaration that still asks for a store per caller.
    let mut legacy = mount("notes", MemoryAccess::Read);
    legacy.scope = Some("perUser".to_owned());
    let refused = admission
        .create_task_declared(&principal, &request("fire-4"), &[legacy])
        .await
        .expect_err("scope perUser is removed");
    assert_eq!(
        refused.kind,
        daimyo_types::problem::ProblemKind::InvalidInput,
        "{refused:?}"
    );
}

/// The one-time split (SPEC-0004 §4) moves a per-user namespace of a store
/// into a store of its own, owned by that person: its documents and their
/// history, and the past conversations of the agents that mounted the store
/// per caller, which its dreams then read. It is a dry run unless told to
/// apply, an org admin's to run, and moves only what is left when run again.
#[tokio::test]
async fn the_split_moves_a_per_user_namespace_into_a_store_of_its_own() {
    let fixture = Fixture::new().await;
    let alice = fixture.token("alice");
    let bob = fixture.token("bob");
    let admin = fixture.issuer.token("root", &["admin"]);
    create_store(&fixture, &alice, "notes").await;
    write_doc(&fixture, &alice, "notes", "runbook.md", "shared text").await;
    write_doc(&fixture, &alice, "notes", "todo.md", "alice v1").await;
    write_doc(&fixture, &alice, "notes", "todo.md", "alice v2").await;
    // A conversation she had with the keeper, filed with no store attached,
    // as every conversation was before stores were attached.
    let ended = chrono::Utc::now() - chrono::Duration::hours(2);
    let started = ended - chrono::Duration::minutes(5);
    let filed = fixture
        .call(request(
            "POST",
            &format!("/v1/orgs/{ORG}/projects/{PROJECT}/agents/keeper/sessions:import"),
            Some(&alice),
            Some(json!({ "operation": OPERATION, "sessions": [{
                "createdAt": started.to_rfc3339(),
                "endedAt": ended.to_rfc3339(),
                "turns": [{ "at": started.to_rfc3339(), "prompt": "I live in Lisbon.", "reply": "Noted." }],
            }] })),
        ))
        .await;
    assert_eq!(filed.status(), StatusCode::CREATED);
    // Put the data where it was before the change: her document in her
    // namespace of the shared store, and a revision of the keeper that
    // mounted the store per caller.
    {
        let mut tx = fixture.store.engine_tx().await.expect("a transaction");
        for statement in [
            "UPDATE memory_documents SET namespace = 'users/alice' \
             WHERE org_id = $1 AND store = 'notes' AND path = 'todo.md'",
            "UPDATE memory_versions SET namespace = 'users/alice' \
             WHERE org_id = $1 AND store = 'notes' AND path = 'todo.md'",
        ] {
            sqlx::query(statement)
                .bind(ORG)
                .execute(&mut *tx)
                .await
                .expect("the rows are moved back");
        }
        sqlx::query(
            "INSERT INTO revisions (org_id, agent, id, content_hash, compiled, ready) \
             SELECT org_id, agent, 'r-0', 'legacy', \
                    jsonb_set(compiled, '{memory}', \
                      '[{\"store\": \"notes\", \"scope\": \"perUser\", \"access\": \"write\"}]'::jsonb), \
                    ready \
             FROM revisions WHERE org_id = $1 AND agent = 'keeper' AND id = 'r-1'",
        )
        .bind(ORG)
        .execute(&mut *tx)
        .await
        .expect("the legacy revision is written");
        tx.commit().await.expect("the transaction commits");
    }

    let split = |token: String, body: Value| {
        let fixture = &fixture;
        async move {
            fixture
                .call(request(
                    "POST",
                    &format!("/v1/orgs/{ORG}/memory-stores:split-users"),
                    Some(&token),
                    Some(body),
                ))
                .await
        }
    };
    // Not hers to run, nor bob's: it changes where everyone's memory is.
    let refused = split(alice.clone(), json!({ "apply": true })).await;
    assert_problem(refused, StatusCode::FORBIDDEN, "policy-denied").await;

    // A dry run says what would move and moves nothing.
    let planned = split(admin.clone(), json!({})).await;
    assert_eq!(planned.status(), StatusCode::OK);
    let body = json_body(planned).await;
    assert_eq!(
        body,
        json!([{
            "store": "notes", "person": "alice", "newStore": "notes-alice",
            "documents": 1, "objects": 3, "workloads": 0, "moved": false, "error": null,
        }]),
    );
    let absent = fixture
        .call(request(
            "GET",
            &store_url("notes-alice"),
            Some(&alice),
            None,
        ))
        .await;
    assert_problem(absent, StatusCode::NOT_FOUND, "not-found").await;

    let applied = split(admin.clone(), json!({ "apply": true })).await;
    assert_eq!(applied.status(), StatusCode::OK);
    let body = json_body(applied).await;
    assert_eq!(body[0]["moved"], json!(true), "{body}");
    assert_eq!(body[0]["workloads"], json!(1), "{body}");
    assert_eq!(body[0]["error"], Value::Null, "{body}");

    // Her store exists, is hers, and holds the document with its history.
    let store = fixture
        .call(request(
            "GET",
            &store_url("notes-alice"),
            Some(&alice),
            None,
        ))
        .await;
    assert_eq!(store.status(), StatusCode::OK);
    let store = json_body(store).await;
    assert_eq!(store["owner"], json!("alice"), "{store}");
    assert_eq!(store["documents"], json!(1), "{store}");
    assert_eq!(
        doc_text(&fixture, &alice, "notes-alice", "todo.md", "").await,
        "alice v2"
    );
    assert_eq!(
        doc_text(&fixture, &alice, "notes-alice", "todo.md", "&version=1").await,
        "alice v1"
    );
    let theirs = fixture
        .call(request(
            "GET",
            &memory_url("notes-alice", "todo.md"),
            Some(&bob),
            None,
        ))
        .await;
    assert_problem(theirs, StatusCode::FORBIDDEN, "policy-denied").await;
    // The shared store keeps what was shared and nothing of hers.
    let shared = fixture
        .call(request(
            "GET",
            &format!("/v1/memory-stores/notes/memories?org={ORG}"),
            Some(&alice),
            None,
        ))
        .await;
    let listed = json_body(shared).await;
    let paths: Vec<&str> = listed["items"]
        .as_array()
        .expect("items")
        .iter()
        .filter_map(|item| item["path"].as_str())
        .collect();
    assert_eq!(paths, ["runbook.md"], "{listed}");
    // The conversation from before the split belongs to her store now.
    let read = dream_transcripts(&fixture, &alice, "notes-alice", json!({})).await;
    assert_eq!(read.len(), 1, "{read:?}");
    assert!(read[0].1.contains("user: I live in Lisbon."), "{read:?}");

    // Nothing is left to move.
    let again = split(admin, json!({ "apply": true })).await;
    assert_eq!(json_body(again).await, json!([]));
}

/// Narrows memory to one project, the way an org `Policy` does (§7.4).
struct MemoryProjectBoundary;

#[async_trait::async_trait]
impl daimyo_engine::AuthzSource for MemoryProjectBoundary {
    async fn authorizer(
        &self,
        _org: &OrgName,
    ) -> Result<Arc<daimyo_authz::Authorizer>, daimyo_types::problem::Problem> {
        let policies = [(
            "test-memory-project".to_owned(),
            r#"@id("test-memory-project")
forbid (
  principal,
  action in [Action::"memory::read", Action::"memory::write", Action::"memory::delete", Action::"memory::dream"],
  resource is MemoryStore
)
unless { resource.project == "marrow" };"#
                .to_owned(),
        )];
        Ok(Arc::new(
            daimyo_authz::Authorizer::new(&policies).expect("the policy parses"),
        ))
    }
}

#[tokio::test]
async fn a_cross_project_store_is_policy_denied() {
    let fixture = Fixture::with_authz(Arc::new(MemoryProjectBoundary)).await;
    let token = fixture.token("alice");
    // The store of the caller's own project works ...
    create_store(&fixture, &token, "notes").await;
    // ... while a store of another project, whatever its name, is denied.
    let org = OrgName::new(ORG).unwrap();
    let mut tx = fixture
        .store
        .org_tx(&org)
        .await
        .expect("an org transaction");
    daimyo_store::memory::insert_store(
        &mut tx,
        ORG,
        &daimyo_store::memory::NewStore {
            owner: String::new(),
            name: "board".to_owned(),
            project: "harbor".to_owned(),
            description: Some("another project's board".to_owned()),
            search: false,
            upkeep: serde_json::json!({}),
            created_by: "user:bob".to_owned(),
        },
    )
    .await
    .expect("the store row is written");
    tx.commit().await.expect("the store commits");

    let denied = fixture
        .call(request("GET", &store_url("board"), Some(&token), None))
        .await;
    assert_problem(denied, StatusCode::FORBIDDEN, "policy-denied").await;
    let denied = fixture
        .call(raw_request(
            "PUT",
            &memory_url("board", "todo.md"),
            &token,
            b"nope".to_vec(),
        ))
        .await;
    assert_problem(denied, StatusCode::FORBIDDEN, "policy-denied").await;
    let allowed = fixture
        .call(request("GET", &store_url("notes"), Some(&token), None))
        .await;
    assert_eq!(allowed.status(), StatusCode::OK);
}

#[tokio::test]
async fn a_read_only_mount_refuses_writes() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    create_store(&fixture, &token, "notes").await;
    // The echo agent mounts `notes` read-only: neither its direct write ...
    let task = fixture.task_token(PROJECT, AGENT, OPERATION).await;
    let denied = fixture
        .call(raw_request(
            "PUT",
            &memory_url("notes", "todo.md"),
            &task,
            b"nope".to_vec(),
        ))
        .await;
    assert_problem(denied, StatusCode::FORBIDDEN, "policy-denied").await;
    // ... nor its sync report is accepted.
    let denied = fixture
        .call(request(
            "POST",
            "/v1/memory-stores/notes:sync",
            Some(&task),
            Some(json!({ "changes": [{ "path": "todo.md", "deleted": true }] })),
        ))
        .await;
    assert_problem(denied, StatusCode::FORBIDDEN, "policy-denied").await;
    // The store's user writer is unaffected.
    let written = write_doc(&fixture, &token, "notes", "todo.md", "fine").await;
    assert_eq!(written["version"], json!(1), "{written}");
}

#[tokio::test]
async fn a_sync_records_what_changed() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    create_store(&fixture, &token, "notes").await;
    write_doc(&fixture, &token, "notes", "todo.md", "first").await;

    // The scribe agent mounts `notes` writable and reports what its pod
    // deleted; a reported document whose object never reached the bucket is
    // refused rather than versioned.
    let task = fixture.task_token(PROJECT, "scribe", OPERATION).await;
    let report = fixture
        .call(request(
            "POST",
            "/v1/memory-stores/notes:sync",
            Some(&task),
            Some(json!({
                "changes": [
                    { "path": "todo.md", "deleted": true },
                    { "path": "missing.md", "sha256": "00", "sizeBytes": 3 },
                ],
            })),
        ))
        .await;
    assert_eq!(report.status(), StatusCode::OK);
    let body = json_body(report).await;
    assert_eq!(body["versions"], json!(1), "{body}");
    assert_eq!(body["unchanged"], json!(0), "{body}");
    assert_eq!(body["refused"], json!(1), "{body}");

    // The deletion recorded is version 2 of the document ...
    let versions = fixture
        .call(request(
            "GET",
            &format!("/v1/memory-stores/notes/versions?org={ORG}&path=todo.md"),
            Some(&token),
            None,
        ))
        .await;
    let body = json_body(versions).await;
    assert_eq!(body["items"][0]["version"], json!(2), "{body}");
    assert_eq!(body["items"][0]["deleted"], json!(true), "{body}");
    // ... and the document reads as deleted.
    let gone = fixture
        .call(request(
            "GET",
            &memory_url("notes", "todo.md"),
            Some(&token),
            None,
        ))
        .await;
    assert_problem(gone, StatusCode::NOT_FOUND, "not-found").await;
}

#[tokio::test]
async fn a_search_ranks_a_note() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let created = fixture
        .call(request(
            "POST",
            &format!("/v1/orgs/{ORG}/memory-stores"),
            Some(&token),
            Some(json!({ "name": "knowledge", "project": PROJECT, "search": true })),
        ))
        .await;
    assert_eq!(created.status(), StatusCode::OK);
    write_doc(
        &fixture,
        &token,
        "knowledge",
        "runbook.md",
        "the deployment runbook for the blue green cutover",
    )
    .await;

    // The indexer chunks and embeds on its own loop; seeding the chunk stands
    // in for one round of it, and the search degrades to full text when the
    // embedder is unreachable.
    let mut tx = fixture
        .store
        .engine_tx()
        .await
        .expect("an engine transaction");
    daimyo_store::memory::replace_chunks(
        &mut tx,
        ORG,
        "knowledge",
        "",
        "runbook.md",
        1,
        vec![daimyo_store::memory::Chunk {
            content: "the deployment runbook for the blue green cutover".to_owned(),
            embedding: Vec::new(),
        }],
    )
    .await
    .expect("the chunk is written");
    tx.commit().await.expect("the chunks commit");

    let found = fixture
        .call(request(
            "POST",
            &format!("/v1/memory-stores/knowledge:search?org={ORG}"),
            Some(&token),
            Some(json!({ "query": "deployment runbook", "limit": 5 })),
        ))
        .await;
    assert_eq!(found.status(), StatusCode::OK);
    let body = json_body(found).await;
    let items = body["items"].as_array().expect("items");
    assert_eq!(items.len(), 1, "{body}");
    assert_eq!(items[0]["path"], json!("runbook.md"), "{body}");
    assert_eq!(items[0]["matched"], json!("text"), "{body}");
    assert_eq!(items[0]["version"], json!(1), "{body}");
    // The search's duration is observed on the replica that ran it (J-D5).
    let searches = fixture
        .engine
        .metrics
        .render()
        .lines()
        .find_map(|line| {
            line.strip_prefix(r#"daimyo_memory_search_duration_seconds_count{org="seven30"} "#)
        })
        .and_then(|count| count.trim().parse::<u64>().ok());
    assert!(searches.is_some_and(|count| count >= 1), "{searches:?}");
}

/// A store created without search answers 422 and says search is disabled for
/// it — the detail the `memory_search` tool carries to the agent.
#[tokio::test]
async fn a_search_on_a_store_without_search_says_it_is_disabled() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    create_store(&fixture, &token, "notes").await;

    let refused = fixture
        .call(request(
            "POST",
            &format!("/v1/memory-stores/notes:search?org={ORG}"),
            Some(&token),
            Some(json!({ "query": "deployment runbook" })),
        ))
        .await;
    assert_eq!(refused.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let body = json_body(refused).await;
    let detail = body["detail"].as_str().expect("a detail");
    assert!(
        detail.contains("search is disabled for memory store notes"),
        "{body}"
    );
}

#[tokio::test]
async fn a_dream_starts_a_dream() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    create_store(&fixture, &token, "notes").await;
    let started = fixture
        .call(request(
            "POST",
            &format!("/v1/memory-stores/notes:dream?org={ORG}"),
            Some(&token),
            Some(json!({
                "since": "7d",
                "instructions": "consolidate the deployment notes",
            })),
        ))
        .await;
    assert_eq!(started.status(), StatusCode::ACCEPTED);
    let body = json_body(started).await;
    assert!(body["id"].is_string(), "{body}");

    // A `since` that is no duration is invalid input, before any dream is
    // recorded.
    let bad = fixture
        .call(request(
            "POST",
            &format!("/v1/memory-stores/notes:dream?org={ORG}"),
            Some(&token),
            Some(json!({ "since": "yesterday" })),
        ))
        .await;
    assert_problem(bad, StatusCode::UNPROCESSABLE_ENTITY, "invalid-input").await;
}

#[tokio::test]
async fn a_memory_request_without_a_token_is_unauthenticated() {
    let fixture = Fixture::new().await;
    let response = fixture
        .call(request("GET", &store_url("notes"), None, None))
        .await;
    assert_problem(response, StatusCode::UNAUTHORIZED, "unauthenticated").await;
}

#[tokio::test]
async fn a_user_request_names_its_org() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    // A user token names no org of its own, so a store-level request without
    // `?org=` is a request defect, not an authentication failure.
    let response = fixture
        .call(request(
            "GET",
            "/v1/memory-stores/notes",
            Some(&token),
            None,
        ))
        .await;
    assert_problem(response, StatusCode::UNPROCESSABLE_ENTITY, "invalid-input").await;
}

#[tokio::test]
async fn the_openapi_document_lists_the_memory_paths() {
    let fixture = Fixture::new().await;
    let openapi = fixture
        .call(request("GET", "/v1/openapi.json", None, None))
        .await;
    let doc = json_body(openapi).await;
    for path in [
        "/v1/orgs/{org}/memory-stores",
        "/v1/memory-stores/{store}",
        "/v1/memory-stores/{store}:sync",
        "/v1/memory-stores/{store}:search",
        "/v1/recall:search",
        "/v1/recall:forget",
        "/v1/memory-stores/{store}:dream",
        "/v1/memory-dreams/{dream}",
        "/v1/memory-dreams/{dream}:approve",
        "/v1/memory-dreams/{dream}:deny",
        "/v1/memory-stores/{store}/memories",
        "/v1/memory-stores/{store}/memories/{path}",
        "/v1/memory-stores/{store}/versions",
        "/v1/memory-stores/{store}/restore",
    ] {
        assert!(doc["paths"].get(path).is_some(), "openapi lists {path}");
    }
}

/// Starts a dream of `notes` as the caller, then records `candidate` as the
/// dreamer's result, as the completion path does. Returns the dream's id.
async fn dream_with_candidate(fixture: &Fixture, token: &str, candidate: Value) -> String {
    let started = fixture
        .call(request(
            "POST",
            &format!("/v1/memory-stores/notes:dream?org={ORG}"),
            Some(token),
            Some(json!({ "instructions": "tidy the runbook" })),
        ))
        .await;
    let status = started.status();
    let raw = started
        .into_body()
        .collect()
        .await
        .expect("a body")
        .to_bytes();
    assert_eq!(
        status,
        StatusCode::ACCEPTED,
        "{}",
        String::from_utf8_lossy(&raw)
    );
    let body: Value = serde_json::from_slice(&raw).expect("json");
    let id = body["id"].as_str().expect("the dream has an id").to_owned();
    let mut tx = fixture.store.engine_tx().await.expect("a transaction");
    let recorded =
        daimyo_store::memory::set_dream_candidate(&mut tx, ORG, &id, &candidate, None, "candidate")
            .await
            .expect("the candidate set is recorded");
    assert!(recorded, "the dream was still running");
    tx.commit().await.expect("the transaction commits");
    id
}

/// An approved candidate set is written as new versions: the document of the
/// approval is version 2, after the version the user wrote.
#[tokio::test]
async fn an_approved_candidate_set_is_written_as_new_versions() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    create_store(&fixture, &token, "notes").await;
    write_doc(&fixture, &token, "notes", "runbook.md", "v1 text").await;
    let candidate = json!([{
        "path": "runbook.md",
        "action": "write",
        "sizeBytes": 7,
        "content": "v2 text",
        "note": "merged",
    }]);
    let id = dream_with_candidate(&fixture, &token, candidate.clone()).await;

    let reviewed = fixture
        .call(request(
            "GET",
            &format!("/v1/memory-dreams/{id}?org={ORG}"),
            Some(&token),
            None,
        ))
        .await;
    let status = reviewed.status();
    let raw = raw_body(reviewed).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&raw));
    let body: Value = serde_json::from_slice(&raw).expect("json");
    assert_eq!(body["state"], json!("candidate"), "{body}");
    assert_eq!(body["candidate"], candidate, "{body}");

    let approved = fixture
        .call(request(
            "POST",
            &format!("/v1/memory-dreams/{id}:approve?org={ORG}"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(approved.status(), StatusCode::OK);
    let body = json_body(approved).await;
    assert_eq!(body["state"], json!("applied"), "{body}");
    assert_eq!(body["applied"], json!(1), "{body}");

    let doc = fixture
        .call(request(
            "GET",
            &memory_url("notes", "runbook.md"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(raw_body(doc).await, b"v2 text".to_vec());
    let first = fixture
        .call(request(
            "GET",
            &format!("{}&version=1", memory_url("notes", "runbook.md")),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(raw_body(first).await, b"v1 text".to_vec());
}

/// Two approvals of one candidate set at once apply it once: one answers 200,
/// the other `conflict`, and the document has one new version, not two.
#[tokio::test]
async fn two_approvals_at_once_apply_the_candidate_set_once() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    create_store(&fixture, &token, "notes").await;
    let candidate =
        json!([{ "path": "runbook.md", "action": "write", "sizeBytes": 2, "content": "v1" }]);
    let id = dream_with_candidate(&fixture, &token, candidate).await;

    let approve = || {
        fixture.call(request(
            "POST",
            &format!("/v1/memory-dreams/{id}:approve?org={ORG}"),
            Some(&token),
            None,
        ))
    };
    let (first, second) = tokio::join!(approve(), approve());
    let mut statuses = [first.status(), second.status()];
    statuses.sort_by_key(|status| status.as_u16());
    assert_eq!(statuses, [StatusCode::OK, StatusCode::CONFLICT]);

    let doc = fixture
        .call(request(
            "GET",
            &memory_url("notes", "runbook.md"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(raw_body(doc).await, b"v1".to_vec());
    let second = fixture
        .call(request(
            "GET",
            &format!("{}&version=2", memory_url("notes", "runbook.md")),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(second.status(), StatusCode::NOT_FOUND);
}

/// A denied candidate set is never applied: a later approval is a conflict and
/// the document is never written.
#[tokio::test]
async fn a_denied_candidate_set_is_never_applied() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    create_store(&fixture, &token, "notes").await;
    let candidate =
        json!([{ "path": "runbook.md", "action": "write", "sizeBytes": 2, "content": "no" }]);
    let id = dream_with_candidate(&fixture, &token, candidate).await;

    let denied = fixture
        .call(request(
            "POST",
            &format!("/v1/memory-dreams/{id}:deny?org={ORG}"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(denied.status(), StatusCode::OK);
    assert_eq!(json_body(denied).await["state"], json!("denied"));

    let approved = fixture
        .call(request(
            "POST",
            &format!("/v1/memory-dreams/{id}:approve?org={ORG}"),
            Some(&token),
            None,
        ))
        .await;
    assert_problem(approved, StatusCode::CONFLICT, "conflict").await;
    let doc = fixture
        .call(request(
            "GET",
            &memory_url("notes", "runbook.md"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(doc.status(), StatusCode::NOT_FOUND);
}

/// A dream names whether its candidate set applies on its own.
#[tokio::test]
async fn a_dream_started_with_auto_apply_says_so() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    create_store(&fixture, &token, "notes").await;
    let started = fixture
        .call(request(
            "POST",
            &format!("/v1/memory-stores/notes:dream?org={ORG}"),
            Some(&token),
            Some(json!({ "autoApply": true })),
        ))
        .await;
    assert_eq!(started.status(), StatusCode::ACCEPTED);
    assert_eq!(json_body(started).await["autoApply"], json!(true));
}

/// A decision on a dream that does not exist is `not-found`, for both verbs.
#[tokio::test]
async fn a_decision_on_an_unknown_dream_is_not_found() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    for verb in [":approve", ":deny"] {
        let response = fixture
            .call(request(
                "POST",
                &format!("/v1/memory-dreams/01UNKNOWN{verb}?org={ORG}"),
                Some(&token),
                None,
            ))
            .await;
        assert_problem(response, StatusCode::NOT_FOUND, "not-found").await;
    }
}

/// Searches `store` for `query`, returning the hits' paths and how each matched.
async fn search_hits(fixture: &Fixture, token: &str, store: &str, query: &str) -> Vec<Value> {
    let answered = fixture
        .call(request(
            "POST",
            &format!("/v1/memory-stores/{store}:search?org={ORG}"),
            Some(token),
            Some(json!({ "query": query })),
        ))
        .await;
    assert_eq!(answered.status(), StatusCode::OK);
    json_body(answered).await["items"]
        .as_array()
        .expect("items")
        .clone()
}

/// A task searches the stores it holds and no others (§11c.3, SPEC-0004):
/// one whose caller attached a person's store searches that store, one whose
/// agent's spec lists a shared store searches that one, and neither reaches
/// the other's.
#[tokio::test]
async fn a_task_searches_the_stores_it_holds() {
    let fixture = Fixture::new().await;
    let alice = fixture.token("alice");
    for (name, owner) in [("notes", None), ("notes-alice", Some("alice"))] {
        let mut body = json!({ "name": name, "project": PROJECT, "search": true });
        if let Some(owner) = owner {
            body["owner"] = json!(owner);
        }
        let created = fixture
            .call(request(
                "POST",
                &format!("/v1/orgs/{ORG}/memory-stores"),
                Some(&alice),
                Some(body),
            ))
            .await;
        assert_eq!(created.status(), StatusCode::OK);
    }
    write_doc(
        &fixture,
        &alice,
        "notes-alice",
        "deploys.md",
        "The rollout procedure: drain the queue, then roll the pods.",
    )
    .await;
    write_doc(
        &fixture,
        &alice,
        "notes",
        "billing.md",
        "Invoices go out on the first working day.",
    )
    .await;
    assert_eq!(
        daimyo_engine::memory_index::index_pending(&fixture.engine, 10).await,
        2
    );
    let paths = |hits: Vec<Value>| -> Vec<String> {
        hits.iter()
            .map(|hit| hit["path"].as_str().unwrap_or_default().to_owned())
            .collect()
    };
    let search = |token: String, store: &'static str, query: &'static str| {
        let fixture = &fixture;
        async move {
            fixture
                .call(request(
                    "POST",
                    &format!("/v1/memory-stores/{store}:search?org={ORG}"),
                    Some(&token),
                    Some(json!({ "query": query })),
                ))
                .await
        }
    };

    // `keeper` lists no store: its task holds the one its caller attached.
    let keeper = fixture
        .task_token_holding(PROJECT, "keeper", OPERATION, &[("notes-alice", "write")])
        .await;
    assert_eq!(
        paths(search_hits(&fixture, &keeper, "notes-alice", "how do we deploy").await),
        ["deploys.md"]
    );
    let refused = search(keeper.clone(), "notes", "invoices").await;
    assert_problem(refused, StatusCode::FORBIDDEN, "policy-denied").await;

    // `scribe` lists the shared store in its spec.
    let scribe = fixture.task_token(PROJECT, "scribe", OPERATION).await;
    assert_eq!(
        paths(search_hits(&fixture, &scribe, "notes", "invoices").await),
        ["billing.md"]
    );
    let refused = search(scribe, "notes-alice", "how do we deploy").await;
    assert_problem(refused, StatusCode::FORBIDDEN, "policy-denied").await;

    // A task of the same agent whose caller attached nothing holds nothing.
    let bare = fixture.task_token(PROJECT, "keeper", OPERATION).await;
    let refused = search(bare, "notes-alice", "how do we deploy").await;
    assert_problem(refused, StatusCode::FORBIDDEN, "policy-denied").await;
}

/// A written document is embedded by one indexer round, and a search finds it
/// by meaning: the query shares no word with the text, so only the vector pass
/// can find it. Before the round there are no chunks, so nothing is found.
#[tokio::test]
async fn an_indexed_document_is_found_by_meaning() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let created = fixture
        .call(request(
            "POST",
            &format!("/v1/orgs/{ORG}/memory-stores"),
            Some(&token),
            Some(json!({ "name": "runbooks", "project": PROJECT, "search": true })),
        ))
        .await;
    assert_eq!(created.status(), StatusCode::OK);
    write_doc(
        &fixture,
        &token,
        "runbooks",
        "rollout.md",
        "The rollout procedure: drain the queue, then roll the pods.",
    )
    .await;

    let before = search_hits(&fixture, &token, "runbooks", "how do we deploy").await;
    assert!(before.is_empty(), "nothing is indexed yet: {before:?}");

    let indexed = daimyo_engine::memory_index::index_pending(&fixture.engine, 10).await;
    assert!(indexed >= 1, "the indexer embeds the changed document");

    let hits = search_hits(&fixture, &token, "runbooks", "how do we deploy").await;
    assert_eq!(hits.len(), 1, "{hits:?}");
    assert_eq!(hits[0]["path"], json!("rollout.md"), "{hits:?}");
    assert_eq!(hits[0]["matched"], json!("vector"), "{hits:?}");

    // A document about something else is not returned for the same query.
    write_doc(
        &fixture,
        &token,
        "runbooks",
        "billing.md",
        "Invoices go out on the first working day.",
    )
    .await;
    daimyo_engine::memory_index::index_pending(&fixture.engine, 10).await;
    let hits = search_hits(&fixture, &token, "runbooks", "how do we deploy").await;
    assert!(
        hits.iter().all(|hit| hit["path"] != json!("billing.md")),
        "{hits:?}"
    );

    // A deleted document loses its chunks in one round and then leaves the
    // queue: a tombstone that stayed owed would fill a batch and keep every
    // later document out of the index.
    let deleted = fixture
        .call(request(
            "DELETE",
            &memory_url("runbooks", "rollout.md"),
            Some(&token),
            None,
        ))
        .await;
    assert!(deleted.status().is_success(), "{}", deleted.status());
    assert_eq!(
        daimyo_engine::memory_index::index_pending(&fixture.engine, 1).await,
        1,
        "the tombstone's chunks are removed"
    );
    let hits = search_hits(&fixture, &token, "runbooks", "how do we deploy").await;
    assert!(
        hits.iter().all(|hit| hit["path"] != json!("rollout.md")),
        "{hits:?}"
    );
    assert_eq!(
        daimyo_engine::memory_index::index_pending(&fixture.engine, 1).await,
        0,
        "and it is owed nothing more"
    );
    write_doc(
        &fixture,
        &token,
        "runbooks",
        "release.md",
        "To ship a release, tag main and wait for the pipeline.",
    )
    .await;
    assert_eq!(
        daimyo_engine::memory_index::index_pending(&fixture.engine, 1).await,
        1,
        "a batch of one still reaches the new document"
    );
    let hits = search_hits(&fixture, &token, "runbooks", "how do we deploy").await;
    assert!(
        hits.iter().any(|hit| hit["path"] == json!("release.md")),
        "{hits:?}"
    );
    // The path written again after its delete is indexed again.
    write_doc(
        &fixture,
        &token,
        "runbooks",
        "rollout.md",
        "The rollout procedure, rewritten: roll the pods one zone at a time.",
    )
    .await;
    assert_eq!(
        daimyo_engine::memory_index::index_pending(&fixture.engine, 1).await,
        1
    );
    let hits = search_hits(&fixture, &token, "runbooks", "how do we deploy").await;
    assert!(
        hits.iter().any(|hit| hit["path"] == json!("rollout.md")),
        "{hits:?}"
    );
}

#[tokio::test]
async fn a_store_of_a_project_that_does_not_exist_is_refused() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let refused = fixture
        .call(request(
            "POST",
            &format!("/v1/orgs/{ORG}/memory-stores"),
            Some(&token),
            Some(json!({ "name": "orphan", "project": "nosuchproject" })),
        ))
        .await;
    assert_problem(refused, StatusCode::UNPROCESSABLE_ENTITY, "invalid-input").await;
    let missing = fixture
        .call(request("GET", &store_url("orphan"), Some(&token), None))
        .await;
    assert_problem(missing, StatusCode::NOT_FOUND, "not-found").await;
}

#[tokio::test]
async fn a_task_reaches_no_store_of_another_project() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let org = OrgName::new(ORG).unwrap();
    let mut tx = fixture
        .store
        .org_tx(&org)
        .await
        .expect("an org transaction");
    daimyo_store::memory::insert_store(
        &mut tx,
        ORG,
        &daimyo_store::memory::NewStore {
            owner: String::new(),
            name: "board".to_owned(),
            project: "harbor".to_owned(),
            description: None,
            search: false,
            upkeep: serde_json::json!({}),
            created_by: "user:bob".to_owned(),
        },
    )
    .await
    .expect("the store row is written");
    tx.commit().await.expect("the store commits");
    write_doc(&fixture, &token, "board", "todo.md", "harbor's list").await;

    // The agent's revision mounts `board`, yet the task reaches none of it.
    let task = fixture
        .task_token(PROJECT, "harbor-scribe", OPERATION)
        .await;
    let read = fixture
        .call(request("GET", &store_url("board"), Some(&task), None))
        .await;
    assert_problem(read, StatusCode::FORBIDDEN, "policy-denied").await;
    let document = fixture
        .call(request(
            "GET",
            &memory_url("board", "todo.md"),
            Some(&task),
            None,
        ))
        .await;
    assert_problem(document, StatusCode::FORBIDDEN, "policy-denied").await;
    let write = fixture
        .call(raw_request(
            "PUT",
            &memory_url("board", "todo.md"),
            &task,
            b"nope".to_vec(),
        ))
        .await;
    assert_problem(write, StatusCode::FORBIDDEN, "policy-denied").await;
    let sync = fixture
        .call(request(
            "POST",
            "/v1/memory-stores/board:sync",
            Some(&task),
            Some(json!({ "changes": [{ "path": "todo.md", "deleted": true }] })),
        ))
        .await;
    assert_problem(sync, StatusCode::FORBIDDEN, "policy-denied").await;
}

#[tokio::test]
async fn an_encoded_document_path_is_refused_not_decoded() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    create_store(&fixture, &token, "notes").await;
    // axum would decode these to `a/b.md` and `a../x.md`; the wire spelling
    // is what is refused, on writes and reads alike.
    for path in ["a%2fb.md", "a%2e%2e/x.md", "%2e%2e%2fx.md"] {
        let written = fixture
            .call(raw_request(
                "PUT",
                &memory_url("notes", path),
                &token,
                b"nope".to_vec(),
            ))
            .await;
        assert_problem(written, StatusCode::UNPROCESSABLE_ENTITY, "invalid-input").await;
        let read = fixture
            .call(request(
                "GET",
                &memory_url("notes", path),
                Some(&token),
                None,
            ))
            .await;
        assert_problem(read, StatusCode::UNPROCESSABLE_ENTITY, "invalid-input").await;
    }
    let listed = fixture
        .call(request(
            "GET",
            &format!("/v1/memory-stores/notes/memories?org={ORG}"),
            Some(&token),
            None,
        ))
        .await;
    let body = json_body(listed).await;
    assert_eq!(body["items"], json!([]), "{body}");
}

/// A percent-encoded document path is refused on every REST surface that
/// carries one, and a path that decodes to a `.` or `..` segment is refused
/// wherever it arrives (§11c.3).
#[tokio::test]
async fn a_percent_encoded_query_path_is_refused_not_decoded() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    create_store(&fixture, &token, "notes").await;
    // The listing routes carry a document path in the query: the wire
    // spelling is refused before axum decodes the value into a path.
    for path in [
        format!("/v1/memory-stores/notes/memories?org={ORG}&path_prefix=a%2e%2e%2f"),
        format!("/v1/memory-stores/notes/memories?org={ORG}&path_prefix=a%2fb%2f"),
        format!("/v1/memory-stores/notes/versions?org={ORG}&path=a%2e%2e%2fx.md"),
        format!("/v1/memory-stores/notes/versions?org={ORG}&path=a%2fb.md"),
    ] {
        let refused = fixture
            .call(request("GET", &path, Some(&token), None))
            .await;
        assert_problem(refused, StatusCode::UNPROCESSABLE_ENTITY, "invalid-input").await;
    }
    // A percent-encoded store name is refused on the same rule.
    let listed = fixture
        .call(request(
            "GET",
            &format!("/v1/memory-stores/n%6ftes/memories?org={ORG}"),
            Some(&token),
            None,
        ))
        .await;
    assert_problem(listed, StatusCode::UNPROCESSABLE_ENTITY, "invalid-input").await;
    // A path that decodes to a `.` or `..` segment is refused wherever it
    // arrives: a normalizing ingress may decode `%2E` before the API sees
    // the target, and the decoded spelling still never lands.
    for path in ["../x.md", "a/./b.md"] {
        let written = fixture
            .call(raw_request(
                "PUT",
                &memory_url("notes", path),
                &token,
                b"nope".to_vec(),
            ))
            .await;
        assert_problem(written, StatusCode::UNPROCESSABLE_ENTITY, "invalid-input").await;
    }
    // The sync report refuses a percent-encoded path and records nothing.
    let task = fixture.task_token(PROJECT, "scribe", OPERATION).await;
    let report = fixture
        .call(request(
            "POST",
            "/v1/memory-stores/notes:sync",
            Some(&task),
            Some(json!({
                "changes": [{ "path": "a%2e%2e/x.md", "sha256": "ab", "sizeBytes": 3 }],
            })),
        ))
        .await;
    assert_eq!(report.status(), StatusCode::OK);
    let body = json_body(report).await;
    assert_eq!(body["versions"], json!(0), "{body}");
    assert_eq!(body["refused"], json!(1), "{body}");
}

/// A session pod's hot token identifies its session workload (§11a.2).
async fn session_token(fixture: &Fixture, session: &str, agent: &str, operation: &str) -> String {
    fixture
        .task_issuer
        .issue(TaskClaims {
            trust: Default::default(),
            org: OrgName::new(ORG).unwrap(),
            project: ProjectName::new(PROJECT).unwrap(),
            agent: AgentName::new(agent).unwrap(),
            workload: daimyo_types::workload::Workload::Session(
                daimyo_types::ids::SessionId::new(session).unwrap(),
            ),
            revision: RevisionId::from_number(1).unwrap(),
            operation: OperationName::new(operation).unwrap(),
            trigger: TriggerInfo::new(TriggerKind::Api, "user:alice"),
            aud: "daimyo".to_owned(),
            exp: chrono::Utc::now() + chrono::Duration::minutes(10),
            act: Some(Actor::new("user:alice", None)),
            swarm: None,
        })
        .await
        .expect("a session token is issued")
}

#[tokio::test]
async fn a_session_turns_writes_are_attributed_to_the_session_and_turn() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    create_store(&fixture, &token, "notes").await;
    let org = OrgName::new(ORG).unwrap();
    let session = daimyo_types::ids::SessionId::generate();
    let turn = TaskId::generate();
    let deadline = chrono::Utc::now() + chrono::Duration::hours(1);
    let mut tx = fixture
        .store
        .org_tx(&org)
        .await
        .expect("an org transaction");
    daimyo_store::sessions::insert(
        &mut tx,
        &daimyo_store::sessions::NewSession {
            id: session.clone(),
            org: org.clone(),
            project: ProjectName::new(PROJECT).unwrap(),
            agent: AgentName::new("scribe").unwrap(),
            revision: RevisionId::from_number(1).unwrap(),
            turn_operation: OperationName::new(OPERATION).unwrap(),
            owner: "user:alice".to_owned(),
            state: daimyo_types::session::SessionState::Hot,
            idle_ttl_s: 600,
            max_lifetime_s: 3600,
            expires_at: deadline,
        },
    )
    .await
    .expect("the session is written");
    daimyo_store::tasks::insert(
        &mut tx,
        &daimyo_store::tasks::NewTask {
            id: turn.clone(),
            org: org.clone(),
            project: ProjectName::new(PROJECT).unwrap(),
            agent: AgentName::new("scribe").unwrap(),
            operation: OperationName::new(OPERATION).unwrap(),
            revision: RevisionId::from_number(1).unwrap(),
            state: daimyo_types::task::TaskState::Running,
            input: json!({}),
            trigger: json!({ "kind": "api" }),
            principal: "user:alice".to_owned(),
            act: None,
            deadline,
            session_id: Some(session.as_str().to_owned()),
            files: json!([]),
            outcome: None,
            endpoint: None,
            config_version: 0,
            fingerprint: None,
            turn: None,
            parent_turn: None,
            background_call: false,
            model: None,
            reasoning_effort: None,
        },
    )
    .await
    .expect("the turn is written");
    tx.commit().await.expect("the rows commit");

    // The session pod writes and syncs through its hot token: each version
    // names the session, and the turn that ran last.
    let pod = session_token(&fixture, session.as_str(), "scribe", OPERATION).await;
    let written = fixture
        .call(raw_request(
            "PUT",
            &memory_url("notes", "session.md"),
            &pod,
            b"from the session".to_vec(),
        ))
        .await;
    assert_eq!(written.status(), StatusCode::OK);
    let synced = fixture
        .call(request(
            "POST",
            "/v1/memory-stores/notes:sync",
            Some(&pod),
            Some(json!({ "changes": [{ "path": "session.md", "deleted": true }] })),
        ))
        .await;
    assert_eq!(synced.status(), StatusCode::OK);

    let versions = fixture
        .call(request(
            "GET",
            &format!("/v1/memory-stores/notes/versions?org={ORG}&path=session.md"),
            Some(&token),
            None,
        ))
        .await;
    let body = json_body(versions).await;
    for (index, item) in body["items"].as_array().unwrap().iter().enumerate() {
        assert_eq!(
            item["sessionId"],
            json!(session.as_str()),
            "version {index}: {body}"
        );
        assert_eq!(
            item["taskId"],
            json!(turn.as_str()),
            "version {index}: {body}"
        );
    }
    assert_eq!(body["items"].as_array().unwrap().len(), 2, "{body}");
}

#[tokio::test]
async fn a_built_in_dream_runs_the_dreamer_with_no_agent_object() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    create_store(&fixture, &token, "notes").await;
    let started = fixture
        .call(request(
            "POST",
            &format!("/v1/memory-stores/notes:dream?org={ORG}"),
            Some(&token),
            Some(json!({})),
        ))
        .await;
    assert_eq!(started.status(), StatusCode::ACCEPTED);
    let body = json_body(started).await;
    assert!(body["task"].is_string(), "{body}");
    // No `Agent` object names the dreamer: the dream mirrors the built-in row,
    // filed under the platform project that every project resolves to (§11c.3).
    let mut tx = fixture.store.engine_tx().await.expect("a transaction");
    let row = daimyo_store::agents::get(&mut tx, ORG, "dreamer")
        .await
        .expect("the row reads")
        .expect("the built-in dreamer is mirrored");
    assert_eq!(row.project, "platform");
}

/// A dreamer's task holds the store's memory in its result, so only the
/// person it runs as reads it: another person of the org gets neither the
/// task nor a line for it in the task list, while the person herself gets
/// both (§11c.3).
#[tokio::test]
async fn a_dreams_task_is_read_only_by_the_person_it_runs_as() {
    let fixture = Fixture::new().await;
    let alice = fixture.token("alice");
    let bob = fixture.token("bob");
    create_owned_store(&fixture, &alice, "notes-alice", "alice").await;
    let started = fixture
        .call(request(
            "POST",
            &format!("/v1/memory-stores/notes-alice:dream?org={ORG}"),
            Some(&alice),
            Some(json!({})),
        ))
        .await;
    assert_eq!(started.status(), StatusCode::ACCEPTED);
    let task = json_body(started).await["task"]
        .as_str()
        .expect("the dream has a task")
        .to_owned();

    let listed = |token: String| {
        let fixture = &fixture;
        let task = task.clone();
        async move {
            let page = fixture
                .call(request(
                    "GET",
                    &format!("/v1/tasks?org={ORG}"),
                    Some(&token),
                    None,
                ))
                .await;
            assert_eq!(page.status(), StatusCode::OK);
            json_body(page).await["items"]
                .as_array()
                .expect("items")
                .iter()
                .any(|item| item["id"] == json!(task))
        }
    };
    let own = fixture
        .call(request(
            "GET",
            &format!("/v1/tasks/{task}?org={ORG}"),
            Some(&alice),
            None,
        ))
        .await;
    assert_eq!(own.status(), StatusCode::OK);
    assert!(
        listed(alice.clone()).await,
        "alice's list has her dream's task"
    );

    let other = fixture
        .call(request(
            "GET",
            &format!("/v1/tasks/{task}?org={ORG}"),
            Some(&bob),
            None,
        ))
        .await;
    assert_problem(other, StatusCode::FORBIDDEN, "policy-denied").await;
    assert!(
        !listed(bob).await,
        "bob's list leaves alice's dream's task out"
    );
}

#[tokio::test]
async fn a_built_in_dream_without_a_dreamer_model_is_refused() {
    let fixture = Fixture::without_dreamer_model().await;
    let token = fixture.token("alice");
    create_store(&fixture, &token, "notes").await;
    let refused = fixture
        .call(request(
            "POST",
            &format!("/v1/memory-stores/notes:dream?org={ORG}"),
            Some(&token),
            Some(json!({})),
        ))
        .await;
    assert_eq!(refused.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let body = json_body(refused).await;
    assert_eq!(body["detail"], "no dreamer model configured", "{body}");
}

#[tokio::test]
async fn a_dream_names_its_dreamer_in_the_request() {
    let fixture = Fixture::without_dreamer_model().await;
    let token = fixture.token("alice");
    create_store(&fixture, &token, "notes").await;
    // A named dreamer runs without a `[memory] dreamerModel`: the model belongs
    // to the built-in dreamer alone.
    let started = fixture
        .call(request(
            "POST",
            &format!("/v1/memory-stores/notes:dream?org={ORG}"),
            Some(&token),
            Some(
                json!({ "agent": format!("{DREAMER_PROJECT}/{CUSTOM_DREAMER}.{DREAM_OPERATION}") }),
            ),
        ))
        .await;
    assert_eq!(started.status(), StatusCode::ACCEPTED);
    let body = json_body(started).await;
    assert!(body["task"].is_string(), "{body}");
    // The request's dreamer ran instead of the built-in one, so none is mirrored.
    let mut tx = fixture.store.engine_tx().await.expect("a transaction");
    assert!(
        daimyo_store::agents::get(&mut tx, ORG, "dreamer")
            .await
            .expect("the row reads")
            .is_none(),
        "the built-in dreamer is not mirrored for a named dreamer"
    );
    drop(tx);
    // A name that is no `<project>/<agent>.<operation>` is invalid input.
    let malformed = fixture
        .call(request(
            "POST",
            &format!("/v1/memory-stores/notes:dream?org={ORG}"),
            Some(&token),
            Some(json!({ "agent": CUSTOM_DREAMER })),
        ))
        .await;
    assert_problem(malformed, StatusCode::UNPROCESSABLE_ENTITY, "invalid-input").await;
}

/// Regression (J-D7): memory audit rows name their store in the §15.2
/// `orgs/<org>/<kind>/<id>` form, not a bare `memory-stores/` path.
#[tokio::test]
async fn memory_audit_rows_name_their_store_in_the_spec_form() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    create_store(&fixture, &token, "notes").await;
    write_doc(&fixture, &token, "notes", "runbook.md", "the runbook").await;
    let mut tx = fixture
        .store
        .engine_tx()
        .await
        .expect("an engine transaction");
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT action, resource FROM audit WHERE action LIKE 'memory::%' ORDER BY id",
    )
    .fetch_all(&mut *tx)
    .await
    .expect("audit rows");
    assert!(
        rows.len() >= 2,
        "the store and the document are both audited: {rows:?}"
    );
    for (action, resource) in &rows {
        assert!(
            resource.starts_with("orgs/seven30/memory-stores/notes"),
            "{action} names its store in the spec form: {resource}"
        );
    }
}

/// The body of the document `path` of `store`, as `token`. `query` is
/// appended to the request's query string.
async fn doc_text(fixture: &Fixture, token: &str, store: &str, path: &str, query: &str) -> String {
    let read = fixture
        .call(request(
            "GET",
            &format!("/v1/memory-stores/{store}/memories/{path}?org={ORG}{query}"),
            Some(token),
            None,
        ))
        .await;
    assert_eq!(read.status(), StatusCode::OK, "{store}/{path}{query}");
    String::from_utf8(raw_body(read).await).expect("the document is text")
}

/// A dream of a person's store consolidates that store and nothing else
/// (§11c.3, SPEC-0004): the dreamer is given only its documents, approval
/// writes only into it, and nobody else may start or decide one over it.
#[tokio::test]
async fn a_dream_of_a_persons_store_reads_and_writes_only_that_store() {
    let fixture = Fixture::new().await;
    let alice = fixture.token("alice");
    let bob = fixture.token("bob");
    create_store(&fixture, &alice, "notes").await;
    create_owned_store(&fixture, &alice, "notes-alice", "alice").await;
    create_owned_store(&fixture, &bob, "notes-bob", "bob").await;
    write_doc(&fixture, &alice, "notes", "runbook.md", "shared text").await;
    write_doc(&fixture, &alice, "notes-alice", "todo.md", "alice v1").await;
    write_doc(&fixture, &bob, "notes-bob", "todo.md", "bob v1").await;

    // Bob may not dream over alice's store.
    let refused = fixture
        .call(request(
            "POST",
            &format!("/v1/memory-stores/notes-alice:dream?org={ORG}"),
            Some(&bob),
            Some(json!({})),
        ))
        .await;
    assert_problem(refused, StatusCode::FORBIDDEN, "policy-denied").await;
    // A dream no longer names a person inside a store.
    let named = fixture
        .call(request(
            "POST",
            &format!("/v1/memory-stores/notes-alice:dream?org={ORG}"),
            Some(&alice),
            Some(json!({ "user": "alice" })),
        ))
        .await;
    assert_problem(named, StatusCode::UNPROCESSABLE_ENTITY, "invalid-input").await;

    let started = fixture
        .call(request(
            "POST",
            &format!("/v1/memory-stores/notes-alice:dream?org={ORG}"),
            Some(&alice),
            Some(json!({})),
        ))
        .await;
    assert_eq!(started.status(), StatusCode::ACCEPTED);
    let body = json_body(started).await;
    let id = body["id"].as_str().expect("the dream has an id").to_owned();

    // The dreamer was handed her documents only: not the shared one, not bob's.
    let task =
        TaskId::new(body["task"].as_str().expect("the dream has a task")).expect("a task id");
    let mut tx = fixture.store.engine_tx().await.expect("a transaction");
    let row = daimyo_store::tasks::get(&mut tx, &task)
        .await
        .expect("the task reads")
        .expect("the dreamer task exists");
    let input = row.input;
    let documents = input["documents"].as_array().expect("documents");
    assert_eq!(documents.len(), 1, "{input}");
    assert_eq!(documents[0]["path"], json!("todo.md"), "{input}");
    // The document is a file of the task's file input, under her own files,
    // and the index says where.
    assert_eq!(documents[0]["file"], json!("documents/todo.md"), "{input}");
    assert_eq!(input["dir"], json!("/workspace/inputs/dream"), "{input}");
    assert_eq!(
        row.files,
        json!([{ "prefix": format!("users/alice/dreams/{id}/"), "path": "dream" }])
    );
    assert_eq!(
        dream_file(&row.files, "documents/todo.md").await,
        "alice v1"
    );
    let index: Value =
        serde_json::from_str(&dream_file(&row.files, "index.json").await).expect("an index");
    assert_eq!(index, input);
    // The dreamer reads by date: each document carries when it was written,
    // and the input says when now is.
    assert!(documents[0]["updatedAt"].is_string(), "{input}");
    assert!(input["now"].is_string(), "{input}");
    let candidate = json!([
        { "path": "todo.md", "action": "write", "sizeBytes": 8, "content": "alice v2", "note": "merged" },
    ]);
    let recorded =
        daimyo_store::memory::set_dream_candidate(&mut tx, ORG, &id, &candidate, None, "candidate")
            .await
            .expect("the candidate set is recorded");
    assert!(recorded, "the dream was still running");
    tx.commit().await.expect("the transaction commits");

    // Bob may not decide it either.
    let decided = fixture
        .call(request(
            "POST",
            &format!("/v1/memory-dreams/{id}:approve?org={ORG}"),
            Some(&bob),
            Some(json!({})),
        ))
        .await;
    assert_problem(decided, StatusCode::FORBIDDEN, "policy-denied").await;
    let approved = fixture
        .call(request(
            "POST",
            &format!("/v1/memory-dreams/{id}:approve?org={ORG}"),
            Some(&alice),
            Some(json!({})),
        ))
        .await;
    let status = approved.status();
    let raw = raw_body(approved).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&raw));

    // Her document changed; the shared store and bob's are untouched.
    assert_eq!(
        doc_text(&fixture, &alice, "notes-alice", "todo.md", "").await,
        "alice v2"
    );
    assert_eq!(
        doc_text(&fixture, &alice, "notes", "runbook.md", "").await,
        "shared text"
    );
    assert_eq!(
        doc_text(&fixture, &bob, "notes-bob", "todo.md", "").await,
        "bob v1"
    );
    let shared = fixture
        .call(request(
            "GET",
            &format!("/v1/memory-stores/notes/memories?org={ORG}"),
            Some(&alice),
            None,
        ))
        .await;
    let listed = json_body(shared).await;
    let paths: Vec<&str> = listed["items"]
        .as_array()
        .expect("items")
        .iter()
        .filter_map(|item| item["path"].as_str())
        .collect();
    assert_eq!(paths, ["runbook.md"], "{listed}");
}

/// A task reviews the dreams of a store it holds with write access
/// (§11c.3, SPEC-0004): it lists, reads and approves them. It cannot start
/// one, a store it does not hold is refused, and so is one it holds read-only.
#[tokio::test]
async fn a_task_reviews_only_the_dreams_of_a_store_it_holds_to_write() {
    let fixture = Fixture::new().await;
    let alice = fixture.token("alice");
    let bob = fixture.token("bob");
    create_store(&fixture, &alice, "notes").await;
    let mut ids = Vec::new();
    for (token, person) in [(&alice, "alice"), (&bob, "bob")] {
        let store = format!("notes-{person}");
        create_owned_store(&fixture, token, &store, person).await;
        write_doc(&fixture, token, &store, "todo.md", &format!("{person} v1")).await;
        let started = fixture
            .call(request(
                "POST",
                &format!("/v1/memory-stores/{store}:dream?org={ORG}"),
                Some(token),
                Some(json!({})),
            ))
            .await;
        assert_eq!(started.status(), StatusCode::ACCEPTED);
        let id = json_body(started).await["id"]
            .as_str()
            .expect("the dream has an id")
            .to_owned();
        let candidate = json!([
            { "path": "todo.md", "action": "write", "sizeBytes": 8, "content": format!("{person} v2") },
        ]);
        let mut tx = fixture.store.engine_tx().await.expect("a transaction");
        let recorded = daimyo_store::memory::set_dream_candidate(
            &mut tx,
            ORG,
            &id,
            &candidate,
            None,
            "candidate",
        )
        .await
        .expect("the candidate set is recorded");
        assert!(recorded, "the dream was still running");
        tx.commit().await.expect("the transaction commits");
        ids.push(id);
    }
    let (hers, his) = (&ids[0], &ids[1]);

    // The keeper's task holds alice's store, attached with write.
    let keeper = fixture
        .task_token_holding(PROJECT, "keeper", OPERATION, &[("notes-alice", "write")])
        .await;
    let dreams = |store: &str| format!("/v1/memory-stores/{store}/dreams?org={ORG}");
    let listed = fixture
        .call(request("GET", &dreams("notes-alice"), Some(&keeper), None))
        .await;
    assert_eq!(listed.status(), StatusCode::OK);
    let body = json_body(listed).await;
    assert_eq!(body["items"][0]["id"], json!(hers), "{body}");
    let read = fixture
        .call(request(
            "GET",
            &format!("/v1/memory-dreams/{hers}?org={ORG}"),
            Some(&keeper),
            None,
        ))
        .await;
    assert_eq!(read.status(), StatusCode::OK);
    let body = json_body(read).await;
    assert_eq!(body["candidate"][0]["content"], json!("alice v2"), "{body}");

    // Bob's store is not one it holds: listing, reading and deciding are refused.
    let refused = fixture
        .call(request("GET", &dreams("notes-bob"), Some(&keeper), None))
        .await;
    assert_problem(refused, StatusCode::FORBIDDEN, "policy-denied").await;
    let refused = fixture
        .call(request(
            "GET",
            &format!("/v1/memory-dreams/{his}?org={ORG}"),
            Some(&keeper),
            None,
        ))
        .await;
    assert_problem(refused, StatusCode::FORBIDDEN, "policy-denied").await;
    let refused = fixture
        .call(request(
            "POST",
            &format!("/v1/memory-dreams/{his}:approve?org={ORG}"),
            Some(&keeper),
            Some(json!({})),
        ))
        .await;
    assert_problem(refused, StatusCode::FORBIDDEN, "policy-denied").await;
    // A task starts no dream, not even of a store it holds.
    let refused = fixture
        .call(request(
            "POST",
            &format!("/v1/memory-stores/notes-alice:dream?org={ORG}"),
            Some(&keeper),
            Some(json!({})),
        ))
        .await;
    assert_problem(refused, StatusCode::FORBIDDEN, "policy-denied").await;
    // The scribe's spec lists `notes` and its task holds nothing else.
    let scribe = fixture.task_token(PROJECT, "scribe", OPERATION).await;
    let refused = fixture
        .call(request(
            "GET",
            &format!("/v1/memory-dreams/{hers}?org={ORG}"),
            Some(&scribe),
            None,
        ))
        .await;
    assert_problem(refused, StatusCode::FORBIDDEN, "policy-denied").await;
    // A task that holds her store read-only reviews nothing.
    let reader = fixture
        .task_token_holding(PROJECT, "keeper", OPERATION, &[("notes-alice", "read")])
        .await;
    let refused = fixture
        .call(request(
            "GET",
            &format!("/v1/memory-dreams/{hers}?org={ORG}"),
            Some(&reader),
            None,
        ))
        .await;
    assert_problem(refused, StatusCode::FORBIDDEN, "policy-denied").await;

    let approved = fixture
        .call(request(
            "POST",
            &format!("/v1/memory-dreams/{hers}:approve?org={ORG}"),
            Some(&keeper),
            Some(json!({})),
        ))
        .await;
    let status = approved.status();
    let raw = raw_body(approved).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&raw));
    assert_eq!(
        doc_text(&fixture, &alice, "notes-alice", "todo.md", "").await,
        "alice v2"
    );
    assert_eq!(
        doc_text(&fixture, &bob, "notes-bob", "todo.md", "").await,
        "bob v1"
    );
}

/// One file of the input a dream handed its dreamer: the body at `file`
/// under the prefix of the task's file input.
async fn dream_file(files: &Value, file: &str) -> String {
    let prefix = files[0]["prefix"]
        .as_str()
        .expect("the dream has a file input");
    let stores = daimyo_archive::ObjectStores::new(&daimyo_archive::StorageConfig::from_env());
    let key = format!("{prefix}{file}");
    let body = daimyo_archive::journal::read_object(&stores, "daimyo-dev", &key)
        .await
        .expect("the bucket reads")
        .unwrap_or_else(|| panic!("{prefix}{file} is not in the bucket"));
    String::from_utf8(body.to_vec()).expect("the file is text")
}

/// The conversations a per-user dream of `notes` is handed, as (`at`, the
/// text of its file).
async fn dream_transcripts(
    fixture: &Fixture,
    token: &str,
    store: &str,
    body: Value,
) -> Vec<(String, String)> {
    let started = fixture
        .call(request(
            "POST",
            &format!("/v1/memory-stores/{store}:dream?org={ORG}"),
            Some(token),
            Some(body),
        ))
        .await;
    assert_eq!(started.status(), StatusCode::ACCEPTED);
    let body = json_body(started).await;
    let task =
        TaskId::new(body["task"].as_str().expect("the dream has a task")).expect("a task id");
    let mut tx = fixture.store.engine_tx().await.expect("a transaction");
    let row = daimyo_store::tasks::get(&mut tx, &task)
        .await
        .expect("the task reads")
        .expect("the dreamer task exists");
    let mut read = Vec::new();
    for entry in row.input["conversations"]
        .as_array()
        .expect("conversations")
    {
        let file = entry["file"].as_str().expect("a conversation has a file");
        read.push((
            entry["at"].as_str().unwrap_or_default().to_owned(),
            dream_file(&row.files, file).await,
        ));
    }
    read
}

/// Past conversations filed by an import become closed sessions of the
/// caller with the times they had, holding the stores the import names. A
/// dream of such a store reads them as conversations: what the person said
/// and what was answered, newest first by when each ended, and inside a
/// `since` window only when it ended in it. A dream of another store reads
/// none of them (§11a.2, §11c.3, SPEC-0004).
#[tokio::test]
async fn an_import_files_past_conversations_its_stores_dream_reads() {
    let fixture = Fixture::new().await;
    let alice = fixture.token("alice");
    let bob = fixture.token("bob");
    create_owned_store(&fixture, &alice, "notes-alice", "alice").await;
    create_owned_store(&fixture, &bob, "notes-bob", "bob").await;
    let import = format!("/v1/orgs/{ORG}/projects/{PROJECT}/agents/keeper/sessions:import");

    let refused = fixture
        .call(request(
            "POST",
            &import,
            Some(&alice),
            Some(json!({ "operation": OPERATION, "sessions": [{
                "createdAt": "2023-05-20T10:00:00Z",
                "turns": [{ "at": "2023-05-20T09:00:00Z", "prompt": "too early", "reply": "" }],
            }] })),
        ))
        .await;
    assert_problem(refused, StatusCode::UNPROCESSABLE_ENTITY, "invalid-input").await;

    let filed = fixture
        .call(request(
            "POST",
            &import,
            Some(&alice),
            Some(json!({ "operation": OPERATION, "memory": ["notes-alice"], "sessions": [
                {
                    "createdAt": "2023-05-20T10:00:00Z",
                    "turns": [{ "at": "2023-05-20T10:00:05Z", "prompt": "I live in Lisbon.", "reply": "Noted." }],
                },
                {
                    "createdAt": "2023-06-01T09:00:00Z",
                    "endedAt": "2023-06-01T09:30:00Z",
                    "turns": [
                        { "at": "2023-06-01T09:00:00Z", "prompt": "I moved to Porto.", "reply": "Updated." },
                        { "at": "2023-06-01T09:10:00Z", "prompt": "Thanks.", "reply": "" },
                    ],
                },
            ] })),
        ))
        .await;
    let status = filed.status();
    let raw = raw_body(filed).await;
    assert_eq!(
        status,
        StatusCode::CREATED,
        "{}",
        String::from_utf8_lossy(&raw)
    );
    let body: Value = serde_json::from_slice(&raw).expect("json");
    assert_eq!(body["sessions"][0]["turns"], json!(1), "{body}");
    assert_eq!(body["sessions"][1]["turns"], json!(2), "{body}");

    // The second session is closed, hers, and ended when the request said.
    let id: daimyo_types::ids::SessionId = body["sessions"][1]["id"]
        .as_str()
        .expect("a session id")
        .parse()
        .expect("a session id");
    let mut tx = fixture.store.engine_tx().await.expect("a transaction");
    let row = daimyo_store::sessions::get(&mut tx, &id)
        .await
        .expect("the session reads")
        .expect("the session exists");
    drop(tx);
    assert!(row.state.is_terminal());
    assert_eq!(row.owner, "user:alice");
    assert_eq!(row.created_at.to_rfc3339(), "2023-06-01T09:00:00+00:00");
    assert_eq!(
        row.ended_at.map(|at| at.to_rfc3339()).as_deref(),
        Some("2023-06-01T09:30:00+00:00")
    );

    // Her dream reads both conversations, the later one first.
    let read = dream_transcripts(&fixture, &alice, "notes-alice", json!({})).await;
    assert_eq!(read.len(), 2, "{read:?}");
    assert_eq!(read[0].0, "2023-06-01T09:30:00+00:00");
    assert!(
        read[0]
            .1
            .contains("user: I moved to Porto.\nassistant: Updated.\n"),
        "{read:?}"
    );
    assert!(read[0].1.contains("user: Thanks.\n"), "{read:?}");
    assert!(
        read[1]
            .1
            .contains("user: I live in Lisbon.\nassistant: Noted.\n"),
        "{read:?}"
    );
    // Both ended long before the last hour.
    let recent = dream_transcripts(&fixture, &alice, "notes-alice", json!({ "since": "1h" })).await;
    assert!(recent.is_empty(), "{recent:?}");
    // Bob's dream of his own store reads none of hers.
    let his = dream_transcripts(&fixture, &bob, "notes-bob", json!({})).await;
    assert!(his.is_empty(), "{his:?}");
}

/// Files one finished conversation of the token's person with the keeper,
/// which ended at `ended`.
async fn import_conversation(
    fixture: &Fixture,
    token: &str,
    ended: chrono::DateTime<chrono::Utc>,
    said: &str,
) {
    let started = ended - chrono::Duration::minutes(5);
    let filed = fixture
        .call(request(
            "POST",
            &format!("/v1/orgs/{ORG}/projects/{PROJECT}/agents/keeper/sessions:import"),
            Some(token),
            // The session held her own store and the shared one, so the
            // conversation belongs to both (SPEC-0004).
            Some(
                json!({ "operation": OPERATION, "memory": UPKEEP_STORES, "sessions": [{
                "createdAt": started.to_rfc3339(),
                "endedAt": ended.to_rfc3339(),
                "turns": [{ "at": started.to_rfc3339(), "prompt": said, "reply": "Noted." }],
            }] }),
            ),
        ))
        .await;
    assert_eq!(filed.status(), StatusCode::CREATED);
}

/// The stores the upkeep tests keep: the shared `notes`, and alice's own.
const UPKEEP_STORES: [&str; 2] = ["notes", "notes-alice"];

/// Creates [`UPKEEP_STORES`] as `token`, alice.
async fn create_upkeep_stores(fixture: &Fixture, token: &str) {
    create_store(fixture, token, "notes").await;
    create_owned_store(fixture, token, "notes-alice", "alice").await;
}

/// The dreams of [`UPKEEP_STORES`], newest first.
async fn notes_dreams(fixture: &Fixture) -> Vec<daimyo_store::memory::DreamRow> {
    notes_runs(fixture, "dream").await
}

/// The runs of one kind over [`UPKEEP_STORES`], newest first.
async fn notes_runs(fixture: &Fixture, kind: &str) -> Vec<daimyo_store::memory::DreamRow> {
    let mut tx = fixture.store.engine_tx().await.expect("a transaction");
    let mut runs = Vec::new();
    for store in UPKEEP_STORES {
        runs.extend(
            daimyo_store::memory::list_dreams(&mut tx, ORG, store, kind, None, 20)
                .await
                .expect("the runs list"),
        );
    }
    runs.sort_by_key(|run| std::cmp::Reverse(run.created_at));
    runs
}

/// Has the dreamer of every running dream of `notes` answer with no change,
/// and has `token`'s person apply it.
async fn settle_dreams(fixture: &Fixture, token: &str) {
    settle_runs(fixture, token, "dream", &json!([])).await;
}

/// Records `candidate` as the answer of every running run of one kind over
/// `notes`, and has `token`'s person apply it.
async fn settle_runs(fixture: &Fixture, token: &str, kind: &str, candidate: &Value) {
    for dream in notes_runs(fixture, kind).await {
        if dream.state != "running" {
            continue;
        }
        let mut tx = fixture.store.engine_tx().await.expect("a transaction");
        daimyo_store::memory::set_dream_candidate(
            &mut tx,
            ORG,
            &dream.id,
            candidate,
            None,
            "candidate",
        )
        .await
        .expect("the candidate set is recorded");
        tx.commit().await.expect("the transaction commits");
        let approved = dream_post(fixture, token, &dream.id, "approve").await;
        assert_eq!(approved.status(), StatusCode::OK);
    }
}

/// Upkeep dreams a store with nobody asking (§11c.3, SPEC-0004). A store
/// with an owner is dreamed as that person and a shared one as the upkeep
/// service, from the conversations of the workloads that held it, each to be
/// applied when the dreamer answers. Nothing more starts in the
/// same upkeep day, nor while a dream is still running, nor on a later day
/// while nothing is new; when something is, the dream reads from the last
/// applied dream on. Someone who said nothing is not dreamed.
#[tokio::test]
async fn upkeep_dreams_a_store_once_a_day_when_it_has_new_conversations() {
    let fixture = Fixture::new().await;
    let alice = fixture.token("alice");
    create_upkeep_stores(&fixture, &alice).await;
    // Bob's store is held by no conversation, so it is never due.
    create_owned_store(&fixture, &fixture.token("bob"), "notes-bob", "bob").await;
    let now = chrono::Utc::now();
    import_conversation(
        &fixture,
        &alice,
        now - chrono::Duration::hours(2),
        "I live in Lisbon.",
    )
    .await;

    let started = daimyo_engine::memory_upkeep::dream_due(&fixture.engine, now).await;
    assert_eq!(started, 2, "alice's store and the shared one are due");
    let mut dreams = notes_dreams(&fixture).await;
    dreams.sort_by(|a, b| a.store.cmp(&b.store));
    let who: Vec<(&str, &str)> = dreams
        .iter()
        .map(|dream| (dream.store.as_str(), dream.created_by.as_str()))
        .collect();
    assert_eq!(
        who,
        [
            ("notes", "service:memory-upkeep"),
            ("notes-alice", "user:alice")
        ],
        "nobody else's store is dreamed"
    );
    {
        let mut tx = fixture.store.engine_tx().await.expect("a transaction");
        let his = daimyo_store::memory::list_dreams(&mut tx, ORG, "notes-bob", "dream", None, 20)
            .await
            .expect("the runs list");
        assert!(his.is_empty(), "{his:?}");
    }
    for dream in &dreams {
        assert_eq!(dream.state, "running", "{dream:?}");
        assert!(dream.auto_apply, "an upkeep dream applies itself");
        assert_eq!(dream.since, None, "a first dream reads everything");
    }

    // The day's dreams exist, so the next round starts nothing; nor does the
    // next day's while they are still running.
    let tomorrow = now + chrono::Duration::days(1);
    for at in [now, tomorrow] {
        assert_eq!(
            daimyo_engine::memory_upkeep::dream_due(&fixture.engine, at).await,
            0
        );
    }

    // The dreamer answers and the dreams are applied. The next day nothing
    // is new: the last conversation ended before the applied dreams started.
    settle_dreams(&fixture, &alice).await;
    assert_eq!(
        daimyo_engine::memory_upkeep::dream_due(&fixture.engine, tomorrow).await,
        0
    );

    // She says something new, and the next day's dreams read from the last
    // applied dream on.
    import_conversation(&fixture, &alice, chrono::Utc::now(), "I moved to Porto.").await;
    assert_eq!(
        daimyo_engine::memory_upkeep::dream_due(&fixture.engine, tomorrow).await,
        2
    );
    let dreams = notes_dreams(&fixture).await;
    assert_eq!(dreams.len(), 4, "{dreams:?}");
    for dream in &dreams[..2] {
        assert!(dream.since.is_some(), "{dream:?}");
    }
    settle_dreams(&fixture, &alice).await;

    // A store that turns its dream off is left alone.
    for store in UPKEEP_STORES {
        let patched = fixture
            .call(request(
                "PATCH",
                &format!("/v1/memory-stores/{store}?org={ORG}"),
                Some(&alice),
                Some(json!({ "upkeep": { "dream": false, "timezone": "America/Toronto" } })),
            ))
            .await;
        assert_eq!(patched.status(), StatusCode::OK);
        let body = json_body(patched).await;
        assert_eq!(
            body["upkeep"],
            json!({ "dream": false, "timezone": "America/Toronto" }),
            "{body}"
        );
    }
    import_conversation(&fixture, &alice, chrono::Utc::now(), "And a cat.").await;
    let later = tomorrow + chrono::Duration::days(1);
    assert_eq!(
        daimyo_engine::memory_upkeep::dream_due(&fixture.engine, later).await,
        0
    );
    let refused = fixture
        .call(request(
            "PATCH",
            &format!("/v1/memory-stores/notes?org={ORG}"),
            Some(&alice),
            Some(json!({ "upkeep": { "timezone": "Toronto" } })),
        ))
        .await;
    assert_problem(refused, StatusCode::UNPROCESSABLE_ENTITY, "invalid-input").await;
}

/// Upkeep observes a namespace once its conversations have gone quiet
/// (§11c.3). While a namespace's first dream is due the dream is started and
/// nothing is observed, since the dream reads the same conversations. After
/// it, a conversation that has been quiet for ten minutes is observed, from
/// the last applied run on, and applied when the observer answers. An
/// observation does not settle the upkeep day: the next day's dream is still
/// due and reads from the last applied dream on. A server with no observer
/// model observes nothing.
#[tokio::test]
async fn upkeep_observes_a_store_once_its_conversations_are_quiet() {
    let fixture = Fixture::with_observer().await;
    let alice = fixture.token("alice");
    create_upkeep_stores(&fixture, &alice).await;
    let now = chrono::Utc::now();
    upkeep_day_began(&fixture, &alice, now - chrono::Duration::hours(3)).await;
    import_conversation(
        &fixture,
        &alice,
        now - chrono::Duration::hours(2),
        "I live in Lisbon.",
    )
    .await;
    assert_eq!(
        daimyo_engine::memory_upkeep::dream_due(&fixture.engine, now).await,
        2,
        "the first dreams are due"
    );
    assert!(notes_runs(&fixture, "observation").await.is_empty());
    settle_dreams(&fixture, &alice).await;

    // She says something new. While she may still be talking nothing starts.
    import_conversation(&fixture, &alice, chrono::Utc::now(), "I moved to Porto.").await;
    assert_eq!(
        daimyo_engine::memory_upkeep::dream_due(&fixture.engine, chrono::Utc::now()).await,
        0
    );
    // Eleven minutes on it is quiet: her namespace and the shared one are
    // observed, from the applied dreams on.
    let quiet = chrono::Utc::now() + chrono::Duration::minutes(11);
    assert_eq!(
        daimyo_engine::memory_upkeep::dream_due(&fixture.engine, quiet).await,
        2
    );
    let mut observations = notes_runs(&fixture, "observation").await;
    observations.sort_by(|a, b| a.store.cmp(&b.store));
    let who: Vec<(&str, &str)> = observations
        .iter()
        .map(|run| (run.store.as_str(), run.created_by.as_str()))
        .collect();
    assert_eq!(
        who,
        [
            ("notes", "service:memory-upkeep"),
            ("notes-alice", "user:alice")
        ]
    );
    for run in &observations {
        assert_eq!(run.state, "running", "{run:?}");
        assert_eq!(run.agent.as_deref(), Some("memory-observer"), "{run:?}");
        assert!(run.auto_apply, "an upkeep observation applies itself");
        assert!(run.since.is_some(), "{run:?}");
    }
    assert_eq!(
        notes_dreams(&fixture).await.len(),
        2,
        "no dream was started"
    );
    // An open observation holds the namespace.
    assert_eq!(
        daimyo_engine::memory_upkeep::dream_due(&fixture.engine, quiet).await,
        0
    );

    // The observer answers and the journal is written. Nothing is new after
    // that, so nothing more is observed.
    let journal = "# Journal\n\n- 2026-11-23 [fact] Alice moved to Porto.\n";
    let candidate = json!([{
        "path": "journal/2026-11-23.md",
        "action": "write",
        "sizeBytes": journal.len(),
        "content": journal,
    }]);
    settle_runs(&fixture, &alice, "observation", &candidate).await;
    for run in notes_runs(&fixture, "observation").await {
        assert_eq!(run.state, "applied", "{run:?}");
        assert_eq!(run.applied, 1, "{run:?}");
    }
    assert_eq!(
        daimyo_engine::memory_upkeep::dream_due(&fixture.engine, quiet).await,
        0
    );
    // The listing of dreams leaves observations out unless they are asked for.
    let listed = fixture
        .call(request(
            "GET",
            &format!("/v1/memory-stores/notes-alice/dreams?org={ORG}&kind=observation"),
            Some(&alice),
            None,
        ))
        .await;
    assert_eq!(listed.status(), StatusCode::OK);
    let body = json_body(listed).await;
    let items = body["items"].as_array().expect("items");
    assert_eq!(items.len(), 1, "{body}");
    assert_eq!(items[0]["kind"], json!("observation"), "{body}");
    let dreams = fixture
        .call(request(
            "GET",
            &format!("/v1/memory-stores/notes-alice/dreams?org={ORG}"),
            Some(&alice),
            None,
        ))
        .await;
    let body = json_body(dreams).await;
    let items = body["items"].as_array().expect("items");
    assert_eq!(items.len(), 1, "{body}");
    assert_eq!(items[0]["kind"], json!("dream"), "{body}");

    // The next day's dream is still due: the observation did not settle it,
    // and it reads from the last applied dream on.
    let tomorrow = chrono::Utc::now() + chrono::Duration::days(1);
    assert_eq!(
        daimyo_engine::memory_upkeep::dream_due(&fixture.engine, tomorrow).await,
        2
    );
    let dreams = notes_dreams(&fixture).await;
    assert_eq!(dreams.len(), 4, "{dreams:?}");
    for dream in &dreams[..2] {
        assert_eq!(dream.state, "running", "{dream:?}");
        assert!(dream.since.is_some(), "{dream:?}");
    }

    // With no observer model the same quiet conversation is left to the dream.
    let plain = Fixture::new().await;
    let alice = plain.token("alice");
    create_upkeep_stores(&plain, &alice).await;
    upkeep_day_began(
        &plain,
        &alice,
        chrono::Utc::now() - chrono::Duration::hours(3),
    )
    .await;
    import_conversation(&plain, &alice, chrono::Utc::now(), "I live in Lisbon.").await;
    assert_eq!(
        daimyo_engine::memory_upkeep::dream_due(&plain.engine, chrono::Utc::now()).await,
        2
    );
    settle_dreams(&plain, &alice).await;
    import_conversation(&plain, &alice, chrono::Utc::now(), "I moved to Porto.").await;
    let quiet = chrono::Utc::now() + chrono::Duration::minutes(11);
    assert_eq!(
        daimyo_engine::memory_upkeep::dream_due(&plain.engine, quiet).await,
        0
    );
    assert!(notes_runs(&plain, "observation").await.is_empty());
}

/// Recall finds what was said in a person's own past conversations with an
/// agent that mounts a memory store: the passage, when it was said and with
/// whom (§11c.3). A turn is read into the index once. Another person of the
/// org finds nothing of it, a window leaves out what lies outside it, and a
/// search with no query or a date that is none is refused.
#[tokio::test]
async fn recall_finds_what_was_said_to_the_person_and_to_nobody_else() {
    let fixture = Fixture::new().await;
    let alice = fixture.token("alice");
    let bob = fixture.token("bob");
    create_owned_store(&fixture, &alice, "notes-alice", "alice").await;
    let said = chrono::Utc::now() - chrono::Duration::days(3);
    let filed = fixture
        .call(request(
            "POST",
            &format!("/v1/orgs/{ORG}/projects/{PROJECT}/agents/keeper/sessions:import"),
            Some(&alice),
            Some(json!({ "operation": OPERATION, "memory": ["notes-alice"], "sessions": [{
                "createdAt": said.to_rfc3339(),
                "endedAt": (said + chrono::Duration::minutes(2)).to_rfc3339(),
                "turns": [
                    { "at": said.to_rfc3339(),
                      "prompt": "Is there a site with free guided imagery exercises?",
                      "reply": "Mindful.org has free guided imagery exercises, The Mountain Meditation among them." },
                    { "at": (said + chrono::Duration::minutes(1)).to_rfc3339(),
                      "prompt": "And my dentist appointment?",
                      "reply": "It is on Friday at nine." },
                ],
            }] })),
        ))
        .await;
    assert_eq!(filed.status(), StatusCode::CREATED);

    assert_eq!(
        daimyo_engine::recall::index_pending(&fixture.engine, 100).await,
        2,
        "both turns are read"
    );
    assert_eq!(
        daimyo_engine::recall::index_pending(&fixture.engine, 100).await,
        0,
        "and read once"
    );

    let search = |token: String, body: Value| {
        let fixture = &fixture;
        async move {
            fixture
                .call(request(
                    "POST",
                    &format!("/v1/recall:search?org={ORG}"),
                    Some(&token),
                    Some(body),
                ))
                .await
        }
    };
    let found = search(
        alice.clone(),
        json!({ "query": "which site did you mention for guided imagery" }),
    )
    .await;
    assert_eq!(found.status(), StatusCode::OK);
    let body = json_body(found).await;
    let items = body["items"].as_array().expect("items");
    assert!(!items.is_empty(), "{body}");
    let first = &items[0];
    assert!(
        first["text"]
            .as_str()
            .is_some_and(|text| text.contains("Mindful.org")),
        "{body}"
    );
    assert_eq!(first["agent"], json!("keeper"), "{body}");
    assert_eq!(first["kind"], json!("session"), "{body}");
    assert!(
        first["conversation"].is_string() && first["task"].is_string(),
        "{body}"
    );
    let at =
        chrono::DateTime::parse_from_rfc3339(first["at"].as_str().expect("at")).expect("a time");
    assert!(
        (at.with_timezone(&chrono::Utc) - said).num_minutes().abs() <= 3,
        "{body}"
    );

    // Nobody else's search reaches it.
    let others = search(bob, json!({ "query": "guided imagery site Mindful" })).await;
    assert_eq!(others.status(), StatusCode::OK);
    assert_eq!(json_body(others).await["items"], json!([]));

    // A window that starts after it was said, or ends before, leaves it out.
    let tomorrow = (chrono::Utc::now() + chrono::Duration::days(1))
        .format("%Y-%m-%d")
        .to_string();
    let week_ago = (chrono::Utc::now() - chrono::Duration::days(7)).to_rfc3339();
    for window in [json!({ "since": tomorrow }), json!({ "until": week_ago })] {
        let mut body = json!({ "query": "guided imagery site Mindful" });
        body.as_object_mut()
            .expect("an object")
            .extend(window.as_object().expect("an object").clone());
        let outside = search(alice.clone(), body).await;
        assert_eq!(outside.status(), StatusCode::OK);
        assert_eq!(json_body(outside).await["items"], json!([]));
    }

    for bad in [
        json!({ "query": "  " }),
        json!({ "query": "x", "since": "last Friday" }),
        json!({ "query": "x", "since": "2026-11-02", "until": "2026-11-01" }),
    ] {
        let refused = search(alice.clone(), bad).await;
        assert_problem(refused, StatusCode::UNPROCESSABLE_ENTITY, "invalid-input").await;
    }

    // She takes it out of recall: what holds the word goes and the other
    // turn stays, nobody else can take hers out, and a forget that names
    // nothing, or a letter, is refused. The turns are not read in again.
    let forget = |token: String, body: Value| {
        let fixture = &fixture;
        async move {
            fixture
                .call(request(
                    "POST",
                    &format!("/v1/recall:forget?org={ORG}"),
                    Some(&token),
                    Some(body),
                ))
                .await
        }
    };
    let stranger = forget(fixture.token("bob"), json!({ "containing": "mindful.org" })).await;
    assert_eq!(stranger.status(), StatusCode::OK);
    assert_eq!(json_body(stranger).await["removed"], json!(0));
    for bad in [json!({}), json!({ "containing": "a" })] {
        let refused = forget(alice.clone(), bad).await;
        assert_problem(refused, StatusCode::UNPROCESSABLE_ENTITY, "invalid-input").await;
    }
    let forgotten = forget(alice.clone(), json!({ "containing": "mindful.org" })).await;
    assert_eq!(forgotten.status(), StatusCode::OK);
    assert_eq!(json_body(forgotten).await["removed"], json!(1));
    assert_eq!(
        daimyo_engine::recall::index_pending(&fixture.engine, 100).await,
        0
    );
    let gone = search(
        alice.clone(),
        json!({ "query": "guided imagery site Mindful" }),
    )
    .await;
    let body = json_body(gone).await;
    assert!(
        !body.to_string().contains("Mindful.org"),
        "the forgotten passage is not found: {body}"
    );
    let kept = search(alice.clone(), json!({ "query": "dentist appointment" })).await;
    let body = json_body(kept).await;
    assert!(body.to_string().contains("Friday at nine"), "{body}");

    // A forget that arrives before the indexer has read a turn is not
    // undone by it: the turn is kept out, and the one beside it is read.
    let later = chrono::Utc::now() - chrono::Duration::hours(2);
    let filed = fixture
        .call(request(
            "POST",
            &format!("/v1/orgs/{ORG}/projects/{PROJECT}/agents/keeper/sessions:import"),
            Some(&alice),
            Some(
                json!({ "operation": OPERATION, "memory": ["notes-alice"], "sessions": [{
                "createdAt": later.to_rfc3339(),
                "endedAt": (later + chrono::Duration::minutes(2)).to_rfc3339(),
                "turns": [
                    { "at": later.to_rfc3339(),
                      "prompt": "My locker code is \"ZEBRA-4417\".",
                      "reply": "Noted." },
                    { "at": (later + chrono::Duration::minutes(1)).to_rfc3339(),
                      "prompt": "The plumber comes on Tuesday.",
                      "reply": "Noted." },
                ],
            }] }),
            ),
        ))
        .await;
    assert_eq!(filed.status(), StatusCode::CREATED);
    let early = forget(alice.clone(), json!({ "containing": "\"zebra-4417\"" })).await;
    assert_eq!(early.status(), StatusCode::OK);
    assert_eq!(
        json_body(early).await,
        json!({ "removed": 0, "keptOut": 1 })
    );
    assert_eq!(
        daimyo_engine::recall::index_pending(&fixture.engine, 100).await,
        1,
        "only the turn that was not forgotten is read"
    );
    let gone = search(alice.clone(), json!({ "query": "locker code ZEBRA-4417" })).await;
    let body = json_body(gone).await;
    assert!(!body.to_string().contains("ZEBRA"), "{body}");
    let kept = search(
        alice.clone(),
        json!({ "query": "when does the plumber come" }),
    )
    .await;
    let body = json_body(kept).await;
    assert!(body.to_string().contains("Tuesday"), "{body}");

    // A task that acts for her and holds her store reads what the agents
    // whose workloads held it heard from her. A task that may read none of
    // the stores it holds is refused, one that holds none has nothing to
    // recall, and no task forgets.
    let keeper = fixture
        .task_token_holding(PROJECT, "keeper", OPERATION, &[("notes-alice", "write")])
        .await;
    let recalled = search(
        keeper.clone(),
        json!({ "query": "when does the plumber come" }),
    )
    .await;
    assert_eq!(recalled.status(), StatusCode::OK);
    let body = json_body(recalled).await;
    assert!(body.to_string().contains("Tuesday"), "{body}");
    let stranger = fixture
        .task_token(PROJECT, "harbor-scribe", OPERATION)
        .await;
    let refused = search(stranger, json!({ "query": "plumber" })).await;
    assert_problem(refused, StatusCode::FORBIDDEN, "policy-denied").await;
    let unmounted = fixture.task_token(PROJECT, "ghost", OPERATION).await;
    let nothing = search(unmounted, json!({ "query": "plumber" })).await;
    assert_problem(nothing, StatusCode::UNPROCESSABLE_ENTITY, "invalid-input").await;
    let by_task = forget(keeper, json!({ "containing": "plumber" })).await;
    assert_problem(by_task, StatusCode::FORBIDDEN, "policy-denied").await;

    // Everything is asked for alone, and then nothing of hers is found.
    let mixed = forget(
        alice.clone(),
        json!({ "everything": true, "containing": "plumber" }),
    )
    .await;
    assert_problem(mixed, StatusCode::UNPROCESSABLE_ENTITY, "invalid-input").await;
    let all = forget(alice.clone(), json!({ "everything": true })).await;
    assert_eq!(all.status(), StatusCode::OK);
    assert!(
        json_body(all).await["removed"]
            .as_u64()
            .is_some_and(|n| n >= 2)
    );
    for query in ["when does the plumber come", "dentist appointment"] {
        let nothing = search(alice.clone(), json!({ "query": query })).await;
        assert_eq!(json_body(nothing).await["items"], json!([]));
    }
}

/// Recall orders what its two passes found with the reranker, and embeds
/// the question behind the configured prefix (§11c.3). Two turns answer a
/// question about a dentist; the text pass ranks the one that says "dentist"
/// three times first, and the reranker puts the other first.
#[tokio::test]
async fn recall_is_ordered_by_the_reranker_and_embeds_the_question_with_its_prefix() {
    let fixture = Fixture::new().await;
    let alice = fixture.token("alice");
    create_owned_store(&fixture, &alice, "notes-alice", "alice").await;
    let said = chrono::Utc::now() - chrono::Duration::days(2);
    let filed = fixture
        .call(request(
            "POST",
            &format!("/v1/orgs/{ORG}/projects/{PROJECT}/agents/keeper/sessions:import"),
            Some(&alice),
            Some(
                json!({ "operation": OPERATION, "memory": ["notes-alice"], "sessions": [{
                "createdAt": said.to_rfc3339(),
                "endedAt": (said + chrono::Duration::minutes(2)).to_rfc3339(),
                "turns": [
                    { "at": said.to_rfc3339(),
                      "prompt": "Dentist, dentist, dentist: I keep forgetting the dentist.",
                      "reply": "Then write the dentist down." },
                    { "at": (said + chrono::Duration::minutes(1)).to_rfc3339(),
                      "prompt": "Which dentist did you find?",
                      "reply": format!("Dr. {RERANK_MARK} on Queen Street takes new patients.") },
                ],
            }] }),
            ),
        ))
        .await;
    assert_eq!(filed.status(), StatusCode::CREATED);
    assert_eq!(
        daimyo_engine::recall::index_pending(&fixture.engine, 100).await,
        2
    );
    let question = format!("{TRACE_MARK} which dentist was it");
    let found = fixture
        .call(request(
            "POST",
            &format!("/v1/recall:search?org={ORG}"),
            Some(&alice),
            Some(json!({ "query": question })),
        ))
        .await;
    assert_eq!(found.status(), StatusCode::OK);
    let body = json_body(found).await;
    let items = body["items"].as_array().expect("items");
    assert_eq!(items.len(), 2, "{body}");
    assert!(
        items[0]["text"]
            .as_str()
            .is_some_and(|text| text.contains(RERANK_MARK)),
        "the reranker's choice comes first: {body}"
    );
    assert_eq!(items[0]["score"], json!(1000.0), "{body}");
    let embedded = EMBEDDED.lock().expect("the record is not poisoned").clone();
    assert_eq!(embedded, [format!("{QUERY_PREFIX}{question}")]);
}

/// A turn read while the embedder is unreachable is found by its words at
/// once and by its meaning once the embedder is back: a later round gives
/// it the vectors it went in without (§11c.3).
#[tokio::test]
async fn a_turn_read_without_the_embedder_gets_its_vectors_later() {
    use std::sync::atomic::Ordering;
    let fixture = Fixture::new().await;
    let alice = fixture.token("alice");
    create_owned_store(&fixture, &alice, "notes-alice", "alice").await;
    let said = chrono::Utc::now() - chrono::Duration::hours(5);
    let filed = fixture
        .call(request(
            "POST",
            &format!("/v1/orgs/{ORG}/projects/{PROJECT}/agents/keeper/sessions:import"),
            Some(&alice),
            Some(
                json!({ "operation": OPERATION, "memory": ["notes-alice"], "sessions": [{
                "createdAt": said.to_rfc3339(),
                "endedAt": (said + chrono::Duration::minutes(1)).to_rfc3339(),
                "turns": [{
                    "at": said.to_rfc3339(),
                    "prompt": format!("The rollout of {OUTAGE_MARK} is on Thursday."),
                    "reply": "Noted.",
                }],
            }] }),
            ),
        ))
        .await;
    assert_eq!(filed.status(), StatusCode::CREATED);
    let search = |query: &'static str| {
        let fixture = &fixture;
        let alice = alice.clone();
        async move {
            let found = fixture
                .call(request(
                    "POST",
                    &format!("/v1/recall:search?org={ORG}"),
                    Some(&alice),
                    Some(json!({ "query": query })),
                ))
                .await;
            json_body(found).await
        }
    };

    EMBEDDER_OUTAGE.store(true, Ordering::SeqCst);
    let read = daimyo_engine::recall::round(&fixture.engine, 100, std::time::Duration::ZERO).await;
    let still_down = daimyo_engine::recall::embed_pending(&fixture.engine, 100).await;
    let by_word = search("Thursday").await;
    // "ship" shares no word with the turn: only its vector could find it.
    let by_meaning = search("ship").await;
    EMBEDDER_OUTAGE.store(false, Ordering::SeqCst);
    assert_eq!(read, (1, 0), "the turn is read, and nothing is healed");
    assert_eq!(still_down, 0);
    assert!(by_word.to_string().contains("Thursday"), "{by_word}");
    assert_eq!(by_meaning["items"], json!([]), "{by_meaning}");

    let read = daimyo_engine::recall::round(&fixture.engine, 100, std::time::Duration::ZERO).await;
    assert_eq!(read, (0, 1), "the next round gives it its vectors");
    let by_meaning = search("ship").await;
    assert!(by_meaning.to_string().contains("Thursday"), "{by_meaning}");
    assert_eq!(
        daimyo_engine::recall::embed_pending(&fixture.engine, 100).await,
        0,
        "and once"
    );
}

/// A turn enters the indexer's queue as it finishes, and one whose agent
/// mounts no store only leaves it. When the agent mounts a store again, the
/// backlog an indexer queues as it starts reads its history in (§11c.3).
#[tokio::test]
async fn the_history_of_an_agent_that_comes_to_mount_a_store_is_read_from_the_backlog() {
    let fixture = Fixture::new().await;
    let alice = fixture.token("alice");
    create_store(&fixture, &alice, "notes").await;
    // The conversation is filed with no store attached: whether its turn is
    // wanted rests on the agent's spec alone.
    let ended = chrono::Utc::now() - chrono::Duration::days(1);
    let started = ended - chrono::Duration::minutes(5);
    let filed = fixture
        .call(request(
            "POST",
            &format!("/v1/orgs/{ORG}/projects/{PROJECT}/agents/keeper/sessions:import"),
            Some(&alice),
            Some(json!({ "operation": OPERATION, "sessions": [{
                "createdAt": started.to_rfc3339(),
                "endedAt": ended.to_rfc3339(),
                "turns": [{
                    "at": started.to_rfc3339(),
                    "prompt": "I parked on level three, by the stairs.",
                    "reply": "Noted.",
                }],
            }] })),
        ))
        .await;
    assert_eq!(filed.status(), StatusCode::CREATED);
    let org = OrgName::new(ORG).unwrap();
    let mount = |generation: i64, mounts: Vec<MemoryMount>| {
        let fixture = &fixture;
        let org = &org;
        async move {
            let mut tx = fixture.store.org_tx(org).await.expect("a transaction");
            daimyo_store::agents::upsert(
                &mut tx,
                ORG,
                PROJECT,
                "keeper",
                &serde_json::to_value(agent_spec(PROJECT, OPERATION, &mounts)).unwrap(),
                generation,
                daimyo_store::mirror::Origin::Crd,
            )
            .await
            .expect("the agent's spec is written");
            tx.commit().await.expect("the spec commits");
        }
    };

    mount(2, Vec::new()).await;
    assert_eq!(
        daimyo_engine::recall::index_pending(&fixture.engine, 100).await,
        0,
        "an agent that mounts no store has no recall"
    );
    assert_eq!(
        daimyo_engine::recall::queue_backlog(&fixture.engine).await,
        0,
        "and the backlog owes it nothing"
    );

    mount(3, vec![write_mount("notes")]).await;
    assert_eq!(
        daimyo_engine::recall::index_pending(&fixture.engine, 100).await,
        0,
        "its turn had left the queue"
    );
    assert_eq!(
        daimyo_engine::recall::queue_backlog(&fixture.engine).await,
        1,
        "the backlog queues it"
    );
    assert_eq!(
        daimyo_engine::recall::queue_backlog(&fixture.engine).await,
        0,
        "once"
    );
    assert_eq!(
        daimyo_engine::recall::index_pending(&fixture.engine, 100).await,
        1,
        "and it is read"
    );
    let found = fixture
        .call(request(
            "POST",
            &format!("/v1/recall:search?org={ORG}"),
            Some(&alice),
            Some(json!({ "query": "where did I park" })),
        ))
        .await;
    assert_eq!(found.status(), StatusCode::OK);
    let found = json_body(found).await;
    assert!(found.to_string().contains("level three"), "{found}");
}

/// Sets the daily dream time of `notes` to the time of day of `began`, so
/// the upkeep day began then and a test's next minutes stay inside it
/// whenever it runs.
async fn upkeep_day_began(fixture: &Fixture, token: &str, began: chrono::DateTime<chrono::Utc>) {
    for store in UPKEEP_STORES {
        let patched = fixture
            .call(request(
                "PATCH",
                &format!("/v1/memory-stores/{store}?org={ORG}"),
                Some(token),
                Some(json!({ "upkeep": { "dreamAt": began.format("%H:%M").to_string() } })),
            ))
            .await;
        assert_eq!(patched.status(), StatusCode::OK);
    }
}

/// Posts a dream action and returns the answer.
async fn dream_post(
    fixture: &Fixture,
    token: &str,
    id: &str,
    action: &str,
) -> axum::response::Response {
    fixture
        .call(request(
            "POST",
            &format!("/v1/memory-dreams/{id}:{action}?org={ORG}"),
            Some(token),
            None,
        ))
        .await
}

/// Reverting an applied dream puts each document it wrote back to what it
/// was: a rewritten one to its old body, one the dream created to gone. A
/// document written again after the apply is left as it is and named. Only an
/// applied dream can be reverted, and only once (§11c.3).
#[tokio::test]
async fn a_reverted_dream_puts_back_what_it_wrote_and_leaves_what_changed_since() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    create_store(&fixture, &token, "notes").await;
    write_doc(&fixture, &token, "notes", "runbook.md", "old runbook").await;
    write_doc(&fixture, &token, "notes", "todo.md", "old todo").await;
    let id = dream_with_candidate(
        &fixture,
        &token,
        json!([
            { "path": "runbook.md", "action": "write", "sizeBytes": 11, "content": "new runbook" },
            { "path": "todo.md", "action": "write", "sizeBytes": 8, "content": "new todo" },
            { "path": "fresh.md", "action": "write", "sizeBytes": 5, "content": "fresh" },
        ]),
    )
    .await;

    let early = dream_post(&fixture, &token, &id, "revert").await;
    assert_problem(early, StatusCode::CONFLICT, "conflict").await;
    let approved = dream_post(&fixture, &token, &id, "approve").await;
    assert_eq!(approved.status(), StatusCode::OK);
    assert_eq!(
        doc_text(&fixture, &token, "notes", "fresh.md", "").await,
        "fresh"
    );
    // She writes one of them again after the apply.
    write_doc(&fixture, &token, "notes", "todo.md", "her todo").await;

    let reverted = dream_post(&fixture, &token, &id, "revert").await;
    let status = reverted.status();
    let raw = raw_body(reverted).await;
    assert_eq!(status, StatusCode::OK, "{}", String::from_utf8_lossy(&raw));
    let body: Value = serde_json::from_slice(&raw).expect("json");
    assert_eq!(body["state"], json!("reverted"), "{body}");
    let kept = body["error"].as_str().unwrap_or_default();
    assert!(
        kept.contains("todo.md") && !kept.contains("runbook.md"),
        "{body}"
    );

    assert_eq!(
        doc_text(&fixture, &token, "notes", "runbook.md", "").await,
        "old runbook"
    );
    assert_eq!(
        doc_text(&fixture, &token, "notes", "todo.md", "").await,
        "her todo"
    );
    let gone = fixture
        .call(request(
            "GET",
            &memory_url("notes", "fresh.md"),
            Some(&token),
            None,
        ))
        .await;
    assert_problem(gone, StatusCode::NOT_FOUND, "not-found").await;

    let again = dream_post(&fixture, &token, &id, "revert").await;
    assert_problem(again, StatusCode::CONFLICT, "conflict").await;
}
