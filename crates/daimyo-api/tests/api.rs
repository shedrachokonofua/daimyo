//! Tower `oneshot` tests for the HTTP API (§14.1, §16).
//!
//! The fixture serves a real OIDC issuer over loopback HTTP, because the API
//! resolves every org issuer's `jwks_uri` through discovery (§7.1), and mints
//! workload tokens through the same signer the API verifies against.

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
use daimyo_types::contract::TaskContext;
use daimyo_types::crd::{AgentSpec, ConfigRef, OperationSpec, Resources, SchemaRef};
use daimyo_types::grants::SecretString;
use daimyo_types::ids::{AgentName, OrgName, ProjectName, RevisionId, SessionId, TaskId};
use daimyo_types::principal::Actor;
use daimyo_types::problem::ProblemKind;
use daimyo_types::task::FailureReason;
use daimyo_types::task::{TaskState, TriggerInfo, TriggerKind};
use daimyo_types::workload::Workload;
use http_body_util::BodyExt;
use p256::ecdsa::SigningKey;
use serde_json::{Value, json};
use tower::ServiceExt;
use url::Url;

/// The org the fixtures use.
const ORG: &str = "seven30";
/// A second org, for the cross-org tests.
const OTHER: &str = "other";
/// The project the agent belongs to.
const PROJECT: &str = "marrow";
/// The agent the tasks execute.
const AGENT: &str = "echo";
/// The operation the tasks invoke.
const OPERATION: &str = "say";
/// The sandbox class the fixture seeds.
const SANDBOX_CLASS: &str = "shell";
/// The public base URL the API believes it serves.
const BASE_URL: &str = "http://127.0.0.1:8080";

/// The admin URL of the dev PostgreSQL.
fn database_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL")
        .unwrap_or_else(|_| "postgres://daimyo:daimyo@localhost:5432/daimyo".to_owned())
}

/// The NATS URL of the dev stack.
fn nats_url() -> String {
    std::env::var("DAIMYO_TEST_NATS_URL").unwrap_or_else(|_| "nats://localhost:4222".to_owned())
}

/// The api-role URL for `database`.
fn api_url(database: &str) -> String {
    database.replace("daimyo:daimyo@", "daimyo_api:daimyo@")
}

/// The engine-role URL for `database`.
fn engine_url(database: &str) -> String {
    database.replace("daimyo:daimyo@", "daimyo_engine:daimyo@")
}

/// A launcher that refuses every task: the API tests never drive workflows.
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
        _run: &daimyo_types::ids::TaskId,
    ) -> Result<daimyo_workflow::TaskSnapshot, daimyo_types::problem::Problem> {
        Err(daimyo_types::problem::Problem::new(
            daimyo_types::problem::ProblemKind::Unavailable,
        ))
    }

    async fn cancel_task(
        &self,
        _principal: &daimyo_types::principal::Principal,
        _task: &daimyo_types::ids::TaskId,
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
        replica_id: "api-test".to_owned(),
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

impl TestIssuer {
    /// Starts a test issuer on a loopback port and returns it.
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
        self.token_expiring(user, groups, chrono::Utc::now().timestamp() + 600)
    }

    /// Mints a token for `user` with `groups` that expires at `exp`.
    fn token_expiring(&self, user: &str, groups: &[&str], exp: i64) -> String {
        let header = URL_SAFE_NO_PAD.encode(
            serde_json::to_vec(&json!({"alg": "ES256", "typ": "JWT", "kid": "test"})).unwrap(),
        );
        let payload = URL_SAFE_NO_PAD.encode(
            serde_json::to_vec(&json!({
                "iss": self.base.as_str(),
                "aud": "daimyo",
                "sub": format!("user:{user}"),
                "preferred_username": user,
                "exp": exp,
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

    /// Mints a GitLab-style CI token carrying `project_path` and `namespace_path`.
    fn ci_token(&self, project_path: &str, namespace_path: &str) -> String {
        let header = URL_SAFE_NO_PAD.encode(
            serde_json::to_vec(&json!({"alg": "ES256", "typ": "JWT", "kid": "test"})).unwrap(),
        );
        let payload = URL_SAFE_NO_PAD.encode(
            serde_json::to_vec(&json!({
                "iss": self.base.as_str(),
                "aud": "daimyo",
                "sub": format!("project_path:{project_path}"),
                "project_path": project_path,
                "namespace_path": namespace_path,
                "exp": chrono::Utc::now().timestamp() + 600,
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

/// A test fixture: a router, a store and a token minter.
struct Fixture {
    /// The axum router under test.
    app: Router,
    /// The metrics-only router the server binds to the metrics port.
    metrics: Router,
    /// The store the fixture migrated.
    store: Store,
    /// The test issuer the fixture's user tokens come from.
    issuer: TestIssuer,
    /// The task-token issuer the fixture's task tokens come from.
    task_issuer: Arc<TaskTokenIssuer>,
    nats: NatsRouter,
    /// The NATS status `/readyz` reports; tests feed it probe outcomes.
    nats_health: Arc<daimyo_api::NatsHealth>,
    /// The engine dependencies the router runs over, for the in-process gauges.
    engine: Arc<daimyo_engine::EngineDeps>,
}

/// The fixture's default signer: a local key for each test org.
fn default_signer() -> Arc<dyn Signer> {
    Arc::new(LocalSigner::generate([
        OrgName::new(ORG).unwrap(),
        OrgName::new(OTHER).unwrap(),
    ]))
}

impl Fixture {
    /// Builds a fixture over a fresh database, authorizing with the baseline.
    async fn new() -> Self {
        Self::build(Arc::new(BaselineAuthz), default_signer()).await
    }

    /// Builds a fixture over a fresh database whose engine authorizes with
    /// `authz`.
    async fn with_authz(authz: Arc<dyn daimyo_engine::AuthzSource>) -> Self {
        Self::build(authz, default_signer()).await
    }

    async fn with_store_authz() -> Self {
        Self::build_with_managed_and_workflow_authz(
            Arc::new(BaselineAuthz),
            default_signer(),
            None,
            None,
        )
        .await
    }

    /// Builds a fixture whose workflow routes authorize with `authz`.
    async fn with_workflow_authz(authz: Arc<dyn daimyo_workflow::AuthzSource>) -> Self {
        Self::build_with_managed_and_workflow_authz(
            Arc::new(BaselineAuthz),
            default_signer(),
            None,
            Some(authz),
        )
        .await
    }

    /// Builds a fixture over a fresh database whose task tokens and JWKS come
    /// from `signer`.
    async fn with_signer(signer: Arc<dyn Signer>) -> Self {
        Self::build(Arc::new(BaselineAuthz), signer).await
    }

    /// Builds a fixture over a fresh database whose engine authorizes with
    /// `authz` and whose task tokens and JWKS come from `signer`.
    async fn build(authz: Arc<dyn daimyo_engine::AuthzSource>, signer: Arc<dyn Signer>) -> Self {
        Self::build_with_managed(authz, signer, None).await
    }

    /// Builds a write-enabled router over the same real store and issuer.
    async fn with_managed(store: Arc<dyn daimyo_api::routes::managed::ManagedCrStore>) -> Self {
        Self::build_with_managed(Arc::new(BaselineAuthz), default_signer(), Some(store)).await
    }

    async fn with_managed_store_authz(
        store: Arc<dyn daimyo_api::routes::managed::ManagedCrStore>,
    ) -> Self {
        Self::build_with_managed_and_workflow_authz(
            Arc::new(BaselineAuthz),
            default_signer(),
            Some(store),
            None,
        )
        .await
    }

    async fn build_with_managed(
        authz: Arc<dyn daimyo_engine::AuthzSource>,
        signer: Arc<dyn Signer>,
        managed: Option<Arc<dyn daimyo_api::routes::managed::ManagedCrStore>>,
    ) -> Self {
        Self::build_with_managed_and_workflow_authz(
            authz,
            signer,
            managed,
            Some(Arc::new(BaselineAuthz)),
        )
        .await
    }

    async fn build_with_managed_and_workflow_authz(
        authz: Arc<dyn daimyo_engine::AuthzSource>,
        signer: Arc<dyn Signer>,
        managed: Option<Arc<dyn daimyo_api::routes::managed::ManagedCrStore>>,
        workflow_authz: Option<Arc<dyn daimyo_workflow::AuthzSource>>,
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
        let task_issuer = Arc::new(TaskTokenIssuer::new(
            Url::parse(BASE_URL).unwrap(),
            signer.clone(),
        ));
        seed(&store, issuer.url()).await;
        let (authz, workflow_authz) = match workflow_authz {
            Some(workflow_authz) => (authz, workflow_authz),
            None => {
                let source = Arc::new(daimyo_api::StoreAuthz::new(store.share()));
                (
                    source.clone() as Arc<dyn daimyo_engine::AuthzSource>,
                    source as Arc<dyn daimyo_workflow::AuthzSource>,
                )
            }
        };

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
        let broker = Arc::new(Broker::new(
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
        ));
        let cfg = EngineConfig::default();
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
        let kube = kube::Client::new(NoPods, "default");
        let sandbox = Arc::new(daimyo_sandbox::SandboxService::with_policies(
            kube,
            store.share(),
            daimyo_sandbox::SandboxConfig::default(),
            Arc::new(sandbox_policies()),
        ));
        let api_state = |workflow| {
            ApiState::new(
                deps.clone(),
                signer.clone(),
                nats.clone(),
                Url::parse(BASE_URL).unwrap(),
                sandbox.clone(),
                workflow,
                None,
            )
        };
        let state = api_state(daimyo_api::WorkflowSetup {
            deps: workflow_deps(&store),
            authz: workflow_authz.clone(),
            secrets: Arc::new(StaticSecrets::new()),
        })
        .await
        .expect("the api state builds");
        let nats_health = Arc::new(daimyo_api::NatsHealth::new());
        let state = state.with_nats_health(nats_health.clone());
        let state = match managed {
            Some(managed) => state.with_managed_store(managed, daimyo_config::HarnessImages::new()),
            None => state,
        };
        let metrics_state = api_state(daimyo_api::WorkflowSetup {
            deps: workflow_deps(&store),
            authz: workflow_authz,
            secrets: Arc::new(StaticSecrets::new()),
        })
        .await
        .expect("the metrics state builds");
        Self {
            app: router(state),
            metrics: daimyo_api::routes::metrics::metrics_router(metrics_state),
            store,
            issuer,
            task_issuer,
            nats_health,
            nats,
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

    /// A GitLab-style CI token for `project_path` in `namespace_path`.
    fn ci_token(&self, project_path: &str, namespace_path: &str) -> String {
        self.issuer.ci_token(project_path, namespace_path)
    }

    /// The fixture issuer's URL, for org specs that trust it.
    fn issuer_url(&self) -> Url {
        self.issuer.url().clone()
    }

    /// A task token for `org` naming `task`.
    async fn task_token(&self, org: &str, task: &TaskId) -> String {
        self.workload_token(org, Workload::Task(task.clone()), Default::default())
            .await
    }

    /// A session token for `org` naming `session`.
    async fn session_token(&self, org: &str, session: &SessionId) -> String {
        self.workload_token(org, Workload::Session(session.clone()), Default::default())
            .await
    }

    /// A workload token with the fixture's agent and delegation claims.
    async fn workload_token(
        &self,
        org: &str,
        workload: Workload,
        trust: daimyo_types::crd::AgentTrust,
    ) -> String {
        self.task_issuer
            .issue(TaskClaims {
                trust,
                org: OrgName::new(org).unwrap(),
                project: ProjectName::new(PROJECT).unwrap(),
                agent: AgentName::new(AGENT).unwrap(),
                workload,
                revision: RevisionId::from_number(1).unwrap(),
                operation: daimyo_types::ids::OperationName::new(OPERATION).unwrap(),
                trigger: TriggerInfo::new(TriggerKind::Api, "user:alice"),
                aud: "daimyo".to_owned(),
                exp: chrono::Utc::now() + chrono::Duration::minutes(10),
                act: Some(Actor::new("user:alice", None)),
                swarm: None,
            })
            .await
            .expect("a workload token is issued")
    }
}

/// Writes the orgs, the agent, a ready revision and one task into the store.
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
    daimyo_store::sandboxes::upsert_class(
        &mut tx,
        ORG,
        SANDBOX_CLASS,
        &serde_json::to_value(sandbox_class_spec()).unwrap(),
        1,
        true,
    )
    .await
    .expect("the sandbox class is written");
    daimyo_store::projects::upsert(&mut tx, ORG, PROJECT, &json!({}), 1)
        .await
        .expect("the project is written");
    daimyo_store::agents::upsert(
        &mut tx,
        ORG,
        PROJECT,
        AGENT,
        &serde_json::to_value(agent_spec()).unwrap(),
        1,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .expect("the agent is written");
    daimyo_store::revisions::insert(&mut tx, ORG, AGENT, "r-1", "hash", &compiled_revision())
        .await
        .expect("the revision is written");
    daimyo_store::revisions::set_ready(&mut tx, ORG, AGENT, "r-1", true, &json!([]))
        .await
        .expect("the revision is ready");
    daimyo_store::endpoints::upsert(&mut tx, ORG, AGENT, "stable", "r-1", None, None)
        .await
        .expect("the endpoint is written");
    daimyo_store::tasks::insert(
        &mut tx,
        &daimyo_store::tasks::NewTask {
            id: TaskId::generate(),
            org: org.clone(),
            project: ProjectName::new(PROJECT).unwrap(),
            agent: AgentName::new(AGENT).unwrap(),
            operation: daimyo_types::ids::OperationName::new(OPERATION).unwrap(),
            revision: RevisionId::from_number(1).unwrap(),
            state: TaskState::Running,
            input: json!({ "text": "hi" }),
            trigger: json!({ "kind": "api", "by": "user:alice" }),
            principal: "user:alice".to_owned(),
            act: None,
            deadline: chrono::Utc::now() + chrono::Duration::hours(1),
            session_id: None,
            files: serde_json::json!([]),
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
    .expect("the task is written");
    tx.commit().await.expect("the agent transaction commits");
}

/// The compiled revision the fixture stores.
fn compiled_revision() -> Value {
    json!({
        "image": "registry.gitlab.home.shdr.ch/seven30/marrow@sha256:4f",
        "contract": "v1",
        "operations": [{
            "name": OPERATION,
            "inputSchema": {
                "type": "object",
                "properties": { "text": { "type": "string" } },
                "required": ["text"],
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
    })
}

/// The agent spec the fixture seeds.
fn agent_spec() -> AgentSpec {
    AgentSpec {
        requirements: Vec::new(),
        trust: Default::default(),
        project: ProjectName::new(PROJECT).unwrap(),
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
            name: daimyo_types::ids::OperationName::new(OPERATION).unwrap(),
            input_schema: Some(SchemaRef::Inline(
                json!({
                    "type": "object",
                    "properties": { "text": { "type": "string" } },
                    "required": ["text"],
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
        sessions: None,
        durability: None,
        memory: Vec::new(),
        mounts: Vec::new(),
        git: None,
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

/// A cluster that holds no pods: every request answers 404, so the launch
/// fails and a later delete finds its pod already gone (§10.1).
#[derive(Clone)]
struct NoPods;

impl tower_service::Service<Request<kube::client::Body>> for NoPods {
    type Response = axum::http::Response<http_body_util::Full<bytes::Bytes>>;
    type Error = std::convert::Infallible;
    type Future = std::future::Ready<Result<Self::Response, Self::Error>>;

    fn poll_ready(
        &mut self,
        _cx: &mut std::task::Context<'_>,
    ) -> std::task::Poll<Result<(), Self::Error>> {
        std::task::Poll::Ready(Ok(()))
    }

    fn call(&mut self, _req: Request<kube::client::Body>) -> Self::Future {
        const NOT_FOUND: &str = r#"{"kind":"Status","apiVersion":"v1","status":"Failure","reason":"NotFound","code":404}"#;
        std::future::ready(Ok(axum::http::Response::builder()
            .status(404)
            .header(header::CONTENT_TYPE, "application/json")
            .body(http_body_util::Full::new(bytes::Bytes::from_static(
                NOT_FOUND.as_bytes(),
            )))
            .expect("a 404 response")))
    }
}

/// The sandbox class spec the fixture seeds.
fn sandbox_class_spec() -> daimyo_types::crd::SandboxClassSpec {
    daimyo_types::crd::SandboxClassSpec {
        egress: Vec::new(),
        image: Some("registry.example/daimyo/shell@sha256:abc".to_owned()),
        image_repository: None,
        resources: Resources {
            cpu: "500m".to_owned(),
            memory: "512Mi".to_owned(),
            workspace: "1Gi".to_owned(),
            requests: None,
        },
        default_ttl: daimyo_types::crd::Duration::parse("1h").unwrap(),
        max_ttl: daimyo_types::crd::Duration::parse("24h").unwrap(),
        env: std::collections::BTreeMap::new(),
        nix: false,
        runtime_class_name: None,
        swarm: None,
    }
}

/// The sandbox creation path of the fixture's org.
fn sandboxes_path() -> String {
    format!("/v1/orgs/{ORG}/sandboxes")
}

/// Builds a request with the given method, path, token and body.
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

/// The task path of the fixture's agent.
fn tasks_path() -> String {
    format!("/v1/orgs/{ORG}/projects/{PROJECT}/agents/{AGENT}/operations/{OPERATION}/tasks")
}

#[tokio::test]
async fn external_task_token_can_read_only_its_own_task_not_personal_api_data() {
    let fixture = Fixture::new().await;
    let user = fixture.token("alice");
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/tasks?org={ORG}"),
            Some(&user),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let page = json_body(response).await;
    let task = TaskId::new(page["items"][0]["id"].as_str().unwrap()).unwrap();
    let token = fixture
        .workload_token(
            ORG,
            Workload::Task(task.clone()),
            daimyo_types::crd::AgentTrust::External,
        )
        .await;
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/tasks/{task}"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    for path in [
        format!("/v1/tasks?org={ORG}"),
        format!("/v1/orgs/{ORG}/agents"),
        format!("/v1/orgs/{ORG}/datasets"),
    ] {
        let response = fixture
            .call(request("GET", &path, Some(&token), None))
            .await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{path}");
    }
    let mut invoke = request(
        "POST",
        &tasks_path(),
        Some(&token),
        Some(json!({"input":{"text":"no"}})),
    );
    invoke
        .headers_mut()
        .insert("idempotency-key", "external-denied".parse().unwrap());
    assert_eq!(fixture.call(invoke).await.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn external_session_token_reads_active_turn_but_not_session_history() {
    let fixture = Fixture::new().await;
    let turn = seeded_task(&fixture).await;
    let session = SessionId::generate();
    let mut tx = fixture.store.engine_tx().await.unwrap();
    daimyo_store::sessions::insert(
        &mut tx,
        &daimyo_store::sessions::NewSession {
            id: session.clone(),
            org: OrgName::new(ORG).unwrap(),
            project: ProjectName::new(PROJECT).unwrap(),
            agent: AgentName::new(AGENT).unwrap(),
            revision: RevisionId::from_number(1).unwrap(),
            turn_operation: daimyo_types::ids::OperationName::new(OPERATION).unwrap(),
            owner: "user:alice".into(),
            state: daimyo_types::session::SessionState::Hot,
            idle_ttl_s: 600,
            max_lifetime_s: 3600,
            expires_at: chrono::Utc::now() + chrono::Duration::hours(1),
        },
    )
    .await
    .unwrap();
    sqlx::query("UPDATE tasks SET session_id = $1 WHERE id = $2")
        .bind(session.as_str())
        .bind(turn.as_str())
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let token = fixture
        .workload_token(
            ORG,
            Workload::Session(session.clone()),
            daimyo_types::crd::AgentTrust::External,
        )
        .await;
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/tasks/{turn}"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/sessions/{session}"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let mut tx = fixture.store.engine_tx().await.unwrap();
    sqlx::query("UPDATE tasks SET state = 'succeeded' WHERE id = $1")
        .bind(turn.as_str())
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/tasks/{turn}"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(
        response.status(),
        StatusCode::FORBIDDEN,
        "an old turn is not the active own task"
    );
}

/// The E2E K5c regression: with NATS unavailable, `/readyz` still answers
/// ready. It reports the background checker's last probe (fed here, while the
/// real NATS is up) instead of probing NATS itself: a handler that asked NATS
/// would answer "ok", not the recorded failure. No latency bound, which would
/// measure the runner.
#[tokio::test]
async fn readyz_answers_promptly_while_nats_is_unavailable() {
    let fixture = Fixture::new().await;
    let client = fixture.nats.default_client();
    client.flush().await.unwrap();
    let stats = client.statistics();
    let sent = || {
        stats
            .out_messages
            .load(std::sync::atomic::Ordering::Relaxed)
    };
    let before = sent();
    fixture
        .nats_health
        .record(Err("connection refused".to_owned()));
    let response = fixture.call(request("GET", "/readyz", None, None)).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = json_body(response).await;
    assert_eq!(body["status"], json!("ready"));
    assert_eq!(body["checks"]["database"], json!("ok"));
    assert_eq!(body["checks"]["nats"], json!("unavailable"));
    assert_eq!(body["checks"]["natsError"], json!("connection refused"));

    fixture.nats_health.record(Ok(()));
    let body = json_body(fixture.call(request("GET", "/readyz", None, None)).await).await;
    assert_eq!(body["checks"]["nats"], json!("ok"));
    client.flush().await.unwrap();
    assert_eq!(sent(), before, "readiness must not send a NATS probe");
}

/// The 2026-10-31 outage: `/readyz` probed through the engine pool, so a
/// saturated pool marked every replica unready and the Service dropped them
/// all. Readiness must answer from its own connection while the engine pool
/// has none to spare.
#[tokio::test]
async fn readyz_stays_ready_while_the_engine_pool_is_exhausted() {
    let fixture = Fixture::new().await;
    let mut held = Vec::new();
    for _ in 0..10 {
        held.push(
            fixture
                .store
                .engine_conn()
                .await
                .expect("engine connection"),
        );
    }
    let response = fixture.call(request("GET", "/readyz", None, None)).await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(json_body(response).await["checks"]["database"], json!("ok"));
    drop(held);
}

#[tokio::test]
async fn a_request_without_a_token_is_unauthenticated() {
    let fixture = Fixture::new().await;
    let response = fixture
        .call(request(
            "POST",
            &tasks_path(),
            None,
            Some(json!({ "input": { "text": "hi" } })),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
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
        Some(
            format!(
                "https://daimyo.home.shdr.ch/errors/{}",
                ProblemKind::Unauthenticated.slug()
            )
            .as_str()
        )
    );
}

#[tokio::test]
async fn a_task_creation_without_an_idempotency_key_is_invalid() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let response = fixture
        .call(request(
            "POST",
            &tasks_path(),
            Some(&token),
            Some(json!({ "input": { "text": "hi" } })),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let body = json_body(response).await;
    assert_eq!(
        body.get("type").and_then(Value::as_str),
        Some("https://daimyo.home.shdr.ch/errors/invalid-input")
    );
    assert!(
        body.get("errors")
            .and_then(Value::as_array)
            .is_some_and(|errors| !errors.is_empty()),
        "the problem lists the missing header"
    );
}

#[tokio::test]
async fn schema_invalid_input_is_invalid_with_errors() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let mut request = request(
        "POST",
        &tasks_path(),
        Some(&token),
        Some(json!({ "input": {} })),
    );
    request
        .headers_mut()
        .insert("idempotency-key", "k-schema".parse().unwrap());
    let response = fixture.call(request).await;
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let body = json_body(response).await;
    assert_eq!(
        body.get("type").and_then(Value::as_str),
        Some("https://daimyo.home.shdr.ch/errors/invalid-input")
    );
    assert!(
        body.get("errors")
            .and_then(Value::as_array)
            .is_some_and(|errors| !errors.is_empty()),
        "the problem lists the schema errors"
    );
}

struct PermittingAgentCalls;

#[async_trait::async_trait]
impl daimyo_engine::AuthzSource for PermittingAgentCalls {
    async fn authorizer(
        &self,
        _org: &OrgName,
    ) -> Result<Arc<daimyo_authz::Authorizer>, daimyo_types::problem::Problem> {
        Ok(Arc::new(daimyo_authz::Authorizer::new(&[("test-agent-calls".to_owned(),
            r#"permit(principal is Task, action == Action::"agent::invoke", resource is Operation);"#.to_owned())]).expect("policy")))
    }
}

#[tokio::test]
async fn direct_task_api_cannot_bypass_agent_call_concurrency_budget() {
    let fixture = Fixture::with_authz(Arc::new(PermittingAgentCalls)).await;
    let parent = seeded_task(&fixture).await;
    let mut tx = fixture.store.engine_tx().await.expect("tx");
    sqlx::query("UPDATE revisions SET compiled = jsonb_set(compiled, '{calls}', $1::jsonb) WHERE org_id = $2 AND agent = $3")
        .bind(json!([format!("{AGENT}.{OPERATION}")])).bind(ORG).bind(AGENT).execute(&mut *tx).await.expect("allowed call");
    tx.commit().await.expect("commit");
    let token = fixture.task_token(ORG, &parent).await;
    for index in 0..5 {
        let mut create = request(
            "POST",
            &tasks_path(),
            Some(&token),
            Some(json!({"input":{"text":"hi"},"agentCall":false,"internal":true})),
        );
        create.headers_mut().insert(
            "idempotency-key",
            format!("direct-call-{index}").parse().unwrap(),
        );
        let response = fixture.call(create).await;
        if index < 4 {
            assert_eq!(response.status(), StatusCode::OK);
        } else {
            assert_eq!(response.status(), StatusCode::FORBIDDEN);
            assert_eq!(
                json_body(response).await["detail"],
                "Too many agent calls in this turn"
            );
        }
    }
}

#[tokio::test]
async fn a_task_token_of_another_org_is_policy_denied() {
    let fixture = Fixture::new().await;
    let mut tx = fixture
        .store
        .org_tx(&OrgName::new(ORG).unwrap())
        .await
        .expect("an org transaction");
    let rows = daimyo_store::tasks::list(
        &mut tx,
        &daimyo_store::tasks::TaskFilter {
            org: Some(&OrgName::new(ORG).unwrap()),
            limit: 1,
            ..Default::default()
        },
    )
    .await
    .expect("the seeded task is listed");
    let task = rows
        .first()
        .expect("the fixture seeded a task")
        .task_id()
        .unwrap();

    // The token names a different task, so the principal and the resource are
    // distinct Cedar entities and the denial comes from the org boundary.
    let token = fixture.task_token(OTHER, &TaskId::generate()).await;
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/tasks/{task}"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let body = json_body(response).await;
    assert_eq!(
        body.get("type").and_then(Value::as_str),
        Some("https://daimyo.home.shdr.ch/errors/policy-denied")
    );
}

#[tokio::test]
async fn parent_filter_and_workload_identity_do_not_accept_forged_parent_input() {
    let fixture = Fixture::new().await;
    let parent = seeded_task(&fixture).await;
    let user = fixture.token("alice");
    let mut create = request(
        "POST",
        &tasks_path(),
        Some(&user),
        Some(json!({
            "input": {"text":"hi"}, "parentTaskId": parent, "parent": parent
        })),
    );
    create
        .headers_mut()
        .insert("idempotency-key", "parent-filter".parse().unwrap());
    let response = fixture.call(create).await;
    assert_eq!(response.status(), StatusCode::OK);
    let child = json_body(response).await;
    assert!(
        child.get("parentTaskId").is_none_or(Value::is_null),
        "user input cannot forge ancestry"
    );
    let child_id = TaskId::new(child["id"].as_str().unwrap()).unwrap();
    let mut tx = fixture.store.engine_tx().await.expect("tx");
    daimyo_store::tasks::set_parent(&mut tx, &child_id, &parent)
        .await
        .expect("record parent");
    tx.commit().await.expect("commit");
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/tasks?org={ORG}&parent={parent}"),
            Some(&user),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let page = json_body(response).await;
    assert_eq!(page["items"].as_array().unwrap().len(), 1);
    assert_eq!(page["items"][0]["id"], child["id"]);
    assert_eq!(page["items"][0]["parentTaskId"], json!(parent));
    let token = fixture.task_token(ORG, &parent).await;
    let response = fixture
        .call(request("GET", "/v1/workload/parent", Some(&token), None))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        json_body(response).await,
        json!({"task":parent,"childCalls":{"total":1,"concurrent":1}})
    );
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/workload/parent?org={ORG}"),
            Some(&user),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        json_body(response).await["detail"],
        "a workload identity is required"
    );
}

/// The 2026-10-31 outage: listing tasks (and sessions, the same shape) held
/// one engine connection while waiting for a second, so as many concurrent
/// lists as the pool has connections each held one and waited on the others
/// until the acquire timeout.
#[tokio::test]
async fn concurrent_lists_do_not_deadlock_the_engine_pool() {
    let fixture = Fixture::new().await;
    let parent = seeded_task(&fixture).await;
    let user = fixture.token("alice");
    let paths = [
        format!("/v1/tasks?org={ORG}&parent={parent}"),
        format!("/v1/sessions?org={ORG}"),
    ];
    let lists =
        (0..32).map(|i| fixture.call(request("GET", &paths[i % paths.len()], Some(&user), None)));
    let responses = tokio::time::timeout(
        std::time::Duration::from_secs(4),
        futures::future::join_all(lists),
    )
    .await
    .expect("32 concurrent lists finish before the pool's acquire timeout");
    for response in responses {
        assert_eq!(response.status(), StatusCode::OK);
    }
}

#[tokio::test]
async fn the_same_idempotency_key_returns_the_same_task() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");

    let mut first = request(
        "POST",
        &tasks_path(),
        Some(&token),
        Some(json!({ "input": { "text": "hi" } })),
    );
    first
        .headers_mut()
        .insert("idempotency-key", "k-same".parse().unwrap());
    let response = fixture.call(first).await;
    assert_eq!(response.status(), StatusCode::OK);
    let first_task = json_body(response).await;
    let id = first_task
        .get("id")
        .and_then(Value::as_str)
        .expect("the task has an id")
        .to_owned();

    let mut second = request(
        "POST",
        &tasks_path(),
        Some(&token),
        Some(json!({ "input": { "text": "hi" } })),
    );
    second
        .headers_mut()
        .insert("idempotency-key", "k-same".parse().unwrap());
    let response = fixture.call(second).await;
    assert_eq!(response.status(), StatusCode::OK);
    let second_task = json_body(response).await;
    assert_eq!(
        second_task.get("id").and_then(Value::as_str),
        Some(id.as_str())
    );
}

#[tokio::test]
async fn an_unknown_task_is_not_found() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/tasks/{}", TaskId::generate()),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn the_agents_route_lists_the_seeded_agent() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/orgs/{ORG}/agents"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = json_body(response).await;
    let items = body.get("items").and_then(Value::as_array).expect("items");
    assert_eq!(items.len(), 1, "the seeded agent is listed");
    assert_eq!(
        items[0].get("name").and_then(Value::as_str),
        Some(AGENT),
        "and it is the echo agent"
    );
}

/// A task token of one org may not list another org's agents: the org
/// boundary refuses the collection read before any row is listed, and the
/// refusal is audited as a deny. The same token still lists its own org.
#[tokio::test]
async fn a_task_token_of_another_org_cannot_list_an_orgs_agents() {
    let fixture = Fixture::new().await;
    let token = fixture.task_token(OTHER, &TaskId::generate()).await;
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/orgs/{ORG}/agents"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let body = json_body(response).await;
    assert_eq!(
        body.get("type").and_then(Value::as_str),
        Some("https://daimyo.home.shdr.ch/errors/policy-denied")
    );
    assert_eq!(body["policies"], json!(["baseline-org-boundary"]));

    // The refusal lands on the chain of the org that authenticated the caller.
    let today = chrono::Utc::now().date_naive();
    let mut conn = fixture.store.engine_tx().await.expect("engine tx");
    let other = daimyo_store::audit::list_day(&mut conn, &OrgName::new(OTHER).unwrap(), today)
        .await
        .expect("other's audit rows");
    let _ = conn.commit().await;
    let deny = other
        .iter()
        .find(|row| row.action == "agent::read")
        .expect("the refused list is audited");
    assert_eq!(deny.decision, "deny");
    assert_eq!(deny.resource, format!("orgs/{ORG}"));
    assert_eq!(deny.policy_ids, vec!["baseline-org-boundary".to_owned()]);

    let own = fixture
        .call(request(
            "GET",
            &format!("/v1/orgs/{OTHER}/agents"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(own.status(), StatusCode::OK);
    assert_eq!(json_body(own).await["items"], json!([]));
}

#[tokio::test]
async fn the_agent_view_lists_a_deleted_agents_revisions_as_retired() {
    let fixture = Fixture::new().await;
    let mut tx = fixture.store.engine_tx().await.expect("engine tx");
    daimyo_store::mirror::delete(
        &mut tx,
        daimyo_store::mirror::MirroredKind::Agent,
        ORG,
        AGENT,
    )
    .await
    .expect("the agent is deleted");
    // Created again: its first revision numbers after the retired r-1.
    daimyo_store::agents::upsert(
        &mut tx,
        ORG,
        PROJECT,
        AGENT,
        &serde_json::to_value(agent_spec()).unwrap(),
        1,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .expect("the agent is written again");
    daimyo_store::revisions::insert(&mut tx, ORG, AGENT, "r-2", "hash-2", &compiled_revision())
        .await
        .expect("the revision is written");
    daimyo_store::revisions::set_ready(&mut tx, ORG, AGENT, "r-2", true, &json!([]))
        .await
        .expect("the revision is ready");
    daimyo_store::endpoints::upsert(&mut tx, ORG, AGENT, "stable", "r-2", None, None)
        .await
        .expect("the endpoint is written");
    tx.commit().await.expect("commit");

    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/orgs/{ORG}/agents/{AGENT}"),
            Some(&fixture.token("alice")),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = json_body(response).await;
    let revisions = body["items"][0]["revisions"]
        .as_array()
        .expect("revisions")
        .clone();
    let by_id = |id: &str| {
        revisions
            .iter()
            .find(|revision| revision["id"] == id)
            .unwrap_or_else(|| panic!("revision {id} is listed"))
            .clone()
    };
    let retired = by_id("r-1");
    assert_eq!(retired["ready"], false, "a retired revision is not ready");
    assert!(
        retired["retiredAt"].is_string(),
        "and says when it retired: {retired}"
    );
    let live = by_id("r-2");
    assert_eq!(live["ready"], true);
    assert!(live.get("retiredAt").is_none(), "{live}");
}

/// The agent view lists each operation of the stable revision with its input
/// and output schemas: an image agent's declared operation, and a harness
/// agent's default `ask` (§14.1).
#[tokio::test]
async fn the_agent_view_lists_each_operation_with_its_schemas() {
    let fixture = Fixture::new().await;
    let harness = "researcher";
    let mut tx = fixture.store.engine_tx().await.expect("engine tx");
    daimyo_store::agents::upsert(
        &mut tx,
        ORG,
        PROJECT,
        harness,
        &json!({ "project": PROJECT, "description": "Answers questions." }),
        1,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .expect("the harness agent is written");
    let compiled = json!({
        "image": "registry.gitlab.home.shdr.ch/daimyo/harness-claude-code@sha256:01",
        "harness": "claude-code",
        "contract": "v1",
        "operations": [{
            "name": "ask",
            "inputSchema": daimyo_types::crd::HarnessSpec::ask_input_schema(),
            "outputSchema": daimyo_types::crd::HarnessSpec::text_output_schema(),
        }],
        "resources": { "cpu": "1", "memory": "2Gi", "workspace": "4Gi" },
        "grants": [],
        "sandboxes": [],
        "calls": [],
        "configContents": {},
        "contentHash": "hash-harness",
    });
    daimyo_store::revisions::insert(&mut tx, ORG, harness, "r-1", "hash-harness", &compiled)
        .await
        .expect("the harness revision is written");
    daimyo_store::revisions::set_ready(&mut tx, ORG, harness, "r-1", true, &json!([]))
        .await
        .expect("the harness revision is ready");
    daimyo_store::endpoints::upsert(&mut tx, ORG, harness, "stable", "r-1", None, None)
        .await
        .expect("the harness endpoint is written");
    tx.commit().await.expect("commit");
    let token = fixture.token("alice");

    let image = json_body(
        fixture
            .call(request(
                "GET",
                &format!("/v1/orgs/{ORG}/agents/{AGENT}"),
                Some(&token),
                None,
            ))
            .await,
    )
    .await;
    assert_eq!(
        image["items"][0]["operations"],
        json!([{
            "name": OPERATION,
            "inputSchema": {
                "type": "object",
                "properties": { "text": { "type": "string" } },
                "required": ["text"],
            },
            "outputSchema": { "type": "object" },
        }]),
        "the image agent lists its declared operation: {image}"
    );

    let harness_view = json_body(
        fixture
            .call(request(
                "GET",
                &format!("/v1/orgs/{ORG}/agents/{harness}"),
                Some(&token),
                None,
            ))
            .await,
    )
    .await;
    assert_eq!(
        harness_view["items"][0]["operations"],
        json!([{
            "name": "ask",
            "inputSchema": daimyo_types::crd::HarnessSpec::ask_input_schema(),
            "outputSchema": daimyo_types::crd::HarnessSpec::text_output_schema(),
        }]),
        "the harness agent lists its default ask: {harness_view}"
    );
}

/// An operation the agent does not serve is `not-found`, and the detail names
/// the operations it does serve.
#[tokio::test]
async fn an_unknown_operation_names_the_valid_operations() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let path = format!("/v1/orgs/{ORG}/projects/{PROJECT}/agents/{AGENT}/operations/nope/tasks");
    let mut req = request(
        "POST",
        &path,
        Some(&token),
        Some(json!({ "input": { "text": "hi" } })),
    );
    req.headers_mut()
        .insert("idempotency-key", "k-unknown-op".parse().unwrap());
    let response = fixture.call(req).await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let body = json_body(response).await;
    let detail = body["detail"].as_str().expect("the problem has a detail");
    assert!(
        detail.ends_with(&format!("valid operations: {OPERATION}")),
        "the detail names the valid operations: {detail}"
    );
}

#[tokio::test]
async fn the_openid_configuration_is_served_without_a_token() {
    let fixture = Fixture::new().await;
    let response = fixture
        .call(request(
            "GET",
            &format!("/orgs/{ORG}/.well-known/openid-configuration"),
            None,
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = json_body(response).await;
    assert_eq!(
        body.get("issuer").and_then(Value::as_str),
        Some(format!("{BASE_URL}/orgs/{ORG}").as_str())
    );
}

/// The token-exchange grant type (RFC 8693).
const EXCHANGE_GRANT: &str = "urn:ietf:params:oauth:grant-type:token-exchange";
/// The access-token token type (RFC 8693).
const ACCESS_TOKEN: &str = "urn:ietf:params:oauth:token-type:access_token";

/// Sets `tokenExchange` on the stored spec of `org`.
async fn set_token_exchange(fixture: &Fixture, org: &str, rules: Value) {
    let name = OrgName::new(org).unwrap();
    let mut tx = fixture.store.org_tx(&name).await.expect("org tx");
    let row = daimyo_store::orgs::get(&mut tx, org)
        .await
        .expect("org row")
        .expect("org seeded");
    let mut spec = row.spec.clone();
    spec["tokenExchange"] = rules;
    daimyo_store::orgs::upsert(&mut tx, org, &spec, 2)
        .await
        .expect("the rules are written");
    tx.commit().await.expect("commit");
}

/// Lets `meridian` tokens of the fixture org become `deskplane` or `pop` tokens.
async fn allow_meridian_exchange(fixture: &Fixture) {
    set_token_exchange(
        fixture,
        ORG,
        json!([{ "from": "meridian", "to": ["deskplane", "pop"] }]),
    )
    .await;
}

/// The claims of a token of `org` naming `workload`, addressed to `aud`.
fn audience_claims(
    org: &str,
    workload: Workload,
    aud: &str,
    exp: chrono::DateTime<chrono::Utc>,
) -> TaskClaims {
    TaskClaims {
        trust: daimyo_types::crd::AgentTrust::External,
        org: OrgName::new(org).unwrap(),
        project: ProjectName::new(PROJECT).unwrap(),
        agent: AgentName::new(AGENT).unwrap(),
        workload,
        revision: RevisionId::from_number(1).unwrap(),
        operation: daimyo_types::ids::OperationName::new(OPERATION).unwrap(),
        trigger: TriggerInfo::new(TriggerKind::Api, "user:alice"),
        aud: aud.to_owned(),
        exp,
        act: Some(Actor::new(
            "task:seven30/marrow/caller/01J0",
            Some(Actor::new("user:alice", None)),
        )),
        swarm: None,
    }
}

/// A `meridian` token for the seeded running task, valid for ten minutes.
async fn meridian_token(fixture: &Fixture) -> String {
    let task = seeded_task(fixture).await;
    fixture
        .task_issuer
        .issue(audience_claims(
            ORG,
            Workload::Task(task),
            "meridian",
            chrono::Utc::now() + chrono::Duration::minutes(10),
        ))
        .await
        .expect("a meridian token is issued")
}

/// A form-encoded request to the token endpoint of `org`.
fn token_request(org: &str, pairs: &[(&str, &str)]) -> Request<Body> {
    let body = url::form_urlencoded::Serializer::new(String::new())
        .extend_pairs(pairs)
        .finish();
    Request::builder()
        .method("POST")
        .uri(format!("/orgs/{org}/token"))
        .header(header::CONTENT_TYPE, "application/x-www-form-urlencoded")
        .body(Body::from(body))
        .unwrap()
}

/// An exchange of `token` for `audience` at the token endpoint of `org`.
async fn exchange(
    fixture: &Fixture,
    org: &str,
    token: &str,
    audience: &str,
) -> axum::response::Response {
    fixture
        .call(token_request(
            org,
            &[
                ("grant_type", EXCHANGE_GRANT),
                ("subject_token", token),
                ("subject_token_type", ACCESS_TOKEN),
                ("audience", audience),
            ],
        ))
        .await
}

/// Asserts an RFC 6749 §5.2 refusal with `code` that does not echo `token`.
async fn assert_oauth_error(response: axum::response::Response, code: &str, token: &str) {
    assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{code}");
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    assert_eq!(response.headers()[header::CONTENT_TYPE], "application/json");
    let body = json_body(response).await;
    assert_eq!(body["error"], code, "{body}");
    assert!(
        body["error_description"]
            .as_str()
            .is_some_and(|text| !text.is_empty()),
        "{body}"
    );
    assert!(
        !body.to_string().contains(token),
        "the refusal never echoes the token"
    );
}

/// The claims of a compact JWT, unverified.
fn jwt_claims(token: &str) -> Value {
    let payload = token.split('.').nth(1).expect("a compact JWT");
    serde_json::from_slice(&URL_SAFE_NO_PAD.decode(payload).expect("base64url")).expect("claims")
}

/// The `token::exchange` audit rows, oldest first: decision, principal, detail.
async fn exchange_audit_rows(fixture: &Fixture) -> Vec<(String, String, Value)> {
    let mut conn = fixture.store.engine_tx().await.expect("engine tx");
    let rows = sqlx::query_as(
        "SELECT decision, principal, detail FROM audit \
         WHERE action = 'token::exchange' ORDER BY id",
    )
    .fetch_all(&mut *conn)
    .await
    .expect("audit rows");
    let _ = conn.commit().await;
    rows
}

#[tokio::test]
async fn a_workload_token_is_exchanged_for_a_permitted_audience() {
    let fixture = Fixture::new().await;
    allow_meridian_exchange(&fixture).await;
    let subject = meridian_token(&fixture).await;
    let before = jwt_claims(&subject);

    let response = exchange(&fixture, ORG, &subject, "deskplane").await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()[header::CACHE_CONTROL], "no-store");
    let body = json_body(response).await;
    assert_eq!(body["issued_token_type"], ACCESS_TOKEN);
    assert_eq!(body["token_type"], "Bearer");
    assert_eq!(body["expires_in"], 300);
    assert_eq!(
        body.as_object().unwrap().len(),
        4,
        "access_token, issued_token_type, token_type, expires_in: {body}"
    );

    let issued = body["access_token"].as_str().expect("a token");
    let after = jwt_claims(issued);
    for claim in [
        "iss",
        "sub",
        "org",
        "project",
        "agent",
        "revision",
        "operation",
        "trust",
        "trigger",
        "act",
    ] {
        assert!(
            !before[claim].is_null(),
            "the subject token carries {claim}"
        );
        assert_eq!(after[claim], before[claim], "{claim} is preserved");
    }
    assert_eq!(after["iss"], format!("{BASE_URL}/orgs/{ORG}"));
    assert_eq!(after["aud"], "deskplane");
    assert!(after.get("purpose").is_none());
    let (iat, exp) = (
        after["iat"].as_i64().unwrap(),
        after["exp"].as_i64().unwrap(),
    );
    assert_eq!(exp - iat, 300);
    assert!(exp <= before["exp"].as_i64().unwrap());
    assert!(
        (chrono::Utc::now().timestamp() - iat).abs() <= 5,
        "iat is now"
    );
    assert_eq!(
        issued.split('.').next(),
        subject.split('.').next(),
        "the same header: ES256 under the org's kid"
    );

    // The new token is for deskplane, not for the Daimyo API.
    let task = seeded_task(&fixture).await;
    let as_bearer = fixture
        .call(request(
            "GET",
            &format!("/v1/tasks/{task}"),
            Some(issued),
            None,
        ))
        .await;
    assert_eq!(as_bearer.status(), StatusCode::UNAUTHORIZED);

    let rows = exchange_audit_rows(&fixture).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    let (decision, principal, detail) = &rows[0];
    assert_eq!(decision, "allow");
    assert_eq!(principal, before["sub"].as_str().unwrap());
    assert_eq!(
        detail,
        &json!({ "workload": before["sub"], "from": "meridian", "audience": "deskplane" })
    );
    let metrics = fixture.engine.metrics.render();
    assert_eq!(
        sample(
            &metrics,
            r#"daimyo_token_exchanges_total{org="seven30",result="issued"}"#
        ),
        Some(1.0),
        "{metrics}"
    );

    // The JWT token type names the same subject token; `pop` is permitted too.
    let response = fixture
        .call(token_request(
            ORG,
            &[
                ("grant_type", EXCHANGE_GRANT),
                ("subject_token", &subject),
                ("subject_token_type", "urn:ietf:params:oauth:token-type:jwt"),
                ("requested_token_type", ACCESS_TOKEN),
                ("audience", "pop"),
            ],
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = json_body(response).await;
    assert_eq!(
        jwt_claims(body["access_token"].as_str().unwrap())["aud"],
        "pop"
    );
}

#[tokio::test]
async fn an_exchanged_token_never_outlives_its_subject_token() {
    let fixture = Fixture::new().await;
    allow_meridian_exchange(&fixture).await;
    let task = seeded_task(&fixture).await;
    let exp = chrono::Utc::now() + chrono::Duration::seconds(90);
    let subject = fixture
        .task_issuer
        .issue(audience_claims(ORG, Workload::Task(task), "meridian", exp))
        .await
        .unwrap();

    let response = exchange(&fixture, ORG, &subject, "pop").await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = json_body(response).await;
    let expires_in = body["expires_in"].as_i64().unwrap();
    assert!((80..=90).contains(&expires_in), "{expires_in}");
    assert_eq!(
        jwt_claims(body["access_token"].as_str().unwrap())["exp"]
            .as_i64()
            .unwrap(),
        exp.timestamp()
    );
}

#[tokio::test]
async fn a_token_request_that_is_not_an_exchange_is_refused() {
    let fixture = Fixture::new().await;
    allow_meridian_exchange(&fixture).await;
    let subject = meridian_token(&fixture).await;

    let wrong_grant = fixture
        .call(token_request(
            ORG,
            &[
                ("grant_type", "client_credentials"),
                ("subject_token", &subject),
                ("subject_token_type", ACCESS_TOKEN),
                ("audience", "deskplane"),
            ],
        ))
        .await;
    assert_oauth_error(wrong_grant, "unsupported_grant_type", &subject).await;

    let id_token = fixture
        .call(token_request(
            ORG,
            &[
                ("grant_type", EXCHANGE_GRANT),
                ("subject_token", &subject),
                (
                    "subject_token_type",
                    "urn:ietf:params:oauth:token-type:id_token",
                ),
                ("audience", "deskplane"),
            ],
        ))
        .await;
    assert_oauth_error(id_token, "invalid_request", &subject).await;

    let no_audience = fixture
        .call(token_request(
            ORG,
            &[
                ("grant_type", EXCHANGE_GRANT),
                ("subject_token", &subject),
                ("subject_token_type", ACCESS_TOKEN),
            ],
        ))
        .await;
    assert_oauth_error(no_audience, "invalid_request", &subject).await;

    let two_audiences = fixture
        .call(token_request(
            ORG,
            &[
                ("grant_type", EXCHANGE_GRANT),
                ("subject_token", &subject),
                ("subject_token_type", ACCESS_TOKEN),
                ("audience", "deskplane"),
                ("audience", "pop"),
            ],
        ))
        .await;
    assert_oauth_error(two_audiences, "invalid_request", &subject).await;

    // A JSON body is not a token request.
    let as_json = fixture
        .call(request(
            "POST",
            &format!("/orgs/{ORG}/token"),
            None,
            Some(json!({
                "grant_type": EXCHANGE_GRANT,
                "subject_token": subject,
                "subject_token_type": ACCESS_TOKEN,
                "audience": "deskplane",
            })),
        ))
        .await;
    assert_oauth_error(as_json, "invalid_request", &subject).await;

    assert!(
        exchange_audit_rows(&fixture).await.is_empty(),
        "a malformed request decides nothing about a workload"
    );
}

#[tokio::test]
async fn subject_tokens_the_org_did_not_issue_for_a_live_workload_are_invalid_grants() {
    let fixture = Fixture::new().await;
    allow_meridian_exchange(&fixture).await;
    set_token_exchange(
        &fixture,
        OTHER,
        json!([{ "from": "meridian", "to": ["deskplane"] }]),
    )
    .await;
    let task = seeded_task(&fixture).await;
    let soon = chrono::Utc::now() + chrono::Duration::minutes(10);

    // Expired.
    let expired = fixture
        .task_issuer
        .issue(audience_claims(
            ORG,
            Workload::Task(task.clone()),
            "meridian",
            chrono::Utc::now() - chrono::Duration::minutes(10),
        ))
        .await
        .unwrap();
    // Forged: this org's issuer, kid and claims under a key it never held.
    let forger = TaskTokenIssuer::new(
        Url::parse(BASE_URL).unwrap(),
        Arc::new(LocalSigner::generate([OrgName::new(ORG).unwrap()])),
    );
    let forged = forger
        .issue(audience_claims(
            ORG,
            Workload::Task(task.clone()),
            "meridian",
            soon,
        ))
        .await
        .unwrap();
    // Another org's token: valid at its own issuer, foreign at this one.
    let foreign = fixture
        .task_issuer
        .issue(audience_claims(
            OTHER,
            Workload::Task(TaskId::generate()),
            "meridian",
            soon,
        ))
        .await
        .unwrap();
    // A purpose-bound token, even one addressed to a `from` audience.
    let release = fixture
        .task_issuer
        .issue_deskplane_release(audience_claims(
            ORG,
            Workload::Task(task.clone()),
            "meridian",
            soon,
        ))
        .await
        .unwrap();
    set_token_exchange(
        &fixture,
        ORG,
        json!([
            { "from": "meridian", "to": ["deskplane", "pop"] },
            { "from": "deskplane", "to": ["pop"] },
        ]),
    )
    .await;
    // A person's token from the org's trusted OIDC issuer.
    let person = fixture.token("alice");

    for (name, token) in [
        ("expired", &expired),
        ("forged", &forged),
        ("foreign org", &foreign),
        ("purpose", &release),
        ("person", &person),
        ("garbage", &"not-a-jwt".to_owned()),
    ] {
        let response = exchange(&fixture, ORG, token, "pop").await;
        assert_eq!(response.status(), StatusCode::BAD_REQUEST, "{name}");
        assert_oauth_error(response, "invalid_grant", token).await;
    }
    assert!(
        exchange_audit_rows(&fixture).await.is_empty(),
        "an unverified token appends nothing to the audit chain"
    );
    let metrics = fixture.engine.metrics.render();
    assert_eq!(
        sample(
            &metrics,
            r#"daimyo_token_exchanges_total{org="seven30",result="invalid_grant"}"#
        ),
        Some(6.0),
        "{metrics}"
    );

    // The task of the foreign token does not exist, so its own issuer
    // verifies the token and then refuses the workload.
    let response = exchange(&fixture, OTHER, &foreign, "deskplane").await;
    assert_oauth_error(response, "invalid_grant", &foreign).await;
    let rows = exchange_audit_rows(&fixture).await;
    assert_eq!(rows.len(), 1, "{rows:?}");
    assert_eq!(rows[0].0, "deny");
    assert_eq!(rows[0].2["reason"], "workload-ended");
}

#[tokio::test]
async fn an_ended_task_or_a_closed_session_exchanges_nothing() {
    let fixture = Fixture::new().await;
    allow_meridian_exchange(&fixture).await;
    let soon = chrono::Utc::now() + chrono::Duration::minutes(10);

    let session = SessionId::generate();
    let mut tx = fixture.store.engine_tx().await.unwrap();
    daimyo_store::sessions::insert(
        &mut tx,
        &daimyo_store::sessions::NewSession {
            id: session.clone(),
            org: OrgName::new(ORG).unwrap(),
            project: ProjectName::new(PROJECT).unwrap(),
            agent: AgentName::new(AGENT).unwrap(),
            revision: RevisionId::from_number(1).unwrap(),
            turn_operation: daimyo_types::ids::OperationName::new(OPERATION).unwrap(),
            owner: "user:alice".into(),
            state: daimyo_types::session::SessionState::Hot,
            idle_ttl_s: 600,
            max_lifetime_s: 3600,
            expires_at: chrono::Utc::now() + chrono::Duration::hours(1),
        },
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let session_token = fixture
        .task_issuer
        .issue(audience_claims(
            ORG,
            Workload::Session(session.clone()),
            "meridian",
            soon,
        ))
        .await
        .unwrap();

    // A hot session exchanges, and the token still names the session.
    let response = exchange(&fixture, ORG, &session_token, "deskplane").await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = json_body(response).await;
    assert_eq!(
        jwt_claims(body["access_token"].as_str().unwrap())["sub"],
        format!("session:{ORG}/{PROJECT}/{AGENT}/{session}")
    );

    let mut tx = fixture.store.engine_tx().await.unwrap();
    assert!(
        daimyo_store::sessions::transition(
            &mut tx,
            &session,
            daimyo_types::session::SessionState::Hot,
            daimyo_types::session::SessionState::Closed,
        )
        .await
        .unwrap()
    );
    tx.commit().await.unwrap();
    let response = exchange(&fixture, ORG, &session_token, "deskplane").await;
    assert_oauth_error(response, "invalid_grant", &session_token).await;

    let task_token = meridian_token(&fixture).await;
    let response = exchange(&fixture, ORG, &task_token, "deskplane").await;
    assert_eq!(response.status(), StatusCode::OK);
    end_seeded_task(&fixture).await;
    let response = exchange(&fixture, ORG, &task_token, "deskplane").await;
    assert_oauth_error(response, "invalid_grant", &task_token).await;

    let decisions: Vec<(String, Value)> = exchange_audit_rows(&fixture)
        .await
        .into_iter()
        .map(|(decision, _, detail)| (decision, detail["reason"].clone()))
        .collect();
    assert_eq!(
        decisions,
        vec![
            ("allow".to_owned(), Value::Null),
            ("deny".to_owned(), json!("workload-ended")),
            ("allow".to_owned(), Value::Null),
            ("deny".to_owned(), json!("workload-ended")),
        ]
    );
}

#[tokio::test]
async fn an_audience_no_rule_permits_is_an_invalid_target() {
    let fixture = Fixture::new().await;
    let subject = meridian_token(&fixture).await;

    // No rule configured: every exchange is refused.
    let response = exchange(&fixture, ORG, &subject, "deskplane").await;
    assert_oauth_error(response, "invalid_target", &subject).await;

    allow_meridian_exchange(&fixture).await;
    for audience in ["litellm", "meridian", "daimyo"] {
        let response = exchange(&fixture, ORG, &subject, audience).await;
        assert_oauth_error(response, "invalid_target", &subject).await;
    }
    // The rule is about the subject token's own audience: a Daimyo API token
    // of the same task is not a `meridian` token.
    let task = seeded_task(&fixture).await;
    let api_token = fixture.task_token(ORG, &task).await;
    let response = exchange(&fixture, ORG, &api_token, "deskplane").await;
    assert_oauth_error(response, "invalid_target", &api_token).await;

    // A stored rule that names `daimyo` grants nothing, `daimyo` least of all.
    set_token_exchange(
        &fixture,
        ORG,
        json!([{ "from": "meridian", "to": ["daimyo", "pop"] }]),
    )
    .await;
    for audience in ["daimyo", "pop"] {
        let response = exchange(&fixture, ORG, &subject, audience).await;
        assert_oauth_error(response, "invalid_target", &subject).await;
    }

    let rows = exchange_audit_rows(&fixture).await;
    assert_eq!(rows.len(), 7, "{rows:?}");
    let sub = jwt_claims(&subject)["sub"].clone();
    for (decision, _, detail) in &rows {
        assert_eq!(decision, "deny");
        assert_eq!(detail["reason"], "audience-not-permitted");
    }
    assert_eq!(
        rows[0].2,
        json!({
            "workload": sub,
            "from": "meridian",
            "audience": "deskplane",
            "reason": "audience-not-permitted",
        })
    );
    assert_eq!(rows[4].2["from"], "daimyo");
    let metrics = fixture.engine.metrics.render();
    assert_eq!(
        sample(
            &metrics,
            r#"daimyo_token_exchanges_total{org="seven30",result="invalid_target"}"#
        ),
        Some(7.0),
        "{metrics}"
    );
}

#[tokio::test]
async fn the_openid_configuration_names_the_token_endpoint() {
    let fixture = Fixture::new().await;
    let response = fixture
        .call(request(
            "GET",
            &format!("/orgs/{ORG}/.well-known/openid-configuration"),
            None,
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = json_body(response).await;
    assert_eq!(
        body["token_endpoint"],
        format!("{BASE_URL}/orgs/{ORG}/token")
    );
    assert_eq!(body["grant_types_supported"], json!([EXCHANGE_GRANT]));
    assert_eq!(body["jwks_uri"], format!("{BASE_URL}/orgs/{ORG}/jwks.json"));
}

#[tokio::test]
async fn the_token_endpoint_of_an_unknown_org_is_not_found_without_the_signer() {
    let signer = ProbeSigner::new(false);
    let fixture = Fixture::with_signer(signer.clone()).await;
    let response = exchange(&fixture, "nosuchorg", "a.b.c", "deskplane").await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert_eq!(signer.asked_about("nosuchorg"), 0);
    assert!(
        !fixture
            .engine
            .metrics
            .render()
            .contains(r#"org="nosuchorg""#),
        "an org that does not exist gets no metric series"
    );
}

/// Builds a raw-bytes request (artifacts are not JSON).
fn raw_request(method: &str, path: &str, token: &str, body: Vec<u8>) -> Request<Body> {
    Request::builder()
        .method(method)
        .uri(path)
        .header(header::CONTENT_TYPE, "application/octet-stream")
        .header(header::AUTHORIZATION, format!("Bearer {token}"))
        .body(Body::from(body))
        .unwrap()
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

/// The seeded running task's id.
async fn seeded_task(fixture: &Fixture) -> TaskId {
    let org = OrgName::new(ORG).unwrap();
    let mut tx = fixture
        .store
        .org_tx(&org)
        .await
        .expect("an org transaction");
    let rows = daimyo_store::tasks::list(
        &mut tx,
        &daimyo_store::tasks::TaskFilter {
            org: Some(&org),
            limit: 1,
            ..Default::default()
        },
    )
    .await
    .expect("the seeded task is listed");
    rows.first()
        .expect("the fixture seeded a task")
        .task_id()
        .unwrap()
}

/// Ends the seeded task: `running` to `succeeded`, whose state event is
/// sequence 1.
async fn end_seeded_task(fixture: &Fixture) -> TaskId {
    let task = seeded_task(fixture).await;
    let org = OrgName::new(ORG).unwrap();
    let project = ProjectName::new(PROJECT).unwrap();
    let mut tx = fixture
        .store
        .engine_tx()
        .await
        .expect("an engine transaction");
    daimyo_store::tasks::transition(
        &mut tx,
        &task,
        TaskState::Running,
        TaskState::Succeeded,
        None,
        daimyo_store::tasks::TaskPatch {
            ended: true,
            ..Default::default()
        },
        daimyo_types::events::CloudEvent::new(
            daimyo_types::events::source(&org, &project),
            format!("agents/{AGENT}/tasks/{task}"),
            daimyo_types::events::TASK_STATE_V1,
            0,
            json!({ "state": "succeeded" }),
        ),
        &format!("daimyo.{ORG}.tasks.{PROJECT}.{AGENT}.{task}.state"),
    )
    .await
    .expect("the task ends");
    tx.commit().await.expect("the transition commits");
    task
}

/// Resuming the events of an ended task at or past its terminal event closes
/// the stream at once instead of holding the connection open (D11).
#[tokio::test]
async fn task_events_resumed_after_the_end_of_an_ended_task_close() {
    let fixture = Fixture::new().await;
    let task = end_seeded_task(&fixture).await;
    let token = fixture.token("alice");
    let path = format!("/v1/tasks/{task}/events");
    let mut by_header = request("GET", &path, Some(&token), None);
    by_header
        .headers_mut()
        .insert("last-event-id", "1".parse().unwrap());
    for (name, request) in [
        (
            "after = the last id",
            request("GET", &format!("{path}?after=1"), Some(&token), None),
        ),
        (
            "after past the last id",
            request("GET", &format!("{path}?after=99"), Some(&token), None),
        ),
        ("Last-Event-ID = the last id", by_header),
    ] {
        let response = fixture.call(request).await;
        assert_eq!(response.status(), StatusCode::OK, "{name}");
        let body = tokio::time::timeout(std::time::Duration::from_secs(1), raw_body(response))
            .await
            .unwrap_or_else(|_| panic!("{name}: the stream closes within 1s"));
        assert!(
            body.is_empty(),
            "{name}: no events, got {:?}",
            String::from_utf8_lossy(&body)
        );
    }
    // From the start, the terminal event is replayed and the stream closes.
    let response = fixture
        .call(request("GET", &path, Some(&token), None))
        .await;
    let body = tokio::time::timeout(std::time::Duration::from_secs(1), raw_body(response))
        .await
        .expect("the full replay closes within 1s");
    let body = String::from_utf8(body).expect("SSE is text");
    assert!(
        body.starts_with("id: 1\n"),
        "the terminal event is replayed: {body}"
    );
}

/// Asserts `response` is an RFC 9457 problem with `status` and the §16 type `slug`.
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

/// Extractor rejections are problems, not axum's plain text (D9).
#[tokio::test]
async fn extractor_rejections_are_problems() {
    let fixture = Fixture::new().await;
    let task = seeded_task(&fixture).await;
    let token = fixture.token("alice");
    let create = |content_type: &str, body: Vec<u8>| {
        Request::builder()
            .method("POST")
            .uri(tasks_path())
            .header(header::CONTENT_TYPE, content_type)
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .header("idempotency-key", "k-reject")
            .body(Body::from(body))
            .unwrap()
    };
    let cases = [
        (
            "a missing field",
            create("application/json", b"{}".to_vec()),
            StatusCode::UNPROCESSABLE_ENTITY,
            "invalid-input",
        ),
        (
            "malformed JSON",
            create("application/json", b"not json".to_vec()),
            StatusCode::BAD_REQUEST,
            "invalid-input",
        ),
        (
            "a wrong content type",
            create("text/plain", br#"{"input":{"text":"hi"}}"#.to_vec()),
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
            "invalid-input",
        ),
        (
            "an oversize body",
            create(
                "application/json",
                format!(r#"{{"input":{{"text":"{}"}}}}"#, "x".repeat(3 << 20)).into_bytes(),
            ),
            StatusCode::PAYLOAD_TOO_LARGE,
            "invalid-input",
        ),
        (
            "a bad query parameter",
            request(
                "GET",
                &format!("/v1/tasks/{task}/events?after=abc"),
                Some(&token),
                None,
            ),
            StatusCode::BAD_REQUEST,
            "invalid-input",
        ),
        (
            "a bad list query parameter",
            request(
                "GET",
                &format!("/v1/tasks?org={ORG}&limit=many"),
                Some(&token),
                None,
            ),
            StatusCode::BAD_REQUEST,
            "invalid-input",
        ),
    ];
    for (name, request, status, slug) in cases {
        eprintln!("case: {name}");
        assert_problem(fixture.call(request).await, status, slug).await;
    }
}

#[tokio::test]
async fn artifacts_round_trip_through_the_api() {
    let fixture = Fixture::new().await;
    let task = seeded_task(&fixture).await;
    let token = fixture.token("alice");
    let path = format!("/v1/tasks/{task}/artifacts/report.json");

    let put = fixture
        .call(raw_request("PUT", &path, &token, b"{\"ok\":true}".to_vec()))
        .await;
    assert_eq!(put.status(), StatusCode::OK);
    let stored = json_body(put).await;
    assert_eq!(stored.get("size").and_then(Value::as_u64), Some(11));

    let get = fixture
        .call(request("GET", &path, Some(&token), None))
        .await;
    assert_eq!(get.status(), StatusCode::OK);
    assert_eq!(raw_body(get).await, b"{\"ok\":true}");

    // The write emitted a `daimyo.task.artifact.v1` event on the task.
    let mut tx = fixture.store.engine_tx().await.expect("engine tx");
    let events = daimyo_store::task_events::list_after(&mut tx, &task, None, 100)
        .await
        .expect("events");
    let _ = tx.commit().await;
    assert!(
        events
            .iter()
            .any(|row| row.event.r#type == "daimyo.task.artifact.v1"),
        "the artifact write emits daimyo.task.artifact.v1"
    );
    let expected_sha = hex::encode(<sha2::Sha256 as sha2::Digest>::digest(b"{\"ok\":true}"));
    assert_eq!(
        stored.get("sha256").and_then(Value::as_str),
        Some(expected_sha.as_str())
    );
    assert!(
        stored
            .get("handle")
            .and_then(Value::as_str)
            .is_some_and(|h| h.starts_with("fh_")),
        "put artifact must return a verified handle: {stored}"
    );
}

#[tokio::test]
async fn artifact_upload_returns_verified_handle_bound_to_task_assignment_and_immutable_version() {
    let fixture = Fixture::new().await;
    let task = seeded_task(&fixture).await;
    let assignment = "529500a3-c914-412a-8e17-8482459cec9a";
    {
        let mut tx = fixture.store.engine_tx().await.expect("engine tx");
        daimyo_store::budgets::set_task_accounting(
            &mut tx,
            &task,
            None,
            None,
            None,
            Some(assignment),
        )
        .await
        .expect("record assignment");
        tx.commit().await.expect("commit");
    }

    let own = fixture.task_token(ORG, &task).await;
    let path = format!("/v1/tasks/{task}/artifacts/screen.png");

    let v1_bytes = b"version-one-bytes".to_vec();
    let v1_sha = hex::encode(<sha2::Sha256 as sha2::Digest>::digest(&v1_bytes));
    let put1 = fixture
        .call(raw_request("PUT", &path, &own, v1_bytes.clone()))
        .await;
    assert_eq!(put1.status(), StatusCode::OK);
    let doc1 = json_body(put1).await;
    let handle1 = doc1["handle"].as_str().expect("handle1").to_owned();
    assert_eq!(doc1["sha256"].as_str(), Some(v1_sha.as_str()));
    assert_eq!(doc1["size"].as_u64(), Some(v1_bytes.len() as u64));

    // Overwriting the same artifact name produces a distinct handle and preserves v1's immutable version.
    let v2_bytes = b"version-two-different-bytes!".to_vec();
    let v2_sha = hex::encode(<sha2::Sha256 as sha2::Digest>::digest(&v2_bytes));
    let put2 = fixture
        .call(raw_request("PUT", &path, &own, v2_bytes.clone()))
        .await;
    assert_eq!(put2.status(), StatusCode::OK);
    let doc2 = json_body(put2).await;
    let handle2 = doc2["handle"].as_str().expect("handle2").to_owned();
    assert_ne!(handle1, handle2);
    assert_eq!(doc2["sha256"].as_str(), Some(v2_sha.as_str()));
    assert_eq!(doc2["size"].as_u64(), Some(v2_bytes.len() as u64));

    // Verify DB provenance bindings and both immutable versions in S3.
    let mut tx = fixture.store.engine_tx().await.expect("engine tx");
    let row1 = daimyo_store::file_sets::get_upload_handle(&mut tx, ORG, &handle1)
        .await
        .expect("get handle1")
        .expect("handle1 exists");
    let row2 = daimyo_store::file_sets::get_upload_handle(&mut tx, ORG, &handle2)
        .await
        .expect("get handle2")
        .expect("handle2 exists");
    tx.commit().await.expect("commit");

    assert_eq!(row1.org_id, ORG);
    assert_eq!(row1.source_kind, "task_artifact");
    assert_eq!(row1.task_id.as_deref(), Some(task.as_str()));
    assert_eq!(row1.assignment_id.as_deref(), Some(assignment));
    assert_eq!(
        row1.producer,
        format!("task:{ORG}/{PROJECT}/{AGENT}/{task}")
    );
    assert_eq!(row1.sha256, v1_sha);
    assert_eq!(row1.size_bytes, v1_bytes.len() as i64);
    assert_ne!(row1.version_key, row2.version_key);

    let archive = fixture.engine.archive.as_ref().expect("archive");
    let v1_stored = daimyo_archive::read_object(archive.stores(), "daimyo-dev", &row1.version_key)
        .await
        .expect("read v1")
        .expect("v1 bytes");
    assert_eq!(v1_stored.as_ref(), v1_bytes.as_slice());
}

#[tokio::test]
async fn file_complete_returns_200_with_verified_handle_sha256_and_size() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let key = format!("users/alice/verified-{}.bin", ulid::Ulid::generate());
    let payload = b"hello verified org file bytes".to_vec();
    let expected_sha = hex::encode(<sha2::Sha256 as sha2::Digest>::digest(&payload));

    let presign = fixture
        .call(request(
            "POST",
            &format!("/v1/orgs/{ORG}/files"),
            Some(&token),
            Some(json!({
                "key": key,
                "contentType": "application/octet-stream",
                "sizeBytes": payload.len(),
            })),
        ))
        .await;
    assert_eq!(presign.status(), StatusCode::OK);
    let url = json_body(presign).await["url"]
        .as_str()
        .expect("presigned url")
        .to_owned();

    // Upload the real bytes to SeaweedFS S3 via the presigned PUT URL.
    let put_res = reqwest::Client::new()
        .put(&url)
        .body(payload.clone())
        .send()
        .await
        .expect("s3 put");
    assert!(
        put_res.status().is_success(),
        "s3 put failed: {}",
        put_res.status()
    );

    // Complete returns 200 OK with {handle, sha256, size} computed on the stored bytes.
    let complete = fixture
        .call(request(
            "POST",
            &format!("/v1/orgs/{ORG}/files/{key}:complete"),
            Some(&token),
            Some(json!({ "sizeBytes": payload.len() })),
        ))
        .await;
    assert_eq!(complete.status(), StatusCode::OK);
    let doc = json_body(complete).await;
    let handle = doc["handle"].as_str().expect("handle").to_owned();
    assert!(handle.starts_with("fh_"));
    assert_eq!(doc["sha256"].as_str(), Some(expected_sha.as_str()));
    assert_eq!(doc["size"].as_u64(), Some(payload.len() as u64));

    let mut tx = fixture.store.engine_tx().await.expect("engine tx");
    let row = daimyo_store::file_sets::get_upload_handle(&mut tx, ORG, &handle)
        .await
        .expect("get handle")
        .expect("handle row");
    tx.commit().await.expect("commit");
    assert_eq!(row.org_id, ORG);
    assert_eq!(row.source_kind, "org_file");
    assert_eq!(row.producer, "user:alice");
    assert_eq!(row.source_key, key);
    assert_eq!(row.sha256, expected_sha);
    assert_eq!(row.size_bytes, payload.len() as i64);
}

#[tokio::test]
async fn a_task_token_writes_only_its_own_artifacts() {
    let fixture = Fixture::new().await;
    let task = seeded_task(&fixture).await;
    let own = fixture.task_token(ORG, &task).await;
    let other = fixture.task_token(ORG, &TaskId::generate()).await;

    let path = format!("/v1/tasks/{task}/artifacts/own.txt");
    let put = fixture
        .call(raw_request("PUT", &path, &own, b"mine".to_vec()))
        .await;
    assert_eq!(put.status(), StatusCode::OK);

    let denied = fixture
        .call(raw_request("PUT", &path, &other, b"yours".to_vec()))
        .await;
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn a_session_token_writes_and_reads_artifacts_only_for_its_active_running_turn() {
    let fixture = Fixture::new().await;
    let unrelated_task = seeded_task(&fixture).await;
    let ended_turn = TaskId::generate();
    let active_turn = TaskId::generate();
    let session = SessionId::generate();
    let other_session = SessionId::generate();

    let mut tx = fixture.store.engine_tx().await.expect("engine tx");
    for id in [&session, &other_session] {
        daimyo_store::sessions::insert(
            &mut tx,
            &daimyo_store::sessions::NewSession {
                id: id.clone(),
                org: OrgName::new(ORG).unwrap(),
                project: ProjectName::new(PROJECT).unwrap(),
                agent: AgentName::new(AGENT).unwrap(),
                revision: RevisionId::from_number(1).unwrap(),
                turn_operation: daimyo_types::ids::OperationName::new(OPERATION).unwrap(),
                owner: "user:alice".to_owned(),
                state: daimyo_types::session::SessionState::Hot,
                idle_ttl_s: 600,
                max_lifetime_s: 3600,
                expires_at: chrono::Utc::now() + chrono::Duration::hours(1),
            },
        )
        .await
        .expect("insert session");
    }
    for (id, state, turn, parent_turn) in [
        (&ended_turn, TaskState::Succeeded, 1, None),
        (&active_turn, TaskState::Running, 2, Some(1)),
    ] {
        daimyo_store::tasks::insert(
            &mut tx,
            &daimyo_store::tasks::NewTask {
                id: id.clone(),
                org: OrgName::new(ORG).unwrap(),
                project: ProjectName::new(PROJECT).unwrap(),
                agent: AgentName::new(AGENT).unwrap(),
                operation: daimyo_types::ids::OperationName::new(OPERATION).unwrap(),
                revision: RevisionId::from_number(1).unwrap(),
                state,
                input: json!({ "text": format!("turn {turn}") }),
                trigger: json!({ "kind": "api", "by": "user:alice" }),
                principal: "user:alice".to_owned(),
                act: None,
                deadline: chrono::Utc::now() + chrono::Duration::hours(1),
                session_id: Some(session.to_string()),
                files: json!([]),
                outcome: None,
                endpoint: None,
                config_version: 0,
                fingerprint: None,
                turn: Some(turn),
                parent_turn,
                background_call: false,
                model: None,
                reasoning_effort: None,
            },
        )
        .await
        .expect("insert session turn");
    }
    sqlx::query("UPDATE tasks SET ended_at = now() WHERE id = $1")
        .bind(ended_turn.as_str())
        .execute(&mut *tx)
        .await
        .expect("mark ended turn");
    tx.commit().await.expect("commit");

    let own_session = fixture.session_token(ORG, &session).await;
    let other_token = fixture.session_token(ORG, &other_session).await;

    // Active running turn succeeds for its own session token.
    let active_path = format!("/v1/tasks/{active_turn}/artifacts/turn-out.txt");
    let put = fixture
        .call(raw_request(
            "PUT",
            &active_path,
            &own_session,
            b"turn payload".to_vec(),
        ))
        .await;
    assert_eq!(put.status(), StatusCode::OK);
    let get = fixture
        .call(request("GET", &active_path, Some(&own_session), None))
        .await;
    assert_eq!(get.status(), StatusCode::OK);
    assert_eq!(raw_body(get).await, b"turn payload");

    // Another session cannot write or read this turn's artifacts.
    let other_put = fixture
        .call(raw_request(
            "PUT",
            &active_path,
            &other_token,
            b"stolen".to_vec(),
        ))
        .await;
    assert_eq!(other_put.status(), StatusCode::FORBIDDEN);
    let other_get = fixture
        .call(request("GET", &active_path, Some(&other_token), None))
        .await;
    assert_eq!(other_get.status(), StatusCode::FORBIDDEN);

    // An ended turn of the same session and an unrelated task are both forbidden.
    let ended_put = fixture
        .call(raw_request(
            "PUT",
            &format!("/v1/tasks/{ended_turn}/artifacts/late.txt"),
            &own_session,
            b"late".to_vec(),
        ))
        .await;
    assert_eq!(ended_put.status(), StatusCode::FORBIDDEN);

    let unrelated_put = fixture
        .call(raw_request(
            "PUT",
            &format!("/v1/tasks/{unrelated_task}/artifacts/other.txt"),
            &own_session,
            b"nope".to_vec(),
        ))
        .await;
    assert_eq!(unrelated_put.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn an_ended_task_takes_no_artifacts() {
    let fixture = Fixture::new().await;
    let task = seeded_task(&fixture).await;
    let token = fixture.token("alice");
    // The archive (§15.1) is written once on the terminal state, so a late
    // artifact would be missing from it: the write is refused instead.
    let mut tx = fixture.store.engine_tx().await.expect("engine tx");
    sqlx::query("UPDATE tasks SET state = 'succeeded', ended_at = now() WHERE id = $1")
        .bind(task.as_str())
        .execute(&mut *tx)
        .await
        .expect("end the task");
    tx.commit().await.expect("commit");

    let path = format!("/v1/tasks/{task}/artifacts/late.txt");
    let put = fixture
        .call(raw_request("PUT", &path, &token, b"too late".to_vec()))
        .await;
    assert_eq!(put.status(), StatusCode::CONFLICT);

    let get = fixture
        .call(request("GET", &path, Some(&token), None))
        .await;
    assert_eq!(get.status(), StatusCode::NOT_FOUND, "no object is stored");
    let mut tx = fixture.store.engine_tx().await.expect("engine tx");
    let events = daimyo_store::task_events::list_after(&mut tx, &task, None, 100)
        .await
        .expect("events");
    let _ = tx.commit().await;
    assert!(
        events
            .iter()
            .all(|row| row.event.r#type != "daimyo.task.artifact.v1"),
        "no artifact event is appended"
    );
}

#[tokio::test]
async fn metrics_expose_every_section_15_4_name() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    // Admit a task so the counters have something to count.
    let mut created = request(
        "POST",
        &tasks_path(),
        Some(&token),
        Some(json!({ "input": { "text": "hi" } })),
    );
    created
        .headers_mut()
        .insert("idempotency-key", "k-metrics".parse().unwrap());
    assert_eq!(fixture.call(created).await.status(), StatusCode::OK);

    // `/metrics` is served only on the metrics listener, never the API (D-H21).
    let public = fixture.call(request("GET", "/metrics", None, None)).await;
    assert_eq!(public.status(), StatusCode::NOT_FOUND);
    let response = fixture
        .metrics
        .clone()
        .oneshot(request("GET", "/metrics", None, None))
        .await
        .expect("the metrics router answers");
    assert_eq!(response.status(), StatusCode::OK);
    let body = String::from_utf8(raw_body(response).await).expect("metrics are text");
    for name in [
        "daimyo_tasks_total",
        "daimyo_task_duration_seconds",
        "daimyo_launch_stage_seconds",
        "daimyo_admission_rejections_total",
        "daimyo_active_tasks",
        "daimyo_active_sandboxes",
        "daimyo_spend_usd_total",
        "daimyo_lease_adoptions_total",
        "daimyo_outbox_lag_seconds",
        "daimyo_trigger_consumer_pending",
        "daimyo_workflow_steps_total",
        "daimyo_approvals_open",
        "daimyo_outbox_failing_rows",
        "daimyo_trigger_events_failing",
    ] {
        assert!(body.contains(name), "metrics expose {name}");
    }
}

/// The value of the sample `series` in a Prometheus exposition.
fn sample(body: &str, series: &str) -> Option<f64> {
    body.lines()
        .find_map(|line| line.strip_prefix(series)?.strip_prefix(' '))
        .and_then(|value| value.trim().parse().ok())
}

/// Regression (J-D4): the gauges that had no callers move with the store and
/// JetStream on every scrape.
#[tokio::test]
async fn a_scrape_refreshes_the_sandbox_approval_and_trigger_gauges() {
    let fixture = Fixture::new().await;
    let org = OrgName::new(ORG).unwrap();
    let scrape = || async {
        let response = fixture
            .metrics
            .clone()
            .oneshot(request("GET", "/metrics", None, None))
            .await
            .expect("the metrics router answers");
        assert_eq!(response.status(), StatusCode::OK);
        String::from_utf8(raw_body(response).await).expect("metrics are text")
    };
    let before = scrape().await;
    assert_eq!(
        sample(&before, r#"daimyo_active_sandboxes{org="seven30"}"#),
        Some(0.0)
    );
    assert_eq!(
        sample(&before, r#"daimyo_approvals_open{org="seven30"}"#),
        Some(0.0)
    );

    let mut tx = fixture
        .store
        .org_tx(&org)
        .await
        .expect("an org transaction");
    let sandbox_id = ulid::Ulid::generate().to_string();
    daimyo_store::sandboxes::insert(
        &mut tx,
        &daimyo_store::sandboxes::NewSandbox {
            id: sandbox_id.clone(),
            org: org.clone(),
            class: SANDBOX_CLASS.to_owned(),
            owner_kind: daimyo_store::sandboxes::OwnerKind::Principal,
            owner: "user:alice".to_owned(),
            image: "registry.example/daimyo/shell@sha256:abc".to_owned(),
            expires_at: chrono::Utc::now() + chrono::Duration::hours(1),
            labels: json!({}),
            pod: daimyo_sandbox::pod_name(&sandbox_id),
        },
    )
    .await
    .expect("the sandbox is written");
    daimyo_store::approvals::insert(
        &mut tx,
        &daimyo_store::approvals::NewApproval {
            id: ulid::Ulid::generate().to_string(),
            org: ORG.to_owned(),
            project: PROJECT.to_owned(),
            workflow_run_id: ulid::Ulid::generate().to_string(),
            step_path: "steps.gate".to_owned(),
            title: "ship it?".to_owned(),
            description: None,
            assignees: vec!["user:alice".to_owned()],
            form: json!({}),
            decisions: vec!["accept".to_owned()],
            expires_at: None,
        },
    )
    .await
    .expect("the approval is written");
    tx.commit().await.expect("the rows commit");

    // Create the org's trigger consumers and drain them, then leave one
    // external event unconsumed on the work queue.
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
    daimyo_workflow::TriggerConsumer::new(
        workflow_deps(&fixture.store),
        Arc::new(BaselineAuthz),
        nats.clone(),
    )
    .poll_org(&org)
    .await
    .expect("the trigger consumers exist");
    nats.for_org(&org)
        .publish(format!("daimyo.{ORG}.ext.metrics-probe"), "{}".into())
        .await
        .expect("the event publishes")
        .await
        .expect("the event is stored");

    let after = scrape().await;
    assert_eq!(
        sample(&after, r#"daimyo_active_sandboxes{org="seven30"}"#),
        Some(1.0)
    );
    assert_eq!(
        sample(&after, r#"daimyo_approvals_open{org="seven30"}"#),
        Some(1.0)
    );
    let pending = sample(&after, r#"daimyo_trigger_consumer_pending{org="seven30"}"#)
        .expect("the trigger gauge has a sample");
    assert!(pending >= 1.0, "the unconsumed event is pending: {pending}");
}

#[tokio::test]
async fn task_creation_and_denial_append_audit_rows() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");

    let mut created = request(
        "POST",
        &tasks_path(),
        Some(&token),
        Some(json!({ "input": { "text": "hi" } })),
    );
    created
        .headers_mut()
        .insert("idempotency-key", "k-audit".parse().unwrap());
    assert_eq!(fixture.call(created).await.status(), StatusCode::OK);

    // Force a denial by shrinking the org quota to zero.
    let org = OrgName::new(ORG).unwrap();
    let mut tx = fixture.store.org_tx(&org).await.expect("org tx");
    let row = daimyo_store::orgs::get(&mut tx, ORG)
        .await
        .expect("org row")
        .expect("org seeded");
    let mut spec = row.spec.clone();
    spec["quotas"] = json!({"concurrentTasks": 0});
    daimyo_store::orgs::upsert(&mut tx, ORG, &spec, 2)
        .await
        .expect("quota zeroed");
    tx.commit().await.expect("commit");

    let mut denied = request(
        "POST",
        &tasks_path(),
        Some(&token),
        Some(json!({ "input": { "text": "hi" } })),
    );
    denied
        .headers_mut()
        .insert("idempotency-key", "k-audit-deny".parse().unwrap());
    let response = fixture.call(denied).await;
    assert_eq!(response.status(), StatusCode::TOO_MANY_REQUESTS);

    let mut conn = fixture.store.engine_tx().await.expect("engine tx");
    let rows: Vec<(String, String)> =
        sqlx::query_as("SELECT action, decision FROM audit ORDER BY id")
            .fetch_all(&mut *conn)
            .await
            .expect("audit rows");
    let _ = conn.commit().await;
    // An admitted call records one row: its Cedar decision. A call refused by
    // the quota after Cedar allowed it adds the refusal (§15.2).
    assert_eq!(
        rows,
        vec![
            ("agent::invoke".to_owned(), "allow".to_owned()),
            ("agent::invoke".to_owned(), "allow".to_owned()),
            ("agent::invoke".to_owned(), "deny".to_owned()),
        ],
        "create and deny both append audit rows"
    );
}

#[tokio::test]
async fn policy_decisions_append_allow_and_deny_rows_to_a_verifying_chain() {
    let fixture = Fixture::new().await;
    let task = seeded_task(&fixture).await;
    let resource = format!("orgs/{ORG}/projects/{PROJECT}/agents/{AGENT}/tasks/{task}");

    // The owner's org allows the read.
    let allowed = fixture
        .call(request(
            "GET",
            &format!("/v1/tasks/{task}"),
            Some(&fixture.token("alice")),
            None,
        ))
        .await;
    assert_eq!(allowed.status(), StatusCode::OK);

    // A task of another org is refused by the org boundary.
    let foreign = TaskId::generate();
    let token = fixture.task_token(OTHER, &foreign).await;
    let denied = fixture
        .call(request(
            "GET",
            &format!("/v1/tasks/{task}"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);

    daimyo_store::audit::link_pending(&fixture.store)
        .await
        .expect("link audit rows");

    let today = chrono::Utc::now().date_naive();
    let mut conn = fixture.store.engine_tx().await.expect("engine tx");
    let own = daimyo_store::audit::list_day(&mut conn, &OrgName::new(ORG).unwrap(), today)
        .await
        .expect("seven30's audit rows");
    let other = daimyo_store::audit::list_day(&mut conn, &OrgName::new(OTHER).unwrap(), today)
        .await
        .expect("other's audit rows");
    let _ = conn.commit().await;

    let allow = own
        .iter()
        .find(|row| row.action == "task::read")
        .expect("the allowed read is audited");
    assert_eq!(allow.decision, "allow");
    assert_eq!(allow.principal, "user:alice");
    assert_eq!(allow.resource, resource);
    assert!(
        !allow.policy_ids.is_empty(),
        "a permit determined the allow"
    );

    // The denial lands on the chain of the org that authenticated the caller.
    let deny = other
        .iter()
        .find(|row| row.action == "task::read")
        .expect("the denied read is audited");
    assert_eq!(deny.decision, "deny");
    assert_eq!(
        deny.principal,
        format!("task:{OTHER}/{PROJECT}/{AGENT}/{foreign}")
    );
    assert_eq!(deny.resource, resource);
    assert_eq!(deny.policy_ids, vec!["baseline-org-boundary".to_owned()]);
    assert!(deny.act.is_some(), "a task's denial names its act chain");

    daimyo_store::audit::verify(&own).expect("seven30's chain verifies");
    daimyo_store::audit::verify(&other).expect("other's chain verifies");
}

/// A signer that records which orgs it is asked about and can fail JWKS
/// reads like OpenBao Transit.
struct ProbeSigner {
    inner: LocalSigner,
    asked: parking_lot::Mutex<Vec<String>>,
    fail: bool,
}

/// The OpenBao URL a failing [`ProbeSigner`] puts in its error.
const TRANSIT_URL: &str = "https://bao.internal.example/v1/transit/keys/daimyo-seven30";

impl ProbeSigner {
    fn new(fail: bool) -> Arc<Self> {
        Arc::new(Self {
            inner: LocalSigner::generate([
                OrgName::new(ORG).unwrap(),
                OrgName::new(OTHER).unwrap(),
            ]),
            asked: parking_lot::Mutex::new(Vec::new()),
            fail,
        })
    }

    /// How many times the signer was asked about `org`, by any method.
    fn asked_about(&self, org: &str) -> usize {
        self.asked
            .lock()
            .iter()
            .filter(|asked| *asked == org)
            .count()
    }

    fn record(&self, org: &OrgName) {
        self.asked.lock().push(org.to_string());
    }
}

#[async_trait::async_trait]
impl Signer for ProbeSigner {
    async fn kid(&self, org: &OrgName) -> Result<String, daimyo_identity::SignerError> {
        self.record(org);
        self.inner.kid(org).await
    }

    async fn sign_es256(
        &self,
        org: &OrgName,
        signing_input: &[u8],
    ) -> Result<(String, Vec<u8>), daimyo_identity::SignerError> {
        self.record(org);
        self.inner.sign_es256(org, signing_input).await
    }

    async fn jwks(&self, org: &OrgName) -> Result<Value, daimyo_identity::SignerError> {
        self.record(org);
        if self.fail {
            return Err(daimyo_identity::SignerError::Transit(format!(
                "GET {TRANSIT_URL}: 503 Service Unavailable"
            )));
        }
        self.inner.jwks(org).await
    }
}

#[tokio::test]
async fn issuer_endpoints_of_an_unknown_org_are_not_found_without_the_signer() {
    let signer = ProbeSigner::new(false);
    let fixture = Fixture::with_signer(signer.clone()).await;
    for path in [
        "/orgs/nosuchorg/.well-known/openid-configuration",
        "/orgs/nosuchorg/jwks.json",
    ] {
        let response = fixture.call(request("GET", path, None, None)).await;
        assert_eq!(response.status(), StatusCode::NOT_FOUND, "{path}");
    }
    assert_eq!(
        signer.asked_about("nosuchorg"),
        0,
        "the signer is never asked"
    );

    let before = signer.asked_about(ORG);
    let known = fixture
        .call(request(
            "GET",
            &format!("/orgs/{ORG}/jwks.json"),
            None,
            None,
        ))
        .await;
    assert_eq!(known.status(), StatusCode::OK);
    assert_eq!(
        signer.asked_about(ORG),
        before + 1,
        "a real org's keys come from the signer"
    );
}

#[tokio::test]
async fn a_signer_failure_does_not_leak_the_openbao_url() {
    let signer = ProbeSigner::new(true);
    let fixture = Fixture::with_signer(signer.clone()).await;
    let before = signer.asked_about(ORG);
    let response = fixture
        .call(request(
            "GET",
            &format!("/orgs/{ORG}/jwks.json"),
            None,
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(signer.asked_about(ORG), before + 1, "the signer was asked");
    let body = json_body(response).await;
    let text = body.to_string();
    assert!(
        !text.contains("bao.internal.example") && !text.contains("transit"),
        "the problem names no internal URL: {text}"
    );
    assert_eq!(
        body.get("type").and_then(Value::as_str),
        Some("https://daimyo.home.shdr.ch/errors/unavailable")
    );
}

#[tokio::test]
async fn a_ci_token_from_another_namespace_is_rejected_for_seven30() {
    let fixture = Fixture::new().await;
    // seven30's GitLab issuer only accepts its own namespace.
    let org = OrgName::new(ORG).unwrap();
    let mut tx = fixture.store.org_tx(&org).await.expect("org tx");
    let row = daimyo_store::orgs::get(&mut tx, ORG)
        .await
        .expect("org row")
        .expect("org seeded");
    let mut spec = row.spec.clone();
    let issuers = spec
        .get_mut("issuers")
        .and_then(Value::as_array_mut)
        .expect("issuers");
    issuers.push(json!({
        "issuer": fixture.issuer_url().as_str(),
        "audiences": ["daimyo"],
        "principal": { "claim": "project_path", "prefix": "ci:" },
        "requiredClaims": { "namespace_path": "seven30*" },
    }));
    daimyo_store::orgs::upsert(&mut tx, ORG, &spec, 2)
        .await
        .expect("issuer added");
    tx.commit().await.expect("commit");

    let own = fixture.ci_token("seven30/marrow", "seven30");
    let own_response = fixture
        .call(request(
            "GET",
            &format!("/v1/orgs/{ORG}/agents"),
            Some(&own),
            None,
        ))
        .await;
    assert_eq!(own_response.status(), StatusCode::OK);

    let other = fixture.ci_token("attaining/siege", "attaining/siege");
    let other_response = fixture
        .call(request(
            "GET",
            &format!("/v1/orgs/{ORG}/agents"),
            Some(&other),
            None,
        ))
        .await;
    assert_eq!(other_response.status(), StatusCode::UNAUTHORIZED);
}

/// Creates a sandbox through the API and returns its id and state.
async fn create_sandbox(fixture: &Fixture, token: &str, key: Option<&str>) -> (String, String) {
    let mut call = request(
        "POST",
        &sandboxes_path(),
        Some(token),
        Some(json!({ "class": SANDBOX_CLASS, "ttl": "30m", "labels": {} })),
    );
    if let Some(key) = key {
        call.headers_mut()
            .insert("idempotency-key", key.parse().unwrap());
    }
    let response = fixture.call(call).await;
    // The fixture has no cluster, so the pod never starts: the launch fails
    // as `unavailable`, but the row exists for the idempotent repeat.
    assert_eq!(
        response.status(),
        StatusCode::SERVICE_UNAVAILABLE,
        "without a cluster the launch fails"
    );
    // The idempotency key resolves the recorded row on the repeat.
    let mut again = request(
        "POST",
        &sandboxes_path(),
        Some(token),
        Some(json!({ "class": SANDBOX_CLASS, "ttl": "30m", "labels": {} })),
    );
    again.headers_mut().insert(
        "idempotency-key",
        key.unwrap_or("k-sandbox").parse().unwrap(),
    );
    let response = fixture.call(again).await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = json_body(response).await;
    let id = body
        .get("id")
        .and_then(Value::as_str)
        .expect("the sandbox has an id")
        .to_owned();
    let state = body
        .get("state")
        .and_then(Value::as_str)
        .expect("the sandbox has a state")
        .to_owned();
    (id, state)
}

#[tokio::test]
async fn sandbox_create_is_idempotent_on_its_key() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let (id, state) = create_sandbox(&fixture, &token, Some("k-sandbox-create")).await;
    assert_eq!(state, "failed", "the recorded launch failure is returned");
    // A different key starts a second sandbox row.
    let (other, _) = create_sandbox(&fixture, &token, Some("k-sandbox-other")).await;
    assert_ne!(id, other, "distinct keys create distinct sandboxes");
}

#[tokio::test]
async fn sandbox_create_accepts_a_missing_key() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let response = fixture
        .call(request(
            "POST",
            &sandboxes_path(),
            Some(&token),
            Some(json!({ "class": SANDBOX_CLASS })),
        ))
        .await;
    // Without a cluster the launch fails, but the absence of a key is not a
    // 422: the key is optional and the request reached the service.
    assert_eq!(response.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn sandbox_create_rejects_a_bad_ttl() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let mut call = request(
        "POST",
        &sandboxes_path(),
        Some(&token),
        Some(json!({ "class": SANDBOX_CLASS, "ttl": "soon" })),
    );
    call.headers_mut()
        .insert("idempotency-key", "k-sandbox-ttl".parse().unwrap());
    let response = fixture.call(call).await;
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let body = json_body(response).await;
    assert_eq!(
        body.get("type").and_then(Value::as_str),
        Some("https://daimyo.home.shdr.ch/errors/invalid-input")
    );
}

/// §10.1: naming an image for a fixed-image class is 400 `image-not-allowed`.
#[tokio::test]
async fn sandbox_create_with_an_image_for_a_fixed_class_is_image_not_allowed() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let response = fixture
        .call(request(
            "POST",
            &sandboxes_path(),
            Some(&token),
            Some(json!({
                "class": SANDBOX_CLASS,
                "image": format!("registry.example/daimyo/shell@sha256:{}", "a".repeat(64)),
            })),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::BAD_REQUEST);
    let body = json_body(response).await;
    assert_eq!(
        body.get("type").and_then(Value::as_str),
        Some("https://daimyo.home.shdr.ch/errors/image-not-allowed"),
        "{body}"
    );
}

#[tokio::test]
async fn sandbox_create_in_another_org_is_policy_denied() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let mut call = request(
        "POST",
        &format!("/v1/orgs/{OTHER}/sandboxes"),
        Some(&token),
        Some(json!({ "class": SANDBOX_CLASS })),
    );
    call.headers_mut()
        .insert("idempotency-key", "k-sandbox-org".parse().unwrap());
    let response = fixture.call(call).await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let body = json_body(response).await;
    assert_eq!(
        body.get("type").and_then(Value::as_str),
        Some("https://daimyo.home.shdr.ch/errors/policy-denied")
    );
}

#[tokio::test]
async fn sandbox_get_and_delete_round_trip() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let (id, _) = create_sandbox(&fixture, &token, Some("k-sandbox-roundtrip")).await;

    let get = fixture
        .call(request(
            "GET",
            &format!("/v1/sandboxes/{id}"),
            Some(&token),
            None,
        ))
        .await;
    // A read answers in every state (§10.1). The launch failed (no cluster),
    // so the row is `failed`: a failed sandbox reads back as such and deletes.
    assert_eq!(get.status(), StatusCode::OK);
    let body = json_body(get).await;
    assert_eq!(
        body.get("state").and_then(Value::as_str),
        Some("failed"),
        "{body}"
    );

    let delete = fixture
        .call(request(
            "DELETE",
            &format!("/v1/sandboxes/{id}"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(delete.status(), StatusCode::NO_CONTENT);

    let gone = fixture
        .call(request(
            "GET",
            &format!("/v1/sandboxes/{id}"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(gone.status(), StatusCode::OK);
    let body = json_body(gone).await;
    assert_eq!(
        body.get("state").and_then(Value::as_str),
        Some("deleted"),
        "{body}"
    );

    // A deleted sandbox is neither ready nor failed, so it cannot be deleted again.
    let again = fixture
        .call(request(
            "DELETE",
            &format!("/v1/sandboxes/{id}"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(again.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn an_unknown_sandbox_is_not_found() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let missing = "01J9Z8GYB2M3N4P5Q6R7S8T9V0";
    let get = fixture
        .call(request(
            "GET",
            &format!("/v1/sandboxes/{missing}"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(get.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn exec_on_a_missing_sandbox_is_a_json_problem_not_sse() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let missing = "01J9Z8GYB2M3N4P5Q6R7S8T9V0";
    let response = fixture
        .call(request(
            "POST",
            &format!("/v1/sandboxes/{missing}/exec"),
            Some(&token),
            Some(json!({ "command": ["echo", "hi"] })),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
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
        Some("https://daimyo.home.shdr.ch/errors/not-found")
    );
}

#[tokio::test]
async fn the_openapi_document_lists_the_session_job_paths() {
    let fixture = Fixture::new().await;
    let response = fixture
        .call(request("GET", "/v1/openapi.json", None, None))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = json_body(response).await;
    let paths = body.get("paths").and_then(Value::as_object).expect("paths");
    for path in [
        "/v1/sessions/{id}/jobs",
        "/v1/sessions/{id}/job-events",
        "/v1/sessions/{id}/jobs/{job_id}",
        "/v1/sessions/{id}/jobs/{job_id}/output",
        "/v1/sessions/{id}/jobs/{job_id}:stop",
    ] {
        assert!(paths.contains_key(path), "openapi lists {path}");
    }
    // The router constructs and answers the job list route: an unknown
    // session is a JSON problem, not a bare 404.
    let token = fixture.token("alice");
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/sessions/{}/jobs", SessionId::generate()),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let body = json_body(response).await;
    assert_eq!(
        body.get("type").and_then(Value::as_str),
        Some("https://daimyo.home.shdr.ch/errors/not-found")
    );
}

#[tokio::test]
async fn the_openapi_document_lists_the_sandbox_paths() {
    let fixture = Fixture::new().await;
    let response = fixture
        .call(request("GET", "/v1/openapi.json", None, None))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = json_body(response).await;
    let paths = body.get("paths").and_then(Value::as_object).expect("paths");
    for path in [
        "/v1/orgs/{org}/sandboxes",
        "/v1/sandboxes/{id}",
        "/v1/sandboxes/{id}/exec",
        "/v1/sandboxes/{id}/files/{path}",
        "/v1/sandboxes/{id}/archive",
    ] {
        assert!(paths.contains_key(path), "openapi lists {path}");
    }
}

/// Keeps the task context type referenced for readers of the fixture.
#[allow(dead_code)]
fn task_context() -> TaskContext {
    TaskContext {
        id: TaskId::generate(),
        org: OrgName::new(ORG).unwrap(),
        project: ProjectName::new(PROJECT).unwrap(),
        agent: AgentName::new(AGENT).unwrap(),
        revision: RevisionId::from_number(1).unwrap(),
        config_version: 1,
        deadline: chrono::Utc::now(),
        trigger: TriggerInfo::new(TriggerKind::Api, "user:alice"),
        session: None,
        resume: None,
        model: None,
        reasoning_effort: None,
        attribution: std::collections::BTreeMap::new(),
    }
}

/// The failure reasons the API can surface, kept for readers of the tests.
#[allow(dead_code)]
fn failure_reasons() -> Vec<FailureReason> {
    vec![FailureReason::Schema, FailureReason::Limits]
}

/// An attestation body for `digest`/`contract`.
fn attestation_body(digest: &str) -> Value {
    json!({
        "imageDigest": digest,
        "contract": "v1",
        "result": "pass",
        "kitVersion": "0.1.0",
        "report": { "contract": "v1", "kitVersion": "0.1.0", "checks": [] },
    })
}

#[tokio::test]
async fn attestations_round_trip_and_gate_revisions() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let digest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";

    // No attestation yet: the listing is empty.
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/orgs/{ORG}/attestations"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = json_body(response).await;
    assert_eq!(body["items"], json!([]));

    // Post one as a user; the seeded revision has a different image so it is untouched.
    let response = fixture
        .call(request(
            "POST",
            &format!("/v1/orgs/{ORG}/attestations"),
            Some(&token),
            Some(attestation_body(digest)),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let posted = json_body(response).await;
    assert_eq!(posted["imageDigest"], json!(digest));
    assert_eq!(posted["result"], json!("pass"));
    assert_eq!(posted["principal"], json!("user:alice"));
    // The audit chain names what was recorded, not just the decision.
    let mut conn = fixture.store.engine_tx().await.expect("engine tx");
    let details: Vec<(Value,)> =
        sqlx::query_as("SELECT detail FROM audit WHERE action = 'attestation::write' ORDER BY id")
            .fetch_all(&mut *conn)
            .await
            .expect("audit rows");
    let _ = conn.commit().await;
    let details: Vec<Value> = details
        .into_iter()
        .map(|(detail,)| detail)
        .filter(|detail| detail != &json!({}))
        .collect();
    assert_eq!(
        details,
        vec![json!({
            "id": posted["id"],
            "imageDigest": digest,
            "contract": "v1",
            "result": "pass",
            "source": "manual",
        })]
    );

    // Filtered listing finds it.
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/orgs/{ORG}/attestations?image={digest}"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = json_body(response).await;
    assert_eq!(body["items"].as_array().unwrap().len(), 1);

    // Attestations are org-scoped: the other org's listing does not see this
    // org's row.
    let other_token = fixture.token("mallory");
    let response = fixture
        .call(request(
            "POST",
            &format!("/v1/orgs/{OTHER}/attestations"),
            Some(&other_token),
            Some(attestation_body(digest)),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK, "own org is allowed");
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/orgs/{ORG}/attestations"),
            Some(&other_token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = json_body(response).await;
    assert_eq!(
        body["items"].as_array().unwrap().len(),
        1,
        "mallory reads seven30's listing (same test issuer), but the other org's row is not here"
    );
    // A task token from another org is denied by the org boundary.
    let task = TaskId::generate();
    let foreign = fixture.task_token(OTHER, &task).await;
    let response = fixture
        .call(request(
            "POST",
            &format!("/v1/orgs/{ORG}/attestations"),
            Some(&foreign),
            Some(attestation_body(digest)),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
}

/// J3-01: an attestation's audit rows name it in the spec resource form,
/// `orgs/<org>/attestations/<id>` (§15.2), for the post and for the revoke.
#[tokio::test]
async fn attestation_audit_rows_name_the_spec_resource() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let digest = "sha256:1123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let response = fixture
        .call(request(
            "POST",
            &format!("/v1/orgs/{ORG}/attestations"),
            Some(&token),
            Some(attestation_body(digest)),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let id = json_body(response).await["id"]
        .as_str()
        .expect("the attestation id")
        .to_owned();
    let response = fixture
        .call(request(
            "POST",
            &format!("/v1/orgs/{ORG}/attestations/{id}:revoke"),
            Some(&token),
            Some(json!({ "reason": "superseded by a rerun" })),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);

    let mut conn = fixture.store.engine_tx().await.expect("engine tx");
    let resources: Vec<(String,)> = sqlx::query_as(
        "SELECT resource FROM audit WHERE action = 'attestation::write' \
         AND detail <> '{}'::jsonb ORDER BY id",
    )
    .fetch_all(&mut *conn)
    .await
    .expect("audit rows");
    let _ = conn.commit().await;
    let expected = format!("orgs/{ORG}/attestations/{id}");
    assert_eq!(
        resources,
        vec![(expected.clone(),), (expected,)],
        "the write and the revoke both audit the spec form"
    );
}

#[tokio::test]
async fn a_ci_service_token_may_post_attestations() {
    let fixture = Fixture::new().await;
    let org = OrgName::new(ORG).unwrap();
    let mut tx = fixture.store.org_tx(&org).await.expect("org tx");
    let row = daimyo_store::orgs::get(&mut tx, ORG)
        .await
        .expect("org row")
        .expect("org seeded");
    let mut spec = row.spec.clone();
    spec.get_mut("issuers")
        .and_then(Value::as_array_mut)
        .expect("issuers")
        .push(json!({
            "issuer": fixture.issuer_url().as_str(),
            "audiences": ["daimyo"],
            "principal": { "claim": "project_path", "prefix": "ci:" },
            "requiredClaims": { "namespace_path": "seven30*" },
        }));
    daimyo_store::orgs::upsert(&mut tx, ORG, &spec, 2)
        .await
        .expect("issuer added");
    tx.commit().await.expect("commit");

    let digest = "sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    let ci = fixture.ci_token("seven30/marrow", "seven30");
    let response = fixture
        .call(request(
            "POST",
            &format!("/v1/orgs/{ORG}/attestations"),
            Some(&ci),
            Some(attestation_body(digest)),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let posted = json_body(response).await;
    assert_eq!(posted["principal"], json!("ci:seven30/marrow"));
}

/// A valid image digest the revocation tests gate on.
const GATED_DIGEST: &str =
    "sha256:1111111111111111111111111111111111111111111111111111111111111111";

/// Seeds agent `agent` whose only revision is compiled from [`GATED_DIGEST`]:
/// ready, or waiting for an attestation (`AttestationMissing`).
async fn seed_gated_agent(fixture: &Fixture, agent: &str, ready: bool) {
    let mut compiled = compiled_revision();
    compiled["image"] = json!(format!(
        "registry.gitlab.home.shdr.ch/seven30/marrow@{GATED_DIGEST}"
    ));
    let org = OrgName::new(ORG).unwrap();
    let mut tx = fixture
        .store
        .org_tx(&org)
        .await
        .expect("an org transaction");
    daimyo_store::agents::upsert(
        &mut tx,
        ORG,
        PROJECT,
        agent,
        &serde_json::to_value(agent_spec()).unwrap(),
        1,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .expect("the agent is written");
    daimyo_store::revisions::insert(&mut tx, ORG, agent, "r-1", "hash-gated", &compiled)
        .await
        .expect("the revision is written");
    daimyo_store::agents::set_current_revision(&mut tx, ORG, agent, "r-1")
        .await
        .expect("the current revision is set");
    let conditions = if ready {
        json!([])
    } else {
        json!([{
            "type": "Ready",
            "status": "False",
            "reason": "AttestationMissing",
            "message": "no passing attestation",
            "lastTransitionTime": chrono::Utc::now().to_rfc3339(),
        }])
    };
    daimyo_store::revisions::set_ready(&mut tx, ORG, agent, "r-1", ready, &conditions)
        .await
        .expect("the revision readiness is set");
    tx.commit().await.expect("the agent transaction commits");
}

/// The task path of operation [`OPERATION`] on `agent`.
fn task_path_of(agent: &str) -> String {
    format!("/v1/orgs/{ORG}/projects/{PROJECT}/agents/{agent}/operations/{OPERATION}/tasks")
}

/// A body the kit posts: a full kit report, so the attestation is `source: kit`.
fn kit_attestation_body(digest: &str, note: &str) -> Value {
    json!({
        "imageDigest": digest,
        "contract": "v1",
        "result": "pass",
        "kitVersion": "0.1.0",
        "report": {
            "checks": [{ "name": "readiness", "status": "pass", "detail": note }],
            "kit_version": "0.1.0",
            "contract": "v1",
        },
    })
}

/// A body posted by hand: no kit report, so the attestation is `source: manual`.
fn manual_attestation_body(digest: &str) -> Value {
    json!({
        "imageDigest": digest,
        "contract": "v1",
        "result": "pass",
        "kitVersion": "0.1.0",
        "report": { "note": "checked by hand" },
    })
}

/// The agent view's revision `id`'s `ready` flag.
async fn revision_ready(fixture: &Fixture, agent: &str, id: &str) -> bool {
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/orgs/{ORG}/agents/{agent}"),
            Some(&fixture.token("alice")),
            None,
        ))
        .await;
    let status = response.status();
    let body = json_body(response).await;
    assert_eq!(status, StatusCode::OK, "{body}");
    body["items"][0]["revisions"]
        .as_array()
        .expect("revisions")
        .iter()
        .find(|revision| revision["id"] == id)
        .unwrap_or_else(|| panic!("revision {id} is listed"))["ready"]
        .as_bool()
        .expect("ready is a bool")
}

#[tokio::test]
async fn revoking_an_attestation_reverts_only_the_revisions_it_gated() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let attestations = format!("/v1/orgs/{ORG}/attestations");
    seed_gated_agent(&fixture, "gated", false).await;
    assert!(!revision_ready(&fixture, "gated", "r-1").await);

    // The kit's pass opens the gate, and the recheck flips the revision ready.
    let response = fixture
        .call(request(
            "POST",
            &attestations,
            Some(&token),
            Some(kit_attestation_body(GATED_DIGEST, "kit run")),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let kit = json_body(response).await;
    assert_eq!(kit["source"], json!("kit"), "{kit}");
    assert!(kit["revokedAt"].is_null(), "{kit}");
    assert!(revision_ready(&fixture, "gated", "r-1").await);

    // A second, hand-posted pass: a manual attestation of the same image.
    let response = fixture
        .call(request(
            "POST",
            &attestations,
            Some(&token),
            Some(manual_attestation_body(GATED_DIGEST)),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let manual = json_body(response).await;
    assert_eq!(manual["source"], json!("manual"), "{manual}");

    // The listing names each row's source, newest first.
    let response = fixture
        .call(request("GET", &attestations, Some(&token), None))
        .await;
    let listed = json_body(response).await;
    assert_eq!(listed["items"][0]["source"], json!("manual"), "{listed}");
    assert_eq!(listed["items"][1]["source"], json!("kit"), "{listed}");

    // Revocation needs a reason, and an attestation that exists.
    let response = fixture
        .call(request(
            "POST",
            &format!("{attestations}/{}:revoke", kit["id"].as_str().unwrap()),
            Some(&token),
            Some(json!({ "reason": "  " })),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let response = fixture
        .call(request(
            "POST",
            &format!("{attestations}/01ZZZZZZZZZZZZZZZZZZZZZZZZ:revoke"),
            Some(&token),
            Some(json!({ "reason": "typo" })),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    // Revoking the kit's pass leaves the revision ready: the manual pass stands.
    let kit_id = kit["id"].as_str().unwrap().to_owned();
    let response = fixture
        .call(request(
            "POST",
            &format!("{attestations}/{kit_id}:revoke"),
            Some(&token),
            Some(json!({ "reason": "kit report was for another build" })),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let revoked = json_body(response).await;
    assert_eq!(revoked["revokedBy"], json!("user:alice"), "{revoked}");
    assert_eq!(
        revoked["revocationReason"],
        json!("kit report was for another build"),
        "{revoked}"
    );
    assert!(revoked["revokedAt"].is_string(), "{revoked}");
    assert!(revision_ready(&fixture, "gated", "r-1").await);

    // Revoking again is a conflict; a read shows the revocation.
    let response = fixture
        .call(request(
            "POST",
            &format!("{attestations}/{kit_id}:revoke"),
            Some(&token),
            Some(json!({ "reason": "again" })),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let response = fixture
        .call(request(
            "GET",
            &format!("{attestations}/{kit_id}"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let read = json_body(response).await;
    assert_eq!(read["revokedBy"], json!("user:alice"), "{read}");
    assert_eq!(read["source"], json!("kit"), "{read}");

    // Revoking the last passing attestation reverts the revision: a task on
    // its endpoint names the condition that says why.
    let manual_id = manual["id"].as_str().unwrap().to_owned();
    let response = fixture
        .call(request(
            "POST",
            &format!("{attestations}/{manual_id}:revoke"),
            Some(&token),
            Some(json!({ "reason": "checked by the wrong person" })),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert!(!revision_ready(&fixture, "gated", "r-1").await);
    let mut create = request(
        "POST",
        &task_path_of("gated"),
        Some(&token),
        Some(json!({ "input": { "text": "hi" } })),
    );
    create
        .headers_mut()
        .insert("idempotency-key", "k-gated".parse().unwrap());
    let response = fixture.call(create).await;
    assert_problem(response, StatusCode::CONFLICT, "revision-not-ready").await;
}

#[tokio::test]
async fn a_never_ready_agent_answers_a_task_with_its_condition() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    seed_gated_agent(&fixture, "never", false).await;

    let mut create = request(
        "POST",
        &task_path_of("never"),
        Some(&token),
        Some(json!({ "input": { "text": "hi" } })),
    );
    create
        .headers_mut()
        .insert("idempotency-key", "k-never".parse().unwrap());
    let response = fixture.call(create).await;
    assert_eq!(response.status(), StatusCode::CONFLICT, "not a 404");
    let body = json_body(response).await;
    assert_eq!(
        body["type"],
        json!("https://daimyo.home.shdr.ch/errors/revision-not-ready"),
        "{body}"
    );
    assert_eq!(body["condition"], json!("AttestationMissing"), "{body}");
    assert!(
        body["detail"]
            .as_str()
            .is_some_and(|detail| detail.contains("AttestationMissing")
                && detail.contains("never")),
        "{body}"
    );

    // An endpoint the ready agent does not declare is still not found.
    let mut unknown = request(
        "POST",
        &tasks_path(),
        Some(&token),
        Some(json!({ "input": { "text": "hi" }, "endpoint": "nosuch" })),
    );
    unknown
        .headers_mut()
        .insert("idempotency-key", "k-nosuch".parse().unwrap());
    let response = fixture.call(unknown).await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn a_task_view_names_its_endpoint_bundle_version_and_fingerprint() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let mut create = request(
        "POST",
        &tasks_path(),
        Some(&token),
        Some(json!({ "input": { "text": "hi" } })),
    );
    create
        .headers_mut()
        .insert("idempotency-key", "k-view".parse().unwrap());
    let response = fixture.call(create).await;
    assert_eq!(response.status(), StatusCode::OK);
    let created = json_body(response).await;
    assert_eq!(created["endpoint"], json!("stable"), "{created}");
    assert_eq!(created["configVersion"], json!(1), "{created}");
    assert_eq!(
        created["fingerprint"],
        json!("hash"),
        "the revision's content hash: {created}"
    );

    let id = created["id"].as_str().unwrap();
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/tasks/{id}"),
            Some(&token),
            None,
        ))
        .await;
    let read = json_body(response).await;
    assert_eq!(read["endpoint"], json!("stable"), "{read}");
    assert_eq!(read["configVersion"], json!(1), "{read}");
    assert_eq!(read["fingerprint"], json!("hash"), "{read}");
}

#[tokio::test]
async fn the_openapi_document_lists_attestation_revocation_and_the_task_fields() {
    let fixture = Fixture::new().await;
    let response = fixture
        .call(request("GET", "/v1/openapi.json", None, None))
        .await;
    let doc = json_body(response).await;
    let paths = doc["paths"].as_object().expect("paths");
    assert!(paths.contains_key("/v1/orgs/{org}/attestations/{id}:revoke"));
    assert!(paths.contains_key("/v1/orgs/{org}/attestations/{id}"));
    let task = &doc["components"]["schemas"]["TaskView"]["properties"];
    for field in [
        "endpoint",
        "configVersion",
        "fingerprint",
        "trigger",
        "costUsd",
    ] {
        assert!(
            task.get(field).is_some(),
            "TaskView documents {field}: {task}"
        );
    }
    let schemas = &doc["components"]["schemas"];
    assert!(
        schemas["TaskView"]["required"]
            .as_array()
            .unwrap()
            .contains(&json!("trigger"))
    );
    assert_eq!(
        task["trigger"]["$ref"],
        "#/components/schemas/TriggerInfoDoc"
    );
    let trigger = &schemas["TriggerInfoDoc"];
    assert_eq!(trigger["type"], "object");
    for field in ["kind", "by"] {
        assert!(
            trigger["required"]
                .as_array()
                .unwrap()
                .contains(&json!(field))
        );
    }
    assert_eq!(trigger["properties"]["by"]["type"], "string");
    assert_eq!(
        trigger["properties"]["kind"]["$ref"],
        "#/components/schemas/TriggerKindDoc"
    );
    assert_eq!(schemas["TriggerKindDoc"]["type"], "string");
    let kinds = schemas["TriggerKindDoc"]["enum"].as_array().unwrap();
    let canonical = [
        TriggerKind::Api,
        TriggerKind::A2a,
        TriggerKind::Mcp,
        TriggerKind::Trigger,
        TriggerKind::Workflow,
        TriggerKind::Schedule,
        TriggerKind::Job,
    ];
    assert_eq!(kinds.len(), canonical.len());
    for kind in canonical {
        assert!(kinds.contains(&serde_json::to_value(kind).unwrap()));
    }
}

/// The path of one org dataset.
fn dataset_path(name: &str) -> String {
    format!("/v1/orgs/{ORG}/datasets/{name}")
}

#[tokio::test]
async fn a_dataset_round_trips() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let name = format!("eval-{}.jsonl", ulid::Ulid::generate());
    let body: Vec<u8> = concat!("{\"input\":\"hi\"}\n", "{\"input\":\"bye\"}\n")
        .bytes()
        .collect();

    let put = fixture
        .call(raw_request(
            "PUT",
            &dataset_path(&name),
            &token,
            body.clone(),
        ))
        .await;
    assert_eq!(put.status(), StatusCode::OK);
    let stored = json_body(put).await;
    assert_eq!(
        stored.get("name").and_then(Value::as_str),
        Some(name.as_str())
    );
    assert_eq!(
        stored.get("size").and_then(Value::as_u64),
        Some(body.len() as u64)
    );

    let get = fixture
        .call(request("GET", &dataset_path(&name), Some(&token), None))
        .await;
    assert_eq!(get.status(), StatusCode::OK);
    assert_eq!(raw_body(get).await, body);
}

#[tokio::test]
async fn a_task_token_reads_a_dataset() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let name = format!("eval-{}.jsonl", ulid::Ulid::generate());
    let body = b"{\"input\":\"hi\"}\n".to_vec();

    let put = fixture
        .call(raw_request(
            "PUT",
            &dataset_path(&name),
            &token,
            body.clone(),
        ))
        .await;
    assert_eq!(put.status(), StatusCode::OK);

    let task = seeded_task(&fixture).await;
    let task_token = fixture.task_token(ORG, &task).await;
    let get = fixture
        .call(request(
            "GET",
            &dataset_path(&name),
            Some(&task_token),
            None,
        ))
        .await;
    assert_eq!(get.status(), StatusCode::OK);
    assert_eq!(raw_body(get).await, body);
}

#[tokio::test]
async fn an_unknown_dataset_is_not_found() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let name = format!("eval-{}.jsonl", ulid::Ulid::generate());

    let get = fixture
        .call(request("GET", &dataset_path(&name), Some(&token), None))
        .await;
    assert_eq!(get.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn datasets_list_by_name_with_a_cursor() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let prefix = format!("list-{}", ulid::Ulid::generate());
    for suffix in ["a", "b", "c"] {
        let put = fixture
            .call(raw_request(
                "PUT",
                &dataset_path(&format!("{prefix}-{suffix}")),
                &token,
                b"{\"x\":1}\n".to_vec(),
            ))
            .await;
        assert_eq!(put.status(), StatusCode::OK);
    }

    let list = fixture
        .call(request(
            "GET",
            &format!("/v1/orgs/{ORG}/datasets?limit=1000"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(list.status(), StatusCode::OK);
    let page = json_body(list).await;
    let mine: Vec<&Value> = page["items"]
        .as_array()
        .expect("items")
        .iter()
        .filter(|item| {
            item["name"]
                .as_str()
                .is_some_and(|name| name.starts_with(&prefix))
        })
        .collect();
    assert_eq!(mine.len(), 3, "{page}");
    assert_eq!(mine[0]["name"], json!(format!("{prefix}-a")));
    assert_eq!(mine[0]["size"], json!(8));
    assert!(mine[0]["updated"].is_string(), "{page}");

    let next = fixture
        .call(request(
            "GET",
            &format!(
                "/v1/orgs/{ORG}/datasets?limit=1&cursor={}",
                opaque_cursor(&format!("{prefix}-a"))
            ),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(next.status(), StatusCode::OK);
    let page = json_body(next).await;
    assert_eq!(page["items"][0]["name"], json!(format!("{prefix}-b")));
    assert_eq!(
        page["nextCursor"],
        json!(opaque_cursor(&format!("{prefix}-b")))
    );
}

/// The opaque cursor the API hands out for keyset position `position`.
fn opaque_cursor(position: &str) -> String {
    URL_SAFE_NO_PAD.encode(format!("k1:{position}"))
}

/// A cursor no page returned is `invalid-input`, not silently the first page.
#[tokio::test]
async fn a_garbage_cursor_is_invalid_input_on_every_list() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    for path in [
        "/v1/tasks?cursor=garbage".to_owned(),
        "/v1/sessions?cursor=garbage".to_owned(),
        format!("/v1/approvals?org={ORG}&cursor=garbage"),
        format!("/v1/orgs/{ORG}/datasets?cursor=garbage"),
    ] {
        let response = fixture
            .call(request("GET", &path, Some(&token), None))
            .await;
        assert_eq!(
            response.status(),
            StatusCode::UNPROCESSABLE_ENTITY,
            "{path}"
        );
        let problem = json_body(response).await;
        assert_eq!(
            problem["type"],
            json!("https://daimyo.home.shdr.ch/errors/invalid-input"),
            "{path}: {problem}"
        );
    }
}

#[tokio::test]
async fn an_unmatched_route_answers_a_not_found_problem() {
    let fixture = Fixture::new().await;
    let response = fixture
        .call(request("GET", "/v1/no-such-route", None, None))
        .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let problem = json_body(response).await;
    assert_eq!(
        problem["detail"],
        json!("no route for GET /v1/no-such-route")
    );
}

#[tokio::test]
async fn a_dataset_that_is_not_json_lines_is_rejected_naming_the_line() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let name = format!("eval-{}.jsonl", ulid::Ulid::generate());
    let put = fixture
        .call(raw_request(
            "PUT",
            &dataset_path(&name),
            &token,
            b"{\"ok\":1}\nthis is not json\n".to_vec(),
        ))
        .await;
    assert_eq!(put.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let problem = json_body(put).await;
    assert_eq!(problem["line"], json!(2), "{problem}");
    // Nothing was committed.
    let get = fixture
        .call(request("GET", &dataset_path(&name), Some(&token), None))
        .await;
    assert_eq!(get.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn invalid_dataset_and_artifact_names_are_unprocessable_on_get() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let get = fixture
        .call(request(
            "GET",
            &dataset_path("bad%20name"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(get.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let get = fixture
        .call(request("GET", &dataset_path(".."), Some(&token), None))
        .await;
    assert_eq!(get.status(), StatusCode::UNPROCESSABLE_ENTITY);

    let task = seeded_task(&fixture).await;
    let get = fixture
        .call(request(
            "GET",
            &format!("/v1/tasks/{task}/artifacts/bad%20name"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(get.status(), StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn cross_org_lists_without_an_org_are_unprocessable_not_unauthenticated() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    for path in ["/v1/tasks", "/v1/approvals?assignee=me&state=open"] {
        let response = fixture.call(request("GET", path, Some(&token), None)).await;
        assert_eq!(
            response.status(),
            StatusCode::UNPROCESSABLE_ENTITY,
            "{path}"
        );
        let problem = json_body(response).await;
        assert_eq!(problem["reason"], json!("org-required"), "{path}");
    }
}

#[tokio::test]
async fn a_task_token_cannot_write_a_dataset() {
    let fixture = Fixture::new().await;
    let task = seeded_task(&fixture).await;
    let task_token = fixture.task_token(ORG, &task).await;
    let name = format!("eval-{}.jsonl", ulid::Ulid::generate());

    let put = fixture
        .call(raw_request(
            "PUT",
            &dataset_path(&name),
            &task_token,
            b"{\"input\":\"hi\"}\n".to_vec(),
        ))
        .await;
    assert_eq!(put.status(), StatusCode::FORBIDDEN);
}

async fn write_cached_policy(fixture: &Fixture, org: &OrgName, name: &str, text: &str) {
    let mut tx = fixture.store.org_tx(org).await.unwrap();
    daimyo_store::policies::upsert(
        &mut tx,
        org.as_str(),
        name,
        None,
        text,
        chrono::Utc::now(),
        1,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
}

async fn cached_audit_status(fixture: &Fixture) -> StatusCode {
    fixture
        .call(request(
            "GET",
            &format!("/v1/orgs/{ORG}/audit:verify"),
            Some(&fixture.token("alice")),
            None,
        ))
        .await
        .status()
}

#[tokio::test]
async fn store_authz_reuses_rows_and_immediately_observes_policy_changes() {
    let fixture = Fixture::with_store_authz().await;
    let org = OrgName::new(ORG).unwrap();
    let other = OrgName::new(OTHER).unwrap();
    let source = &fixture.engine.authz;
    let initial = source.authorizer(&org).await.unwrap();
    let isolated = source.authorizer(&other).await.unwrap();
    assert!(Arc::ptr_eq(
        &initial,
        &source.authorizer(&org).await.unwrap()
    ));
    assert_eq!(cached_audit_status(&fixture).await, StatusCode::FORBIDDEN);

    let allow =
        r#"permit (principal is User, action == Action::"audit::verify", resource is Org);"#;
    let deny = r#"forbid (principal is User, action == Action::"audit::verify", resource is Org);"#;
    write_cached_policy(&fixture, &org, "audit", allow).await;
    let granted = source.authorizer(&org).await.unwrap();
    assert!(!Arc::ptr_eq(&initial, &granted));
    assert!(Arc::ptr_eq(
        &granted,
        &source.authorizer(&org).await.unwrap()
    ));
    assert_eq!(cached_audit_status(&fixture).await, StatusCode::OK);
    let other_response = fixture
        .call(request(
            "GET",
            &format!("/v1/orgs/{OTHER}/audit:verify"),
            Some(&fixture.token("alice")),
            None,
        ))
        .await;
    assert_eq!(other_response.status(), StatusCode::FORBIDDEN);
    write_cached_policy(&fixture, &org, "audit", allow).await;
    assert!(
        Arc::ptr_eq(&granted, &source.authorizer(&org).await.unwrap()),
        "metadata-only writes do not change effective policy content"
    );

    write_cached_policy(&fixture, &org, "audit", deny).await;
    assert!(!Arc::ptr_eq(
        &granted,
        &source.authorizer(&org).await.unwrap()
    ));
    assert_eq!(cached_audit_status(&fixture).await, StatusCode::FORBIDDEN);
    write_cached_policy(&fixture, &org, "audit", allow).await;
    assert_eq!(cached_audit_status(&fixture).await, StatusCode::OK);

    write_cached_policy(&fixture, &org, "revoke", deny).await;
    assert_eq!(cached_audit_status(&fixture).await, StatusCode::FORBIDDEN);
    let mut tx = fixture.store.org_tx(&org).await.unwrap();
    sqlx::query("DELETE FROM policies WHERE org_id = $1 AND name = 'revoke'")
        .bind(ORG)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(cached_audit_status(&fixture).await, StatusCode::OK);

    let mut tx = fixture.store.org_tx(&org).await.unwrap();
    sqlx::query("DELETE FROM policies WHERE org_id = $1")
        .bind(ORG)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(cached_audit_status(&fixture).await, StatusCode::FORBIDDEN);
    assert!(Arc::ptr_eq(
        &isolated,
        &source.authorizer(&other).await.unwrap()
    ));

    write_cached_policy(&fixture, &org, "audit", allow).await;
    assert_eq!(cached_audit_status(&fixture).await, StatusCode::OK);
    write_cached_policy(&fixture, &org, "audit", "not cedar").await;
    assert!(source.authorizer(&org).await.is_err());
    assert_eq!(
        cached_audit_status(&fixture).await,
        StatusCode::SERVICE_UNAVAILABLE
    );
}

#[tokio::test]
async fn store_authz_eviction_preserves_authorization() {
    let fixture = Fixture::with_store_authz().await;
    let org = OrgName::new(ORG).unwrap();
    write_cached_policy(
        &fixture,
        &org,
        "audit",
        r#"permit (principal is User, action == Action::"audit::verify", resource is Org);"#,
    )
    .await;
    let before = fixture.engine.authz.authorizer(&org).await.unwrap();
    assert_eq!(cached_audit_status(&fixture).await, StatusCode::OK);
    for index in 0..64 {
        let name = OrgName::new(format!("cache-{index}")).unwrap();
        let mut tx = fixture.store.org_tx(&name).await.unwrap();
        daimyo_store::orgs::upsert(&mut tx, name.as_str(), &json!({}), 1)
            .await
            .unwrap();
        tx.commit().await.unwrap();
        fixture.engine.authz.authorizer(&name).await.unwrap();
    }
    let after = fixture.engine.authz.authorizer(&org).await.unwrap();
    assert!(
        !Arc::ptr_eq(&before, &after),
        "oldest of 65 orgs is evicted"
    );
    assert_eq!(cached_audit_status(&fixture).await, StatusCode::OK);
}

#[tokio::test]
async fn store_authz_hashes_names_and_load_order_and_shares_concurrent_misses() {
    let fixture = Fixture::with_store_authz().await;
    let org = OrgName::new(ORG).unwrap();
    write_cached_policy(
        &fixture, &org, "first",
        r#"@id("audit-order") permit (principal is User, action == Action::"audit::verify", resource is Org);"#,
    ).await;
    write_cached_policy(
        &fixture, &org, "second",
        r#"@id("audit-order") forbid (principal is User, action == Action::"audit::verify", resource is Org);"#,
    ).await;
    let source = &fixture.engine.authz;
    let (left, right) = tokio::join!(source.authorizer(&org), source.authorizer(&org));
    let before = left.unwrap();
    assert!(Arc::ptr_eq(&before, &right.unwrap()));
    assert_eq!(cached_audit_status(&fixture).await, StatusCode::OK);

    let mut tx = fixture.store.org_tx(&org).await.unwrap();
    sqlx::query("UPDATE policies SET created_at = created_at - interval '1 day' WHERE org_id = $1 AND name = 'second'")
        .bind(ORG).execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    let reordered = source.authorizer(&org).await.unwrap();
    assert!(!Arc::ptr_eq(&before, &reordered));
    assert_eq!(cached_audit_status(&fixture).await, StatusCode::FORBIDDEN);

    let mut tx = fixture.store.org_tx(&org).await.unwrap();
    sqlx::query("UPDATE policies SET name = 'renamed' WHERE org_id = $1 AND name = 'second'")
        .bind(ORG)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert!(!Arc::ptr_eq(
        &reordered,
        &source.authorizer(&org).await.unwrap()
    ));
    assert_eq!(cached_audit_status(&fixture).await, StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn store_authz_query_errors_never_fall_back_to_cached_permits() {
    let fixture = Fixture::with_store_authz().await;
    let org = OrgName::new(ORG).unwrap();
    write_cached_policy(
        &fixture,
        &org,
        "audit",
        r#"permit (principal is User, action == Action::"audit::verify", resource is Org);"#,
    )
    .await;
    assert_eq!(cached_audit_status(&fixture).await, StatusCode::OK);
    let mut conn = fixture.store.engine_conn().await.unwrap();
    let database: String = sqlx::query_scalar("SELECT current_database()")
        .fetch_one(&mut *conn)
        .await
        .unwrap();
    drop(conn);
    let mut owner_url = Url::parse(&database_url()).unwrap();
    owner_url.set_path(&database);
    let owner = sqlx::postgres::PgPoolOptions::new()
        .max_connections(1)
        .connect(owner_url.as_str())
        .await
        .unwrap();
    // Custom test URLs can leave the API pool connected as the schema owner,
    // so revoking daimyo_api's privileges does not reliably break its reads.
    // A missing required column fails even for owners and BYPASSRLS roles.
    sqlx::query("ALTER TABLE public.policies DROP COLUMN text")
        .execute(&owner)
        .await
        .unwrap();
    let mut tx = fixture.store.org_tx(&org).await.unwrap();
    let error = daimyo_store::policies::list_by_org(&mut tx, org.as_str())
        .await
        .expect_err("the real policy query must fail before checking the cache");
    let daimyo_store::StoreError::Sql(sqlx::Error::Database(error)) = error else {
        panic!("expected a PostgreSQL query error, got {error:?}");
    };
    assert_eq!(error.code().as_deref(), Some("42703"), "undefined column");
    tx.rollback().await.unwrap();
    assert!(fixture.engine.authz.authorizer(&org).await.is_err());
    assert_eq!(
        cached_audit_status(&fixture).await,
        StatusCode::SERVICE_UNAVAILABLE
    );
    owner.close().await;
}

/// Grants `audit::verify` to the org's `admins` group, as an org admin
/// `Policy` would; everything else is the baseline.
struct AuditAdmins;

#[async_trait::async_trait]
impl daimyo_engine::AuthzSource for AuditAdmins {
    async fn authorizer(
        &self,
        _org: &OrgName,
    ) -> Result<Arc<daimyo_authz::Authorizer>, daimyo_types::problem::Problem> {
        let policies = [(
            "audit-admins".to_owned(),
            r#"permit (principal is User, action == Action::"audit::verify", resource is Org) when { principal.groups.contains("admins") };"#.to_owned(),
        )];
        Ok(Arc::new(
            daimyo_authz::Authorizer::new(&policies).expect("the policy parses"),
        ))
    }
}

#[tokio::test]
async fn audit_verify_distinguishes_missing_and_unreadable_target_orgs() {
    let fixture = Fixture::new().await;
    // A task token authenticates against its issuing org, so the handler
    // independently resolves the target org in the URL.
    let token = fixture.task_token(OTHER, &TaskId::generate()).await;
    let verify = |org: &str| {
        fixture.call(request(
            "GET",
            &format!("/v1/orgs/{org}/audit:verify"),
            Some(&token),
            None,
        ))
    };
    assert_eq!(verify("missing").await.status(), StatusCode::NOT_FOUND);
    assert_eq!(verify(ORG).await.status(), StatusCode::FORBIDDEN);

    let org = OrgName::new(ORG).unwrap();
    let mut tx = fixture.store.org_tx(&org).await.unwrap();
    daimyo_store::orgs::upsert(&mut tx, ORG, &json!("invalid org spec"), 2)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_eq!(verify(ORG).await.status(), StatusCode::SERVICE_UNAVAILABLE);
}

#[tokio::test]
async fn audit_verify_reports_the_chain_to_admins_only() {
    let fixture = Fixture::with_authz(Arc::new(AuditAdmins)).await;
    // A task creation appends an `agent::invoke` row whose detail carries
    // several keys, which jsonb hands back in its own order.
    let mut created = request(
        "POST",
        &tasks_path(),
        Some(&fixture.token("alice")),
        Some(json!({ "input": { "text": "hi" } })),
    );
    created
        .headers_mut()
        .insert("idempotency-key", "k-verify".parse().unwrap());
    assert_eq!(fixture.call(created).await.status(), StatusCode::OK);

    let path = format!("/v1/orgs/{ORG}/audit:verify");
    let denied = fixture
        .call(request("GET", &path, Some(&fixture.token("bob")), None))
        .await;
    assert_eq!(denied.status(), StatusCode::FORBIDDEN, "no baseline grant");

    let admin = fixture.issuer.token("alice", &["admins"]);
    // Before the linker runs, verify reports unlinked rows without failing.
    let before_link = fixture
        .call(request("GET", &path, Some(&admin), None))
        .await;
    assert_eq!(before_link.status(), StatusCode::OK);
    let body = json_body(before_link).await;
    assert_eq!(body["ok"], json!(true), "{body}");
    assert_eq!(body["records"], json!(0), "{body}");
    assert!(
        body["unlinked"].as_u64().unwrap_or(0) >= 1,
        "unlinked rows reported before linking: {body}"
    );
    assert!(body.get("broken").is_none(), "{body}");

    // Link pending audit rows; the verify call itself appends a new unlinked
    // audit record for `audit::verify`, so linked records >= 1 and unlinked == 1.
    daimyo_store::audit::link_pending(&fixture.store)
        .await
        .expect("link audit rows");
    let ok = fixture
        .call(request("GET", &path, Some(&admin), None))
        .await;
    assert_eq!(ok.status(), StatusCode::OK);
    let body = json_body(ok).await;
    assert_eq!(body["ok"], json!(true), "{body}");
    let records = body["records"].as_u64().expect("records");
    assert!(records >= 1, "{body}");
    assert_eq!(body["unlinked"], json!(1), "{body}");
    assert!(body.get("broken").is_none(), "{body}");

    // Link the verify call's own audit row too, then insert a forged linked
    // row at the next `seq`: verify must report it as the first break.
    daimyo_store::audit::link_pending(&fixture.store)
        .await
        .expect("link audit rows");
    let expected_records = records + 1;
    let mut tx = fixture.store.engine_tx().await.expect("engine tx");
    let forged: i64 = sqlx::query_scalar(
        "INSERT INTO audit (org_id, seq, principal, action, resource, decision, prev_hash, hash, chain_version) \
         VALUES ($1, $2, 'user:mallory', 'agent::invoke', 'agents/echo', 'allow', 'forged', 'forged', 2) \
         RETURNING id",
    )
    .bind(ORG)
    .bind((expected_records + 1) as i64)
    .fetch_one(&mut *tx)
    .await
    .expect("forged row");
    tx.commit().await.expect("commit");

    let broken = fixture
        .call(request("GET", &path, Some(&admin), None))
        .await;
    assert_eq!(broken.status(), StatusCode::OK);
    let body = json_body(broken).await;
    assert_eq!(body["ok"], json!(false), "{body}");
    assert_eq!(body["records"], json!(expected_records + 1), "{body}");
    assert_eq!(body["broken"]["index"], json!(expected_records), "{body}");
    assert_eq!(body["broken"]["id"], json!(forged), "{body}");

    let openapi = fixture
        .call(request("GET", "/v1/openapi.json", None, None))
        .await;
    let doc = json_body(openapi).await;
    assert!(
        doc["paths"].get("/v1/orgs/{org}/audit:verify").is_some(),
        "openapi lists the verify route"
    );
}

/// Seeds the grader agent an outcome resolves to (§6.4).
async fn seed_grader(fixture: &Fixture) {
    let org = OrgName::new(ORG).unwrap();
    let mut tx = fixture
        .store
        .org_tx(&org)
        .await
        .expect("an org transaction");
    seed_grader_in(&mut tx).await;
    tx.commit().await.expect("the grader commits");
}

/// Seeds the grader agent inside the caller's transaction.
async fn seed_grader_in(tx: &mut sqlx::PgConnection) {
    let compiled = json!({
        "image": "registry.gitlab.home.shdr.ch/seven30/grader@sha256:4f",
        "contract": "v1",
        "operations": [{
            "name": "grade",
            "inputSchema": { "type": "object" },
            "outputSchema": { "type": "object", "required": ["passed", "criteria"] },
        }],
        "resources": { "cpu": "1", "memory": "2Gi", "workspace": "4Gi" },
        "grants": [],
        "sandboxes": [],
        "calls": [],
        "config": { "bundle": "marrow", "version": 1 },
        "configContents": {},
        "contentHash": "hash-grader",
    });
    daimyo_store::agents::upsert(
        &mut *tx,
        ORG,
        PROJECT,
        "grader",
        &json!({}),
        1,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .expect("the grader agent is written");
    daimyo_store::revisions::insert(&mut *tx, ORG, "grader", "r-1", "hash-grader", &compiled)
        .await
        .expect("the grader revision is written");
    daimyo_store::revisions::set_ready(&mut *tx, ORG, "grader", "r-1", true, &json!([]))
        .await
        .expect("the grader revision is ready");
    daimyo_store::endpoints::upsert(&mut *tx, ORG, "grader", "stable", "r-1", None, None)
        .await
        .expect("the grader endpoint is written");
}

/// POSTs a task carrying `outcome` under a fresh idempotency key.
async fn post_outcome(fixture: &Fixture, outcome: Value) -> axum::response::Response {
    let token = fixture.token("alice");
    let mut request = request(
        "POST",
        &tasks_path(),
        Some(&token),
        Some(json!({ "input": { "text": "hi" }, "outcome": outcome })),
    );
    request.headers_mut().insert(
        "idempotency-key",
        ulid::Ulid::generate().to_string().parse().unwrap(),
    );
    fixture.call(request).await
}

/// The outcome the task was admitted with, read back from the store.
async fn stored_outcome(fixture: &Fixture, id: &str) -> Value {
    let mut tx = fixture
        .store
        .engine_tx()
        .await
        .expect("an engine transaction");
    let row = daimyo_store::tasks::get(&mut tx, &id.parse().unwrap())
        .await
        .expect("the task is read")
        .expect("the task exists");
    tx.commit().await.expect("the read commits");
    row.outcome.expect("the task carries an outcome")
}

#[tokio::test]
async fn an_outcome_is_resolved_and_stored_on_the_task() {
    let fixture = Fixture::new().await;
    seed_grader(&fixture).await;
    let response = post_outcome(
        &fixture,
        json!({ "rubric": "cite sources", "grader": "grader.grade", "maxIterations": 2 }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let id = json_body(response)
        .await
        .get("id")
        .and_then(Value::as_str)
        .expect("the task has an id")
        .to_owned();
    let stored = stored_outcome(&fixture, &id).await;
    assert_eq!(stored["rubric"], "cite sources");
    assert_eq!(stored["maxIterations"], 2);
    assert_eq!(stored["iteration"], 0);
    assert_eq!(stored["grader"]["agent"], "grader");
    assert_eq!(stored["grader"]["operation"], "grade");
    assert_eq!(stored["grader"]["project"], PROJECT);
    // A task that has not ended omits its grades (§6.4).
    let token = fixture.token("alice");
    let read = fixture
        .call(request(
            "GET",
            &format!("/v1/tasks/{id}"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(read.status(), StatusCode::OK);
    assert!(json_body(read).await.get("grades").is_none());
}

#[tokio::test]
async fn an_omitted_grader_resolves_to_the_built_in_grader() {
    let fixture = Fixture::new().await;
    seed_grader(&fixture).await;
    let response = post_outcome(&fixture, json!({ "rubric": "cite sources" })).await;
    assert_eq!(response.status(), StatusCode::OK);
    let id = json_body(response)
        .await
        .get("id")
        .and_then(Value::as_str)
        .unwrap()
        .to_owned();
    let stored = stored_outcome(&fixture, &id).await;
    // The defaults: three attempts and the org's built-in grader (§6.4.1).
    assert_eq!(stored["maxIterations"], 3);
    assert_eq!(stored["grader"]["project"], "grader");
    assert_eq!(stored["grader"]["agent"], "grader");
    assert_eq!(stored["grader"]["operation"], "grade");
}

#[tokio::test]
async fn a_bad_outcome_is_invalid_input() {
    let fixture = Fixture::new().await;
    seed_grader(&fixture).await;
    for (outcome, detail) in [
        (json!({ "rubric": "" }), "empty"),
        (
            json!({ "rubric": "ok", "maxIterations": 0 }),
            "between 1 and",
        ),
        (
            json!({ "rubric": "ok", "maxIterations": 11 }),
            "between 1 and",
        ),
        (
            json!({ "rubric": "ok", "grader": "no-such.grade" }),
            "no ready revision",
        ),
    ] {
        let response = post_outcome(&fixture, outcome).await;
        assert_eq!(
            response.status(),
            StatusCode::UNPROCESSABLE_ENTITY,
            "{detail}"
        );
        let body = json_body(response).await;
        assert!(
            body["detail"].as_str().unwrap_or_default().contains(detail),
            "{detail}: {body}"
        );
    }
}

/// A rubric in a ConfigMap needs the cluster; without one the create is
/// `unavailable`, never a silent "no such key" (§6.4, §16).
#[tokio::test]
async fn a_config_map_rubric_without_a_cluster_is_unavailable() {
    let fixture = Fixture::new().await;
    seed_grader(&fixture).await;
    let response = post_outcome(
        &fixture,
        json!({ "rubric": { "configMap": "rubrics", "key": "cite.md" } }),
    )
    .await;
    assert_problem(response, StatusCode::SERVICE_UNAVAILABLE, "unavailable").await;
}

/// Writes an org that trusts only `issuer`, so a token from that issuer names
/// this org alone (§14.3).
async fn seed_org_trusting(fixture: &Fixture, org: &str, issuer: &Url) {
    let name = OrgName::new(org).unwrap();
    let mut tx = fixture
        .store
        .org_tx(&name)
        .await
        .expect("an org transaction");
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

/// Writes `names` as agent schedules of the seeded agent (§12.6).
async fn seed_schedules(fixture: &Fixture, names: &[&str]) {
    let org = OrgName::new(ORG).unwrap();
    let mut tx = fixture
        .store
        .org_tx(&org)
        .await
        .expect("an org transaction");
    let entries: Vec<daimyo_store::schedules::NewSchedule> = names
        .iter()
        .map(|name| daimyo_store::schedules::NewSchedule {
            memory: serde_json::json!([]),
            name: (*name).to_owned(),
            cron: "0 0 1 1 *".to_owned(),
            timezone: "UTC".to_owned(),
            input: None,
            operation: Some(OPERATION.to_owned()),
            endpoint: None,
            overlap: "skip".to_owned(),
            jitter_secs: 0,
            next_fire_at: chrono::Utc::now() + chrono::Duration::days(365),
        })
        .collect();
    daimyo_store::schedules::replace_owner(&mut tx, ORG, "agent", AGENT, PROJECT, &entries)
        .await
        .expect("the schedules are written");
    tx.commit().await.expect("the schedules commit");
}

/// Extractor rejections on the M7/M8 routes are problems, one per status
/// (H2-08): a mistyped field is 422, malformed JSON 400, no content type 415.
#[tokio::test]
async fn m7_m8_extractor_rejections_are_problems() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let files = format!("/v1/orgs/{ORG}/files");
    let post = |uri: &str, content_type: Option<&str>, body: &str| {
        let mut builder = Request::builder()
            .method("POST")
            .uri(uri)
            .header(header::AUTHORIZATION, format!("Bearer {token}"));
        if let Some(content_type) = content_type {
            builder = builder.header(header::CONTENT_TYPE, content_type);
        }
        builder.body(Body::from(body.to_owned())).unwrap()
    };
    let cases = [
        (
            "a field of the wrong type",
            post(&files, Some("application/json"), r#"{"contentType": 5}"#),
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
        (
            "malformed JSON",
            post(&files, Some("application/json"), "not json"),
            StatusCode::BAD_REQUEST,
        ),
        (
            "no content type",
            post(&files, None, "{}"),
            StatusCode::UNSUPPORTED_MEDIA_TYPE,
        ),
        (
            "a schedule action with a mistyped body",
            post(
                &format!("/v1/orgs/{ORG}/schedules/h2-a:pause"),
                Some("application/json"),
                r#"{"kind": 5, "owner": "echo"}"#,
            ),
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
        (
            "a schedule action with malformed JSON",
            post(
                &format!("/v1/orgs/{ORG}/schedules/h2-a:resume"),
                Some("application/json"),
                "{",
            ),
            StatusCode::BAD_REQUEST,
        ),
    ];
    for (name, request, status) in cases {
        eprintln!("case: {name}");
        let response = fixture.call(request).await;
        assert_problem(response, status, "invalid-input").await;
    }
}

/// A request that names no org takes the one org its issuer trusts (H2-10,
/// H2-12). An issuer no org trusts is unauthenticated; an issuer two orgs
/// trust leaves the choice to the caller.
#[tokio::test]
async fn a_request_naming_no_org_takes_the_org_its_issuer_trusts() {
    let fixture = Fixture::new().await;
    let solo = TestIssuer::spawn().await;
    seed_org_trusting(&fixture, "solo", solo.url()).await;
    let token = solo.token("solo-user", &[]);

    // The spec's approvals form (§14.1), with no org: the request resolves to
    // the org, and the baseline answers it. The baseline lets a user list the
    // approvals it is assigned, with no org `Policy`; this user is assigned
    // none, so the page is empty rather than a policy denial (§7.4, §15.2).
    let approvals = fixture
        .call(request(
            "GET",
            "/v1/approvals?assignee=me&state=open",
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(approvals.status(), StatusCode::OK);
    assert_eq!(json_body(approvals).await["items"], json!([]));

    // A list the baseline permits names no org and answers from the solo org.
    let tasks = fixture
        .call(request("GET", "/v1/tasks", Some(&token), None))
        .await;
    assert_eq!(tasks.status(), StatusCode::OK);
    assert!(json_body(tasks).await["items"].is_array());

    // A memory store named without an org resolves the org the same way.
    let store = fixture
        .call(request("GET", "/v1/memory-stores/nope", Some(&token), None))
        .await;
    assert_problem(store, StatusCode::NOT_FOUND, "not-found").await;

    // A token whose issuer no org trusts is unauthenticated.
    let stranger = TestIssuer::spawn().await.token("stranger", &[]);
    let response = fixture
        .call(request(
            "GET",
            "/v1/approvals?assignee=me&state=open",
            Some(&stranger),
            None,
        ))
        .await;
    assert_problem(response, StatusCode::UNAUTHORIZED, "unauthenticated").await;

    // The fixture issuer is trusted by two orgs: the caller must name one.
    let shared = fixture.token("alice");
    let response = fixture
        .call(request(
            "GET",
            "/v1/approvals?assignee=me&state=open",
            Some(&shared),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let problem = json_body(response).await;
    assert_eq!(problem["reason"], json!("org-required"), "{problem}");
}

struct SchedulePageReader;

#[async_trait::async_trait]
impl daimyo_engine::AuthzSource for SchedulePageReader {
    async fn authorizer(
        &self,
        _org: &OrgName,
    ) -> Result<Arc<daimyo_authz::Authorizer>, daimyo_types::problem::Problem> {
        let policies = [(
            "schedule-page-reader".to_owned(),
            format!(
                r#"permit (principal is User, action == Action::"schedule::read", resource is Schedule)
                when {{ principal.sub == "user:alice" && resource.org == "{ORG}"
                    && resource.project == "{PROJECT}" && resource.kind == "agent"
                    && resource.owner == "{AGENT}" && ["h2-a", "h2-b", "h2-c"].contains(resource.name) }};"#
            ),
        )];
        Ok(Arc::new(daimyo_authz::Authorizer::new(&policies).unwrap()))
    }
}

/// The schedule list pages on an opaque cursor, and every allowed list writes
/// exactly one audit row, an empty page included (H2-14, N-B2).
#[tokio::test]
async fn lists_page_on_an_opaque_cursor_and_each_list_is_audited() {
    let fixture = Fixture::build(Arc::new(SchedulePageReader), default_signer()).await;
    let token = fixture.token("alice");
    seed_schedules(&fixture, &["h2-a", "h2-b", "h2-c"]).await;
    let path = format!("/v1/orgs/{ORG}/schedules");

    let mut names = Vec::new();
    let mut pages = 0;
    let mut cursor: Option<String> = None;
    loop {
        let uri = match &cursor {
            Some(cursor) => format!("{path}?limit=2&cursor={cursor}"),
            None => format!("{path}?limit=2"),
        };
        let response = fixture.call(request("GET", &uri, Some(&token), None)).await;
        assert_eq!(response.status(), StatusCode::OK, "{uri}");
        let page = json_body(response).await;
        names.extend(
            page["items"]
                .as_array()
                .expect("items")
                .iter()
                .map(|schedule| schedule["name"].as_str().expect("a name").to_owned()),
        );
        pages += 1;
        assert!(pages <= 5, "the pages end: {page}");
        cursor = page["nextCursor"].as_str().map(str::to_owned);
        if cursor.is_none() {
            break;
        }
    }
    assert_eq!(names, ["h2-a", "h2-b", "h2-c"]);
    assert_eq!(pages, 2, "two schedules a page, then the last one");

    let garbage = fixture
        .call(request(
            "GET",
            &format!("{path}?cursor=garbage"),
            Some(&token),
            None,
        ))
        .await;
    assert_problem(garbage, StatusCode::UNPROCESSABLE_ENTITY, "invalid-input").await;

    // An allowed read matching nothing is still one audited list.
    let empty = fixture
        .call(request(
            "GET",
            &format!("/v1/orgs/{ORG}/memory-stores"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(empty.status(), StatusCode::OK);
    assert_eq!(json_body(empty).await["items"], json!([]));

    let mut conn = fixture.store.engine_tx().await.expect("engine tx");
    let rows: Vec<(String, String, String)> = sqlx::query_as(
        "SELECT action, decision, resource FROM audit WHERE resource LIKE 'orgs/%' ORDER BY id",
    )
    .fetch_all(&mut *conn)
    .await
    .expect("audit rows");
    let _ = conn.commit().await;
    let schedules = format!("orgs/{ORG}/schedules");
    let stores = format!("orgs/{ORG}/memory-stores");
    assert_eq!(
        rows,
        vec![
            (
                "schedule::read".to_owned(),
                "allow".to_owned(),
                schedules.clone()
            ),
            ("schedule::read".to_owned(), "allow".to_owned(), schedules),
            ("memory::read".to_owned(), "allow".to_owned(), stores),
        ],
        "one row per allowed list request, no per-item rows"
    );
}

/// A user with no org `Policy` lists the open approvals assigned to it, by user
/// id or by group, and never another user's: the baseline grants
/// `approval::read` on an assignee's approvals, the list filters each row by
/// it, and each list writes one audit row with the rows shown and withheld
/// (§7.4, §15.2).
#[tokio::test]
async fn an_assignee_lists_its_approvals_with_no_org_policy() {
    let fixture = Fixture::new().await;
    let org = OrgName::new(ORG).unwrap();
    let token = fixture.issuer.token("alice", &["group:reviewers"]);
    let mut tx = fixture
        .store
        .org_tx(&org)
        .await
        .expect("an org transaction");
    let mut ids = Vec::new();
    for assignees in [
        vec!["user:alice"],
        vec!["group:reviewers"],
        vec!["user:bob"],
    ] {
        let id = ulid::Ulid::generate().to_string();
        daimyo_store::approvals::insert(
            &mut tx,
            &daimyo_store::approvals::NewApproval {
                id: id.clone(),
                org: ORG.to_owned(),
                project: PROJECT.to_owned(),
                workflow_run_id: ulid::Ulid::generate().to_string(),
                step_path: "steps.gate".to_owned(),
                title: "ship it?".to_owned(),
                description: None,
                assignees: assignees.into_iter().map(str::to_owned).collect(),
                form: json!({}),
                decisions: vec!["accept".to_owned()],
                expires_at: None,
            },
        )
        .await
        .expect("the approval is written");
        ids.push(id);
    }
    tx.commit().await.expect("the rows commit");
    let mut expected = vec![ids[0].clone(), ids[1].clone()];
    expected.sort();
    let own = fixture
        .call(request(
            "GET",
            "/v1/approvals?org=seven30&assignee=me&state=open",
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(own.status(), StatusCode::OK);
    let mut listed: Vec<String> = json_body(own).await["items"]
        .as_array()
        .expect("items")
        .iter()
        .map(|item| item["id"].as_str().expect("an id").to_owned())
        .collect();
    listed.sort();
    assert_eq!(listed, expected, "the user and its group's approvals");
    // Naming another user lists nothing of theirs: the row is withheld.
    let others = fixture
        .call(request(
            "GET",
            "/v1/approvals?org=seven30&assignee=user%3Abob&state=open",
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(others.status(), StatusCode::OK);
    let page = json_body(others).await;
    assert_eq!(page["items"], json!([]));
    let mut conn = fixture.store.engine_tx().await.expect("engine tx");
    let rows: Vec<(String, String, Option<String>, Option<String>)> = sqlx::query_as(
        "SELECT decision, resource, detail->>'shown', detail->>'withheld' \
         FROM audit WHERE action = 'approval::read' ORDER BY id",
    )
    .fetch_all(&mut *conn)
    .await
    .expect("audit rows");
    let _ = conn.commit().await;
    let collection = format!("orgs/{ORG}/approvals");
    assert_eq!(
        rows,
        vec![
            (
                "allow".to_owned(),
                collection.clone(),
                Some("2".to_owned()),
                Some("0".to_owned())
            ),
            (
                "allow".to_owned(),
                collection,
                Some("0".to_owned()),
                Some("1".to_owned())
            ),
        ],
        "one row per list, with the rows shown and withheld"
    );
}

/// Regression (J-D6): the hot-session gauge is read from the store on every
/// scrape, so a value this replica's last transition left behind never
/// reaches the scrape.
#[tokio::test]
async fn a_scrape_reports_the_hot_sessions_the_store_holds() {
    let fixture = Fixture::new().await;
    fixture.engine.metrics.set_active_sessions(ORG, 2);
    let response = fixture
        .metrics
        .clone()
        .oneshot(request("GET", "/metrics", None, None))
        .await
        .expect("the metrics router answers");
    assert_eq!(response.status(), StatusCode::OK);
    let body = String::from_utf8(raw_body(response).await).expect("metrics are text");
    assert_eq!(
        sample(&body, r#"daimyo_active_sessions{org="seven30"}"#),
        Some(0.0),
        "the store holds no hot session, whatever this replica last set"
    );
}

/// Supplies the org permit used by the workflow tests. Assignment only forbids
/// non-assignees; resolving still needs an explicit permit under default deny.
struct ApprovalResolvers;

#[async_trait::async_trait]
impl daimyo_workflow::AuthzSource for ApprovalResolvers {
    async fn authorizer(
        &self,
        _org: &OrgName,
    ) -> Result<Arc<daimyo_authz::Authorizer>, daimyo_types::problem::Problem> {
        let policies = [(
            "approval-resolve".to_owned(),
            r#"permit(principal, action == Action::"approval::resolve", resource is Approval);"#
                .to_owned(),
        )];
        Ok(Arc::new(
            daimyo_authz::Authorizer::new(&policies).expect("the policy parses"),
        ))
    }
}

/// A hot pod identifies itself by session, not by the turn's task id.
#[tokio::test]
async fn a_session_sidecar_parks_polls_and_audits_the_running_turn() {
    let fixture = Fixture::with_workflow_authz(Arc::new(ApprovalResolvers)).await;
    let turn = seeded_task(&fixture).await;
    let session = SessionId::generate();
    let other_session = SessionId::generate();
    let other_pod = fixture.session_token(ORG, &other_session).await;
    let pod = fixture.session_token(ORG, &session).await;
    let user = fixture.token("alice");
    let mut tx = fixture.store.engine_tx().await.unwrap();
    for id in [&session, &other_session] {
        daimyo_store::sessions::insert(
            &mut tx,
            &daimyo_store::sessions::NewSession {
                id: id.clone(),
                org: OrgName::new(ORG).unwrap(),
                project: ProjectName::new(PROJECT).unwrap(),
                agent: AgentName::new(AGENT).unwrap(),
                revision: RevisionId::from_number(1).unwrap(),
                turn_operation: daimyo_types::ids::OperationName::new(OPERATION).unwrap(),
                owner: "user:alice".to_owned(),
                state: daimyo_types::session::SessionState::Hot,
                idle_ttl_s: 600,
                max_lifetime_s: 3600,
                expires_at: chrono::Utc::now() + chrono::Duration::hours(1),
            },
        )
        .await
        .unwrap();
    }
    // The session owner, not a service that submitted a turn, is assigned.
    sqlx::query("UPDATE tasks SET session_id = $1, principal = 'service:sender' WHERE id = $2")
        .bind(session.as_str())
        .bind(turn.as_str())
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let park = || {
        request(
            "POST",
            &format!("/v1/sessions/{session}/tool-approvals"),
            Some(&pod),
            Some(
                json!({"server": "deskplane", "tool": "close_session", "args": {}, "policy": "default:mcp-ask"}),
            ),
        )
    };
    let refused = fixture
        .call(request(
            "POST",
            &format!("/v1/tasks/{session}/tool-approvals"),
            Some(&pod),
            Some(
                json!({"server": "deskplane", "tool": "close_session", "args": {}, "policy": "default:mcp-ask"}),
            ),
        ))
        .await;
    assert_eq!(
        refused.status(),
        StatusCode::FORBIDDEN,
        "a session token must not authenticate as a task with the same id"
    );
    // Neither deny nor allow_once grants permission to a subsequent call.
    for (decision, note) in [
        ("deny", Some("Keep this session open")),
        ("allow_once", None),
    ] {
        let parked = fixture.call(park()).await;
        assert_eq!(parked.status(), StatusCode::OK);
        let body = json_body(parked).await;
        assert_ne!(body["allowed"], true);
        let approval = body["approvalId"].as_str().expect("the call is parked");
        let resolved = fixture
            .call(request(
                "POST",
                &format!("/v1/approvals/{approval}:resolve"),
                Some(&user),
                Some(json!({"decision": decision, "values": {}, "note": note})),
            ))
            .await;
        assert_eq!(resolved.status(), StatusCode::OK);
        let polled = fixture
            .call(request(
                "GET",
                &format!("/v1/sessions/{session}/tool-approvals/{approval}"),
                Some(&pod),
                None,
            ))
            .await;
        assert_eq!(polled.status(), StatusCode::OK);
        let body = json_body(polled).await;
        assert_eq!(body["state"], "resolved");
        assert_eq!(body["decision"], decision);
        assert_eq!(body["note"], json!(note));
    }
    let response = fixture.call(park()).await;
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "a session identity must resolve to its running turn"
    );
    // The preceding allow_once must not cover this new call.
    let body = json_body(response).await;
    assert_ne!(body["allowed"], true);
    let approval = body["approvalId"].as_str().unwrap().to_owned();
    let mut tx = fixture.store.engine_tx().await.unwrap();
    let row = daimyo_store::approvals::get(&mut tx, &approval)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.task_id.as_deref(), Some(turn.as_str()));
    assert_eq!(row.session_id.as_deref(), Some(session.as_str()));
    assert_eq!(row.assignees, vec!["user:alice"]);
    drop(tx);
    let listed = fixture
        .call(request(
            "GET",
            &format!("/v1/approvals?org={ORG}&assignee=me"),
            Some(&user),
            None,
        ))
        .await;
    assert_eq!(listed.status(), StatusCode::OK);
    assert!(
        json_body(listed).await["items"]
            .as_array()
            .unwrap()
            .iter()
            .any(|item| item["id"] == approval)
    );
    let other_user = fixture.token("bob");
    let listed = fixture
        .call(request(
            "GET",
            &format!("/v1/approvals?org={ORG}&assignee=me"),
            Some(&other_user),
            None,
        ))
        .await;
    assert_eq!(listed.status(), StatusCode::OK);
    assert_eq!(json_body(listed).await["items"], json!([]));
    let denied = fixture
        .call(request(
            "POST",
            &format!("/v1/approvals/{approval}:resolve"),
            Some(&other_user),
            Some(json!({"decision": "allow_session", "values": {}})),
        ))
        .await;
    assert_eq!(
        denied.status(),
        StatusCode::FORBIDDEN,
        "the assignment forbid overrides the org resolve permit"
    );
    let resolved = fixture
        .call(request(
            "POST",
            &format!("/v1/approvals/{approval}:resolve"),
            Some(&user),
            Some(json!({"decision": "allow_session", "values": {}})),
        ))
        .await;
    assert_eq!(resolved.status(), StatusCode::OK);
    let poll_path = format!("/v1/sessions/{session}/tool-approvals/{approval}");
    let polled = fixture
        .call(request("GET", &poll_path, Some(&pod), None))
        .await;
    assert_eq!(polled.status(), StatusCode::OK);
    assert_eq!(json_body(polled).await["decision"], "allow_session");
    // A valid token for another session cannot poll this session's approval,
    // even when it authenticates against its own route identity.
    let isolated = fixture
        .call(request(
            "GET",
            &format!("/v1/sessions/{other_session}/tool-approvals/{approval}"),
            Some(&other_pod),
            None,
        ))
        .await;
    assert_eq!(isolated.status(), StatusCode::NOT_FOUND);
    let audit_path = format!("/v1/sessions/{session}/tool-calls");
    let reported = fixture
        .call(request(
            "POST",
            &audit_path,
            Some(&pod),
            Some(json!({"tool": "close_session", "policy": "session-allow", "decision": "allow"})),
        ))
        .await;
    assert_eq!(reported.status(), StatusCode::NO_CONTENT);
    let mut tx = fixture.store.engine_tx().await.unwrap();
    let resources: Vec<String> =
        sqlx::query_scalar("SELECT resource FROM audit WHERE action = 'tool::call'")
            .fetch_all(&mut *tx)
            .await
            .unwrap();
    assert_eq!(resources.len(), 4);
    assert!(
        resources
            .iter()
            .all(|resource| resource.contains(&format!("/tasks/{turn}/")))
    );
    drop(tx);
    // A different workload may neither park nor poll this session's calls.
    let other_id = TaskId::generate();
    let other = fixture.task_token(ORG, &other_id).await;
    let refused = fixture
        .call(request("GET", &poll_path, Some(&other), None))
        .await;
    assert_eq!(refused.status(), StatusCode::FORBIDDEN);
    let foreign = fixture
        .call(request(
            "GET",
            &format!("/v1/tasks/{other_id}/tool-approvals/{approval}"),
            Some(&other),
            None,
        ))
        .await;
    assert_eq!(foreign.status(), StatusCode::NOT_FOUND);
    let missing = fixture
        .call(request(
            "GET",
            &format!("/v1/tasks/{other_id}/tool-approvals/missing"),
            Some(&other),
            None,
        ))
        .await;
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);
    let foreign = json_body(foreign).await;
    let missing = json_body(missing).await;
    assert!(foreign["detail"].as_str().unwrap().starts_with("approval "));
    assert!(missing["detail"].as_str().unwrap().starts_with("approval "));
    end_seeded_task(&fixture).await;
    let ended = fixture.call(park()).await;
    assert_eq!(ended.status(), StatusCode::CONFLICT);
    assert!(
        json_body(ended).await["detail"]
            .as_str()
            .unwrap()
            .contains("running turn")
    );
    let ended_audit = fixture
        .call(request(
            "POST",
            &audit_path,
            Some(&pod),
            Some(json!({"tool": "close_session", "decision": "allow"})),
        ))
        .await;
    assert_eq!(ended_audit.status(), StatusCode::CONFLICT);
    // A late poll must not revive a call belonging to an ended turn.
    assert_eq!(
        fixture
            .call(request("GET", &poll_path, Some(&pod), None))
            .await
            .status(),
        StatusCode::CONFLICT
    );
    // A genuinely new running turn inherits the session allow, not the old task.
    let second_turn = TaskId::generate();
    let mut tx = fixture.store.engine_tx().await.unwrap();
    daimyo_store::tasks::insert(
        &mut tx,
        &daimyo_store::tasks::NewTask {
            id: second_turn.clone(),
            org: OrgName::new(ORG).unwrap(),
            project: ProjectName::new(PROJECT).unwrap(),
            agent: AgentName::new(AGENT).unwrap(),
            operation: daimyo_types::ids::OperationName::new(OPERATION).unwrap(),
            revision: RevisionId::from_number(1).unwrap(),
            state: TaskState::Running,
            input: json!({"text": "next turn"}),
            trigger: json!({"kind": "api", "by": "service:sender"}),
            principal: "service:sender".to_owned(),
            act: None,
            deadline: chrono::Utc::now() + chrono::Duration::hours(1),
            session_id: Some(session.to_string()),
            files: json!([]),
            outcome: None,
            endpoint: None,
            config_version: 0,
            fingerprint: None,
            turn: Some(2),
            parent_turn: Some(1),
            background_call: false,
            model: None,
            reasoning_effort: None,
        },
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let allowed = fixture.call(park()).await;
    assert_eq!(allowed.status(), StatusCode::OK);
    assert_eq!(json_body(allowed).await["allowed"], true);
    // A new running turn must not rebind the old approval to itself.
    let polled = fixture
        .call(request("GET", &poll_path, Some(&pod), None))
        .await;
    assert_eq!(polled.status(), StatusCode::CONFLICT);
    let reported = fixture
        .call(request(
            "POST",
            &audit_path,
            Some(&pod),
            Some(json!({"tool": "close_session", "policy": "session-allow", "decision": "allow"})),
        ))
        .await;
    assert_eq!(reported.status(), StatusCode::NO_CONTENT);
    let mut tx = fixture.store.engine_tx().await.unwrap();
    let resources: Vec<String> =
        sqlx::query_scalar("SELECT resource FROM audit WHERE action = 'tool::call'")
            .fetch_all(&mut *tx)
            .await
            .unwrap();
    assert_eq!(
        resources.len(),
        5,
        "the inherited allow adds only the sidecar audit"
    );
    assert_eq!(
        resources
            .iter()
            .filter(|resource| resource.contains(&format!("/tasks/{second_turn}/")))
            .count(),
        1
    );
    assert_eq!(
        resources
            .iter()
            .filter(|resource| resource.contains(&format!("/tasks/{turn}/")))
            .count(),
        4
    );
}

/// A session-allowed tool call is audited once, by the sidecar, as
/// `session-allow`. The park that lets the call through writes no row of its
/// own, so the one `tool::call` row for the call names its source (§9.4).
#[tokio::test]
async fn a_session_allowed_call_writes_one_audit_row_naming_session_allow() {
    let fixture = Fixture::new().await;
    let task = seeded_task(&fixture).await;
    let token = fixture.task_token(ORG, &task).await;
    let park = || {
        request(
            "POST",
            &format!("/v1/tasks/{task}/tool-approvals"),
            Some(&token),
            Some(json!({
                "server": "deskplane",
                "tool": "close_session",
                "args": {},
                "policy": "agent:close_session=ask",
                "timeoutSecs": 600,
            })),
        )
    };
    let parked = fixture.call(park()).await;
    assert_eq!(parked.status(), StatusCode::OK);
    let approval = json_body(parked).await["approvalId"]
        .as_str()
        .expect("the first call is parked")
        .to_owned();

    // A person allows the tool for the session.
    let mut tx = fixture.store.engine_tx().await.expect("engine tx");
    assert!(
        daimyo_store::approvals::resolve_tool(
            &mut tx,
            &approval,
            "allow_session",
            None,
            "user:alice"
        )
        .await
        .expect("the approval resolves"),
        "the approval was open"
    );
    tx.commit().await.expect("the resolution commits");

    let org = OrgName::new(ORG).unwrap();
    let today = chrono::Utc::now().date_naive();
    let tool_call_policies = |rows: Vec<daimyo_store::audit::AuditRow>| -> Vec<Vec<String>> {
        rows.into_iter()
            .filter(|row| row.action == "tool::call")
            .map(|row| row.policy_ids)
            .collect()
    };
    let mut conn = fixture.store.engine_tx().await.expect("engine tx");
    let before = tool_call_policies(
        daimyo_store::audit::list_day(&mut conn, &org, today)
            .await
            .expect("audit rows"),
    );
    let _ = conn.commit().await;

    // The second call is covered by the session scope, so the park allows it.
    let allowed = fixture.call(park()).await;
    assert_eq!(allowed.status(), StatusCode::OK);
    assert_eq!(json_body(allowed).await["allowed"], json!(true));
    // The sidecar then audits the call it let through.
    let reported = fixture
        .call(request(
            "POST",
            &format!("/v1/tasks/{task}/tool-calls"),
            Some(&token),
            Some(json!({
                "server": "deskplane",
                "tool": "close_session",
                "policy": "session-allow",
                "decision": "allow",
            })),
        ))
        .await;
    assert_eq!(reported.status(), StatusCode::NO_CONTENT);

    let mut conn = fixture.store.engine_tx().await.expect("engine tx");
    let after = tool_call_policies(
        daimyo_store::audit::list_day(&mut conn, &org, today)
            .await
            .expect("audit rows"),
    );
    let _ = conn.commit().await;
    assert_eq!(
        after.len(),
        before.len() + 1,
        "the session-allowed call adds exactly one tool::call row: {after:?}"
    );
    assert_eq!(
        after.last(),
        Some(&vec!["session-allow".to_owned()]),
        "the row names session-allow"
    );
}

/// Walks a list route with `limit=2`, returning each item's `field` in order
/// and the number of pages the walk took.
async fn walk_pages(
    fixture: &Fixture,
    token: &str,
    path: &str,
    field: &str,
) -> (Vec<String>, usize) {
    let mut values = Vec::new();
    let mut pages = 0;
    let mut cursor: Option<String> = None;
    loop {
        let separator = if path.contains('?') { '&' } else { '?' };
        let uri = match &cursor {
            Some(cursor) => format!("{path}{separator}limit=2&cursor={cursor}"),
            None => format!("{path}{separator}limit=2"),
        };
        let response = fixture.call(request("GET", &uri, Some(token), None)).await;
        assert_eq!(response.status(), StatusCode::OK, "{uri}");
        let page = json_body(response).await;
        let items = page["items"].as_array().expect("items");
        assert!(items.len() <= 2, "a page holds at most the limit: {page}");
        values.extend(
            items
                .iter()
                .map(|item| item[field].as_str().expect("the field").to_owned()),
        );
        pages += 1;
        assert!(pages <= 5, "the pages end: {page}");
        cursor = page["nextCursor"].as_str().map(str::to_owned);
        if cursor.is_none() {
            return (values, pages);
        }
    }
}

#[tokio::test]
async fn agent_discovery_openapi_describes_labels_and_sessions() {
    let fixture = Fixture::new().await;
    let response = fixture
        .call(request("GET", "/v1/openapi.json", None, None))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let doc = json_body(response).await;
    let schemas = &doc["components"]["schemas"];
    let agent = &schemas["AgentView"]["properties"];
    assert_eq!(agent["labels"]["additionalProperties"]["type"], "string");
    assert!(agent.get("sessions").is_some());
    assert_eq!(agent["trust"]["enum"], json!(["private", "external"]));
    for field in ["model", "calls", "grants"] {
        assert!(agent.get(field).is_some(), "{field} is documented");
    }
    let sessions = &schemas["AgentSessionsView"]["properties"];
    assert_eq!(sessions["enabled"]["type"], "boolean");
    assert!(sessions.get("idleTtl").is_some());
    assert!(sessions.get("maxLifetime").is_some());
}

#[tokio::test]
async fn agent_views_expose_only_safe_configuration_summaries() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    for trust in [None, Some("external")] {
        let mut summary = json!({
            "harness": {"model": "safe-model", "systemPrompt": "hidden-prompt"},
            "calls": ["personal/worker/ask"],
            "grants": [
                {"name": "llm", "model": {"models": ["safe-model"]}},
                {"name": "web", "http": {"url": "https://url-user:url-password@example.com", "auth": {"secret": {"path": "secret-path", "key": "secret-key"}}}},
                {"name": "tools", "mcp": {"url": "https://mcp-user:mcp-password@example.com", "auth": {"secret": {"path": "secret-path", "key": "secret-key"}}}},
                {"name": "repo", "git": {}}, {"name": "bucket", "s3": {}},
                {"name": "socket", "tunnel": {}}, {"name": "cluster", "kubernetes": {}}
            ]
        });
        if let Some(trust) = trust {
            summary["trust"] = json!(trust);
        }
        let mut tx = fixture.store.engine_tx().await.expect("engine tx");
        sqlx::query("UPDATE agents SET spec = $3 WHERE org_id = $1 AND name = $2")
            .bind(ORG)
            .bind(AGENT)
            .bind(&summary)
            .execute(&mut *tx)
            .await
            .expect("summary persists");
        tx.commit().await.expect("summary commit");
        for path in [
            format!("/v1/orgs/{ORG}/agents"),
            format!("/v1/orgs/{ORG}/agents/{AGENT}"),
        ] {
            let response = fixture
                .call(request("GET", &path, Some(&token), None))
                .await;
            assert_eq!(response.status(), StatusCode::OK);
            let body = json_body(response).await;
            let agent = &body["items"][0];
            assert_eq!(agent["trust"], trust.unwrap_or("private"));
            assert_eq!(agent["model"], "safe-model");
            assert_eq!(agent["calls"], summary["calls"]);
            assert_eq!(
                agent["grants"],
                json!([
                    {"name":"llm", "kind":"model"}, {"name":"web", "kind":"http"},
                    {"name":"tools", "kind":"mcp"}, {"name":"repo", "kind":"git"},
                    {"name":"bucket", "kind":"s3"}, {"name":"socket", "kind":"tunnel"},
                    {"name":"cluster", "kind":"kubernetes"}
                ])
            );
            let text = body.to_string();
            for hidden in [
                "url-user",
                "url-password",
                "mcp-user",
                "mcp-password",
                "secret-path",
                "secret-key",
                "hidden-prompt",
            ] {
                assert!(!text.contains(hidden), "{path} leaks {hidden}: {body}");
            }
            assert!(agent.get("harness").is_none());
        }
    }
}

#[tokio::test]
async fn agent_views_expose_metadata_labels_including_empty_labels() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    for (labels, sessions) in [
        (json!({}), Value::Null),
        (
            json!({"orion.shdr.ch/thread": "chat"}),
            json!({"enabled": true, "idleTtl": "1h", "maxLifetime": "7d"}),
        ),
        (json!({}), json!({"enabled": false})),
    ] {
        let mut tx = fixture.store.engine_tx().await.expect("engine tx");
        sqlx::query("UPDATE agents SET spec = jsonb_set(spec, '{sessions}', $3) WHERE org_id = $1 AND name = $2")
            .bind(ORG).bind(AGENT).bind(&sessions).execute(&mut *tx).await.expect("sessions persist");
        daimyo_store::agents::set_labels(&mut tx, ORG, AGENT, &labels, 1)
            .await
            .expect("labels persist");
        tx.commit().await.expect("labels commit");
        for path in [
            format!("/v1/orgs/{ORG}/agents"),
            format!("/v1/orgs/{ORG}/agents/{AGENT}"),
        ] {
            let response = fixture
                .call(request("GET", &path, Some(&token), None))
                .await;
            assert_eq!(response.status(), StatusCode::OK);
            let body = json_body(response).await;
            assert_eq!(body["items"][0]["labels"], labels, "{path}: {body}");
            assert_eq!(body["items"][0]["sessions"], sessions, "{path}: {body}");
            let agent = &body["items"][0];
            assert_eq!(agent["trust"], "private");
            assert_eq!(agent["calls"], json!([]));
            assert_eq!(agent["grants"], json!([]));
            assert!(agent.get("model").is_none());
        }
    }
}

/// The agent and attestation lists page on an opaque cursor like every other
/// list: pages are disjoint, cover the whole list in order, end with no
/// cursor, and a cursor no page returned is refused.
#[tokio::test]
async fn agent_and_attestation_lists_page_on_an_opaque_cursor() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let org = OrgName::new(ORG).unwrap();
    let mut tx = fixture
        .store
        .org_tx(&org)
        .await
        .expect("an org transaction");
    for agent in ["alpha", "zulu"] {
        daimyo_store::agents::upsert(
            &mut tx,
            ORG,
            PROJECT,
            agent,
            &serde_json::to_value(agent_spec()).unwrap(),
            1,
            daimyo_store::mirror::Origin::Crd,
        )
        .await
        .expect("the agent is written");
    }
    tx.commit().await.expect("the agents commit");
    let agents = format!("/v1/orgs/{ORG}/agents");
    let (names, pages) = walk_pages(&fixture, &token, &agents, "name").await;
    assert_eq!(
        names,
        ["alpha", AGENT, "zulu"],
        "every agent once, in name order"
    );
    assert_eq!(pages, 2, "two agents a page, then the last one");

    let attestations = format!("/v1/orgs/{ORG}/attestations");
    let mut posted = Vec::new();
    for n in 0..3 {
        let digest = format!("sha256:{n:064x}");
        let response = fixture
            .call(request(
                "POST",
                &attestations,
                Some(&token),
                Some(attestation_body(&digest)),
            ))
            .await;
        assert_eq!(response.status(), StatusCode::OK);
        posted.push(
            json_body(response).await["id"]
                .as_str()
                .expect("an id")
                .to_owned(),
        );
    }
    let (ids, pages) = walk_pages(&fixture, &token, &attestations, "id").await;
    posted.reverse();
    assert_eq!(ids, posted, "every attestation once, newest first");
    assert_eq!(pages, 2, "two attestations a page, then the last one");
    let (filtered, _) = walk_pages(
        &fixture,
        &token,
        &format!("{attestations}?image=sha256:{:064x}", 1),
        "id",
    )
    .await;
    assert_eq!(
        filtered,
        [posted[1].clone()],
        "the image filter still applies"
    );

    for path in [&agents, &attestations] {
        let garbage = fixture
            .call(request(
                "GET",
                &format!("{path}?cursor=garbage"),
                Some(&token),
                None,
            ))
            .await;
        assert_problem(garbage, StatusCode::UNPROCESSABLE_ENTITY, "invalid-input").await;
    }
}

/// Live Kubernetes state is deliberately separate from the SQL controller mirror.
#[derive(Default)]
struct ManagedFixture {
    objects: parking_lot::Mutex<BTreeMap<(String, String, String), Value>>,
    applied: parking_lot::Mutex<Vec<(Value, Option<Value>)>>,
    deleted: parking_lot::Mutex<Vec<Value>>,
    agent_apply_gate: Option<Arc<AgentApplyGate>>,
    schedule_apply_race: std::sync::atomic::AtomicBool,
}

#[derive(Default)]
struct AgentApplyGate {
    entered: tokio::sync::Notify,
    proceed: tokio::sync::Notify,
}

impl ManagedFixture {
    fn key(namespace: &str, kind: &str, name: &str) -> (String, String, String) {
        (namespace.to_owned(), kind.to_owned(), name.to_owned())
    }

    fn seed(&self, kind: &str, name: &str, spec: Value, api_owned: bool) {
        let namespace = format!("org-{ORG}");
        let mut object = json!({
            "apiVersion": "daimyo.shdr.ch/v1alpha1", "kind": kind,
            "metadata": {"name": name, "namespace": namespace,
                "resourceVersion": "1", "uid": format!("uid-{kind}-{name}")},
            "spec": spec,
        });
        if api_owned {
            object["metadata"]["labels"] = json!({
                "daimyo.shdr.ch/managed-by": "api",
                "daimyo.shdr.ch/instance": "api-test",
            });
        }
        self.objects
            .lock()
            .insert(Self::key(&namespace, kind, name), object);
    }

    fn object(&self, kind: &str, name: &str) -> Option<Value> {
        self.objects
            .lock()
            .get(&Self::key(&format!("org-{ORG}"), kind, name))
            .cloned()
    }
}

#[async_trait::async_trait]
impl daimyo_api::routes::managed::ManagedCrStore for ManagedFixture {
    fn instance(&self) -> &str {
        "api-test"
    }

    async fn get(
        &self,
        namespace: &str,
        kind: &str,
        name: &str,
    ) -> Result<Option<Value>, daimyo_types::problem::Problem> {
        Ok(self
            .objects
            .lock()
            .get(&Self::key(namespace, kind, name))
            .cloned())
    }

    async fn list(
        &self,
        namespace: &str,
        kind: &str,
    ) -> Result<Vec<Value>, daimyo_types::problem::Problem> {
        Ok(self
            .objects
            .lock()
            .iter()
            .filter(|((ns, object_kind, _), _)| ns == namespace && object_kind == kind)
            .map(|(_, object)| object.clone())
            .collect())
    }

    async fn apply(
        &self,
        namespace: &str,
        kind: &str,
        name: &str,
        mut document: Value,
        previous: Option<&Value>,
    ) -> Result<Value, daimyo_types::problem::Problem> {
        if kind == "Agent"
            && let Some(gate) = &self.agent_apply_gate
        {
            gate.entered.notify_one();
            gate.proceed.notified().await;
        }
        let mut objects = self.objects.lock();
        let key = Self::key(namespace, kind, name);
        if kind == "Schedule"
            && self
                .schedule_apply_race
                .swap(false, std::sync::atomic::Ordering::SeqCst)
        {
            if let Some(live) = objects.get_mut(&key) {
                live["metadata"]["resourceVersion"] = json!("concurrent-version");
                live["spec"]["cron"] = json!("30 * * * *");
            }
            return Err(daimyo_types::problem::Problem::new(
                daimyo_types::problem::ProblemKind::Conflict,
            )
            .with_detail("resourceVersion changed"));
        }
        assert_eq!(
            objects.get(&key),
            previous,
            "writes must carry the live precondition"
        );
        let version = previous
            .and_then(|p| p["metadata"]["resourceVersion"].as_str())
            .map(|v| v.parse::<u64>().unwrap())
            .unwrap_or(0)
            + 1;
        document["metadata"]["resourceVersion"] = json!(version.to_string());
        document["metadata"]["uid"] = previous
            .map(|p| p["metadata"]["uid"].clone())
            .unwrap_or_else(|| {
                if kind == "Schedule" {
                    json!(format!("uid-{kind}-{name}-{}", ulid::Ulid::generate()))
                } else {
                    json!(format!("uid-{kind}-{name}"))
                }
            });
        self.applied
            .lock()
            .push((document.clone(), previous.cloned()));
        objects.insert(key, document.clone());
        Ok(document)
    }

    async fn delete(
        &self,
        namespace: &str,
        kind: &str,
        name: &str,
        previous: &Value,
    ) -> Result<(), daimyo_types::problem::Problem> {
        let mut objects = self.objects.lock();
        let key = Self::key(namespace, kind, name);
        assert_eq!(
            objects.get(&key),
            Some(previous),
            "delete must carry live UID and version"
        );
        self.deleted.lock().push(previous.clone());
        objects.remove(&key);
        Ok(())
    }

    fn schemas(&self, _namespace: &str) -> Arc<dyn daimyo_config::SchemaResolver> {
        Arc::new(daimyo_config::InMemorySchemas::new())
    }
}

fn managed_agent_spec() -> Value {
    let mut spec = agent_spec();
    spec.image = Some(format!("registry.example/echo@sha256:{}", "a".repeat(64)));
    spec.config = None;
    serde_json::to_value(spec).unwrap()
}

fn managed_agent_path(name: &str) -> String {
    format!("/v1/orgs/{ORG}/projects/{PROJECT}/agents/{name}")
}

fn assert_managed_labels(object: &Value, kind: &str, name: &str) {
    assert_eq!(object["kind"], kind);
    assert_eq!(object["metadata"]["namespace"], format!("org-{ORG}"));
    assert_eq!(object["metadata"]["name"], name);
    let labels = &object["metadata"]["labels"];
    assert_eq!(labels["daimyo.shdr.ch/managed-by"], "api");
    assert_eq!(labels["daimyo.shdr.ch/instance"], "api-test");
    assert_eq!(labels["daimyo.shdr.ch/org"], ORG);
    assert_eq!(
        labels["daimyo.shdr.ch/project"],
        if kind == "Project" { name } else { PROJECT }
    );
    if kind == "Agent" {
        assert_eq!(labels["daimyo.shdr.ch/agent"], name);
    }
}

fn assert_pending_agent_view(body: &Value, name: &str) {
    assert_eq!(body["name"], name);
    assert_eq!(body["project"], PROJECT);
    for field in ["revisions", "endpoints", "operations"] {
        assert!(
            body[field]
                .as_array()
                .expect("AgentView collection")
                .is_empty()
        );
    }
}

#[tokio::test]
async fn org_admin_manages_projects_and_agents_without_publishing_revisions() {
    let managed = Arc::new(ManagedFixture::default());
    let fixture = Fixture::with_managed(managed.clone()).await;
    let token = fixture.issuer.token("alice", &["admin"]);
    let response = fixture
        .call(request(
            "POST",
            &format!("/v1/orgs/{ORG}/projects"),
            Some(&token),
            Some(json!({"name": PROJECT, "description": "API project"})),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert_eq!(
        json_body(response).await,
        json!({"name": PROJECT, "description": "API project"})
    );
    assert_managed_labels(
        &managed.object("Project", PROJECT).unwrap(),
        "Project",
        PROJECT,
    );

    let path = managed_agent_path("managed-echo");
    let spec = managed_agent_spec();
    let response = fixture
        .call(request("PUT", &path, Some(&token), Some(spec.clone())))
        .await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let created_view = json_body(response).await;
    assert_pending_agent_view(&created_view, "managed-echo");
    assert_managed_labels(
        &managed.object("Agent", "managed-echo").unwrap(),
        "Agent",
        "managed-echo",
    );
    assert!(
        managed.applied.lock()[1].1.is_none(),
        "creation must not adopt a live CR"
    );

    // Repeating PUT keeps the same spec/view and never creates a controller revision.
    let response = fixture
        .call(request("PUT", &path, Some(&token), Some(spec.clone())))
        .await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert_eq!(json_body(response).await, created_view);
    assert_eq!(
        managed.object("Agent", "managed-echo").unwrap()["spec"],
        spec
    );
    assert!(managed.applied.lock().last().unwrap().1.is_some());

    // PUT replaces; PATCH merges, removes null members and replaces arrays.
    let mut replaced = spec;
    replaced["description"] = json!("Replaced");
    replaced["calls"] = json!(["echo.say"]);
    let response = fixture
        .call(request("PUT", &path, Some(&token), Some(replaced.clone())))
        .await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert_eq!(json_body(response).await["description"], "Replaced");
    assert_eq!(
        managed.object("Agent", "managed-echo").unwrap()["spec"],
        replaced
    );
    let response = fixture
        .call(request(
            "PATCH",
            &path,
            Some(&token),
            Some(json!({"description": null, "calls": []})),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let patched_view = json_body(response).await;
    assert_pending_agent_view(&patched_view, "managed-echo");
    assert!(patched_view.get("description").is_none_or(Value::is_null));
    let patched = managed.object("Agent", "managed-echo").unwrap();
    assert!(patched["spec"].get("description").is_none());
    assert_eq!(patched["spec"]["calls"], json!([]));
    assert_eq!(patched["spec"]["image"], replaced["image"]);

    let response = fixture
        .call(request("DELETE", &path, Some(&token), None))
        .await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert_pending_agent_view(&json_body(response).await, "managed-echo");
    assert!(managed.object("Agent", "managed-echo").is_none());
    assert_eq!(
        managed.deleted.lock()[0]["metadata"]["uid"],
        "uid-Agent-managed-echo"
    );
    let response = fixture
        .call(request(
            "DELETE",
            &format!("/v1/orgs/{ORG}/projects/{PROJECT}"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    assert_eq!(json_body(response).await, json!({"deleted": true}));
    assert!(managed.object("Project", PROJECT).is_none());
}

#[tokio::test]
async fn managed_write_routes_deny_nonadmin_without_mutating_live_crs() {
    let managed = Arc::new(ManagedFixture::default());
    managed.seed("Project", PROJECT, json!({}), true);
    managed.seed("Agent", "managed-echo", managed_agent_spec(), true);
    let fixture = Fixture::with_managed(managed.clone()).await;
    let token = fixture.token("alice");
    for (method, path, body) in [
        (
            "POST",
            format!("/v1/orgs/{ORG}/projects"),
            Some(json!({"name": "new-project"})),
        ),
        ("DELETE", format!("/v1/orgs/{ORG}/projects/{PROJECT}"), None),
        (
            "PUT",
            managed_agent_path("new-agent"),
            Some(managed_agent_spec()),
        ),
        (
            "PUT",
            managed_agent_path("managed-echo"),
            Some(managed_agent_spec()),
        ),
        (
            "PATCH",
            managed_agent_path("managed-echo"),
            Some(json!({"description": "Denied"})),
        ),
        ("DELETE", managed_agent_path("managed-echo"), None),
    ] {
        let response = fixture
            .call(request(method, &path, Some(&token), body))
            .await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{method} {path}");
    }
    assert!(managed.applied.lock().is_empty());
    assert!(managed.deleted.lock().is_empty());
}

#[tokio::test]
async fn managed_writes_never_adopt_or_delete_gitops_resources() {
    let managed = Arc::new(ManagedFixture::default());
    managed.seed("Project", PROJECT, json!({}), false);
    managed.seed("Agent", "gitops-echo", managed_agent_spec(), false);
    let original = managed.object("Agent", "gitops-echo").unwrap();
    let fixture = Fixture::with_managed(managed.clone()).await;
    let token = fixture.issuer.token("alice", &["admin"]);
    for (method, path, body) in [
        (
            "POST",
            format!("/v1/orgs/{ORG}/projects"),
            Some(json!({"name": PROJECT})),
        ),
        ("DELETE", format!("/v1/orgs/{ORG}/projects/{PROJECT}"), None),
        (
            "PUT",
            managed_agent_path("gitops-echo"),
            Some(managed_agent_spec()),
        ),
        (
            "PATCH",
            managed_agent_path("gitops-echo"),
            Some(json!({"description": "Denied"})),
        ),
        ("DELETE", managed_agent_path("gitops-echo"), None),
    ] {
        let response = fixture
            .call(request(method, &path, Some(&token), body))
            .await;
        assert_eq!(response.status(), StatusCode::CONFLICT, "{method} {path}");
    }
    assert_eq!(managed.object("Agent", "gitops-echo").unwrap(), original);
    assert!(managed.applied.lock().is_empty());
    assert!(managed.deleted.lock().is_empty());
}

#[tokio::test]
async fn managed_agent_writes_reject_unknown_fields_and_ungranted_models() {
    let managed = Arc::new(ManagedFixture::default());
    managed.seed("Project", PROJECT, json!({}), true);
    managed.seed("Agent", "managed-echo", managed_agent_spec(), true);
    let fixture = Fixture::with_managed(managed.clone()).await;
    let token = fixture.issuer.token("alice", &["admin"]);
    let mut unknown = managed_agent_spec();
    unknown["unknownField"] = json!(true);
    let mut unknown_nested = managed_agent_spec();
    unknown_nested["resources"]["unknownField"] = json!(true);
    let mut ungranted = managed_agent_spec();
    ungranted["grants"] =
        json!([{"name": "models", "model": {"models": ["not-granted/model"], "budgetUsd": 1.0}}]);
    for spec in [unknown, unknown_nested, ungranted] {
        let response = fixture
            .call(request(
                "PUT",
                &managed_agent_path("new-agent"),
                Some(&token),
                Some(spec),
            ))
            .await;
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    }
    let response = fixture
        .call(request(
            "PATCH",
            &managed_agent_path("managed-echo"),
            Some(&token),
            Some(json!({"unknownField": true})),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert!(managed.applied.lock().is_empty());
    assert!(managed.object("Agent", "new-agent").is_none());
}

#[tokio::test]
async fn managed_agent_writes_reject_malformed_and_outside_git_patterns() {
    let managed = Arc::new(ManagedFixture::default());
    managed.seed("Project", PROJECT, json!({}), true);
    let fixture = Fixture::with_managed(managed.clone()).await;
    let mut conn = fixture.store.engine_conn().await.unwrap();
    let mut org = daimyo_store::orgs::get(&mut conn, ORG)
        .await
        .unwrap()
        .unwrap();
    org.spec["git"] = json!({"allowedRepos": ["so/*"]});
    daimyo_store::orgs::upsert(&mut conn, ORG, &org.spec, org.generation + 1)
        .await
        .unwrap();
    drop(conn);
    let token = fixture.issuer.token("alice", &["admin"]);
    for repo in ["so/*/project", "so2/project", "*"] {
        let mut spec = managed_agent_spec();
        spec["grants"] = json!([{"name": "source", "git": {"repo": repo, "access": "read"}}]);
        let response = fixture
            .call(request(
                "PUT",
                &managed_agent_path("new-agent"),
                Some(&token),
                Some(spec),
            ))
            .await;
        assert_eq!(
            response.status(),
            StatusCode::UNPROCESSABLE_ENTITY,
            "{repo}"
        );
        let problem = json_body(response).await;
        assert!(
            problem["errors"]
                .as_array()
                .unwrap()
                .iter()
                .any(|condition| condition["reason"] == "GitGrantInvalid"),
            "{problem}"
        );
    }
    assert!(managed.applied.lock().is_empty());
}

#[tokio::test]
async fn managed_agent_writes_reject_unallowlisted_kubernetes_service_accounts() {
    let managed = Arc::new(ManagedFixture::default());
    managed.seed("Project", PROJECT, json!({}), true);
    let fixture = Fixture::with_managed(managed.clone()).await;
    let token = fixture.issuer.token("alice", &["admin"]);
    for (allowed, name) in [
        (Value::Null, "dev"),
        (json!({"serviceAccounts": ["other"]}), "dev"),
        (json!({"serviceAccounts": ["Bad_Name"]}), "Bad_Name"),
    ] {
        let mut conn = fixture.store.engine_conn().await.unwrap();
        let mut org = daimyo_store::orgs::get(&mut conn, ORG)
            .await
            .unwrap()
            .unwrap();
        org.spec["kubernetes"] = allowed;
        daimyo_store::orgs::upsert(&mut conn, ORG, &org.spec, org.generation + 1)
            .await
            .unwrap();
        drop(conn);
        let mut spec = managed_agent_spec();
        spec["grants"] = json!([{"name": "cluster", "kubernetes": {"serviceAccount": name}}]);
        let response = fixture
            .call(request(
                "PUT",
                &managed_agent_path("new-agent"),
                Some(&token),
                Some(spec),
            ))
            .await;
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
        let problem = json_body(response).await;
        assert!(
            problem["errors"]
                .as_array()
                .unwrap()
                .iter()
                .any(|condition| condition["reason"] == "KubernetesGrantInvalid"),
            "{problem}"
        );
    }
    assert!(managed.applied.lock().is_empty());
}

#[tokio::test]
async fn managed_agent_writes_reject_more_than_one_kubernetes_grant() {
    let managed = Arc::new(ManagedFixture::default());
    managed.seed("Project", PROJECT, json!({}), true);
    let fixture = Fixture::with_managed(managed.clone()).await;
    let mut conn = fixture.store.engine_conn().await.unwrap();
    let mut org = daimyo_store::orgs::get(&mut conn, ORG)
        .await
        .unwrap()
        .unwrap();
    org.spec["kubernetes"] = json!({"serviceAccounts": ["dev", "reader"]});
    daimyo_store::orgs::upsert(&mut conn, ORG, &org.spec, org.generation + 1)
        .await
        .unwrap();
    drop(conn);
    let token = fixture.issuer.token("alice", &["admin"]);
    let mut spec = managed_agent_spec();
    spec["grants"] = json!([
        {"name": "dev", "kubernetes": {"serviceAccount": "dev"}},
        {"name": "reader", "kubernetes": {"serviceAccount": "reader"}}
    ]);
    let response = fixture
        .call(request(
            "PUT",
            &managed_agent_path("new-agent"),
            Some(&token),
            Some(spec),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let problem = json_body(response).await;
    assert!(
        problem["errors"]
            .as_array()
            .unwrap()
            .iter()
            .any(|condition| condition["reason"] == "KubernetesGrantInvalid"),
        "{problem}"
    );
    assert!(managed.applied.lock().is_empty());
}

#[tokio::test]
async fn managed_agent_writes_reject_reserved_mcp_grant_names() {
    let managed = Arc::new(ManagedFixture::default());
    managed.seed("Project", PROJECT, json!({}), true);
    let fixture = Fixture::with_managed(managed.clone()).await;
    let token = fixture.issuer.token("alice", &["admin"]);
    let mut spec = managed_agent_spec();
    // The sidecar's built-in memory MCP server takes this name on the mcp
    // port, so a grant of the same name would forward nothing.
    spec["grants"] = json!([{
        "name": "daimyo",
        "mcp": {"url": "http://control.daimyo-system.svc.cluster.local/mcp"}
    }]);
    let response = fixture
        .call(request(
            "PUT",
            &managed_agent_path("new-agent"),
            Some(&token),
            Some(spec),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let problem = json_body(response).await;
    assert!(
        problem["errors"]
            .as_array()
            .unwrap()
            .iter()
            .any(|condition| condition["reason"] == "GrantNameReserved"),
        "{problem}"
    );
    assert!(managed.applied.lock().is_empty());
}

#[tokio::test]
async fn managed_agent_writes_reject_requests_above_the_limits_or_malformed() {
    let managed = Arc::new(ManagedFixture::default());
    managed.seed("Project", PROJECT, json!({}), true);
    let fixture = Fixture::with_managed(managed.clone()).await;
    let token = fixture.issuer.token("alice", &["admin"]);
    let mut above = managed_agent_spec();
    above["resources"]["requests"] = json!({"cpu": "2", "memory": "1Gi"});
    let mut malformed = managed_agent_spec();
    malformed["resources"]["requests"] = json!({"memory": "2GB"});
    for (spec, expected) in [
        (above, "resources.requests.cpu 2 exceeds resources.cpu 1"),
        (
            malformed,
            "resources.requests.memory \"2GB\" is not a Kubernetes resource quantity",
        ),
    ] {
        let response = fixture
            .call(request(
                "PUT",
                &managed_agent_path("new-agent"),
                Some(&token),
                Some(spec),
            ))
            .await;
        assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
        assert_eq!(json_body(response).await["detail"], expected);
    }
    assert!(managed.applied.lock().is_empty());
    assert!(managed.object("Agent", "new-agent").is_none());
}

#[tokio::test]
async fn managed_project_delete_requires_no_live_agents() {
    let managed = Arc::new(ManagedFixture::default());
    managed.seed("Project", PROJECT, json!({}), true);
    managed.seed("Agent", "dependent", managed_agent_spec(), false);
    let fixture = Fixture::with_managed(managed.clone()).await;
    let token = fixture.issuer.token("alice", &["admin"]);
    let response = fixture
        .call(request(
            "DELETE",
            &format!("/v1/orgs/{ORG}/projects/{PROJECT}"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    assert!(managed.object("Project", PROJECT).is_some());
    assert!(managed.deleted.lock().is_empty());
}

#[tokio::test]
async fn managed_agent_put_replaces_omitted_fields_and_injects_route_project() {
    let managed = Arc::new(ManagedFixture::default());
    managed.seed("Project", PROJECT, json!({}), true);
    managed.seed("Agent", "managed-echo", managed_agent_spec(), true);
    let fixture = Fixture::with_managed(managed.clone()).await;
    let token = fixture.issuer.token("alice", &["admin"]);
    let mut replacement = managed_agent_spec();
    replacement.as_object_mut().unwrap().remove("description");
    replacement.as_object_mut().unwrap().remove("project");
    let response = fixture
        .call(request(
            "PUT",
            &managed_agent_path("managed-echo"),
            Some(&token),
            Some(replacement),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let view = json_body(response).await;
    assert_pending_agent_view(&view, "managed-echo");
    assert!(view.get("description").is_none_or(Value::is_null));
    let object = managed.object("Agent", "managed-echo").unwrap();
    assert_eq!(object["spec"]["project"], PROJECT);
    assert!(
        object["spec"].get("description").is_none(),
        "PUT is replacement, not merge"
    );
}

#[tokio::test]
async fn managed_project_post_replays_only_the_same_idempotent_request() {
    let managed = Arc::new(ManagedFixture::default());
    let fixture = Fixture::with_managed(managed.clone()).await;
    let token = fixture.issuer.token("alice", &["admin"]);
    let path = format!("/v1/orgs/{ORG}/projects");
    let body = json!({"name": "api-project", "description": "Replay"});
    for _ in 0..2 {
        let mut req = request("POST", &path, Some(&token), Some(body.clone()));
        req.headers_mut()
            .insert("Idempotency-Key", "project-create".parse().unwrap());
        let response = fixture.call(req).await;
        assert_eq!(response.status(), StatusCode::ACCEPTED);
        assert_eq!(json_body(response).await, body);
    }
    assert_eq!(managed.applied.lock().len(), 1);
    for body in [
        json!({"name": "api-project", "description": "Changed"}),
        json!({"name": "another-project", "description": "Replay"}),
    ] {
        let mut req = request("POST", &path, Some(&token), Some(body));
        req.headers_mut()
            .insert("Idempotency-Key", "project-create".parse().unwrap());
        let response = fixture.call(req).await;
        assert_problem(
            response,
            StatusCode::UNPROCESSABLE_ENTITY,
            "idempotency-key-reused",
        )
        .await;
    }
    assert_eq!(managed.applied.lock().len(), 1);
}

#[tokio::test]
async fn concurrent_agent_create_and_project_delete_cannot_orphan_a_live_agent() {
    let gate = Arc::new(AgentApplyGate::default());
    let managed = Arc::new(ManagedFixture {
        agent_apply_gate: Some(gate.clone()),
        ..ManagedFixture::default()
    });
    managed.seed("Project", PROJECT, json!({}), true);
    let fixture = Fixture::with_managed(managed.clone()).await;
    let token = fixture.issuer.token("alice", &["admin"]);
    let create_router = fixture.app.clone();
    let create_request = request(
        "PUT",
        &managed_agent_path("racing-agent"),
        Some(&token),
        Some(managed_agent_spec()),
    );
    let create = tokio::spawn(async move { create_router.oneshot(create_request).await.unwrap() });
    tokio::time::timeout(std::time::Duration::from_secs(5), gate.entered.notified())
        .await
        .expect("creation reaches the live write while holding its project lock");

    // A second router request has its own DB transaction, as another API replica does.
    let delete_router = fixture.app.clone();
    let delete_request = request(
        "DELETE",
        &format!("/v1/orgs/{ORG}/projects/{PROJECT}"),
        Some(&token),
        None,
    );
    let (started_tx, started_rx) = tokio::sync::oneshot::channel();
    let mut delete = tokio::spawn(async move {
        started_tx.send(()).unwrap();
        delete_router.oneshot(delete_request).await.unwrap()
    });
    started_rx.await.unwrap();
    let early_delete =
        tokio::time::timeout(std::time::Duration::from_millis(100), &mut delete).await;
    gate.proceed.notify_one();
    let created = create.await.unwrap();
    let deleted = match early_delete {
        Ok(response) => response.unwrap(),
        Err(_) => delete.await.unwrap(),
    };
    assert_eq!(created.status(), StatusCode::ACCEPTED);
    assert_eq!(deleted.status(), StatusCode::CONFLICT);
    assert!(managed.object("Agent", "racing-agent").is_some());
    assert!(managed.object("Project", PROJECT).is_some());
    assert!(managed.deleted.lock().is_empty());
}

#[tokio::test]
async fn agent_create_after_project_delete_cannot_recreate_an_orphan() {
    let managed = Arc::new(ManagedFixture::default());
    managed.seed("Project", PROJECT, json!({}), true);
    let fixture = Fixture::with_managed(managed.clone()).await;
    let token = fixture.issuer.token("alice", &["admin"]);
    let response = fixture
        .call(request(
            "DELETE",
            &format!("/v1/orgs/{ORG}/projects/{PROJECT}"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    let response = fixture
        .call(request(
            "PUT",
            &managed_agent_path("racing-agent"),
            Some(&token),
            Some(managed_agent_spec()),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert!(managed.object("Project", PROJECT).is_none());
    assert!(managed.object("Agent", "racing-agent").is_none());
    assert!(managed.applied.lock().is_empty());
}

fn standalone_schedule_spec() -> Value {
    json!({"target": {"agent": AGENT, "operation": OPERATION}, "cron": "0 * * * *"})
}

fn standalone_schedule_path(name: &str) -> String {
    format!("/v1/orgs/{ORG}/projects/{PROJECT}/schedules/{name}")
}

fn seed_schedule_targets(managed: &ManagedFixture) {
    managed.seed("Project", PROJECT, json!({}), true);
    managed.seed("Agent", AGENT, managed_agent_spec(), false);
}

#[tokio::test]
async fn standalone_schedule_put_patch_delete_uses_live_definitions() {
    let managed = Arc::new(ManagedFixture::default());
    seed_schedule_targets(&managed);
    let fixture = Fixture::with_managed(managed.clone()).await;
    let token = fixture.issuer.token("alice", &["admin"]);
    let path = standalone_schedule_path("hourly");
    let mut spec = standalone_schedule_spec();
    spec["input"] = json!({"text": "hello", "nested": {"keep": 1, "replace": 2}});
    spec["timezone"] = json!("America/Toronto");
    spec["jitter"] = json!("10s");
    let created = fixture
        .call(request("PUT", &path, Some(&token), Some(spec)))
        .await;
    assert_eq!(created.status(), StatusCode::ACCEPTED);
    let doc = json_body(created).await;
    assert_eq!(doc["source"], "resource");
    assert_eq!(doc["project"], PROJECT);
    assert_eq!(doc["target"]["agent"], AGENT);
    assert_eq!(doc["paused"], false);
    assert_managed_labels(
        &managed.object("Schedule", "hourly").unwrap(),
        "Schedule",
        "hourly",
    );
    // No controller reconciliation has happened: PATCH must read Kubernetes.
    let patched = fixture
        .call(request(
            "PATCH",
            &path,
            Some(&token),
            Some(json!({
                "input": {"nested": {"replace": 3, "new": true}}, "timezone": null
            })),
        ))
        .await;
    assert_eq!(patched.status(), StatusCode::ACCEPTED);
    assert_eq!(json_body(patched).await["timezone"], "UTC");
    let live = managed.object("Schedule", "hourly").unwrap();
    assert_eq!(
        live["spec"]["input"],
        json!({"text": "hello", "nested": {"keep": 1, "replace": 3, "new": true}})
    );
    let cleared = fixture
        .call(request(
            "PATCH",
            &path,
            Some(&token),
            Some(json!({"input": null})),
        ))
        .await;
    assert_eq!(cleared.status(), StatusCode::ACCEPTED);
    assert!(managed.object("Schedule", "hourly").unwrap()["spec"]["input"].is_null());
    let invalid = fixture
        .call(request(
            "PATCH",
            &path,
            Some(&token),
            Some(json!({"target": null})),
        ))
        .await;
    assert_problem(invalid, StatusCode::UNPROCESSABLE_ENTITY, "invalid-input").await;
    let replaced = fixture
        .call(request(
            "PUT",
            &path,
            Some(&token),
            Some(standalone_schedule_spec()),
        ))
        .await;
    assert_eq!(replaced.status(), StatusCode::ACCEPTED);
    let live = managed.object("Schedule", "hourly").unwrap();
    assert!(live["spec"].get("jitter").is_none());
    assert!(live["spec"].get("timezone").is_none());
    let deleted = fixture
        .call(request("DELETE", &path, Some(&token), None))
        .await;
    assert_eq!(deleted.status(), StatusCode::NO_CONTENT);
    assert!(managed.object("Schedule", "hourly").is_none());
    assert_eq!(
        managed.deleted.lock().last().unwrap()["metadata"]["uid"],
        live["metadata"]["uid"]
    );
    for method in ["PATCH", "DELETE"] {
        let result = fixture
            .call(request(
                method,
                &path,
                Some(&token),
                if method == "PATCH" {
                    Some(json!({}))
                } else {
                    None
                },
            ))
            .await;
        assert_eq!(result.status(), StatusCode::NOT_FOUND);
    }
    let mut tx = fixture
        .store
        .org_tx(&OrgName::new(ORG).unwrap())
        .await
        .unwrap();
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM tasks WHERE org_id = $1")
        .bind(ORG)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(count, 1, "authoring checks must never create a task");
}

#[tokio::test]
async fn standalone_schedule_rejects_invalid_specs_without_persistence() {
    let managed = Arc::new(ManagedFixture::default());
    seed_schedule_targets(&managed);
    let fixture = Fixture::with_managed(managed.clone()).await;
    let token = fixture.issuer.token("alice", &["admin"]);
    for patch in [
        json!({"input": []}),
        json!({"input": "not CEL"}),
        json!({"input": 1}),
        json!({"cron": "bad"}),
        json!({"timezone": "Mars/Olympus"}),
        json!({"jitter": "3601s"}),
        json!({"unknown": true}),
        json!({"project": "other"}),
        json!({"target": {"agent": AGENT, "operation": OPERATION, "endpoint": "Bad_Endpoint"}}),
        json!({"target": {"agent": "", "operation": OPERATION}}),
    ] {
        let mut spec = standalone_schedule_spec();
        spec.as_object_mut()
            .unwrap()
            .extend(patch.as_object().unwrap().clone());
        let response = fixture
            .call(request(
                "PUT",
                &standalone_schedule_path("hourly"),
                Some(&token),
                Some(spec),
            ))
            .await;
        assert_problem(response, StatusCode::UNPROCESSABLE_ENTITY, "invalid-input").await;
        assert!(managed.object("Schedule", "hourly").is_none());
    }
    assert!(managed.applied.lock().is_empty());
}

#[tokio::test]
async fn standalone_schedule_forbids_adoption_project_moves_and_collisions() {
    let managed = Arc::new(ManagedFixture::default());
    seed_schedule_targets(&managed);
    let fixture = Fixture::with_managed(managed.clone()).await;
    let token = fixture.issuer.token("alice", &["admin"]);
    let path = standalone_schedule_path("hourly");
    let mut spec = standalone_schedule_spec();
    spec["project"] = json!(PROJECT);
    for ownership in ["gitops", "other-instance", "other-project"] {
        managed.seed("Schedule", "hourly", spec.clone(), ownership != "gitops");
        let key = ManagedFixture::key(&format!("org-{ORG}"), "Schedule", "hourly");
        if ownership == "other-instance" {
            managed.objects.lock().get_mut(&key).unwrap()["metadata"]["labels"]["daimyo.shdr.ch/instance"] =
                json!("another");
        } else if ownership == "other-project" {
            managed.objects.lock().get_mut(&key).unwrap()["spec"]["project"] = json!("another");
        }
        for method in ["PUT", "PATCH", "DELETE"] {
            let response = fixture
                .call(request(
                    method,
                    &path,
                    Some(&token),
                    if method == "DELETE" {
                        None
                    } else {
                        Some(standalone_schedule_spec())
                    },
                ))
                .await;
            assert_eq!(
                response.status(),
                StatusCode::CONFLICT,
                "{ownership} {method}"
            );
        }
        managed.objects.lock().remove(&key);
    }
    seed_schedules(&fixture, &["hourly"]).await;
    let response = fixture
        .call(request(
            "PUT",
            &path,
            Some(&token),
            Some(standalone_schedule_spec()),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let mut live_agent = managed_agent_spec();
    live_agent["schedules"] =
        json!([{"name": "live-only", "cron": "0 * * * *", "operation": OPERATION}]);
    managed.seed("Agent", AGENT, live_agent, false);
    let response = fixture
        .call(request(
            "PUT",
            &standalone_schedule_path("live-only"),
            Some(&token),
            Some(standalone_schedule_spec()),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    assert!(managed.applied.lock().is_empty());
}

struct ScheduleAuthorAuthz;

#[async_trait::async_trait]
impl daimyo_engine::AuthzSource for ScheduleAuthorAuthz {
    async fn authorizer(
        &self,
        _org: &OrgName,
    ) -> Result<Arc<daimyo_authz::Authorizer>, daimyo_types::problem::Problem> {
        let policies = [
            ("schedule-writer".to_owned(), r#"permit (principal is User, action, resource is Schedule) when { principal.groups.contains("writers") && resource.name == "hourly" && resource.owner == "echo" };"#.to_owned()),
            ("no-invoke".to_owned(), r#"forbid (principal is User, action == Action::"agent::invoke", resource) when { principal.groups.contains("writers") };"#.to_owned()),
        ];
        Ok(Arc::new(daimyo_authz::Authorizer::new(&policies).unwrap()))
    }
}

#[tokio::test]
async fn standalone_schedule_authorization_distinguishes_cadence_and_normalized_retarget() {
    let managed = Arc::new(ManagedFixture::default());
    seed_schedule_targets(&managed);
    let fixture = Fixture::build_with_managed(
        Arc::new(ScheduleAuthorAuthz),
        default_signer(),
        Some(managed.clone()),
    )
    .await;
    let writer = fixture.issuer.token("writer", &["writers"]);
    let admin = fixture.issuer.token("alice", &["admin"]);
    let path = standalone_schedule_path("hourly");
    let denied = fixture
        .call(request(
            "PUT",
            &path,
            Some(&writer),
            Some(standalone_schedule_spec()),
        ))
        .await;
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    assert!(managed.object("Schedule", "hourly").is_none());
    let created = fixture
        .call(request(
            "PUT",
            &path,
            Some(&admin),
            Some(standalone_schedule_spec()),
        ))
        .await;
    assert_eq!(created.status(), StatusCode::ACCEPTED);
    for patch in [
        json!({"cron": "15 * * * *"}),
        json!({"target": {"endpoint": "stable"}}),
        json!({"target": {"endpoint": null}}),
    ] {
        let updated = fixture
            .call(request("PATCH", &path, Some(&writer), Some(patch)))
            .await;
        assert_eq!(updated.status(), StatusCode::ACCEPTED);
    }
    let mut tx = fixture
        .store
        .org_tx(&OrgName::new(ORG).unwrap())
        .await
        .unwrap();
    daimyo_store::endpoints::upsert(&mut tx, ORG, AGENT, "preview", "r-1", None, None)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let denied = fixture
        .call(request(
            "PATCH",
            &path,
            Some(&writer),
            Some(json!({"target": {"endpoint": "preview"}})),
        ))
        .await;
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    // Old-owner permission must not authorize the new Schedule entity.
    let denied = fixture
        .call(request(
            "PATCH",
            &path,
            Some(&writer),
            Some(json!({"target": {"agent": "elsewhere"}})),
        ))
        .await;
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    assert_eq!(
        managed.object("Schedule", "hourly").unwrap()["spec"]["target"]["agent"],
        AGENT
    );
}

#[tokio::test]
async fn standalone_schedule_conflicting_apply_preserves_the_other_writer() {
    let managed = Arc::new(ManagedFixture::default());
    seed_schedule_targets(&managed);
    let fixture = Fixture::with_managed(managed.clone()).await;
    let token = fixture.issuer.token("alice", &["admin"]);
    let path = standalone_schedule_path("hourly");
    let response = fixture
        .call(request(
            "PUT",
            &path,
            Some(&token),
            Some(standalone_schedule_spec()),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::ACCEPTED);
    managed
        .schedule_apply_race
        .store(true, std::sync::atomic::Ordering::SeqCst);
    let response = fixture
        .call(request(
            "PATCH",
            &path,
            Some(&token),
            Some(json!({"cron": "15 * * * *"})),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    assert_eq!(
        managed.object("Schedule", "hourly").unwrap()["spec"]["cron"],
        "30 * * * *"
    );
    assert_eq!(managed.applied.lock().len(), 1);
}

async fn mirror_standalone_schedule(fixture: &Fixture, managed: &ManagedFixture, name: &str) {
    let schedule: daimyo_types::crd::Schedule =
        serde_json::from_value(managed.object("Schedule", name).unwrap()).unwrap();
    let conditions = daimyo_config::reconcile_schedule(
        &fixture.store,
        &OrgName::new(ORG).unwrap(),
        &schedule,
        chrono::Utc::now(),
    )
    .await
    .unwrap();
    assert_eq!(conditions[0].status, "True");
}

#[tokio::test]
async fn standalone_schedule_accepted_documents_preserve_matching_uid_runtime() {
    let managed = Arc::new(ManagedFixture::default());
    seed_schedule_targets(&managed);
    let fixture = Fixture::with_managed(managed.clone()).await;
    let token = fixture.issuer.token("alice", &["admin"]);
    let path = standalone_schedule_path("hourly");
    let created = fixture
        .call(request(
            "PUT",
            &path,
            Some(&token),
            Some(standalone_schedule_spec()),
        ))
        .await;
    assert_eq!(created.status(), StatusCode::ACCEPTED);
    mirror_standalone_schedule(&fixture, &managed, "hourly").await;
    let paused = fixture
        .call(request(
            "POST",
            &format!("/v1/orgs/{ORG}/schedules/hourly:pause"),
            Some(&token),
            Some(json!({"kind": "agent", "owner": AGENT})),
        ))
        .await;
    assert_eq!(paused.status(), StatusCode::OK);
    let updated = fixture
        .call(request(
            "PATCH",
            &path,
            Some(&token),
            Some(json!({"cron": "15 * * * *", "input": {"text": "new"}})),
        ))
        .await;
    assert_eq!(updated.status(), StatusCode::ACCEPTED);
    let doc = json_body(updated).await;
    assert_eq!(doc["paused"], true);
    assert_eq!(doc["cron"], "15 * * * *");
    let list = fixture
        .call(request(
            "GET",
            &format!("/v1/orgs/{ORG}/schedules"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(list.status(), StatusCode::OK);
    let list = json_body(list).await;
    assert_eq!(list["items"][0]["source"], "resource");
    assert_eq!(list["items"][0]["target"]["operation"], OPERATION);
    assert_eq!(list["items"][0]["project"], PROJECT);
    // A new CR UID must not inherit an old row's paused/history state.
    let org = OrgName::new(ORG).unwrap();
    let mut tx = fixture.store.org_tx(&org).await.unwrap();
    sqlx::query(
        "UPDATE schedules SET resource_uid = 'stale-uid' WHERE org_id = $1 AND name = 'hourly'",
    )
    .bind(ORG)
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();
    let collision = fixture
        .call(request(
            "PATCH",
            &path,
            Some(&token),
            Some(json!({"cron": "20 * * * *"})),
        ))
        .await;
    assert_eq!(
        collision.status(),
        StatusCode::CONFLICT,
        "stale UID rows must not be silently adopted"
    );
}

/// Schedule starts use real engine admission, not a pre-seeded task view.
struct ScheduleLauncher(Arc<EngineDeps>);

#[async_trait::async_trait]
impl daimyo_workflow::TaskLauncher for ScheduleLauncher {
    async fn start_task(
        &self,
        principal: &daimyo_types::principal::Principal,
        req: daimyo_workflow::CreateTaskRequest,
    ) -> Result<daimyo_workflow::TaskRef, daimyo_types::problem::Problem> {
        let view = daimyo_engine::Admission::new(self.0.clone())
            .create_task(
                principal,
                &daimyo_engine::CreateTask {
                    memory: Vec::new(),
                    org: req.org,
                    project: req.project,
                    agent: req.agent,
                    operation: req.operation,
                    input: req.input,
                    endpoint: req.endpoint,
                    idempotency_key: req.idempotency_key,
                    trigger: req.trigger,
                    deadline: None,
                    request_id: None,
                    files: Vec::new(),
                    outcome: None,
                    background: false,
                    parent_tool_call_id: None,
                    model: req.model,
                    reasoning_effort: req.reasoning_effort,
                    ..Default::default()
                },
            )
            .await?;
        Ok(daimyo_workflow::TaskRef { id: view.id })
    }

    async fn task_state(
        &self,
        task: &TaskId,
    ) -> Result<daimyo_workflow::TaskSnapshot, daimyo_types::problem::Problem> {
        let unavailable = || daimyo_types::problem::Problem::new(ProblemKind::Unavailable);
        let mut tx = self.0.store.engine_tx().await.map_err(|_| unavailable())?;
        let row = daimyo_store::tasks::get(&mut tx, task)
            .await
            .map_err(|_| unavailable())?
            .ok_or_else(|| daimyo_types::problem::Problem::new(ProblemKind::NotFound))?;
        Ok(daimyo_workflow::TaskSnapshot {
            state: row.state,
            value: row.result,
            failure_message: row.failure_message,
            failure_reason: row.failure_reason,
        })
    }

    async fn cancel_task(
        &self,
        principal: &daimyo_types::principal::Principal,
        task: &TaskId,
    ) -> Result<(), daimyo_types::problem::Problem> {
        daimyo_engine::Admission::new(self.0.clone())
            .cancel(principal, task, None)
            .await?;
        Ok(())
    }
}

async fn assert_schedule_task_trigger(fixture: &Fixture, token: &str, task: &str, name: &str) {
    let expected =
        json!({"kind": "schedule", "by": format!("schedule:{ORG}/agent/{AGENT}/{name}")});
    let read = fixture
        .call(request(
            "GET",
            &format!("/v1/tasks/{task}"),
            Some(token),
            None,
        ))
        .await;
    assert_eq!(read.status(), StatusCode::OK);
    assert_eq!(json_body(read).await["trigger"], expected);
    let list = fixture
        .call(request(
            "GET",
            &format!("/v1/tasks?org={ORG}"),
            Some(token),
            None,
        ))
        .await;
    assert_eq!(list.status(), StatusCode::OK);
    let list = json_body(list).await;
    let item = list["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|item| item["id"] == task)
        .expect("scheduled task is listed");
    assert_eq!(item["trigger"], expected);
}

#[tokio::test]
async fn standalone_schedule_automatic_fire_exposes_trigger_in_task_get_and_list() {
    let managed = Arc::new(ManagedFixture::default());
    seed_schedule_targets(&managed);
    let fixture = Fixture::with_managed(managed.clone()).await;
    let token = fixture.issuer.token("alice", &["admin"]);
    let mut spec = standalone_schedule_spec();
    spec["input"] = json!({"text": "automatic fire"});
    let created = fixture
        .call(request(
            "PUT",
            &standalone_schedule_path("hourly"),
            Some(&token),
            Some(spec),
        ))
        .await;
    assert_eq!(created.status(), StatusCode::ACCEPTED);
    mirror_standalone_schedule(&fixture, &managed, "hourly").await;
    let now = chrono::DateTime::parse_from_rfc3339("2026-01-01T01:00:00Z")
        .unwrap()
        .with_timezone(&chrono::Utc);
    let mut tx = fixture.store.engine_tx().await.unwrap();
    sqlx::query("UPDATE schedules SET next_fire_at = $2 WHERE org_id = $1 AND name = 'hourly'")
        .bind(ORG)
        .bind(now)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let deps = daimyo_workflow::ScheduleDeps {
        store: fixture.store.share(),
        tasks: Arc::new(ScheduleLauncher(fixture.engine.clone())),
        workflows: daimyo_workflow::WorkflowAdmission::new(
            workflow_deps(&fixture.store),
            Arc::new(BaselineAuthz),
        ),
        metrics: None,
    };
    assert_eq!(daimyo_workflow::fire_due(&deps, now).await.unwrap(), 1);
    let mut tx = fixture.store.engine_tx().await.unwrap();
    let task: String = sqlx::query_scalar(
        "SELECT last_run_id FROM schedules WHERE org_id = $1 AND name = 'hourly'",
    )
    .bind(ORG)
    .fetch_one(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();
    assert_schedule_task_trigger(&fixture, &token, &task, "hourly").await;
}

#[tokio::test]
async fn standalone_schedule_run_now_merges_static_input_and_rejects_unready_target() {
    let managed = Arc::new(ManagedFixture::default());
    seed_schedule_targets(&managed);
    let fixture = Fixture::with_managed(managed.clone()).await;
    let token = fixture.issuer.token("alice", &["admin"]);
    let mut spec = standalone_schedule_spec();
    spec["input"] = json!({"text": "static data", "scheduledAt": "spoof"});
    let created = fixture
        .call(request(
            "PUT",
            &standalone_schedule_path("hourly"),
            Some(&token),
            Some(spec),
        ))
        .await;
    assert_eq!(created.status(), StatusCode::ACCEPTED);
    mirror_standalone_schedule(&fixture, &managed, "hourly").await;
    let action_path = format!("/v1/orgs/{ORG}/schedules/hourly:run-now");
    let target = json!({"kind": "agent", "owner": AGENT});
    let before = chrono::Utc::now();
    let run = fixture
        .call(request(
            "POST",
            &action_path,
            Some(&token),
            Some(target.clone()),
        ))
        .await;
    assert_eq!(run.status(), StatusCode::OK);
    let run = json_body(run).await;
    let task_id = run["runId"].as_str().expect("manual fire returns its task");
    let after = chrono::Utc::now();
    let org = OrgName::new(ORG).unwrap();
    let mut tx = fixture.store.org_tx(&org).await.unwrap();
    let (input, principal, trigger): (Value, String, Value) = sqlx::query_as("SELECT input, principal, trigger FROM tasks WHERE org_id = $1 AND principal LIKE 'schedule:%'")
        .bind(ORG).fetch_one(&mut *tx).await.unwrap();
    assert_eq!(input["text"], "static data");
    let at = chrono::DateTime::parse_from_rfc3339(input["scheduledAt"].as_str().unwrap())
        .unwrap()
        .with_timezone(&chrono::Utc);
    assert!(at >= before && at <= after);
    let expected = format!("schedule:{ORG}/agent/{AGENT}/hourly");
    assert_eq!(principal, expected);
    assert_eq!(trigger, json!({"kind": "schedule", "by": expected}));
    sqlx::query("UPDATE schedules SET target_ready = false WHERE org_id = $1 AND name = 'hourly'")
        .bind(ORG)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    assert_schedule_task_trigger(&fixture, &token, task_id, "hourly").await;
    let denied = fixture
        .call(request(
            "POST",
            &action_path,
            Some(&token),
            Some(target.clone()),
        ))
        .await;
    assert_eq!(denied.status(), StatusCode::CONFLICT);
    assert_eq!(json_body(denied).await["reason"], "target-not-ready");
    let mut tx = fixture.store.org_tx(&org).await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM tasks WHERE org_id = $1")
        .bind(ORG)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(count, 2);
    sqlx::query("UPDATE schedules SET target_ready = true, operation = 'vanished' WHERE org_id = $1 AND name = 'hourly'").bind(ORG).execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    let denied = fixture
        .call(request("POST", &action_path, Some(&token), Some(target)))
        .await;
    assert!(!denied.status().is_success());
    let mut tx = fixture.store.org_tx(&org).await.unwrap();
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM tasks WHERE org_id = $1")
        .bind(ORG)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(count, 2);
}

#[tokio::test]
async fn standalone_schedule_checks_selected_target_and_endpoint() {
    let managed = Arc::new(ManagedFixture::default());
    seed_schedule_targets(&managed);
    let fixture = Fixture::with_managed(managed.clone()).await;
    let token = fixture.issuer.token("alice", &["admin"]);
    let path = standalone_schedule_path("hourly");
    for target in [
        json!({"agent": AGENT, "operation": "missing"}),
        json!({"agent": AGENT, "operation": OPERATION, "endpoint": "missing"}),
    ] {
        let mut spec = standalone_schedule_spec();
        spec["target"] = target;
        let response = fixture
            .call(request("PUT", &path, Some(&token), Some(spec)))
            .await;
        assert_problem(response, StatusCode::UNPROCESSABLE_ENTITY, "invalid-input").await;
    }
    let mut tx = fixture
        .store
        .org_tx(&OrgName::new(ORG).unwrap())
        .await
        .unwrap();
    let mut compiled = compiled_revision();
    compiled["operations"] = json!([{"name": "other"}]);
    daimyo_store::revisions::insert(&mut tx, ORG, AGENT, "r-2", "hash-other", &compiled)
        .await
        .unwrap();
    daimyo_store::revisions::set_ready(&mut tx, ORG, AGENT, "r-2", true, &json!([]))
        .await
        .unwrap();
    daimyo_store::endpoints::upsert(&mut tx, ORG, AGENT, "preview", "r-2", None, None)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let mut spec = standalone_schedule_spec();
    spec["target"]["endpoint"] = json!("preview");
    let response = fixture
        .call(request("PUT", &path, Some(&token), Some(spec)))
        .await;
    assert_eq!(
        response.status(),
        StatusCode::UNPROCESSABLE_ENTITY,
        "operation must exist on the selected endpoint, not merely the agent spec"
    );
    let mut live_agent = managed_agent_spec();
    live_agent["project"] = json!("elsewhere");
    managed.seed("Agent", AGENT, live_agent, false);
    let response = fixture
        .call(request(
            "PUT",
            &path,
            Some(&token),
            Some(standalone_schedule_spec()),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert!(managed.object("Schedule", "hourly").is_none());
}

#[tokio::test]
async fn standalone_schedule_name_scopes_filter_list_pause_and_run_now() {
    let fixture =
        Fixture::build_with_managed(Arc::new(ScheduleAuthorAuthz), default_signer(), None).await;
    seed_schedules(&fixture, &["hourly", "secret"]).await;
    let writer = fixture.issuer.token("writer", &["writers"]);
    let listed = fixture
        .call(request(
            "GET",
            &format!("/v1/orgs/{ORG}/schedules"),
            Some(&writer),
            None,
        ))
        .await;
    assert_eq!(listed.status(), StatusCode::OK);
    let items = json_body(listed).await["items"].as_array().unwrap().clone();
    assert_eq!(items.len(), 1);
    assert_eq!(items[0]["name"], "hourly");
    assert_eq!(items[0]["source"], "spec");
    assert_eq!(items[0]["target"]["agent"], AGENT);
    let target = json!({"kind": "agent", "owner": AGENT});
    let paused = fixture
        .call(request(
            "POST",
            &format!("/v1/orgs/{ORG}/schedules/hourly:pause"),
            Some(&writer),
            Some(target.clone()),
        ))
        .await;
    assert_eq!(paused.status(), StatusCode::OK);
    for action in ["pause", "resume", "run-now"] {
        let denied = fixture
            .call(request(
                "POST",
                &format!("/v1/orgs/{ORG}/schedules/secret:{action}"),
                Some(&writer),
                Some(target.clone()),
            ))
            .await;
        assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    }
    let org = OrgName::new(ORG).unwrap();
    let mut tx = fixture.store.org_tx(&org).await.unwrap();
    let secret = daimyo_store::schedules::get(&mut tx, ORG, "agent", AGENT, "secret")
        .await
        .unwrap()
        .unwrap();
    assert!(!secret.paused);
    let count: i64 = sqlx::query_scalar("SELECT count(*) FROM tasks WHERE org_id = $1")
        .bind(ORG)
        .fetch_one(&mut *tx)
        .await
        .unwrap();
    assert_eq!(count, 1);
}

#[tokio::test]
async fn standalone_schedule_rejects_inverse_nested_collision_before_agent_mirror() {
    let managed = Arc::new(ManagedFixture::default());
    seed_schedule_targets(&managed);
    let fixture = Fixture::with_managed(managed.clone()).await;
    let token = fixture.issuer.token("alice", &["admin"]);
    let created = fixture
        .call(request(
            "PUT",
            &standalone_schedule_path("hourly"),
            Some(&token),
            Some(standalone_schedule_spec()),
        ))
        .await;
    assert_eq!(created.status(), StatusCode::ACCEPTED);
    // A pending standalone CR is enough to reject an API nested definition.
    managed.seed("Agent", AGENT, managed_agent_spec(), true);
    let mut spec = managed_agent_spec();
    spec["schedules"] = json!([{"name": "hourly", "cron": "0 * * * *", "operation": OPERATION}]);
    let rejected = fixture
        .call(request(
            "PUT",
            &managed_agent_path(AGENT),
            Some(&token),
            Some(spec),
        ))
        .await;
    assert_eq!(rejected.status(), StatusCode::CONFLICT);
    assert!(
        managed.object("Agent", AGENT).unwrap()["spec"]["schedules"]
            .as_array()
            .unwrap()
            .is_empty()
    );
}

#[tokio::test]
async fn standalone_schedule_retarget_returns_new_definition_with_existing_pause_state() {
    let managed = Arc::new(ManagedFixture::default());
    seed_schedule_targets(&managed);
    let fixture = Fixture::with_managed(managed.clone()).await;
    let token = fixture.issuer.token("alice", &["admin"]);
    seed_gated_agent(&fixture, "next-agent", true).await;
    managed.seed("Agent", "next-agent", managed_agent_spec(), false);
    let org = OrgName::new(ORG).unwrap();
    let mut tx = fixture.store.org_tx(&org).await.unwrap();
    daimyo_store::endpoints::upsert(&mut tx, ORG, "next-agent", "stable", "r-1", None, None)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let path = standalone_schedule_path("hourly");
    let created = fixture
        .call(request(
            "PUT",
            &path,
            Some(&token),
            Some(standalone_schedule_spec()),
        ))
        .await;
    assert_eq!(created.status(), StatusCode::ACCEPTED);
    mirror_standalone_schedule(&fixture, &managed, "hourly").await;
    let paused = fixture
        .call(request(
            "POST",
            &format!("/v1/orgs/{ORG}/schedules/hourly:pause"),
            Some(&token),
            Some(json!({"kind": "agent", "owner": AGENT})),
        ))
        .await;
    assert_eq!(paused.status(), StatusCode::OK);
    let retargeted = fixture
        .call(request(
            "PATCH",
            &path,
            Some(&token),
            Some(json!({"target": {"agent": "next-agent"}})),
        ))
        .await;
    assert_eq!(retargeted.status(), StatusCode::ACCEPTED);
    let doc = json_body(retargeted).await;
    assert_eq!(doc["owner"], "next-agent");
    assert_eq!(doc["target"]["agent"], "next-agent");
    assert_eq!(doc["paused"], true);
    // Accepted means CR persisted, not that API wrote a new firing row.
    let mut tx = fixture.store.org_tx(&org).await.unwrap();
    assert!(
        daimyo_store::schedules::get(&mut tx, ORG, "agent", AGENT, "hourly")
            .await
            .unwrap()
            .unwrap()
            .paused
    );
    assert!(
        daimyo_store::schedules::get(&mut tx, ORG, "agent", "next-agent", "hourly")
            .await
            .unwrap()
            .is_none()
    );
    tx.commit().await.unwrap();
    mirror_standalone_schedule(&fixture, &managed, "hourly").await;
    let mut tx = fixture.store.org_tx(&org).await.unwrap();
    assert!(
        daimyo_store::schedules::get(&mut tx, ORG, "agent", AGENT, "hourly")
            .await
            .unwrap()
            .is_none()
    );
    assert!(
        daimyo_store::schedules::get(&mut tx, ORG, "agent", "next-agent", "hourly")
            .await
            .unwrap()
            .unwrap()
            .paused
    );
}

#[tokio::test]
async fn standalone_schedule_recovery_document_recomputes_next_fire_and_keeps_runtime_history() {
    let managed = Arc::new(ManagedFixture::default());
    seed_schedule_targets(&managed);
    let fixture = Fixture::with_managed(managed.clone()).await;
    let token = fixture.issuer.token("alice", &["admin"]);
    let path = standalone_schedule_path("hourly");
    let created = fixture
        .call(request(
            "PUT",
            &path,
            Some(&token),
            Some(standalone_schedule_spec()),
        ))
        .await;
    assert_eq!(created.status(), StatusCode::ACCEPTED);
    mirror_standalone_schedule(&fixture, &managed, "hourly").await;
    let org = OrgName::new(ORG).unwrap();
    let mut tx = fixture.store.org_tx(&org).await.unwrap();
    sqlx::query("UPDATE schedules SET target_ready = false, paused = true, next_fire_at = now() - interval '1 day', last_slot = '20261024T000000Z', last_run_id = 'previous-run' WHERE org_id = $1 AND name = 'hourly'")
        .bind(ORG).execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    let before = chrono::Utc::now();
    let updated = fixture
        .call(request(
            "PATCH",
            &path,
            Some(&token),
            Some(json!({"input": {"text": "recovered"}})),
        ))
        .await;
    assert_eq!(updated.status(), StatusCode::ACCEPTED);
    let doc = json_body(updated).await;
    let next = chrono::DateTime::parse_from_rfc3339(doc["nextFireAt"].as_str().unwrap())
        .unwrap()
        .with_timezone(&chrono::Utc);
    assert!(next > before);
    assert_eq!(doc["paused"], true);
    assert_eq!(doc["lastSlot"], "20261024T000000Z");
    assert_eq!(doc["lastRunId"], "previous-run");
    // A response does not publish the recovered definition into firing state.
    let mut tx = fixture.store.org_tx(&org).await.unwrap();
    let row = daimyo_store::schedules::get(&mut tx, ORG, "agent", AGENT, "hourly")
        .await
        .unwrap()
        .unwrap();
    assert!(!row.target_ready);
    assert!(row.next_fire_at < before);
}

#[tokio::test]
async fn standalone_schedule_validates_all_selectable_endpoint_revisions() {
    let managed = Arc::new(ManagedFixture::default());
    seed_schedule_targets(&managed);
    let fixture = Fixture::with_managed(managed.clone()).await;
    let token = fixture.issuer.token("alice", &["admin"]);
    let org = OrgName::new(ORG).unwrap();
    let mut tx = fixture.store.org_tx(&org).await.unwrap();
    let mut compiled = compiled_revision();
    compiled["operations"] = json!([{"name": "other"}]);
    daimyo_store::revisions::insert(&mut tx, ORG, AGENT, "r-2", "missing-operation", &compiled)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    for (index, weight, canary_ready, stable, canary, expected) in [
        (0, 50, true, "r-1", "r-2", StatusCode::UNPROCESSABLE_ENTITY),
        (1, 0, true, "r-1", "r-2", StatusCode::ACCEPTED),
        (2, 100, true, "r-1", "r-2", StatusCode::UNPROCESSABLE_ENTITY),
        (3, 50, false, "r-1", "r-2", StatusCode::ACCEPTED),
        (4, 100, false, "r-2", "r-1", StatusCode::ACCEPTED),
        (5, 50, false, "r-2", "r-1", StatusCode::UNPROCESSABLE_ENTITY),
    ] {
        let mut tx = fixture.store.org_tx(&org).await.unwrap();
        daimyo_store::revisions::set_ready(&mut tx, ORG, AGENT, "r-2", canary_ready, &json!([]))
            .await
            .unwrap();
        daimyo_store::endpoints::upsert(
            &mut tx,
            ORG,
            AGENT,
            "stable",
            stable,
            Some(canary),
            Some(weight),
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
        let response = fixture
            .call(request(
                "PUT",
                &standalone_schedule_path(&format!("canary-{index}")),
                Some(&token),
                Some(standalone_schedule_spec()),
            ))
            .await;
        assert_eq!(response.status(), expected, "case {index}");
    }
}

#[tokio::test]
async fn standalone_schedule_recreates_deleted_cr_without_waiting_for_controller_cleanup() {
    let managed = Arc::new(ManagedFixture::default());
    seed_schedule_targets(&managed);
    let fixture = Fixture::with_managed(managed.clone()).await;
    let token = fixture.issuer.token("alice", &["admin"]);
    let path = standalone_schedule_path("hourly");
    let created = fixture
        .call(request(
            "PUT",
            &path,
            Some(&token),
            Some(standalone_schedule_spec()),
        ))
        .await;
    assert_eq!(created.status(), StatusCode::ACCEPTED);
    mirror_standalone_schedule(&fixture, &managed, "hourly").await;
    let old_uid = managed.object("Schedule", "hourly").unwrap()["metadata"]["uid"].clone();
    let org = OrgName::new(ORG).unwrap();
    let mut tx = fixture.store.org_tx(&org).await.unwrap();
    sqlx::query("UPDATE schedules SET paused = true, last_slot = '20261024T000000Z', last_run_id = 'old-run' WHERE org_id = $1 AND name = 'hourly'")
        .bind(ORG).execute(&mut *tx).await.unwrap();
    tx.commit().await.unwrap();
    let deleted = fixture
        .call(request("DELETE", &path, Some(&token), None))
        .await;
    assert_eq!(deleted.status(), StatusCode::NO_CONTENT);
    // Kubernetes has deleted the definition, but its former runtime row remains.
    let recreated = fixture
        .call(request(
            "PUT",
            &path,
            Some(&token),
            Some(standalone_schedule_spec()),
        ))
        .await;
    assert_eq!(recreated.status(), StatusCode::ACCEPTED);
    let doc = json_body(recreated).await;
    assert_eq!(doc["paused"], false);
    assert!(doc["lastSlot"].is_null());
    assert!(doc["lastRunId"].is_null());
    assert_ne!(
        managed.object("Schedule", "hourly").unwrap()["metadata"]["uid"],
        old_uid
    );
    let mut tx = fixture.store.org_tx(&org).await.unwrap();
    let row = daimyo_store::schedules::get(&mut tx, ORG, "agent", AGENT, "hourly")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row.resource_uid.as_deref(), old_uid.as_str());
    assert!(row.paused, "API must not mutate stale runtime rows");
}

#[tokio::test]
async fn standalone_schedule_missing_patch_names_the_requested_resource() {
    let managed = Arc::new(ManagedFixture::default());
    seed_schedule_targets(&managed);
    let fixture = Fixture::with_managed(managed).await;
    let token = fixture.issuer.token("alice", &["admin"]);
    let response = fixture
        .call(request(
            "PATCH",
            &standalone_schedule_path("missing-hourly"),
            Some(&token),
            Some(json!({"cron": "0 * * * *"})),
        ))
        .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    assert!(
        json_body(response).await["detail"]
            .as_str()
            .unwrap()
            .contains("missing-hourly")
    );
}

#[tokio::test]
async fn standalone_schedule_checks_invocation_before_waiting_for_the_project_lock() {
    let managed = Arc::new(ManagedFixture::default());
    seed_schedule_targets(&managed);
    let fixture = Fixture::build_with_managed(
        Arc::new(ScheduleAuthorAuthz),
        default_signer(),
        Some(managed.clone()),
    )
    .await;
    let token = fixture.issuer.token("writer", &["writers"]);
    let org = OrgName::new(ORG).unwrap();
    let mut lock = fixture.store.org_tx(&org).await.unwrap();
    sqlx::query("SELECT pg_advisory_xact_lock(hashtext($1), hashtext($2))")
        .bind(format!("daimyo-api-managed:{ORG}"))
        .bind(PROJECT)
        .execute(&mut *lock)
        .await
        .unwrap();
    // A slow request alone says nothing about lock ordering. Keep our
    // transaction open until the denial and check for a real lock waiter.
    let response = fixture.call(request(
        "PUT",
        &standalone_schedule_path("hourly"),
        Some(&token),
        Some(standalone_schedule_spec()),
    ));
    let denied = tokio::time::timeout(std::time::Duration::from_secs(30), async {
        tokio::pin!(response);
        loop {
            tokio::select! {
                answer = &mut response => break answer,
                _ = tokio::time::sleep(std::time::Duration::from_millis(25)) => {}
            }
            let blocked = sqlx::query_scalar::<_, bool>(
                "SELECT EXISTS (SELECT 1 FROM pg_locks
                 WHERE locktype = 'advisory' AND NOT granted
                   AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))",
            )
            .fetch_one(&mut *lock)
            .await
            .unwrap();
            assert!(!blocked, "authorization waited for the project lock");
        }
    })
    .await
    .expect("schedule request did not finish");
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
    assert!(managed.object("Schedule", "hourly").is_none());
}

#[test]
fn standalone_schedule_openapi_overlap_is_optional() {
    let schema = serde_json::to_value(
        <daimyo_api::routes::managed::ScheduleSpecDoc as utoipa::PartialSchema>::schema(),
    )
    .unwrap();
    let required = schema["required"].as_array().unwrap();
    assert!(required.contains(&json!("target")));
    assert!(required.contains(&json!("cron")));
    assert!(!required.contains(&json!("overlap")));
}

/// Writes `org`, trusting the fixture issuer; `required` is the issuer's
/// `requiredClaims`, when it has any.
async fn put_org_requiring(fixture: &Fixture, org: &str, required: Option<Value>) {
    let name = OrgName::new(org).unwrap();
    let mut issuer = json!({
        "issuer": fixture.issuer_url().as_str(),
        "audiences": ["daimyo"],
        "principal": { "claim": "preferred_username", "prefix": "user:" },
        "groups": { "claim": "groups" },
    });
    if let Some(required) = required {
        issuer["requiredClaims"] = required;
    }
    let mut tx = fixture.store.org_tx(&name).await.expect("org tx");
    daimyo_store::orgs::upsert(
        &mut tx,
        org,
        &json!({
            "issuers": [issuer],
            "namespaces": { "config": format!("org-{org}"), "tasks": format!("{org}-tasks") },
            "quotas": { "concurrentTasks": 10 },
            "storage": { "bucket": "daimyo-dev" },
            "secrets": { "openbaoPath": format!("kv/daimyo/{org}") },
        }),
        2,
    )
    .await
    .expect("the org is written");
    tx.commit().await.expect("commit");
}

/// Three orgs trust one issuer, scoped by the `groups` claim: `seven30` to
/// `devs`, `other` to the glob `dev*`, `third` to `ops`.
async fn scoped_orgs(fixture: &Fixture) {
    put_org_requiring(fixture, ORG, Some(json!({ "groups": "devs" }))).await;
    put_org_requiring(fixture, OTHER, Some(json!({ "groups": "dev*" }))).await;
    put_org_requiring(fixture, "third", Some(json!({ "groups": "ops" }))).await;
}

const ME_ORGS: &str = "/v1/me/orgs";

#[tokio::test]
async fn me_orgs_lists_exactly_the_orgs_that_admit_the_token() {
    let fixture = Fixture::new().await;
    scoped_orgs(&fixture).await;
    let token = fixture.issuer.token("alice", &["offline_access", "devs"]);
    let response = fixture
        .call(request("GET", ME_ORGS, Some(&token), None))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        json_body(response).await,
        json!({ "orgs": [
            { "name": "other", "principal": "user:alice" },
            { "name": "seven30", "principal": "user:alice" },
        ]})
    );
}

#[tokio::test]
async fn me_orgs_is_empty_when_no_org_admits_the_token() {
    let fixture = Fixture::new().await;
    scoped_orgs(&fixture).await;
    let token = fixture.issuer.token("alice", &["nobody"]);
    let response = fixture
        .call(request("GET", ME_ORGS, Some(&token), None))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(json_body(response).await, json!({ "orgs": [] }));
}

#[tokio::test]
async fn me_orgs_refuses_a_token_that_is_missing_malformed_expired_or_badly_signed() {
    let fixture = Fixture::new().await;
    let good = fixture.issuer.token("alice", &[]);
    let expired =
        fixture
            .issuer
            .token_expiring("alice", &[], chrono::Utc::now().timestamp() - 3600);
    let mut forged = good.clone();
    forged.truncate(forged.len() - 4);
    forged.push_str("AAAA");
    for token in [None, Some("not-a-jwt"), Some(&*expired), Some(&*forged)] {
        assert_problem(
            fixture.call(request("GET", ME_ORGS, token, None)).await,
            StatusCode::UNAUTHORIZED,
            "unauthenticated",
        )
        .await;
    }
    // The untampered token is admitted by both seeded orgs.
    let response = fixture
        .call(request("GET", ME_ORGS, Some(&good), None))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        json_body(response).await["orgs"].as_array().map(Vec::len),
        Some(2)
    );
}

#[tokio::test]
async fn me_orgs_lists_only_the_org_of_a_workload_token() {
    let fixture = Fixture::new().await;
    let token = fixture.task_token(OTHER, &TaskId::generate()).await;
    let response = fixture
        .call(request("GET", ME_ORGS, Some(&token), None))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = json_body(response).await;
    let orgs = body["orgs"].as_array().expect("orgs");
    assert_eq!(orgs.len(), 1, "{body}");
    assert_eq!(orgs[0]["name"], OTHER);
}

fn managed_workflow_path(name: &str) -> String {
    format!("/v1/orgs/{ORG}/projects/{PROJECT}/workflows/{name}")
}

fn managed_bundle_path(name: &str) -> String {
    format!("/v1/orgs/{ORG}/bundles/{name}")
}

fn inline_script_workflow_spec(code: &str) -> Value {
    json!({
        "project": PROJECT,
        "input": {
            "schema": {
                "type": "object"
            }
        },
        "script": {
            "language": "typescript",
            "source": {
                "code": code
            }
        }
    })
}

#[tokio::test]
async fn org_admin_manages_inline_script_workflows_without_configmap() {
    let managed = Arc::new(ManagedFixture::default());
    managed.seed("Project", PROJECT, json!({}), true);
    let fixture = Fixture::with_managed(managed.clone()).await;
    let token = fixture.issuer.token("alice", &["admin"]);
    let path = managed_workflow_path("foundry-opportunity");
    let v1 = inline_script_workflow_spec("export default async (ctx) => ({ ok: true });");

    let created = fixture
        .call(request("PUT", &path, Some(&token), Some(v1.clone())))
        .await;
    assert_eq!(created.status(), StatusCode::ACCEPTED);
    let body = json_body(created).await;
    assert_eq!(body["name"], "foundry-opportunity");
    assert_eq!(body["project"], PROJECT);
    assert_eq!(body["mode"], "script");
    assert_eq!(body["labels"]["daimyo.shdr.ch/managed-by"], "api");
    assert_eq!(
        body["labels"]["daimyo.shdr.ch/workflow"],
        "foundry-opportunity"
    );
    let live = managed.object("Workflow", "foundry-opportunity").unwrap();
    assert_eq!(live["spec"], v1);
    assert!(managed.applied.lock()[0].1.is_none());

    // Updating replaces spec while preserving API ownership and passing live precondition.
    let v2 = inline_script_workflow_spec("export default async (ctx) => ({ ok: 2 });");
    let updated = fixture
        .call(request("PUT", &path, Some(&token), Some(v2.clone())))
        .await;
    assert_eq!(updated.status(), StatusCode::ACCEPTED);
    assert_eq!(
        managed.object("Workflow", "foundry-opportunity").unwrap()["spec"],
        v2
    );
    assert!(managed.applied.lock()[1].1.is_some());

    // Deleting removes the live CR.
    let deleted = fixture
        .call(request("DELETE", &path, Some(&token), None))
        .await;
    assert_eq!(deleted.status(), StatusCode::ACCEPTED);
    assert_eq!(
        json_body(deleted).await,
        json!({"deleted": true, "name": "foundry-opportunity", "project": PROJECT})
    );
    assert!(managed.object("Workflow", "foundry-opportunity").is_none());
    assert_eq!(
        managed.deleted.lock()[0]["metadata"]["uid"],
        "uid-Workflow-foundry-opportunity"
    );
}

#[tokio::test]
async fn managed_workflow_writes_enforce_project_validation_ownership_and_authz() {
    let managed = Arc::new(ManagedFixture::default());
    managed.seed("Project", PROJECT, json!({}), true);
    managed.seed(
        "Workflow",
        "gitops-wf",
        inline_script_workflow_spec("export default async () => ({});"),
        false,
    );
    let fixture = Fixture::with_managed_store_authz(managed.clone()).await;
    let admin = fixture.issuer.token("alice", &["admin"]);
    let nonadmin = fixture.token("bob");

    // Non-admin denied by default on both PUT and DELETE.
    let denied_put = fixture
        .call(request(
            "PUT",
            &managed_workflow_path("new-wf"),
            Some(&nonadmin),
            Some(inline_script_workflow_spec(
                "export default async () => ({});",
            )),
        ))
        .await;
    assert_eq!(denied_put.status(), StatusCode::FORBIDDEN);
    let denied_del = fixture
        .call(request(
            "DELETE",
            &managed_workflow_path("gitops-wf"),
            Some(&nonadmin),
            None,
        ))
        .await;
    assert_eq!(denied_del.status(), StatusCode::FORBIDDEN);

    // GitOps-owned Workflow CR cannot be adopted or deleted via API.
    let adopt = fixture
        .call(request(
            "PUT",
            &managed_workflow_path("gitops-wf"),
            Some(&admin),
            Some(inline_script_workflow_spec(
                "export default async () => ({ v: 2 });",
            )),
        ))
        .await;
    assert_eq!(adopt.status(), StatusCode::CONFLICT);
    let del_gitops = fixture
        .call(request(
            "DELETE",
            &managed_workflow_path("gitops-wf"),
            Some(&admin),
            None,
        ))
        .await;
    assert_eq!(del_gitops.status(), StatusCode::CONFLICT);

    // spec.project mismatch -> 422.
    let mut wrong_project = inline_script_workflow_spec("export default async () => ({});");
    wrong_project["project"] = json!("other-project");
    let bad_project = fixture
        .call(request(
            "PUT",
            &managed_workflow_path("bad-proj"),
            Some(&admin),
            Some(wrong_project),
        ))
        .await;
    assert_eq!(bad_project.status(), StatusCode::UNPROCESSABLE_ENTITY);

    // Invalid workflow spec (neither steps nor script) -> 422 with validation errors.
    let empty_wf = fixture
        .call(request(
            "PUT",
            &managed_workflow_path("empty-wf"),
            Some(&admin),
            Some(json!({"project": PROJECT, "input": {"schema": {"type": "object"}}})),
        ))
        .await;
    assert_eq!(empty_wf.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let problem = json_body(empty_wf).await;
    assert!(!problem["errors"].as_array().unwrap().is_empty());

    // Unknown top-level field -> 422.
    let mut unknown = inline_script_workflow_spec("export default async () => ({});");
    unknown["unknownField"] = json!(true);
    let bad_field = fixture
        .call(request(
            "PUT",
            &managed_workflow_path("bad-field"),
            Some(&admin),
            Some(unknown),
        ))
        .await;
    assert_eq!(bad_field.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert!(managed.applied.lock().is_empty());
    assert!(managed.deleted.lock().is_empty());

    // Org Policy CR can grant a non-admin writer workflow::create/update/delete.
    write_cached_policy(
        &fixture,
        &OrgName::new(ORG).unwrap(),
        "ci-workflows",
        r#"permit(principal == User::"user:bob", action in [Action::"workflow::create", Action::"workflow::update", Action::"workflow::delete"], resource is Workflow);"#,
    )
    .await;
    let permitted = fixture
        .call(request(
            "PUT",
            &managed_workflow_path("policy-wf"),
            Some(&nonadmin),
            Some(inline_script_workflow_spec(
                "export default async () => ({ ok: true });",
            )),
        ))
        .await;
    assert_eq!(permitted.status(), StatusCode::ACCEPTED);
    assert!(managed.object("Workflow", "policy-wf").is_some());
}

#[tokio::test]
async fn org_admin_publishes_and_applies_append_only_config_bundles() {
    let managed = Arc::new(ManagedFixture::default());
    let fixture = Fixture::with_managed(managed.clone()).await;
    let admin = fixture.issuer.token("alice", &["admin"]);
    let path = managed_bundle_path("foundry-skills");

    // 1) Idempotent publish creates v1.
    let v1_contents = json!({
        "files": {
            "skills/namer/SKILL.md": "# Namer v1",
            "skills/review/SKILL.md": "# Review v1"
        }
    });
    let pub1 = fixture
        .call(request(
            "PUT",
            &path,
            Some(&admin),
            Some(json!({"contents": v1_contents})),
        ))
        .await;
    assert_eq!(pub1.status(), StatusCode::ACCEPTED);
    assert_eq!(
        json_body(pub1).await,
        json!({"name": "foundry-skills", "version": 1, "unchanged": false})
    );
    assert_eq!(managed.applied.lock().len(), 1);

    // 2) Re-publishing identical contents (even reordered keys) is a no-op with unchanged: true.
    let v1_reordered = json!({
        "files": {
            "skills/review/SKILL.md": "# Review v1",
            "skills/namer/SKILL.md": "# Namer v1"
        }
    });
    let pub_noop = fixture
        .call(request(
            "PUT",
            &path,
            Some(&admin),
            Some(json!({"contents": v1_reordered})),
        ))
        .await;
    assert_eq!(pub_noop.status(), StatusCode::ACCEPTED);
    assert_eq!(
        json_body(pub_noop).await,
        json!({"name": "foundry-skills", "version": 1, "unchanged": true})
    );
    assert_eq!(
        managed.applied.lock().len(),
        1,
        "idempotent publish must not issue a Kubernetes write"
    );

    // 3) Publishing changed contents appends v2 while keeping v1 intact.
    let v2_contents = json!({
        "files": {
            "skills/namer/SKILL.md": "# Namer v2",
            "skills/review/SKILL.md": "# Review v1"
        }
    });
    let pub2 = fixture
        .call(request(
            "PUT",
            &path,
            Some(&admin),
            Some(json!({"contents": v2_contents})),
        ))
        .await;
    assert_eq!(pub2.status(), StatusCode::ACCEPTED);
    assert_eq!(
        json_body(pub2).await,
        json!({"name": "foundry-skills", "version": 2, "unchanged": false})
    );
    assert_eq!(managed.applied.lock().len(), 2);
    let live = managed.object("ConfigBundle", "foundry-skills").unwrap();
    assert_eq!(live["spec"]["versions"].as_array().unwrap().len(), 2);

    // 4) Full spec PUT enforces append-only: mutating v1 or dropping v1 returns 409.
    let mutated_v1 = json!({
        "versions": [
            {"version": 1, "contents": {"files": {"skills/namer/SKILL.md": "# TAMPERED"}}},
            {"version": 2, "contents": v2_contents}
        ]
    });
    let res_mutated = fixture
        .call(request("PUT", &path, Some(&admin), Some(mutated_v1)))
        .await;
    assert_eq!(res_mutated.status(), StatusCode::CONFLICT);

    let dropped_v1 = json!({
        "versions": [
            {"version": 2, "contents": v2_contents}
        ]
    });
    let res_dropped = fixture
        .call(request("PUT", &path, Some(&admin), Some(dropped_v1)))
        .await;
    assert_eq!(res_dropped.status(), StatusCode::CONFLICT);

    // 5) Full spec PUT preserving v1..v2 with no new versions is a no-op (unchanged: true).
    let same_full = json!({
        "versions": [
            {"version": 1, "contents": v1_contents},
            {"version": 2, "contents": v2_contents}
        ]
    });
    let res_same = fixture
        .call(request("PUT", &path, Some(&admin), Some(same_full)))
        .await;
    assert_eq!(res_same.status(), StatusCode::ACCEPTED);
    assert_eq!(
        json_body(res_same).await,
        json!({"name": "foundry-skills", "version": 2, "unchanged": true})
    );
    assert_eq!(managed.applied.lock().len(), 2);

    // 6) Full spec PUT preserving v1..v2 and appending v3 succeeds.
    let v3_contents = json!({"files": {"skills/namer/SKILL.md": "# Namer v3"}});
    let append_v3 = json!({
        "versions": [
            {"version": 1, "contents": v1_contents},
            {"version": 2, "contents": v2_contents},
            {"version": 3, "contents": v3_contents}
        ]
    });
    let res_v3 = fixture
        .call(request("PUT", &path, Some(&admin), Some(append_v3)))
        .await;
    assert_eq!(res_v3.status(), StatusCode::ACCEPTED);
    assert_eq!(
        json_body(res_v3).await,
        json!({"name": "foundry-skills", "version": 3, "unchanged": false})
    );
    assert_eq!(managed.applied.lock().len(), 3);

    // 7) Deleting the API-managed bundle removes it.
    let deleted = fixture
        .call(request("DELETE", &path, Some(&admin), None))
        .await;
    assert_eq!(deleted.status(), StatusCode::ACCEPTED);
    assert_eq!(
        json_body(deleted).await,
        json!({"deleted": true, "name": "foundry-skills"})
    );
    assert!(managed.object("ConfigBundle", "foundry-skills").is_none());
}

#[tokio::test]
async fn managed_bundle_writes_enforce_ownership_and_authz() {
    let managed = Arc::new(ManagedFixture::default());
    managed.seed(
        "ConfigBundle",
        "gitops-bundle",
        json!({"versions": [{"version": 1, "contents": {"files": {"a": "1"}}}]}),
        false,
    );
    let fixture = Fixture::with_managed_store_authz(managed.clone()).await;
    let admin = fixture.issuer.token("alice", &["admin"]);
    let nonadmin = fixture.token("bob");

    // Non-admin denied by default.
    let denied_put = fixture
        .call(request(
            "PUT",
            &managed_bundle_path("new-bundle"),
            Some(&nonadmin),
            Some(json!({"contents": {"files": {"a": "1"}}})),
        ))
        .await;
    assert_eq!(denied_put.status(), StatusCode::FORBIDDEN);
    let denied_del = fixture
        .call(request(
            "DELETE",
            &managed_bundle_path("gitops-bundle"),
            Some(&nonadmin),
            None,
        ))
        .await;
    assert_eq!(denied_del.status(), StatusCode::FORBIDDEN);

    // Non-API-managed GitOps ConfigBundle cannot be adopted or deleted.
    let adopt = fixture
        .call(request(
            "PUT",
            &managed_bundle_path("gitops-bundle"),
            Some(&admin),
            Some(json!({"contents": {"files": {"a": "2"}}})),
        ))
        .await;
    assert_eq!(adopt.status(), StatusCode::CONFLICT);
    let del_gitops = fixture
        .call(request(
            "DELETE",
            &managed_bundle_path("gitops-bundle"),
            Some(&admin),
            None,
        ))
        .await;
    assert_eq!(del_gitops.status(), StatusCode::CONFLICT);
    assert!(managed.applied.lock().is_empty());
    assert!(managed.deleted.lock().is_empty());

    // Org Policy CR can grant non-admin bundle writes.
    write_cached_policy(
        &fixture,
        &OrgName::new(ORG).unwrap(),
        "ci-bundles",
        r#"permit(principal == User::"user:bob", action in [Action::"bundle::create", Action::"bundle::update", Action::"bundle::delete"], resource is Bundle);"#,
    )
    .await;
    let permitted = fixture
        .call(request(
            "PUT",
            &managed_bundle_path("ci-skills"),
            Some(&nonadmin),
            Some(json!({"contents": {"files": {"skills/test/SKILL.md": "# Test"}}})),
        ))
        .await;
    assert_eq!(permitted.status(), StatusCode::ACCEPTED);
    assert_eq!(
        json_body(permitted).await,
        json!({"name": "ci-skills", "version": 1, "unchanged": false})
    );
}

#[tokio::test]
async fn get_bundle_returns_versions_latest_skills_404_and_enforces_bundle_read_authz() {
    let managed = Arc::new(ManagedFixture::default());
    managed.seed(
        "ConfigBundle",
        "gitops-skills",
        json!({
            "versions": [
                {"version": 1, "contents": {"files": {"skills/legacy/SKILL.md": "# Legacy"}}},
                {"version": 2, "contents": {"files": {
                    "skills/skill-b/SKILL.md": "# B",
                    "skills/skill-a/SKILL.md": "# A",
                    "skills/skill-a/refs/extra.md": "extra",
                    "skills/not-a-skill/README.md": "no SKILL.md",
                }}},
            ]
        }),
        false,
    );
    let fixture = Fixture::with_managed_store_authz(managed.clone()).await;
    let admin = fixture.issuer.token("alice", &["admin"]);
    let bob = fixture.token("bob");

    // 1) Missing bundle returns 404.
    let missing = fixture
        .call(request(
            "GET",
            &managed_bundle_path("does-not-exist"),
            Some(&bob),
            None,
        ))
        .await;
    assert_eq!(missing.status(), StatusCode::NOT_FOUND);

    // 2) Non-admin org user can read a GitOps-managed bundle (baseline bundle::read).
    let read_gitops = fixture
        .call(request(
            "GET",
            &managed_bundle_path("gitops-skills"),
            Some(&bob),
            None,
        ))
        .await;
    assert_eq!(read_gitops.status(), StatusCode::OK);
    assert_eq!(
        json_body(read_gitops).await,
        json!({
            "name": "gitops-skills",
            "latestVersion": 2,
            "versions": [1, 2],
            "skills": ["skill-a", "skill-b"],
        })
    );

    // 3) API-published bundle reflects newly appended latestVersion immediately.
    let put_v1 = fixture
        .call(request(
            "PUT",
            &managed_bundle_path("live-skills"),
            Some(&admin),
            Some(json!({"contents": {"files": {"skills/one/SKILL.md": "# 1"}}})),
        ))
        .await;
    assert_eq!(put_v1.status(), StatusCode::ACCEPTED);
    let put_v2 = fixture
        .call(request(
            "PUT",
            &managed_bundle_path("live-skills"),
            Some(&admin),
            Some(json!({"contents": {"files": {
                "skills/two/SKILL.md": "# 2",
                "skills/one/SKILL.md": "# 1v2",
            }}})),
        ))
        .await;
    assert_eq!(put_v2.status(), StatusCode::ACCEPTED);
    let read_live = fixture
        .call(request(
            "GET",
            &managed_bundle_path("live-skills"),
            Some(&admin),
            None,
        ))
        .await;
    assert_eq!(read_live.status(), StatusCode::OK);
    assert_eq!(
        json_body(read_live).await,
        json!({
            "name": "live-skills",
            "latestVersion": 2,
            "versions": [1, 2],
            "skills": ["one", "two"],
        })
    );

    // 4) Invalid bundle name is rejected with 422.
    let bad_name = fixture
        .call(request(
            "GET",
            &managed_bundle_path("Bad_Name"),
            Some(&admin),
            None,
        ))
        .await;
    assert_eq!(bad_name.status(), StatusCode::UNPROCESSABLE_ENTITY);

    // 5) Org Policy forbidding bundle::read denies the request with 403.
    write_cached_policy(
        &fixture,
        &OrgName::new(ORG).unwrap(),
        "forbid-bob-bundle-read",
        r#"forbid(principal == User::"user:bob", action == Action::"bundle::read", resource is Bundle);"#,
    )
    .await;
    let denied = fixture
        .call(request(
            "GET",
            &managed_bundle_path("gitops-skills"),
            Some(&bob),
            None,
        ))
        .await;
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);
}

#[tokio::test]
async fn bundle_publish_offloads_inline_versions_to_s3_and_validates_agent_pins() {
    let managed = Arc::new(ManagedFixture::default());
    managed.seed("Project", PROJECT, json!({}), true);
    let v1_contents = json!({
        "files": {
            "skills/legacy/SKILL.md": "# Legacy v1"
        }
    });
    managed.seed(
        "ConfigBundle",
        "s3-skills",
        json!({
            "versions": [
                {"version": 1, "contents": v1_contents}
            ]
        }),
        true,
    );
    let fixture = Fixture::with_managed(managed.clone()).await;
    let admin = fixture.issuer.token("alice", &["admin"]);
    let path = managed_bundle_path("s3-skills");

    // 1) Publishing v2 offloads both legacy v1 and new v2 to S3 and drops inline contents.
    let v2_contents = json!({
        "files": {
            "skills/beta/SKILL.md": "# Beta",
            "skills/alpha/SKILL.md": "# Alpha"
        }
    });
    let pub2 = fixture
        .call(request(
            "PUT",
            &path,
            Some(&admin),
            Some(json!({"contents": v2_contents})),
        ))
        .await;
    assert_eq!(pub2.status(), StatusCode::ACCEPTED);
    assert_eq!(
        json_body(pub2).await,
        json!({"name": "s3-skills", "version": 2, "unchanged": false})
    );

    let live = managed.object("ConfigBundle", "s3-skills").unwrap();
    let versions = live["spec"]["versions"].as_array().unwrap();
    assert_eq!(versions.len(), 2);
    for (entry, expected_contents, expected_skills) in [
        (&versions[0], &v1_contents, vec!["legacy"]),
        (&versions[1], &v2_contents, vec!["alpha", "beta"]),
    ] {
        assert!(
            entry.get("contents").is_none(),
            "published CR version must not store inline contents: {entry}"
        );
        let expected_sha = daimyo_config::content_hash(expected_contents);
        let expected_key = daimyo_config::bundle_storage_key("s3-skills", &expected_sha);
        assert_eq!(entry["storage"]["key"], json!(expected_key));
        assert_eq!(entry["storage"]["sha256"], json!(expected_sha));
        assert_eq!(entry["storage"]["skills"], json!(expected_skills));
    }

    // 2) Both S3 objects verify back against their canonical SHA-256.
    let stores = daimyo_archive::ObjectStores::new(&daimyo_archive::StorageConfig::from_env());
    for (entry, expected_contents) in [(&versions[0], &v1_contents), (&versions[1], &v2_contents)] {
        let sref: daimyo_types::crd::BundleStorageRef =
            serde_json::from_value(entry["storage"].clone()).unwrap();
        let fetched =
            daimyo_config::read_bundle_from_storage(&stores, "daimyo-dev", "s3-skills", &sref)
                .await
                .expect("S3 bundle payload reads and verifies");
        assert_eq!(
            daimyo_config::content_hash(&fetched),
            daimyo_config::content_hash(expected_contents)
        );
    }

    // 3) GET returns the cached skills from storage without inline contents.
    let summary = fixture
        .call(request("GET", &path, Some(&admin), None))
        .await;
    assert_eq!(summary.status(), StatusCode::OK);
    assert_eq!(
        json_body(summary).await,
        json!({
            "name": "s3-skills",
            "latestVersion": 2,
            "versions": [1, 2],
            "skills": ["alpha", "beta"],
        })
    );

    // 4) Agent admission validates a pinned storage-backed bundle version directly from S3.
    let mut agent_spec = managed_agent_spec();
    agent_spec["config"] = json!({"bundle": "s3-skills", "version": 2});
    let put_agent = fixture
        .call(request(
            "PUT",
            &managed_agent_path("s3-bundle-consumer"),
            Some(&admin),
            Some(agent_spec),
        ))
        .await;
    assert_eq!(put_agent.status(), StatusCode::ACCEPTED);

    // 5) Declarative PUT referencing a missing S3 object is refused with 422.
    let missing_sha = "f".repeat(64);
    let broken_put = fixture
        .call(request(
            "PUT",
            &managed_bundle_path("broken-s3-bundle"),
            Some(&admin),
            Some(json!({
                "versions": [{
                    "version": 1,
                    "storage": {
                        "key": daimyo_config::bundle_storage_key("broken-s3-bundle", &missing_sha),
                        "sha256": missing_sha
                    }
                }]
            })),
        ))
        .await;
    assert_eq!(broken_put.status(), StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn task_get_and_list_expose_cost_usd_from_ledger() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");

    // Create two tasks: one will get a ledger row, the other will not.
    let create = |key: &str| {
        let mut req = request(
            "POST",
            &tasks_path(),
            Some(&token),
            Some(json!({"input": {"text": key}})),
        );
        req.headers_mut()
            .insert("idempotency-key", key.parse().unwrap());
        req
    };
    let first = json_body(fixture.call(create("cost-first")).await).await;
    let second = json_body(fixture.call(create("cost-second")).await).await;
    let first_id = first["id"].as_str().unwrap().to_owned();
    let second_id = second["id"].as_str().unwrap().to_owned();

    // Newly admitted tasks have no ledger row, so costUsd is absent.
    assert!(first.get("costUsd").is_none(), "{first}");
    assert!(second.get("costUsd").is_none(), "{second}");

    // Record spend for the first task only.
    {
        let mut conn = fixture.store.engine_conn().await.unwrap();
        daimyo_store::ledger::record(
            &mut conn,
            &daimyo_store::ledger::LedgerRow {
                org: OrgName::new(ORG).unwrap(),
                project: ProjectName::new(PROJECT).unwrap(),
                agent: AGENT.to_owned(),
                task_id: first_id.clone(),
                month: chrono::NaiveDate::from_ymd_opt(2026, 12, 1).unwrap(),
                usd: rust_decimal::Decimal::new(17500, 6),
                provisional: false,
            },
        )
        .await
        .unwrap();
    }

    // GET /v1/tasks/{id} returns costUsd when recorded and omits it when absent.
    let got_first = json_body(
        fixture
            .call(request(
                "GET",
                &format!("/v1/tasks/{first_id}"),
                Some(&token),
                None,
            ))
            .await,
    )
    .await;
    assert_eq!(got_first["costUsd"], json!(0.0175));

    let got_second = json_body(
        fixture
            .call(request(
                "GET",
                &format!("/v1/tasks/{second_id}"),
                Some(&token),
                None,
            ))
            .await,
    )
    .await;
    assert!(got_second.get("costUsd").is_none(), "{got_second}");

    // GET /v1/tasks populates costUsd in a single batched lookup for the page.
    let listed = json_body(
        fixture
            .call(request(
                "GET",
                &format!("/v1/tasks?org={ORG}&limit=10"),
                Some(&token),
                None,
            ))
            .await,
    )
    .await;
    let items = listed["items"].as_array().unwrap();
    let first_in_list = items
        .iter()
        .find(|item| item["id"] == first_id)
        .expect("first task in list");
    let second_in_list = items
        .iter()
        .find(|item| item["id"] == second_id)
        .expect("second task in list");
    assert_eq!(first_in_list["costUsd"], json!(0.0175));
    assert!(second_in_list.get("costUsd").is_none(), "{second_in_list}");
}
