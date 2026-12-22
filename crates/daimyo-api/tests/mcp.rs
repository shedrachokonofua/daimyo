//! MCP tests (M5 Task A, F2).
//!
//! `tools/list` matches the §14.3 list exactly; `task_create` +
//! `task_events_tail` drive a task to `succeeded` through an rmcp client; an
//! unauthenticated MCP call answers 401 with the resource-metadata challenge;
//! the public `Host` is accepted and others refused; a `tools/call` works on
//! a replica that never saw the `initialize` (stateless MCP).

use std::sync::Arc;

use base64::Engine;
use daimyo_api::{ApiState, BaselineAuthz, StoreAuthz, WorkflowSetup, router};
use daimyo_broker::{Broker, BrokerConfig, LiteLlm, StaticSecrets};
use daimyo_engine::Engine as EngineLoop;
use daimyo_engine::{EngineConfig, EngineDeps};
use daimyo_events::{NatsConfig, NatsConn, NatsRouter};
use daimyo_identity::{LocalSigner, Signer, TaskTokenIssuer};
use daimyo_launcher::FakeBackend;
use daimyo_store::Store;
use daimyo_types::crd::{AgentSpec, ConfigRef, OperationSpec, Resources, SchemaRef};
use daimyo_types::grants::SecretString;
use daimyo_types::ids::{OrgName, ProjectName};
use serde_json::{Value, json};
use tokio_util::sync::CancellationToken;
use url::Url;

/// The org the fixtures use.
const ORG: &str = "seven30";
/// The project the agent belongs to.
const PROJECT: &str = "marrow";
/// The agent the tasks execute.
const AGENT: &str = "echo";
/// The operation the tasks invoke.
const OPERATION: &str = "say";
/// The public base URL the API believes it serves.
const BASE_URL: &str = "http://127.0.0.1:8080";

/// The documented configuration and runtime tool list.
const EXPECTED_TOOLS: &[&str] = &[
    "agents_list",
    "memory_list_stores",
    "memory_list",
    "memory_read",
    "memory_write",
    "memory_patch",
    "memory_delete",
    "memory_versions",
    "memory_restore",
    "memory_search",
    "memory_dream",
    "memory_dream_get",
    "memory_dream_resolve",
    "recall_search",
    "recall_list",
    "recall_read",
    "recall_query",
    "data_stores_list",
    "state_read",
    "state_write",
    "state_history",
    "state_query",
    "doc_get",
    "doc_patch",
    "files_upload",
    "files_list",
    "files_get",
    "agent_get",
    "agent_create",
    "agent_update",
    "agent_delete",
    "project_create",
    "task_create",
    "task_get",
    "task_cancel",
    "task_events_tail",
    "session_create",
    "session_send",
    "session_events_tail",
    "sessions_list",
    "session_close",
    "session_warm",
    "session_rewind",
    "session_fork",
    "session_machine",
    "session_inbox",
    "swarm_create",
    "swarm_get",
    "swarm_post",
    "swarm_read",
    "swarm_items",
    "swarm_close",
    "workflow_start",
    "workflow_run_get",
    "workflow_run_explain",
    "workflow_run_script",
    "workflow_save",
    "approvals_list",
    "approval_resolve",
    "attestation_revoke",
    "sandbox_create",
    "sandbox_exec",
    "sandbox_read_file",
    "sandbox_write_file",
    "sandbox_delete",
    "schedules_list",
];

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

/// An in-process OIDC issuer that signs ES256 user tokens.
struct TestIssuer {
    /// The issuer's base URL.
    base: Url,
    /// The signing key.
    key: p256::ecdsa::SigningKey,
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
        let app = axum::Router::new()
            .route(
                "/.well-known/openid-configuration",
                axum::routing::get(discovery),
            )
            .route("/jwks.json", axum::routing::get(jwks))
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

    /// Mints a token for `user`.
    fn token(&self, user: &str) -> String {
        let header = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
            serde_json::to_vec(&json!({"alg": "ES256", "typ": "JWT", "kid": "test"})).unwrap(),
        );
        let payload = base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(
            serde_json::to_vec(&json!({
                "iss": self.base.as_str(),
                "aud": "daimyo",
                "sub": format!("user:{user}"),
                "preferred_username": user,
                "exp": chrono::Utc::now().timestamp() + 600,
                "groups": [],
            }))
            .unwrap(),
        );
        let signing_input = format!("{header}.{payload}");
        let signature: p256::ecdsa::Signature =
            p256::ecdsa::signature::Signer::sign(&self.key, signing_input.as_bytes());
        format!(
            "{signing_input}.{}",
            base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(signature.to_bytes())
        )
    }
}

/// The state the test issuer's handlers share.
struct IssuerState {
    /// The signing key the JWKS is derived from.
    key: p256::ecdsa::SigningKey,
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
            "x": base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(point.x().unwrap()),
            "y": base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(point.y().unwrap()),
        }]
    }))
}

/// A test fixture: a live HTTP server plus a token minter.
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

struct Fixture {
    /// The server's base URL.
    base: Url,
    /// The base URL of a second replica over the same database.
    replica: Url,
    /// The test issuer the fixture's user tokens come from.
    issuer: TestIssuer,
    /// The same database store used by both API replicas.
    store: Store,
}

impl Fixture {
    /// Builds a fixture over a fresh database, serving the API on loopback.
    async fn new() -> Self {
        Self::serving(None).await
    }

    /// Builds a fixture whose API believes it serves `public_base_url`
    /// (default: its loopback address), with a second replica beside it.
    async fn serving(public_base_url: Option<&str>) -> Self {
        let admin = database_url();
        let database = daimyo_store::create_test_database(&admin)
            .await
            .expect("a test database is created");
        Store::migrate(&database).await.expect("migrations apply");
        let store = Store::connect(&api_url(&database), &engine_url(&database))
            .await
            .expect("the store connects");

        let issuer = TestIssuer::spawn().await;
        let signer: Arc<dyn Signer> = Arc::new(LocalSigner::generate([OrgName::new(ORG).unwrap()]));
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
        let cfg = EngineConfig {
            poll_interval: std::time::Duration::from_millis(20),
            adoption_interval: std::time::Duration::from_millis(20),
            cancel_grace: std::time::Duration::from_millis(200),
            ..EngineConfig::default()
        };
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
            authz: Arc::new(BaselineAuthz),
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
            Arc::new(daimyo_sandbox::StaticPolicies::empty()),
        ));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("the api binds");
        let base = Url::parse(&format!(
            "http://127.0.0.1:{}",
            listener.local_addr().unwrap().port()
        ))
        .unwrap();
        let second = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("the second replica binds");
        let workflow_deps = Arc::new(daimyo_workflow::WorkflowDeps {
            store: store.share(),
            tasks: Arc::new(RefusingLauncher),
            replica_id: "test".to_owned(),
            secrets: Arc::new(daimyo_broker::StaticSecrets::new()),
            http: daimyo_workflow::default_call_http_client(),
            task_issuer: None,
        });
        let public_base_url = public_base_url
            .map(|url| Url::parse(url).expect("a valid public base URL"))
            .unwrap_or_else(|| base.clone());
        // Two independent API states over the same database: the two
        // `daimyo-server` replicas behind one Service.
        let mut replicas = Vec::new();
        for listener in [listener, second] {
            let state = ApiState::new(
                deps.clone(),
                signer.clone(),
                nats.clone(),
                public_base_url.clone(),
                sandbox.clone(),
                WorkflowSetup {
                    deps: workflow_deps.clone(),
                    authz: Arc::new(StoreAuthz::new(store.share())),
                    secrets: Arc::new(StaticSecrets::new()),
                },
                None,
            )
            .await
            .expect("the api state builds");
            replicas
                .push(Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap());
            let app = router(state);
            tokio::spawn(async move {
                axum::serve(listener, app).await.expect("the api serves");
            });
        }
        let shutdown = CancellationToken::new();
        tokio::spawn(EngineLoop::new(deps).run(shutdown));
        Self {
            base,
            replica: replicas.pop().expect("the second replica"),
            issuer,
            store,
        }
    }

    /// A user token for `user`.
    fn token(&self, user: &str) -> String {
        self.issuer.token(user)
    }

    /// The MCP endpoint.
    fn mcp(&self) -> String {
        format!("{}/mcp", self.base.as_str().trim_end_matches('/'))
    }
}

/// Writes the org, the agent, a ready revision and the stable endpoint.
async fn seed(store: &Store, issuer: &Url) {
    let org = OrgName::new(ORG).unwrap();
    let mut tx = store.org_tx(&org).await.expect("an org transaction");
    daimyo_store::orgs::upsert(
        &mut tx,
        ORG,
        &json!({
            "issuers": [{
                "issuer": issuer.as_str(),
                "audiences": ["daimyo"],
                "principal": { "claim": "preferred_username", "prefix": "user:" },
                "groups": { "claim": "groups" },
            }],
            "namespaces": { "config": format!("org-{ORG}"), "tasks": format!("{ORG}-tasks") },
            "quotas": { "concurrentTasks": 10 },
            "storage": { "bucket": "daimyo-dev" },
            "secrets": { "openbaoPath": format!("kv/daimyo/{ORG}") },
        }),
        1,
    )
    .await
    .expect("the org is written");
    // The workflow start grant the script tools need (as in workflows.rs).
    daimyo_store::policies::upsert(
        &mut tx,
        ORG,
        "workflow-start",
        None,
        r#"permit(principal, action == Action::"workflow::start", resource is Workflow);"#,
        chrono::Utc::now(),
        1,
    )
    .await
    .expect("the policy is written");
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
        endpoints: Default::default(),
        sessions: None,
        durability: None,
        memory: Vec::new(),
        mounts: Vec::new(),
        git: None,
    }
}

/// An rmcp client for the MCP endpoint, authorized as `token`.
async fn mcp_client(
    fixture: &Fixture,
    token: &str,
) -> rmcp::service::RunningService<rmcp::service::RoleClient, rmcp::model::ClientConfig> {
    use rmcp::transport::streamable_http_client::{
        StreamableHttpClientTransport, StreamableHttpClientTransportConfig,
    };
    let mut headers = std::collections::HashMap::new();
    headers.insert(
        http::HeaderName::from_static("x-daimyo-org"),
        http::HeaderValue::from_static(ORG),
    );
    let config = StreamableHttpClientTransportConfig::with_uri(fixture.mcp())
        .auth_header(token.to_owned())
        .custom_headers(headers);
    let transport = StreamableHttpClientTransport::from_config(config);
    rmcp::service::serve_client(rmcp::model::ClientConfig::default(), transport)
        .await
        .expect("the mcp client connects")
}

/// Calls one tool and returns its structured result.
async fn call_tool(
    client: &rmcp::service::RunningService<rmcp::service::RoleClient, rmcp::model::ClientConfig>,
    name: &str,
    arguments: Value,
) -> Value {
    let arguments: rmcp::model::JsonObject =
        serde_json::from_value(arguments).expect("arguments are an object");
    let result = client
        .call_tool(
            rmcp::model::CallToolRequestParams::new(name.to_owned()).with_arguments(arguments),
        )
        .await
        .expect("the tool answers");
    assert!(
        !result.is_error.unwrap_or(false),
        "tool {name} succeeded: {}",
        serde_json::to_string(&result).unwrap_or_default()
    );
    result.structured_content.unwrap_or(Value::Null)
}

#[tokio::test]
async fn tools_list_matches_the_spec_list_exactly() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let client = mcp_client(&fixture, &token).await;
    let tools = client.list_tools(None).await.expect("tools list");
    // The router serves tools alphabetically; the assertion is set equality.
    let mut names: Vec<_> = tools
        .tools
        .iter()
        .map(|tool| tool.name.to_string())
        .collect();
    names.sort();
    let mut expected: Vec<_> = EXPECTED_TOOLS.iter().map(|name| name.to_string()).collect();
    expected.sort();
    assert_eq!(names, expected);
    client.cancel().await.expect("the client closes");
}

#[tokio::test]
async fn task_create_and_tail_drive_a_task_to_succeeded() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let client = mcp_client(&fixture, &token).await;
    let created = call_tool(
        &client,
        "task_create",
        json!({
            "org": ORG, "project": PROJECT, "agent": AGENT,
            "operation": OPERATION, "input": {"text": "hi"},
            "idempotencyKey": "mcp-test-1",
        }),
    )
    .await;
    let task_id = created
        .get("id")
        .and_then(Value::as_str)
        .expect("the task has an id")
        .to_owned();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let state = loop {
        let tail = call_tool(
            &client,
            "task_events_tail",
            json!({"taskId": task_id, "waitSeconds": 5}),
        )
        .await;
        let view = call_tool(&client, "task_get", json!({"taskId": task_id})).await;
        let state = view
            .get("state")
            .and_then(Value::as_str)
            .expect("the task has a state")
            .to_owned();
        assert!(
            tail.get("events").and_then(Value::as_array).is_some(),
            "tail answers events"
        );
        if daimyo_types::task::TaskState::from_str(&state).is_ok_and(|state| state.is_terminal()) {
            break state;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the task finished within 60s"
        );
    };
    assert_eq!(state, "succeeded");
    client.cancel().await.expect("the client closes");
}

/// Open WebUI's calls: `input` as a JSON-encoded string and `limit` as `10.0`.
/// The task is created with the object input, and the list answers, instead
/// of "input does not match the schema" and "expected u32".
#[tokio::test]
async fn arguments_sent_as_json_strings_and_integral_floats_land_as_meant() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let client = mcp_client(&fixture, &token).await;
    let created = call_tool(
        &client,
        "task_create",
        json!({
            "org": ORG, "project": PROJECT, "agent": AGENT,
            "operation": OPERATION, "input": "{\"text\": \"hi\"}",
            "idempotencyKey": "mcp-coerce-1",
        }),
    )
    .await;
    let task_id = created
        .get("id")
        .and_then(Value::as_str)
        .expect("the task has an id");
    // Admission validated the input against the operation's schema: the
    // string became the object (as sent, it was refused with "input does not
    // match the schema of say").
    let view = call_tool(&client, "task_get", json!({"taskId": task_id})).await;
    assert_eq!(view["operation"], json!(OPERATION), "{view}");
    assert!(view["failureReason"].is_null(), "{view}");
    let listed = call_tool(&client, "sessions_list", json!({"org": ORG, "limit": 10.0})).await;
    assert!(listed.get("items").is_some(), "{listed}");
    client.cancel().await.expect("the client closes");
}

#[tokio::test]
async fn unauthenticated_mcp_gets_the_resource_metadata_challenge() {
    let fixture = Fixture::new().await;
    let http = reqwest::Client::new();
    let response = http
        .post(fixture.mcp())
        .header("content-type", "application/json")
        .json(&json!({
            "jsonrpc": "2.0", "id": "1", "method": "tools/list", "params": {},
        }))
        .send()
        .await
        .expect("mcp answers");
    assert_eq!(response.status(), reqwest::StatusCode::UNAUTHORIZED);
    let challenge = response
        .headers()
        .get(reqwest::header::WWW_AUTHENTICATE)
        .and_then(|value| value.to_str().ok())
        .unwrap_or("")
        .to_owned();
    assert!(
        challenge.contains("resource_metadata="),
        "the challenge names the metadata document: {challenge}"
    );
    assert!(
        challenge.contains("/.well-known/oauth-protected-resource"),
        "{challenge}"
    );
    // The metadata document itself names the API as the resource.
    let metadata: Value = http
        .get(format!(
            "{}/.well-known/oauth-protected-resource",
            fixture.base.as_str().trim_end_matches('/')
        ))
        .send()
        .await
        .expect("metadata answers")
        .json()
        .await
        .expect("metadata is JSON");
    assert!(
        metadata.get("resource").and_then(Value::as_str).is_some(),
        "{metadata}"
    );
    assert!(
        metadata
            .get("authorization_servers")
            .and_then(Value::as_array)
            .is_some_and(|servers| !servers.is_empty()),
        "{metadata}"
    );
}

/// The public host the production config names.
const PUBLIC_BASE_URL: &str = "https://daimyo.home.shdr.ch";

/// A raw MCP POST of `message` to `endpoint` with `host` as the `Host` header.
async fn raw_mcp(
    endpoint: &str,
    host: Option<&str>,
    token: &str,
    message: &Value,
) -> reqwest::Response {
    let mut request = reqwest::Client::new()
        .post(endpoint)
        .bearer_auth(token)
        .header("x-daimyo-org", ORG)
        .header("accept", "application/json, text/event-stream")
        .header("mcp-protocol-version", "2025-06-18")
        .json(message);
    if let Some(host) = host {
        request = request.header(reqwest::header::HOST, host);
    }
    request.send().await.expect("mcp answers")
}

/// An `initialize` request.
fn initialize() -> Value {
    json!({
        "jsonrpc": "2.0", "id": 1, "method": "initialize",
        "params": {
            "protocolVersion": "2025-06-18",
            "capabilities": {},
            "clientInfo": {"name": "phone", "version": "1"},
        },
    })
}

#[tokio::test]
async fn mcp_accepts_the_public_host_and_refuses_others() {
    let fixture = Fixture::serving(Some(PUBLIC_BASE_URL)).await;
    let token = fixture.token("alice");
    let public = raw_mcp(
        &fixture.mcp(),
        Some("daimyo.home.shdr.ch"),
        &token,
        &initialize(),
    )
    .await;
    assert_eq!(public.status(), reqwest::StatusCode::OK);
    assert!(
        public.headers().get("mcp-session-id").is_none(),
        "the endpoint is stateless"
    );
    let body: Value = public.json().await.expect("initialize answers JSON");
    assert!(
        body.pointer("/result/serverInfo").is_some(),
        "initialize succeeds: {body}"
    );

    let evil = raw_mcp(&fixture.mcp(), Some("evil.example"), &token, &initialize()).await;
    assert_eq!(evil.status(), reqwest::StatusCode::FORBIDDEN);

    // Loopback (port-forwards, in-pod probes) stays accepted.
    let loopback = raw_mcp(&fixture.mcp(), None, &token, &initialize()).await;
    assert_eq!(loopback.status(), reqwest::StatusCode::OK);
}

#[tokio::test]
async fn tools_call_works_on_a_replica_that_never_saw_initialize() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let initialized = raw_mcp(&fixture.mcp(), None, &token, &initialize()).await;
    assert_eq!(initialized.status(), reqwest::StatusCode::OK);
    let session = initialized
        .headers()
        .get("mcp-session-id")
        .map(|value| value.to_str().unwrap_or_default().to_owned());
    assert_eq!(session, None, "no session state to pin to a replica");

    // The follow-up lands on the other replica, which never saw `initialize`.
    let other = format!("{}/mcp", fixture.replica.as_str().trim_end_matches('/'));
    let call = raw_mcp(
        &other,
        None,
        &token,
        &json!({
            "jsonrpc": "2.0", "id": 2, "method": "tools/call",
            "params": {"name": "agents_list", "arguments": {"org": ORG}},
        }),
    )
    .await;
    assert_eq!(call.status(), reqwest::StatusCode::OK);
    let body: Value = call.json().await.expect("tools/call answers JSON");
    assert_ne!(
        body.pointer("/result/isError"),
        Some(&Value::Bool(true)),
        "{body}"
    );
    assert!(
        body.pointer("/result/structuredContent")
            .is_some_and(|content| content.to_string().contains(AGENT)),
        "agents_list answers from the other replica: {body}"
    );
}

/// An `initialize` POST to `url` with `token` and no `X-Daimyo-Org` header.
async fn mcp_without_org_header(url: &str, token: &str) -> reqwest::Response {
    reqwest::Client::new()
        .post(url)
        .bearer_auth(token)
        .header("accept", "application/json, text/event-stream")
        .header("mcp-protocol-version", "2025-06-18")
        .json(&initialize())
        .send()
        .await
        .expect("mcp answers")
}

/// E2E E regression: a valid user token works without `X-Daimyo-Org` when
/// `?org=` names the org or exactly one org trusts its issuer; when no org
/// resolves, the 401 says so instead of blaming the token.
#[tokio::test]
async fn mcp_resolves_the_org_without_the_header() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let inferred = mcp_without_org_header(&fixture.mcp(), &token).await;
    assert_eq!(
        inferred.status(),
        reqwest::StatusCode::OK,
        "the only org trusting the issuer"
    );
    let queried = mcp_without_org_header(&format!("{}?org={ORG}", fixture.mcp()), &token).await;
    assert_eq!(queried.status(), reqwest::StatusCode::OK, "?org=");

    let claims = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .encode(json!({"iss": "https://nobody.example", "sub": "x"}).to_string());
    let stranger = format!("eyJhbGciOiJSUzI1NiJ9.{claims}.c2ln");
    let response = mcp_without_org_header(&fixture.mcp(), &stranger).await;
    assert_eq!(response.status(), reqwest::StatusCode::UNAUTHORIZED);
    let problem: Value = response.json().await.expect("problem json");
    assert_eq!(
        problem["detail"],
        json!("no organization: send X-Daimyo-Org or ?org=")
    );
}

/// A connection is verified against one org and says which, so a client (often
/// a model) never guesses: the instructions name it, no tool requires `org`, a
/// call without one acts in the caller's org, and naming another org is
/// refused with the caller's own in the detail.
#[tokio::test]
async fn a_connection_names_its_org_and_every_tool_defaults_to_it() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let client = mcp_client(&fixture, &token).await;
    let instructions = client
        .peer_info()
        .and_then(|info| info.instructions.clone())
        .unwrap_or_default();
    assert!(
        instructions.contains(&format!("org `{ORG}`")),
        "the instructions name the org: {instructions}"
    );
    let tools = client.list_tools(None).await.expect("tools list");
    for tool in &tools.tools {
        let schema = serde_json::to_value(&*tool.input_schema).expect("schema json");
        if schema.pointer("/properties/org").is_some() {
            assert!(
                !schema["required"]
                    .as_array()
                    .is_some_and(|required| required.contains(&json!("org"))),
                "{}: org is optional",
                tool.name
            );
        }
    }
    let named = call_tool(&client, "agents_list", json!({"org": ORG})).await;
    assert!(
        named["items"]
            .as_array()
            .is_some_and(|items| !items.is_empty()),
        "the fixture's agents are listed: {named}"
    );
    for unnamed in [json!({}), json!({"org": ""}), json!({"org": null})] {
        let listed = call_tool(&client, "agents_list", unnamed.clone()).await;
        assert_eq!(listed, named, "{unnamed} lists the caller's org");
    }
    let arguments: rmcp::model::JsonObject =
        serde_json::from_value(json!({"org": "elsewhere"})).expect("object");
    let refused = client
        .call_tool(rmcp::model::CallToolRequestParams::new("agents_list").with_arguments(arguments))
        .await
        .expect("the tool answers");
    let text = serde_json::to_string(&refused).unwrap_or_default();
    assert!(
        refused.is_error.unwrap_or(false),
        "another org is refused: {text}"
    );
    assert!(
        text.contains(&format!("the caller is in `{ORG}`")),
        "the refusal names the caller's org: {text}"
    );
    client.cancel().await.expect("the client closes");
}

use std::str::FromStr;

/// `workflow_run_script` without `input` runs with `{}`, as REST does (§11.5).
#[tokio::test]
async fn workflow_run_script_defaults_its_input_to_an_empty_object() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let client = mcp_client(&fixture, &token).await;
    let run = call_tool(
        &client,
        "workflow_run_script",
        json!({
            "org": ORG, "project": PROJECT, "source": "return {};",
            "name": "h2-mcp-noinput",
        }),
    )
    .await;
    assert_eq!(run.get("input"), Some(&json!({})));
    client.cancel().await.expect("the client closes");
}

/// The list tools answer one page as `items` with a `nextCursor`, as REST does
/// (H2-15): a client that pages one surface pages every surface the same way.
#[tokio::test]
async fn list_tools_answer_items_and_a_next_cursor() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let client = mcp_client(&fixture, &token).await;
    for (tool, arguments) in [
        ("files_list", json!({"org": ORG, "prefix": "users/"})),
        ("schedules_list", json!({"org": ORG})),
        ("memory_list_stores", json!({"org": ORG})),
    ] {
        let page = call_tool(&client, tool, arguments).await;
        assert!(page["items"].is_array(), "{tool} answers items: {page}");
        assert!(
            page.get("nextCursor").is_some(),
            "{tool} answers nextCursor: {page}"
        );
    }
    let agents = call_tool(&client, "agents_list", json!({"org": ORG})).await;
    assert!(
        agents["items"].is_array(),
        "agents_list answers items: {agents}"
    );
    client.cancel().await.expect("the client closes");
}

#[tokio::test]
async fn agent_views_expose_metadata_labels_including_empty_labels() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let client = mcp_client(&fixture, &token).await;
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
        let agent = call_tool(
            &client,
            "agent_get",
            json!({"org": ORG, "project": PROJECT, "agent": AGENT}),
        )
        .await;
        assert_eq!(agent["labels"], labels);
        assert_eq!(agent["sessions"], sessions);
        let agents = call_tool(&client, "agents_list", json!({"org": ORG})).await;
        assert_eq!(agents["items"][0]["labels"], labels);
        assert_eq!(agents["items"][0]["sessions"], sessions);
        for agent in [&agent, &agents["items"][0]] {
            assert_eq!(agent["trust"], "private");
            assert_eq!(agent["calls"], json!([]));
            assert_eq!(agent["grants"], json!([]));
            assert!(agent.get("model").is_none());
        }
    }
    client.cancel().await.expect("the client closes");
}

#[tokio::test]
async fn agent_views_expose_only_safe_configuration_summaries() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let client = mcp_client(&fixture, &token).await;
    for trust in [None, Some("external")] {
        let mut spec = json!({
            "harness": {"model": "safe-model", "systemPrompt": "hidden-prompt"},
            "calls": ["personal/worker/ask"],
            "grants": [
                {"name":"web", "http":{"url":"https://url-user:url-password@example.com", "auth":{"secret":{"path":"secret-path", "key":"secret-key"}}}},
                {"name":"tools", "mcp":{"url":"https://mcp-user:mcp-password@example.com", "auth":{"secret":{"path":"secret-path", "key":"secret-key"}}}}
            ]
        });
        if let Some(trust) = trust {
            spec["trust"] = json!(trust);
        }
        let mut tx = fixture.store.engine_tx().await.expect("engine tx");
        sqlx::query("UPDATE agents SET spec = $3 WHERE org_id = $1 AND name = $2")
            .bind(ORG)
            .bind(AGENT)
            .bind(&spec)
            .execute(&mut *tx)
            .await
            .expect("summary persists");
        tx.commit().await.expect("summary commit");
        let agent = call_tool(
            &client,
            "agent_get",
            json!({"org":ORG, "project":PROJECT, "agent":AGENT}),
        )
        .await;
        let agents = call_tool(&client, "agents_list", json!({"org":ORG})).await;
        for agent in [&agent, &agents["items"][0]] {
            assert_eq!(agent["trust"], trust.unwrap_or("private"));
            assert_eq!(agent["model"], "safe-model");
            assert_eq!(agent["calls"], spec["calls"]);
            assert_eq!(
                agent["grants"],
                json!([{"name":"web", "kind":"http"}, {"name":"tools", "kind":"mcp"}])
            );
            assert!(agent.get("harness").is_none());
            let text = agent.to_string();
            for hidden in [
                "url-user",
                "url-password",
                "mcp-user",
                "mcp-password",
                "secret-path",
                "secret-key",
                "hidden-prompt",
            ] {
                assert!(!text.contains(hidden), "agent view leaks {hidden}: {agent}");
            }
        }
    }
    client.cancel().await.expect("the client closes");
}

/// `agent_get` and `agents_list` both list the agent's operations with their
/// schemas, so a chat model can discover what to invoke (§14.3).
#[tokio::test]
async fn agent_views_list_each_operation_with_its_schemas() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let client = mcp_client(&fixture, &token).await;
    let expected = json!([{
        "name": OPERATION,
        "inputSchema": {
            "type": "object",
            "properties": { "text": { "type": "string" } },
            "required": ["text"],
        },
        "outputSchema": { "type": "object" },
    }]);
    let agent = call_tool(
        &client,
        "agent_get",
        json!({"org": ORG, "project": PROJECT, "agent": AGENT}),
    )
    .await;
    assert_eq!(
        agent["operations"], expected,
        "agent_get lists them: {agent}"
    );
    let agents = call_tool(&client, "agents_list", json!({"org": ORG})).await;
    assert_eq!(
        agents["items"][0]["operations"], expected,
        "agents_list lists them: {agents}"
    );
    client.cancel().await.expect("the client closes");
}

/// `/mcp` takes a body up to 16 MiB (N-D14). An inline `files_upload` of 9 MiB
/// is stored under the caller's person prefix, 11 MiB decoded returns the
/// engine's invalid-input problem, and a body past 16 MiB is refused as too large.
#[tokio::test]
async fn an_inline_upload_up_to_the_cap_fits_the_mcp_body_limit() {
    use base64::Engine as _;
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let client = mcp_client(&fixture, &token).await;
    let encode = |len: usize| base64::engine::general_purpose::STANDARD.encode(vec![7u8; len]);
    let stored = call_tool(
        &client,
        "files_upload",
        json!({"org": ORG, "body": encode(9 * 1024 * 1024)}),
    )
    .await;
    assert_eq!(stored["stored"], json!(true), "{stored}");
    assert!(
        stored["key"]
            .as_str()
            .is_some_and(|key| key.starts_with("users/alice/")),
        "the default key is under the caller's person prefix: {stored}"
    );

    let over_cap = client
        .call_tool(
            rmcp::model::CallToolRequestParams::new("files_upload".to_owned()).with_arguments(
                serde_json::from_value(json!({"org": ORG, "body": encode(11 * 1024 * 1024)}))
                    .expect("arguments are an object"),
            ),
        )
        .await
        .expect("the tool answers");
    assert_eq!(over_cap.is_error, Some(true), "{over_cap:?}");
    let problem = over_cap
        .structured_content
        .expect("the engine returns a problem");
    assert_eq!(problem["status"], json!(422));
    assert_eq!(
        problem["type"],
        json!("https://daimyo.home.shdr.ch/errors/invalid-input")
    );
    assert_eq!(
        problem["detail"],
        json!("an inline body is at most 10485760 bytes; use the presigned upload")
    );

    let oversized = raw_mcp(
        &fixture.mcp(),
        None,
        &token,
        &json!({
            "jsonrpc": "2.0", "id": 3, "method": "tools/call",
            "params": {
                "name": "files_list",
                "arguments": {"org": ORG, "prefix": "x".repeat(17 * 1024 * 1024)},
            },
        }),
    )
    .await;
    assert_eq!(oversized.status(), reqwest::StatusCode::PAYLOAD_TOO_LARGE);
    client.cancel().await.expect("the client closes");
}

#[tokio::test]
async fn state_and_doc_store_tools_read_write_count_query_and_patch() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let http = reqwest::Client::new();
    let base = fixture.base.as_str().trim_end_matches('/').to_owned();
    for body in [
        json!({"org": ORG, "project": PROJECT, "name": "quotes", "kind": "state",
               "spec": {"projections": {"byPrice": {"collection": "q",
                   "fields": {"price": "price"}, "filter": ["price"], "sort": ["price"]}}}}),
        json!({"org": ORG, "project": PROJECT, "name": "notes", "kind": "doc"}),
    ] {
        let created = http
            .post(format!("{base}/v1/data-stores"))
            .bearer_auth(&token)
            .json(&body)
            .send()
            .await
            .expect("create answers");
        assert!(
            created.status().is_success(),
            "{}",
            created.text().await.unwrap_or_default()
        );
    }
    let client = mcp_client(&fixture, &token).await;
    let listed = call_tool(&client, "data_stores_list", json!({"project": PROJECT})).await;
    assert_eq!(listed["items"].as_array().map(Vec::len), Some(2));

    for (id, price) in [("a", 30), ("b", 10), ("c", 20)] {
        let w = call_tool(
            &client,
            "state_write",
            json!({"store": "quotes", "collection": "q", "id": id,
                   "data": {"price": price, "left": 1}, "expectedVersion": 0}),
        )
        .await;
        assert_eq!(w["version"], json!(1));
    }
    call_tool(
        &client,
        "state_write",
        json!({"store": "quotes", "collection": "q", "id": "a", "op": "dec",
               "field": "left", "min": 0}),
    )
    .await;
    let floor = client
        .call_tool(
            rmcp::model::CallToolRequestParams::new("state_write").with_arguments(
                serde_json::from_value(json!({"store": "quotes", "collection": "q", "id": "a",
                                              "op": "dec", "field": "left", "min": 0}))
                .unwrap(),
            ),
        )
        .await
        .expect("answers");
    assert!(floor.is_error.unwrap_or(false), "the floor holds");
    let a = call_tool(
        &client,
        "state_read",
        json!({"store": "quotes", "collection": "q", "id": "a"}),
    )
    .await;
    assert_eq!(a["data"]["left"], json!(0));
    let history = call_tool(
        &client,
        "state_history",
        json!({"store": "quotes", "collection": "q", "id": "a"}),
    )
    .await;
    assert_eq!(history["items"].as_array().map(Vec::len), Some(2));
    let page = call_tool(
        &client,
        "state_query",
        json!({"store": "quotes", "projection": "byPrice",
               "filter": [{"field": "price", "op": "gte", "value": 20}], "sort": "price"}),
    )
    .await;
    let ids: Vec<&str> = page["items"]
        .as_array()
        .expect("items")
        .iter()
        .filter_map(|i| i["id"].as_str())
        .collect();
    assert_eq!(ids, vec!["c", "a"]);

    call_tool(
        &client,
        "doc_patch",
        json!({"store": "notes", "doc": "plan", "ops": [{"op": "set", "path": "title", "value": "v1"}]}),
    )
    .await;
    let doc = call_tool(&client, "doc_get", json!({"store": "notes", "doc": "plan"})).await;
    assert_eq!(doc["value"]["title"], json!("v1"), "{doc}");
    client.cancel().await.expect("the client closes");
}
