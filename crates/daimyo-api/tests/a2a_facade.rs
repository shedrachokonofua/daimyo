//! A2A facade and MCP tests (M5 Task A, F1–F2).
//!
//! The A2A tests drive the facade with `daimyo-a2a`'s [`A2aClient`] against a
//! router whose engine backend is the [`FakeBackend`] echo agent: `card`
//! comes from the stable revision, `message/stream` yields
//! Started/Event/Terminal, and cancel/resubscribe map onto the task. A
//! second, session-enabled agent covers client-chosen (uuid4) context ids and
//! streamed session turns; the JSON-RPC error tests cover the parse error,
//! the echoed request id and the card's bearer scheme. The MCP tests assert
//! `tools/list` matches the §14.3 list exactly, drive `task_create` +
//! `task_events_tail` to `succeeded` through an rmcp client, and check
//! unauthenticated MCP answers 401 with the resource-metadata challenge.

use std::sync::Arc;

use axum::http::{StatusCode, header};
use base64::Engine;
use daimyo_a2a::A2aClient;
use daimyo_api::{ApiState, BaselineAuthz, WorkflowSetup, router};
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
/// A second agent with sessions enabled: a context id makes a session turn.
const CHAT: &str = "chat";
/// The operation the tasks invoke.
const OPERATION: &str = "say";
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
    /// The test issuer the fixture's user tokens come from.
    issuer: TestIssuer,
}

impl Fixture {
    /// Builds a fixture over a fresh database, serving the API on loopback.
    async fn new() -> Self {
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
            archive: None,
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
        let workflow_deps = Arc::new(daimyo_workflow::WorkflowDeps {
            store: store.share(),
            tasks: Arc::new(RefusingLauncher),
            replica_id: "test".to_owned(),
            secrets: Arc::new(daimyo_broker::StaticSecrets::new()),
            http: daimyo_workflow::default_call_http_client(),
            task_issuer: None,
        });
        let state = ApiState::new(
            deps.clone(),
            signer.clone(),
            nats,
            base.clone(),
            sandbox,
            WorkflowSetup {
                deps: workflow_deps,
                authz: Arc::new(BaselineAuthz),
                secrets: Arc::new(StaticSecrets::new()),
            },
            None,
        )
        .await
        .expect("the api state builds");
        let app = router(state);
        tokio::spawn(async move {
            axum::serve(listener, app).await.expect("the api serves");
        });
        // The engine supervises tasks: without it the echo task never starts.
        let shutdown = CancellationToken::new();
        tokio::spawn(EngineLoop::new(deps.clone()).run(shutdown.clone()));
        // The session supervisor drives session turns (§11a.3).
        tokio::spawn(daimyo_engine::session::run(deps, shutdown));
        Self { base, issuer }
    }

    /// A user token for `user`.
    fn token(&self, user: &str) -> String {
        self.issuer.token(user)
    }

    /// The facade base of the fixture's agent.
    fn facade(&self) -> String {
        self.facade_of(AGENT)
    }

    /// The facade base of `agent`.
    fn facade_of(&self, agent: &str) -> String {
        format!(
            "{}/a2a/{ORG}/{PROJECT}/{agent}",
            self.base.as_str().trim_end_matches('/')
        )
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
    // The session-enabled agent serves the same image and operation.
    let mut chat = agent_spec();
    chat.sessions = Some(serde_json::from_value(json!({ "enabled": true })).unwrap());
    daimyo_store::agents::upsert(
        &mut tx,
        ORG,
        PROJECT,
        CHAT,
        &serde_json::to_value(chat).unwrap(),
        1,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .expect("the chat agent is written");
    for agent in [AGENT, CHAT] {
        daimyo_store::revisions::insert(&mut tx, ORG, agent, "r-1", "hash", &compiled_revision())
            .await
            .expect("the revision is written");
        daimyo_store::revisions::set_ready(&mut tx, ORG, agent, "r-1", true, &json!([]))
            .await
            .expect("the revision is ready");
        daimyo_store::endpoints::upsert(&mut tx, ORG, agent, "stable", "r-1", None, None)
            .await
            .expect("the endpoint is written");
    }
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

/// An A2A client for the facade, authorized as `token`.
fn a2a_client(fixture: &Fixture, token: &str) -> A2aClient {
    let mut headers = reqwest::header::HeaderMap::new();
    headers.insert(
        reqwest::header::AUTHORIZATION,
        format!("Bearer {token}").parse().unwrap(),
    );
    let http = reqwest::Client::builder()
        .default_headers(headers)
        .build()
        .unwrap();
    A2aClient::new(http, Url::parse(&fixture.facade()).unwrap())
}

/// Sends one A2A JSON-RPC call and returns the parsed envelope.
async fn rpc(
    http: &reqwest::Client,
    url: &str,
    token: &str,
    method: &str,
    params: Value,
    id: &str,
) -> Value {
    http.post(url)
        .bearer_auth(token)
        .json(&json!({
            "jsonrpc": "2.0",
            "id": id,
            "method": method,
            "params": params,
        }))
        .send()
        .await
        .expect("the facade answers")
        .json()
        .await
        .expect("the answer is JSON-RPC")
}

#[tokio::test]
async fn the_card_lists_the_stable_operations_with_streaming() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let card = a2a_client(&fixture, &token)
        .card()
        .await
        .expect("the card loads");
    assert_eq!(card.protocol_version, "0.3.0");
    assert_eq!(card.capabilities.streaming, Some(true));
    assert_eq!(card.skills.len(), 1);
    assert_eq!(card.skills[0].id, OPERATION);
    assert!(
        card.skills[0].description.contains("text"),
        "the skill carries the schemas: {}",
        card.skills[0].description
    );
}

#[tokio::test]
async fn message_stream_drives_the_echo_task_to_a_result() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let http = reqwest::Client::new();
    // message/stream answers SSE, not a JSON envelope: read the stream and
    // decode each frame's data as a JSON-RPC response.
    let response = http
        .post(fixture.facade())
        .bearer_auth(&token)
        .json(&json!({
            "jsonrpc": "2.0", "id": "1", "method": "message/stream",
            "params": {"message": {
                "kind": "message", "role": "user",
                "parts": [{"kind": "data", "data": {"operation": OPERATION, "input": {"text": "hi"}}}],
                "messageId": "msg-stream-1",
            }},
        }))
        .send()
        .await
        .expect("the facade answers");
    assert_eq!(response.status(), StatusCode::OK);
    let body = response.bytes().await.expect("the stream reads");
    let text = String::from_utf8_lossy(&body);
    let mut saw_task = false;
    let mut saw_update = false;
    let mut saw_final = false;
    for frame in text.split("\n\n") {
        let Some(data) = frame.strip_prefix("data: ") else {
            continue;
        };
        let envelope: Value = serde_json::from_str(data.trim()).expect("a JSON-RPC frame");
        let result = envelope.get("result").expect("a result frame");
        match result.get("kind").and_then(Value::as_str) {
            Some("task") => {
                saw_task = true;
                assert!(
                    result.get("id").and_then(Value::as_str).is_some(),
                    "{envelope}"
                );
            }
            Some("status-update") => {
                saw_update = true;
                saw_final |= result
                    .get("final")
                    .and_then(Value::as_bool)
                    .unwrap_or(false);
            }
            other => panic!("unexpected frame kind {other:?}: {envelope}"),
        }
    }
    assert!(saw_task, "the stream opens with the task: {text}");
    assert!(saw_update, "the stream replays status updates: {text}");
    assert!(saw_final, "the stream ends with the final event: {text}");
    assert!(
        text.contains("echo"),
        "the terminal status carries the result: {text}"
    );
}

#[tokio::test]
async fn message_send_blocks_until_the_terminal_task() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let http = reqwest::Client::new();
    let started = std::time::Instant::now();
    let response = rpc(
        &http,
        &fixture.facade(),
        &token,
        "message/send",
        json!({"message": {
            "kind": "message", "role": "user",
            "parts": [{"kind": "data", "data": {"operation": OPERATION, "input": {"text": "hello"}}}],
            "messageId": "msg-send-1",
        }}),
        "1",
    )
    .await;
    let result = response.get("result").expect("message/send answers a task");
    assert_eq!(
        result
            .get("status")
            .and_then(|status| status.get("state"))
            .and_then(Value::as_str),
        Some("completed"),
        "{response}"
    );
    let data = result
        .get("status")
        .and_then(|status| status.get("message"))
        .and_then(|message| message.get("parts"))
        .and_then(Value::as_array)
        .and_then(|parts| parts.first())
        .and_then(|part| part.get("data"))
        .cloned()
        .unwrap_or(Value::Null);
    assert_eq!(
        data.get("result").and_then(|result| result.get("echo")),
        Some(&json!({"text": "hello"})),
        "{response}"
    );
    assert!(
        started.elapsed() < std::time::Duration::from_secs(120),
        "message/send returned promptly"
    );
    // Idempotency: the same messageId returns the same task.
    let again = rpc(
        &http,
        &fixture.facade(),
        &token,
        "message/send",
        json!({"message": {
            "kind": "message", "role": "user",
            "parts": [{"kind": "data", "data": {"operation": OPERATION, "input": {"text": "hello"}}}],
            "messageId": "msg-send-1",
        }}),
        "2",
    )
    .await;
    assert_eq!(
        again.get("result").and_then(|result| result.get("id")),
        result.get("id"),
        "the same messageId returns the same task"
    );
}

#[tokio::test]
async fn tasks_get_and_cancel_map_to_the_task() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let http = reqwest::Client::new();
    // A slow task the cancel can catch: the echo agent sleeps on sleepMs.
    // message/stream answers SSE, so read one chunk and drop: the task keeps
    // going on the engine while the stream is gone.
    let opened = http
        .post(fixture.facade())
        .bearer_auth(&token)
        .json(&json!({
            "jsonrpc": "2.0", "id": "1", "method": "message/stream",
            "params": {"message": {
                "kind": "message", "role": "user",
                "parts": [{"kind": "data", "data": {"operation": OPERATION, "input": {"text": "slow", "sleepMs": 30_000}}}],
                "messageId": "msg-cancel-1",
            }},
        }))
        .send()
        .await
        .expect("the facade answers");
    assert_eq!(opened.status(), StatusCode::OK);
    // Find the task id through the REST list (task id = task id).
    let tasks: Value = http
        .get(format!(
            "{}/v1/tasks?org={ORG}",
            fixture.base.as_str().trim_end_matches('/')
        ))
        .bearer_auth(&token)
        .send()
        .await
        .expect("tasks list")
        .json()
        .await
        .expect("tasks JSON");
    let task_id = tasks
        .get("items")
        .and_then(Value::as_array)
        .and_then(|items| items.first())
        .and_then(|task| task.get("id"))
        .and_then(Value::as_str)
        .expect("a task exists")
        .to_owned();
    let got = rpc(
        &http,
        &fixture.facade(),
        &token,
        "tasks/get",
        json!({"id": task_id}),
        "2",
    )
    .await;
    assert_eq!(
        got.get("result")
            .and_then(|task| task.get("id"))
            .and_then(Value::as_str),
        Some(task_id.as_str()),
        "{got}"
    );
    let canceled = rpc(
        &http,
        &fixture.facade(),
        &token,
        "tasks/cancel",
        json!({"id": task_id}),
        "3",
    )
    .await;
    assert!(canceled.get("result").is_some(), "{canceled}");
    // Cancel is asynchronous: the engine performs the A2A tasks/cancel and
    // the transition after admission records the request. Poll tasks/get
    // until the task reaches canceled.
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(60);
    loop {
        let got = rpc(
            &http,
            &fixture.facade(),
            &token,
            "tasks/get",
            json!({"id": task_id}),
            "3-poll",
        )
        .await;
        let state = got
            .get("result")
            .and_then(|task| task.get("status"))
            .and_then(|status| status.get("state"))
            .and_then(Value::as_str)
            .unwrap_or("unknown")
            .to_owned();
        if state == "canceled" {
            break;
        }
        assert!(
            std::time::Instant::now() < deadline,
            "the task cancels within 60s, last state {state}: {got}"
        );
        tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    }
    // tasks/resubscribe replays the event stream as SSE.
    let resub = http
        .post(fixture.facade())
        .bearer_auth(&token)
        .json(&json!({
            "jsonrpc": "2.0", "id": "4", "method": "tasks/resubscribe",
            "params": {"id": task_id},
        }))
        .send()
        .await
        .expect("resubscribe answers");
    assert_eq!(resub.status(), StatusCode::OK);
    assert!(
        resub
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .starts_with("text/event-stream"),
        "resubscribe streams SSE"
    );
    let body = resub.bytes().await.expect("the stream reads");
    let text = String::from_utf8_lossy(&body);
    assert!(
        text.contains("status-update"),
        "the stream replays updates: {text}"
    );
}

#[tokio::test]
async fn a_message_without_operation_is_invalid_params() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let http = reqwest::Client::new();
    let response = rpc(
        &http,
        &fixture.facade(),
        &token,
        "message/send",
        json!({"message": {
            "kind": "message", "role": "user",
            "parts": [{"kind": "text", "text": "hello"}],
            "messageId": "msg-bad-1",
        }}),
        "1",
    )
    .await;
    assert_eq!(
        response
            .get("error")
            .and_then(|error| error.get("code"))
            .and_then(Value::as_i64),
        Some(-32602),
        "{response}"
    );
}

/// A random RFC 4122 version-4 UUID, the `contextId` a2a-sdk clients mint.
fn uuid4() -> String {
    let mut bytes: [u8; 16] = rand::random();
    bytes[6] = (bytes[6] & 0x0f) | 0x40;
    bytes[8] = (bytes[8] & 0x3f) | 0x80;
    let hex: String = bytes.iter().map(|byte| format!("{byte:02x}")).collect();
    format!(
        "{}-{}-{}-{}-{}",
        &hex[0..8],
        &hex[8..12],
        &hex[12..16],
        &hex[16..20],
        &hex[20..32]
    )
}

/// A `message/send` / `message/stream` params object on `context_id`.
fn context_message(message_id: &str, context_id: &str, text: &str) -> Value {
    json!({"message": {
        "kind": "message", "role": "user", "messageId": message_id,
        "contextId": context_id,
        "parts": [{"kind": "data", "data": {"operation": OPERATION, "input": {"text": text}}}],
    }})
}

/// The org's sessions, through the REST list.
async fn sessions(fixture: &Fixture, http: &reqwest::Client, token: &str) -> Vec<Value> {
    let page: Value = http
        .get(format!(
            "{}/v1/sessions?org={ORG}",
            fixture.base.as_str().trim_end_matches('/')
        ))
        .bearer_auth(token)
        .send()
        .await
        .expect("sessions list")
        .json()
        .await
        .expect("sessions JSON");
    page["items"].as_array().cloned().unwrap_or_default()
}

#[tokio::test]
async fn a_uuid_context_id_creates_a_session_and_the_next_message_reuses_it() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let http = reqwest::Client::new();
    let context = uuid4();
    let chat = fixture.facade_of(CHAT);

    let first = rpc(
        &http,
        &chat,
        &token,
        "message/send",
        context_message("uuid-1", &context, "one"),
        "1",
    )
    .await;
    assert!(first.get("error").is_none(), "{first}");
    let created = sessions(&fixture, &http, &token).await;
    assert_eq!(created.len(), 1, "the first message creates a session");
    // The task echoes the session id, which the client can then address.
    let session = created[0]["id"]
        .as_str()
        .expect("the session id")
        .to_owned();
    assert_eq!(first["result"]["contextId"], session.as_str(), "{first}");
    assert_ne!(session, context, "the session id is not the client's id");
    let addressed = http
        .get(format!(
            "{}/v1/sessions/{session}",
            fixture.base.as_str().trim_end_matches('/')
        ))
        .bearer_auth(&token)
        .send()
        .await
        .expect("the session is read");
    assert_eq!(
        addressed.status(),
        StatusCode::OK,
        "GET /v1/sessions/<contextId>"
    );

    let second = rpc(
        &http,
        &chat,
        &token,
        "message/send",
        context_message("uuid-2", &context, "two"),
        "2",
    )
    .await;
    assert!(second.get("error").is_none(), "{second}");
    assert_eq!(second["result"]["contextId"], session.as_str(), "{second}");
    assert_ne!(
        first["result"]["id"], second["result"]["id"],
        "each message is its own turn"
    );
    let reused = sessions(&fixture, &http, &token).await;
    assert_eq!(reused.len(), 1, "the second message reuses the session");
    assert_eq!(reused[0]["id"], created[0]["id"]);
    assert_eq!(reused[0]["nextTurn"], 3, "two turns were queued");

    // tasks/get on a turn echoes the session id, as message/send does.
    let got = rpc(
        &http,
        &chat,
        &token,
        "tasks/get",
        json!({"id": first["result"]["id"]}),
        "3",
    )
    .await;
    assert_eq!(got["result"]["contextId"], session.as_str(), "{got}");

    // The same context id from another principal is another conversation.
    let bob = fixture.token("bob");
    let other = rpc(
        &http,
        &chat,
        &bob,
        "message/send",
        context_message("uuid-bob-1", &context, "three"),
        "4",
    )
    .await;
    assert!(other.get("error").is_none(), "{other}");
    let theirs = sessions(&fixture, &http, &bob).await;
    let bobs = theirs
        .iter()
        .find(|session| session["id"] != created[0]["id"])
        .unwrap_or_else(|| panic!("bob's message opened his own session: {theirs:?}"));
    assert_eq!(other["result"]["contextId"], bobs["id"], "{other}");
}

#[tokio::test]
async fn message_stream_on_a_session_streams_the_turn_to_its_terminal_event() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let http = reqwest::Client::new();
    let context = uuid4();
    let response = http
        .post(fixture.facade_of(CHAT))
        .bearer_auth(&token)
        .json(&json!({
            "jsonrpc": "2.0", "id": "s-1", "method": "message/stream",
            "params": context_message("stream-1", &context, "streamed"),
        }))
        .send()
        .await
        .expect("the facade answers");
    assert_eq!(response.status(), StatusCode::OK);
    assert!(
        response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or("")
            .starts_with("text/event-stream"),
        "a session turn streams SSE: {:?}",
        response.headers()
    );
    // The stream closes after the turn's terminal event.
    let body = tokio::time::timeout(std::time::Duration::from_secs(120), response.bytes())
        .await
        .expect("the stream closes at the terminal event")
        .expect("the stream reads");
    let text = String::from_utf8_lossy(&body);
    let frames: Vec<Value> = text
        .split("\n\n")
        .filter_map(|frame| frame.strip_prefix("data: "))
        .map(|data| serde_json::from_str(data.trim()).expect("a JSON-RPC frame"))
        .collect();
    assert!(frames.len() >= 2, "the task plus its updates: {text}");
    assert_eq!(frames[0]["result"]["kind"], "task", "{text}");
    for frame in &frames {
        assert_eq!(frame["id"], "s-1", "{frame}");
    }
    let last = frames.last().unwrap();
    assert_eq!(last["result"]["kind"], "status-update", "{text}");
    assert_eq!(last["result"]["final"], true, "{text}");
    assert_eq!(last["result"]["status"]["state"], "completed", "{text}");
    let opened = sessions(&fixture, &http, &token).await;
    assert_eq!(opened.len(), 1, "the streamed message opened a session");
    let session = opened[0]["id"].as_str().expect("the session id");
    for frame in &frames {
        assert_eq!(frame["result"]["contextId"], session, "{frame}");
    }
}

#[tokio::test]
async fn a_body_that_is_not_json_is_a_parse_error() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let response: Value = reqwest::Client::new()
        .post(fixture.facade())
        .bearer_auth(&token)
        .header(header::CONTENT_TYPE, "application/json")
        .body("{not json")
        .send()
        .await
        .expect("the facade answers")
        .json()
        .await
        .expect("a JSON-RPC envelope");
    assert_eq!(response["error"]["code"], -32700, "{response}");
    assert_eq!(response["id"], Value::Null, "{response}");
}

#[tokio::test]
async fn errors_echo_the_request_id() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let http = reqwest::Client::new();
    // JSON that is not a request object: invalid request, id echoed.
    let invalid: Value = http
        .post(fixture.facade())
        .bearer_auth(&token)
        .json(&json!({"jsonrpc": "2.0", "id": "req-7", "params": {}}))
        .send()
        .await
        .expect("the facade answers")
        .json()
        .await
        .expect("a JSON-RPC envelope");
    assert_eq!(invalid["error"]["code"], -32600, "{invalid}");
    assert_eq!(invalid["id"], "req-7", "{invalid}");

    // A task read through another agent's facade: task-not-found, id echoed.
    let sent = rpc(
        &http,
        &fixture.facade(),
        &token,
        "message/send",
        json!({"message": {
            "kind": "message", "role": "user",
            "parts": [{"kind": "data", "data": {"operation": OPERATION, "input": {"text": "mine"}}}],
            "messageId": "msg-echo-id-1",
        }}),
        "1",
    )
    .await;
    let task_id = sent["result"]["id"].as_str().expect("a task").to_owned();
    let wrong = rpc(
        &http,
        &fixture.facade_of(CHAT),
        &token,
        "tasks/get",
        json!({"id": task_id}),
        "req-8",
    )
    .await;
    assert_eq!(wrong["error"]["code"], -32001, "{wrong}");
    assert_eq!(wrong["id"], "req-8", "{wrong}");
}

#[tokio::test]
async fn the_card_declares_the_bearer_scheme() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let card: Value = reqwest::Client::new()
        .get(format!("{}/.well-known/agent-card.json", fixture.facade()))
        .bearer_auth(&token)
        .send()
        .await
        .expect("the card answers")
        .json()
        .await
        .expect("the card is JSON");
    let schemes = card["securitySchemes"]
        .as_object()
        .unwrap_or_else(|| panic!("the card declares security schemes: {card}"));
    let (name, scheme) = schemes.iter().next().expect("one scheme");
    assert_eq!(scheme["type"], "http", "{card}");
    assert_eq!(scheme["scheme"], "bearer", "{card}");
    let security = card["security"].as_array().expect("security requirements");
    assert_eq!(security.len(), 1, "{card}");
    assert_eq!(security[0][name.as_str()], json!([]), "{card}");
}
