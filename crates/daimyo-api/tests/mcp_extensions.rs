//! End-to-end integration tests for latest MCP (`2026-07-28`):
//! - unbuffered streaming SSE & `notifications/progress`;
//! - MCP Tasks (`io.modelcontextprotocol/tasks`, SEP-2663) across replicas;
//! - MCP Events (`io.modelcontextprotocol/events`, SEP-3415): poll, push/stream, and webhook.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::net::TcpListener as StdListener;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine;
use daimyo_api::routes::mcp::McpWebhookWorker;
use daimyo_api::{ApiState, BaselineAuthz, McpWebhookConfig, StoreAuthz, WorkflowSetup, router};
use daimyo_broker::{Broker, BrokerConfig, LiteLlm, StaticSecrets};
use daimyo_engine::Engine as EngineLoop;
use daimyo_engine::{EngineConfig, EngineDeps};
use daimyo_events::{NatsConfig, NatsConn, NatsRouter};
use daimyo_identity::{LocalSigner, Signer, TaskTokenIssuer};
use daimyo_launcher::FakeBackend;
use daimyo_store::Store;
use daimyo_types::crd::{AgentSpec, ConfigRef, OperationSpec, Resources, SchemaRef, SessionsSpec};
use daimyo_types::events::{CloudEvent, TASK_STATE_V1};
use daimyo_types::grants::SecretString;
use daimyo_types::ids::{OrgName, ProjectName, TaskId};
use futures::StreamExt;
use hmac::{Hmac, KeyInit, Mac};
use serde_json::{Value, json};
use sha2::Sha256;
use tokio_util::sync::CancellationToken;
use url::Url;

const ORG: &str = "seven30";
const PROJECT: &str = "marrow";
const AGENT: &str = "echo";
const OPERATION: &str = "say";
const BASE_URL: &str = "http://127.0.0.1:8080";
const MCP_VERSION: &str = "2026-07-28";

fn database_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL")
        .unwrap_or_else(|_| "postgres://daimyo:daimyo@localhost:5432/daimyo".to_owned())
}

fn nats_url() -> String {
    std::env::var("DAIMYO_TEST_NATS_URL").unwrap_or_else(|_| "nats://localhost:4222".to_owned())
}

fn api_url(database: &str) -> String {
    database.replace("daimyo:daimyo@", "daimyo_api:daimyo@")
}

fn engine_url(database: &str) -> String {
    database.replace("daimyo:daimyo@", "daimyo_engine:daimyo@")
}

struct TestIssuer {
    base: Url,
    key: p256::ecdsa::SigningKey,
}

impl TestIssuer {
    async fn spawn() -> Self {
        use p256::elliptic_curve::Generate;
        let key = p256::ecdsa::SigningKey::generate();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("issuer binds");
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
            axum::serve(listener, app).await.expect("issuer serves");
        });
        Self { base, key }
    }

    fn url(&self) -> &Url {
        &self.base
    }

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

struct IssuerState {
    key: p256::ecdsa::SigningKey,
    issuer: Url,
}

async fn discovery(
    axum::extract::State(state): axum::extract::State<Arc<IssuerState>>,
) -> axum::Json<Value> {
    let issuer = state.issuer.as_str().trim_end_matches('/');
    axum::Json(json!({ "issuer": issuer, "jwks_uri": format!("{issuer}/jwks.json") }))
}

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
    base: Url,
    replica: Url,
    issuer: TestIssuer,
    store: Store,
    worker: McpWebhookWorker,
    _shutdown: CancellationToken,
}

impl Fixture {
    async fn new(webhooks_cfg: McpWebhookConfig, run_engine: bool) -> Self {
        let admin = database_url();
        let database = daimyo_store::create_test_database(&admin)
            .await
            .expect("test database created");
        Store::migrate(&database).await.expect("migrations apply");
        let store = Store::connect(&api_url(&database), &engine_url(&database))
            .await
            .expect("store connects");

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
        let engine_cfg = EngineConfig {
            poll_interval: Duration::from_millis(20),
            adoption_interval: Duration::from_millis(20),
            cancel_grace: Duration::from_millis(200),
            ..EngineConfig::default()
        };
        let search =
            daimyo_engine::postgres_search_backend(store.share(), broker.clone(), &engine_cfg);
        let deps = Arc::new(EngineDeps {
            store: store.share(),
            live: Some(nats.clone()),
            backend: Arc::new(FakeBackend::new()),
            broker,
            archive: Some(Arc::new(daimyo_archive::TaskArchive::new(
                daimyo_archive::ObjectStores::new(&daimyo_archive::StorageConfig::from_env()),
            ))),
            metrics: daimyo_engine::Metrics::new(),
            a2a_http: reqwest::Client::new(),
            authz: Arc::new(BaselineAuthz),
            cfg: engine_cfg,
            sandbox: None,
            workflow: None,
            search,
        });
        let kube = kube::Client::try_from(kube::Config::new("http://127.0.0.1:1".parse().unwrap()))
            .expect("loopback kube");
        let sandbox = Arc::new(daimyo_sandbox::SandboxService::with_policies(
            kube,
            store.share(),
            daimyo_sandbox::SandboxConfig::default(),
            Arc::new(daimyo_sandbox::StaticPolicies::empty()),
        ));
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("api binds");
        let base = Url::parse(&format!(
            "http://127.0.0.1:{}",
            listener.local_addr().unwrap().port()
        ))
        .unwrap();
        let second = tokio::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("replica binds");
        let workflow_deps = Arc::new(daimyo_workflow::WorkflowDeps {
            store: store.share(),
            tasks: Arc::new(RefusingLauncher),
            replica_id: "test".to_owned(),
            secrets: Arc::new(daimyo_broker::StaticSecrets::new()),
            http: daimyo_workflow::default_call_http_client(),
            task_issuer: None,
        });

        let mut replicas = Vec::new();
        let mut worker_state = None;
        for listener in [listener, second] {
            let state = ApiState::new(
                deps.clone(),
                signer.clone(),
                nats.clone(),
                base.clone(),
                sandbox.clone(),
                WorkflowSetup {
                    deps: workflow_deps.clone(),
                    authz: Arc::new(StoreAuthz::new(store.share())),
                    secrets: Arc::new(StaticSecrets::new()),
                },
                None,
            )
            .await
            .expect("api state builds")
            .with_mcp_webhooks(webhooks_cfg.clone());
            replicas
                .push(Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap());
            let app = router(state);
            tokio::spawn(async move {
                axum::serve(listener, app).await.expect("api serves");
            });
        }

        // Dedicated ApiState for direct `McpWebhookWorker::poll_once()` invocation.
        let ws = ApiState::new(
            deps.clone(),
            signer,
            nats,
            base.clone(),
            sandbox,
            WorkflowSetup {
                deps: workflow_deps,
                authz: Arc::new(StoreAuthz::new(store.share())),
                secrets: Arc::new(StaticSecrets::new()),
            },
            None,
        )
        .await
        .expect("worker state builds")
        .with_mcp_webhooks(webhooks_cfg);
        worker_state.replace(Arc::new(ws));

        let shutdown = CancellationToken::new();
        if run_engine {
            tokio::spawn(EngineLoop::new(deps.clone()).run(shutdown.clone()));
            tokio::spawn(daimyo_engine::session::SessionEngine::new(deps).run(shutdown.clone()));
        }

        Self {
            base,
            replica: replicas.pop().expect("second replica"),
            issuer,
            store,
            worker: McpWebhookWorker::new(worker_state.unwrap()),
            _shutdown: shutdown,
        }
    }

    fn token(&self, user: &str) -> String {
        self.issuer.token(user)
    }

    fn mcp(&self) -> String {
        format!("{}/mcp", self.base.as_str().trim_end_matches('/'))
    }

    fn replica_mcp(&self) -> String {
        format!("{}/mcp", self.replica.as_str().trim_end_matches('/'))
    }
}

async fn seed(store: &Store, issuer: &Url) {
    let org = OrgName::new(ORG).unwrap();
    let mut tx = store.org_tx(&org).await.expect("org tx");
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
    .expect("org written");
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
    .expect("workflow policy written");
    daimyo_store::policies::upsert(
        &mut tx,
        ORG,
        "approvals-all",
        None,
        r#"permit(principal, action in [Action::"approval::read", Action::"approval::resolve"], resource is Approval);"#,
        chrono::Utc::now(),
        1,
    )
    .await
    .expect("approval policy written");
    daimyo_store::projects::upsert(&mut tx, ORG, PROJECT, &json!({}), 1)
        .await
        .expect("project written");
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
    .expect("agent written");
    daimyo_store::revisions::insert(&mut tx, ORG, AGENT, "r-1", "hash", &compiled_revision())
        .await
        .expect("revision written");
    daimyo_store::revisions::set_ready(&mut tx, ORG, AGENT, "r-1", true, &json!([]))
        .await
        .expect("revision ready");
    daimyo_store::endpoints::upsert(&mut tx, ORG, AGENT, "stable", "r-1", None, None)
        .await
        .expect("endpoint written");
    tx.commit().await.expect("seed commits");
}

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
        "sessions": {
            "enabled": true,
            "idleTtl": "10m",
            "maxLifetime": "1h",
        },
        "config": { "bundle": "marrow", "version": 1 },
        "configContents": {},
        "contentHash": "hash",
    })
}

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
        sessions: Some(SessionsSpec {
            enabled: true,
            idle_ttl: None,
            max_lifetime: None,
            budget_usd: None,
            background_jobs: false,
            machine: None,
        }),
        durability: None,
        memory: Vec::new(),
        mounts: Vec::new(),
        git: None,
    }
}

/// Builds a 2026-07-28 inline `_meta` object, optionally declaring tasks capability
/// and/or a progress token.
fn meta_2026(supports_tasks: bool, progress_token: Option<&str>) -> Value {
    let caps = if supports_tasks {
        json!({ "extensions": { "io.modelcontextprotocol/tasks": {} } })
    } else {
        json!({})
    };
    let mut meta = serde_json::Map::new();
    meta.insert(
        "io.modelcontextprotocol/protocolVersion".to_owned(),
        json!(MCP_VERSION),
    );
    meta.insert(
        "io.modelcontextprotocol/clientInfo".to_owned(),
        json!({ "name": "daimyo-test", "version": "1.0" }),
    );
    meta.insert(
        "io.modelcontextprotocol/clientCapabilities".to_owned(),
        caps,
    );
    if let Some(tok) = progress_token {
        meta.insert("progressToken".to_owned(), json!(tok));
    }
    Value::Object(meta)
}

/// Sends a 2026-07-28 JSON-RPC request to `endpoint` with SEP-2243 `Mcp-Method`
/// and optional `Mcp-Name` headers.
#[allow(clippy::too_many_arguments)]
async fn post_mcp_2026(
    endpoint: &str,
    token: &str,
    id: impl Into<Value>,
    method: &str,
    mcp_name: Option<&str>,
    mut params: Value,
    supports_tasks: bool,
    progress_token: Option<&str>,
) -> reqwest::Response {
    if let Some(obj) = params.as_object_mut() {
        obj.insert(
            "_meta".to_owned(),
            meta_2026(supports_tasks, progress_token),
        );
    }
    let mut req = reqwest::Client::new()
        .post(endpoint)
        .bearer_auth(token)
        .header("x-daimyo-org", ORG)
        .header("accept", "application/json, text/event-stream")
        .header("mcp-protocol-version", MCP_VERSION)
        .header("mcp-method", method);
    if let Some(name) = mcp_name {
        req = req.header("mcp-name", name);
    }
    req.json(&json!({
        "jsonrpc": "2.0",
        "id": id.into(),
        "method": method,
        "params": params,
    }))
    .send()
    .await
    .expect("mcp responds")
}

/// Parses SSE `data:` JSON frames from an SSE text body.
fn parse_sse_json_frames(text: &str) -> Vec<Value> {
    let mut out = Vec::new();
    for block in text.split("\n\n") {
        let mut data_lines = Vec::new();
        for line in block.lines() {
            if let Some(rest) = line.strip_prefix("data:") {
                let trimmed = rest.trim();
                if !trimmed.is_empty() {
                    data_lines.push(trimmed);
                }
            }
        }
        if !data_lines.is_empty() {
            let joined = data_lines.join("\n");
            if let Ok(val) = serde_json::from_str::<Value>(&joined) {
                out.push(val);
            }
        }
    }
    out
}

#[tokio::test]
async fn discover_advertises_tasks_and_events_extensions_statelessly() {
    let fixture = Fixture::new(McpWebhookConfig::default(), false).await;
    let token = fixture.token("alice");
    let resp = post_mcp_2026(
        &fixture.mcp(),
        &token,
        1,
        "server/discover",
        None,
        json!({}),
        true,
        None,
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    assert!(resp.headers().get("mcp-session-id").is_none());
    let body: Value = resp.json().await.expect("discover json");
    let exts = body
        .pointer("/result/capabilities/extensions")
        .expect("extensions advertised");
    assert_eq!(exts["io.modelcontextprotocol/tasks"], json!({}));
    assert_eq!(
        exts["io.modelcontextprotocol/events"],
        json!({ "listChanged": false })
    );
}

#[tokio::test]
async fn mcp_tasks_backward_compat_approvals_cancel_and_cross_replica_get() {
    // Part 1: Run with engine enabled to verify task completion + backward compat.
    let fixture = Fixture::new(McpWebhookConfig::default(), true).await;
    let token = fixture.token("alice");

    // Non-task client gets CallToolResponse::Complete unchanged.
    let non_task = post_mcp_2026(
        &fixture.mcp(),
        &token,
        1,
        "tools/call",
        Some("task_create"),
        json!({
            "name": "task_create",
            "arguments": {
                "org": ORG, "project": PROJECT, "agent": AGENT,
                "operation": OPERATION, "input": { "text": "plain" },
                "idempotencyKey": "non-task-client-1",
            }
        }),
        false,
        None,
    )
    .await;
    assert_eq!(non_task.status(), reqwest::StatusCode::OK);
    let non_task_body: Value = non_task.json().await.unwrap();
    assert_eq!(non_task_body["result"]["resultType"], json!("complete"));
    assert!(non_task_body["result"]["structuredContent"]["id"].is_string());

    // Task-capable client gets CreateTaskResult (`resultType: "task"`).
    let created = post_mcp_2026(
        &fixture.mcp(),
        &token,
        2,
        "tools/call",
        Some("task_create"),
        json!({
            "name": "task_create",
            "arguments": {
                "org": ORG, "project": PROJECT, "agent": AGENT,
                "operation": OPERATION, "input": { "text": "as-task" },
                "idempotencyKey": "task-client-1",
            }
        }),
        true,
        None,
    )
    .await;
    assert_eq!(created.status(), reqwest::StatusCode::OK);
    let created_body: Value = created.json().await.unwrap();
    assert_eq!(created_body["result"]["resultType"], json!("task"));
    let mcp_task_id = created_body["result"]["taskId"]
        .as_str()
        .expect("taskId")
        .to_owned();
    assert!(mcp_task_id.starts_with("task:"), "{mcp_task_id}");

    // Poll `tasks/get` on the SECOND replica until completed!
    let deadline = std::time::Instant::now() + Duration::from_secs(30);
    let completed = loop {
        let resp = post_mcp_2026(
            &fixture.replica_mcp(),
            &token,
            3,
            "tasks/get",
            Some(&mcp_task_id),
            json!({ "taskId": mcp_task_id }),
            true,
            None,
        )
        .await;
        assert_eq!(resp.status(), reqwest::StatusCode::OK);
        let body: Value = resp.json().await.unwrap();
        let status = body["result"]["status"].as_str().unwrap_or_default();
        if status == "completed" {
            break body;
        }
        assert!(std::time::Instant::now() < deadline, "timed out: {body}");
        tokio::time::sleep(Duration::from_millis(50)).await;
    };
    assert_eq!(
        completed["result"]["result"]["structuredContent"]["state"],
        json!("succeeded")
    );

    // Part 2: Parked tool approval -> `input_required` -> `tasks/update` -> `tasks/cancel`.
    let paused = Fixture::new(McpWebhookConfig::default(), false).await;
    let p_token = paused.token("alice");
    let created = post_mcp_2026(
        &paused.mcp(),
        &p_token,
        10,
        "tools/call",
        Some("task_create"),
        json!({
            "name": "task_create",
            "arguments": {
                "org": ORG, "project": PROJECT, "agent": AGENT,
                "operation": OPERATION, "input": { "text": "needs-approval" },
                "idempotencyKey": "approval-task-1",
            }
        }),
        true,
        None,
    )
    .await;
    let body: Value = created.json().await.unwrap();
    let mcp_task_id = body["result"]["taskId"].as_str().unwrap().to_owned();
    let raw_task_id = mcp_task_id.strip_prefix("task:").unwrap().to_owned();

    // Park a tool approval on this task directly in Postgres.
    let approval_id = ulid::Ulid::generate().to_string();
    {
        let mut tx = paused.store.engine_tx().await.unwrap();
        daimyo_store::approvals::insert_tool(
            &mut tx,
            &daimyo_store::approvals::NewToolApproval {
                id: approval_id.clone(),
                org: ORG.to_owned(),
                project: PROJECT.to_owned(),
                task_id: raw_task_id.clone(),
                session_id: None,
                server: Some("github".to_owned()),
                tool: "delete_repo".to_owned(),
                arguments: json!({ "repo": "seven30/demo" }),
                title: "Tool approval: github/delete_repo".to_owned(),
                assignees: vec!["user:alice".to_owned()],
                decisions: vec![
                    "allow_once".to_owned(),
                    "allow_session".to_owned(),
                    "deny".to_owned(),
                ],
                expires_at: chrono::Utc::now() + chrono::Duration::minutes(10),
                job_id: None,
                job_generation: None,
            },
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }

    // `tasks/get` on replica 2 reports `input_required` with an elicitation keyed by `approval_id`.
    let waiting: Value = post_mcp_2026(
        &paused.replica_mcp(),
        &p_token,
        11,
        "tasks/get",
        Some(&mcp_task_id),
        json!({ "taskId": mcp_task_id }),
        true,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    assert_eq!(
        waiting["result"]["status"],
        json!("input_required"),
        "{waiting}"
    );
    let elicit = &waiting["result"]["inputRequests"][&approval_id];
    assert_eq!(elicit["method"], json!("elicitation/create"));
    assert_eq!(
        elicit["params"]["requestedSchema"]["properties"]["decision"]["enum"],
        json!(["allow_once", "allow_session", "deny"])
    );

    // `tasks/update` on replica 2 resolves the approval with `deny` + note!
    let updated: Value = post_mcp_2026(
        &paused.replica_mcp(),
        &p_token,
        12,
        "tasks/update",
        Some(&mcp_task_id),
        json!({
            "taskId": mcp_task_id,
            "inputResponses": {
                approval_id.clone(): {
                    "action": "accept",
                    "content": { "decision": "deny", "note": "too risky" }
                }
            }
        }),
        true,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    assert_eq!(
        updated["result"]["resultType"],
        json!("complete"),
        "{updated}"
    );

    // Verify Postgres row resolved with decision + note, and `tasks/get` returns `working`.
    {
        let mut tx = paused.store.engine_tx().await.unwrap();
        let row = daimyo_store::approvals::get(&mut tx, &approval_id)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.state, daimyo_store::approvals::ApprovalState::Resolved);
        assert_eq!(row.decision.as_deref(), Some("deny"));
        assert_eq!(row.note.as_deref(), Some("too risky"));
    }
    let resumed: Value = post_mcp_2026(
        &paused.mcp(),
        &p_token,
        13,
        "tasks/get",
        Some(&mcp_task_id),
        json!({ "taskId": mcp_task_id }),
        true,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    assert_eq!(resumed["result"]["status"], json!("working"), "{resumed}");

    // `tasks/cancel` cancels the admitted task immediately.
    let canceled: Value = post_mcp_2026(
        &paused.replica_mcp(),
        &p_token,
        14,
        "tasks/cancel",
        Some(&mcp_task_id),
        json!({ "taskId": mcp_task_id }),
        true,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    assert_eq!(
        canceled["result"]["resultType"],
        json!("complete"),
        "{canceled}"
    );
    let after_cancel: Value = post_mcp_2026(
        &paused.mcp(),
        &p_token,
        15,
        "tasks/get",
        Some(&mcp_task_id),
        json!({ "taskId": mcp_task_id }),
        true,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    assert_eq!(
        after_cancel["result"]["status"],
        json!("cancelled"),
        "{after_cancel}"
    );

    // Part 3: Workflow run task handle (`wf:<run_id>`) + workflow approval + cancel.
    let wf_started: Value = post_mcp_2026(
        &paused.mcp(),
        &p_token,
        16,
        "tools/call",
        Some("workflow_run_script"),
        json!({
            "name": "workflow_run_script",
            "arguments": {
                "org": ORG, "project": PROJECT, "source": "return {};",
                "name": "mcp-task-wf",
            }
        }),
        true,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    assert_eq!(
        wf_started["result"]["resultType"],
        json!("task"),
        "{wf_started}"
    );
    let wf_task_id = wf_started["result"]["taskId"].as_str().unwrap().to_owned();
    assert!(wf_task_id.starts_with("wf:"), "{wf_task_id}");
    let wf_run_id = wf_task_id.strip_prefix("wf:").unwrap().to_owned();

    // Open a workflow approval with form schema and resolve via `tasks/update`.
    let wf_approval_id = ulid::Ulid::generate().to_string();
    {
        let mut tx = paused.store.engine_tx().await.unwrap();
        daimyo_store::approvals::insert(
            &mut tx,
            &daimyo_store::approvals::NewApproval {
                id: wf_approval_id.clone(),
                org: ORG.to_owned(),
                project: PROJECT.to_owned(),
                workflow_run_id: wf_run_id.clone(),
                step_path: "review".to_owned(),
                title: "Approve workflow step".to_owned(),
                description: Some("Check deployment".to_owned()),
                assignees: vec!["user:alice".to_owned()],
                form: json!({
                    "type": "object",
                    "required": ["ticket"],
                    "properties": { "ticket": { "type": "string" } }
                }),
                decisions: vec!["approve".to_owned(), "reject".to_owned()],
                expires_at: Some(chrono::Utc::now() + chrono::Duration::minutes(10)),
            },
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }
    let wf_waiting: Value = post_mcp_2026(
        &paused.replica_mcp(),
        &p_token,
        17,
        "tasks/get",
        Some(&wf_task_id),
        json!({ "taskId": wf_task_id }),
        true,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    assert_eq!(
        wf_waiting["result"]["status"],
        json!("input_required"),
        "{wf_waiting}"
    );
    let wf_updated: Value = post_mcp_2026(
        &paused.replica_mcp(),
        &p_token,
        18,
        "tasks/update",
        Some(&wf_task_id),
        json!({
            "taskId": wf_task_id,
            "inputResponses": {
                wf_approval_id.clone(): {
                    "action": "accept",
                    "content": { "decision": "approve", "ticket": "CHG-9" }
                }
            }
        }),
        true,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    assert_eq!(
        wf_updated["result"]["resultType"],
        json!("complete"),
        "{wf_updated}"
    );

    let wf_cancel: Value = post_mcp_2026(
        &paused.mcp(),
        &p_token,
        19,
        "tasks/cancel",
        Some(&wf_task_id),
        json!({ "taskId": wf_task_id }),
        true,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    assert_eq!(
        wf_cancel["result"]["resultType"],
        json!("complete"),
        "{wf_cancel}"
    );
}

#[tokio::test]
async fn blocking_session_send_emits_progress_notifications_over_sse_and_non_blocking_returns_task()
{
    let fixture = Fixture::new(McpWebhookConfig::default(), true).await;
    let token = fixture.token("alice");

    // Create a session.
    let session_resp: Value = post_mcp_2026(
        &fixture.mcp(),
        &token,
        1,
        "tools/call",
        Some("session_create"),
        json!({
            "name": "session_create",
            "arguments": {
                "org": ORG, "project": PROJECT, "agent": AGENT, "operation": OPERATION
            }
        }),
        true,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    let session_id = session_resp["result"]["structuredContent"]["id"]
        .as_str()
        .expect("session id")
        .to_owned();

    // Blocking `session_send` (`wait: true`) WITH `progressToken` upgrades to `text/event-stream`
    // and emits `notifications/progress` frames before the final JSON-RPC response!
    let sse_resp = post_mcp_2026(
        &fixture.mcp(),
        &token,
        2,
        "tools/call",
        Some("session_send"),
        json!({
            "name": "session_send",
            "arguments": {
                "sessionId": session_id,
                "input": { "text": "hello progress" },
                "wait": true,
            }
        }),
        true,
        Some("prog-turn-1"),
    )
    .await;
    assert_eq!(sse_resp.status(), reqwest::StatusCode::OK);
    let content_type = sse_resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    assert!(
        content_type.starts_with("text/event-stream"),
        "expected SSE response when emitting progress, got {content_type}"
    );
    let body = sse_resp.text().await.unwrap();
    let frames = parse_sse_json_frames(&body);
    let progress_frames: Vec<&Value> = frames
        .iter()
        .filter(|f| f.get("method") == Some(&json!("notifications/progress")))
        .collect();
    assert!(
        !progress_frames.is_empty(),
        "expected at least one notifications/progress frame in:\n{body}"
    );
    assert_eq!(
        progress_frames[0]["params"]["progressToken"],
        json!("prog-turn-1")
    );
    let final_result = frames
        .iter()
        .find(|f| f.get("id") == Some(&json!(2)))
        .expect("final response frame");
    assert_eq!(
        final_result["result"]["structuredContent"]["waited"],
        json!(true)
    );
    assert_eq!(
        final_result["result"]["structuredContent"]["task"]["state"],
        json!("succeeded")
    );

    // Non-blocking `session_send` (`wait` omitted) for a task-capable client returns `CreateTaskResult`.
    let async_resp = post_mcp_2026(
        &fixture.mcp(),
        &token,
        3,
        "tools/call",
        Some("session_send"),
        json!({
            "name": "session_send",
            "arguments": {
                "sessionId": session_id,
                "input": { "text": "async turn" },
            }
        }),
        true,
        None,
    )
    .await;
    assert_eq!(async_resp.status(), reqwest::StatusCode::OK);
    let ct = async_resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default()
        .to_owned();
    assert!(
        ct.starts_with("application/json"),
        "simple tool call remains application/json, got {ct}"
    );
    let async_body: Value = async_resp.json().await.unwrap();
    assert_eq!(async_body["result"]["resultType"], json!("task"));
    assert!(
        async_body["result"]["taskId"]
            .as_str()
            .is_some_and(|id| id.starts_with("task:"))
    );
}

#[tokio::test]
async fn mcp_events_list_poll_header_validation_pagination_and_max_age_truncation() {
    let fixture = Fixture::new(McpWebhookConfig::default(), false).await;
    let token = fixture.token("alice");

    // 1. `events/list`
    let list_body: Value = post_mcp_2026(
        &fixture.mcp(),
        &token,
        1,
        "events/list",
        None,
        json!({}),
        false,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    assert_eq!(list_body["result"]["resultType"], json!("complete"));
    let names: Vec<&str> = list_body["result"]["events"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|e| e["name"].as_str())
        .collect();
    assert_eq!(
        names,
        vec![
            "task.events",
            "session.events",
            "workflow.events",
            "approval.events",
            "machine.events"
        ]
    );

    // 2. Missing / mismatched `Mcp-Name` on 2026-07-28 -> HTTP 400 + JSON-RPC -32020.
    let missing_hdr = post_mcp_2026(
        &fixture.mcp(),
        &token,
        2,
        "events/poll",
        None,
        json!({ "name": "approval.events", "arguments": { "org": ORG } }),
        false,
        None,
    )
    .await;
    assert_eq!(missing_hdr.status(), reqwest::StatusCode::BAD_REQUEST);
    let missing_body: Value = missing_hdr.json().await.unwrap();
    assert_eq!(missing_body["error"]["code"], json!(-32020));

    let mismatch_hdr = post_mcp_2026(
        &fixture.mcp(),
        &token,
        3,
        "events/poll",
        Some("task.events"),
        json!({ "name": "approval.events", "arguments": { "org": ORG } }),
        false,
        None,
    )
    .await;
    assert_eq!(mismatch_hdr.status(), reqwest::StatusCode::BAD_REQUEST);
    let mismatch_body: Value = mismatch_hdr.json().await.unwrap();
    assert_eq!(mismatch_body["error"]["code"], json!(-32020));

    // 3. Unknown event -> -32023 NotFound; foreign org -> -32024 Forbidden.
    let unknown: Value = post_mcp_2026(
        &fixture.mcp(),
        &token,
        4,
        "events/poll",
        Some("unknown.events"),
        json!({ "name": "unknown.events", "arguments": {} }),
        false,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    assert_eq!(unknown["error"]["code"], json!(-32023));
    assert_eq!(unknown["error"]["data"]["kind"], json!("event"));

    let forbidden: Value = post_mcp_2026(
        &fixture.mcp(),
        &token,
        5,
        "events/poll",
        Some("approval.events"),
        json!({ "name": "approval.events", "arguments": { "org": "other-org" } }),
        false,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    assert_eq!(forbidden["error"]["code"], json!(-32024));

    // 4. Create a task, bootstrap cursor (`cursor: null`), append events, test pagination + maxAgeMs.
    let created: Value = post_mcp_2026(
        &fixture.mcp(),
        &token,
        6,
        "tools/call",
        Some("task_create"),
        json!({
            "name": "task_create",
            "arguments": {
                "org": ORG, "project": PROJECT, "agent": AGENT,
                "operation": OPERATION, "input": { "text": "poll-me" },
                "idempotencyKey": "poll-task-1",
            }
        }),
        false,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    let task_id: TaskId = created["result"]["structuredContent"]["id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();

    // Start from now (`cursor: null`) -> empty events + head cursor.
    let boot: Value = post_mcp_2026(
        &fixture.mcp(),
        &token,
        7,
        "events/poll",
        Some("task.events"),
        json!({ "name": "task.events", "arguments": { "taskId": task_id }, "cursor": null }),
        false,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    assert_eq!(boot["result"]["events"], json!([]));
    assert_eq!(boot["result"]["hasMore"], json!(false));
    let head_cursor = boot["result"]["cursor"].as_str().unwrap().to_owned();

    // Append 3 events (1 old event 60s in the past, 2 fresh events).
    {
        let mut tx = fixture.store.engine_tx().await.unwrap();
        let mut old_ev = CloudEvent::new(
            format!("daimyo/{ORG}/{PROJECT}"),
            format!("tasks/{task_id}"),
            TASK_STATE_V1,
            0,
            json!({ "state": "running", "note": "old" }),
        );
        old_ev.time = chrono::Utc::now() - chrono::Duration::seconds(60);
        daimyo_store::task_events::append_progress(&mut tx, &task_id, old_ev, "daimyo.test")
            .await
            .unwrap();
        for i in 1..=2 {
            let ev = CloudEvent::new(
                format!("daimyo/{ORG}/{PROJECT}"),
                format!("tasks/{task_id}"),
                TASK_STATE_V1,
                0,
                json!({ "state": "running", "step": i }),
            );
            daimyo_store::task_events::append_progress(&mut tx, &task_id, ev, "daimyo.test")
                .await
                .unwrap();
        }
        tx.commit().await.unwrap();
    }

    // Poll with `maxAgeMs: 10_000` and `maxEvents: 1`: skips the 60s-old event (`truncated: true`),
    // returns step 1 with `hasMore: true`.
    let page1: Value = post_mcp_2026(
        &fixture.mcp(),
        &token,
        8,
        "events/poll",
        Some("task.events"),
        json!({
            "name": "task.events",
            "arguments": { "taskId": task_id },
            "cursor": head_cursor,
            "maxAgeMs": 10_000,
            "maxEvents": 1,
        }),
        false,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    assert_eq!(page1["result"]["truncated"], json!(true), "{page1}");
    assert_eq!(page1["result"]["hasMore"], json!(true), "{page1}");
    let evs1 = page1["result"]["events"].as_array().unwrap();
    assert_eq!(evs1.len(), 1);
    assert_eq!(evs1[0]["data"]["data"]["step"], json!(1));
    assert!(
        evs1[0].get("cursor").is_none(),
        "poll events omit per-item cursor"
    );

    // Second page returns step 2 with `hasMore: false`.
    let c1 = page1["result"]["cursor"].as_str().unwrap().to_owned();
    let page2: Value = post_mcp_2026(
        &fixture.mcp(),
        &token,
        9,
        "events/poll",
        Some("task.events"),
        json!({
            "name": "task.events",
            "arguments": { "taskId": task_id },
            "cursor": c1,
            "maxEvents": 10,
        }),
        false,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    assert_eq!(page2["result"]["hasMore"], json!(false));
    let evs2 = page2["result"]["events"].as_array().unwrap();
    assert_eq!(evs2.len(), 1);
    assert_eq!(evs2[0]["data"]["data"]["step"], json!(2));
}

#[tokio::test]
async fn mcp_events_stream_delivers_active_live_events_and_heartbeat_incrementally() {
    let cfg = McpWebhookConfig {
        stream_min_heartbeat: Duration::from_millis(50),
        ..McpWebhookConfig::default()
    };
    let fixture = Fixture::new(cfg, false).await;
    let token = fixture.token("alice");

    let created: Value = post_mcp_2026(
        &fixture.mcp(),
        &token,
        1,
        "tools/call",
        Some("task_create"),
        json!({
            "name": "task_create",
            "arguments": {
                "org": ORG, "project": PROJECT, "agent": AGENT,
                "operation": OPERATION, "input": { "text": "stream-me" },
                "idempotencyKey": "stream-task-1",
            }
        }),
        false,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    let task_id: TaskId = created["result"]["structuredContent"]["id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();

    // Open `events/stream` with 120ms heartbeat.
    let resp = post_mcp_2026(
        &fixture.mcp(),
        &token,
        "sub-req-42",
        "events/stream",
        Some("task.events"),
        json!({
            "name": "task.events",
            "arguments": { "taskId": task_id },
            "heartbeatMs": 120,
        }),
        false,
        None,
    )
    .await;
    assert_eq!(resp.status(), reqwest::StatusCode::OK);
    let ct = resp
        .headers()
        .get(reqwest::header::CONTENT_TYPE)
        .and_then(|v| v.to_str().ok())
        .unwrap_or_default();
    assert!(ct.starts_with("text/event-stream"), "{ct}");

    // Read SSE stream incrementally while connection remains open!
    let mut stream = resp.bytes_stream();
    let mut buf = String::new();
    let mut saw_active = false;
    let mut saw_live_event = false;
    let mut saw_heartbeat = false;
    let mut injected = false;

    let deadline = tokio::time::Instant::now() + Duration::from_secs(10);
    while !(saw_active && saw_live_event && saw_heartbeat) {
        let chunk = tokio::time::timeout_at(deadline, stream.next())
            .await
            .expect("SSE chunk arrived in time")
            .expect("stream stayed open")
            .expect("chunk ok");
        buf.push_str(&String::from_utf8_lossy(&chunk));

        for frame in parse_sse_json_frames(&buf) {
            let method = frame.get("method").and_then(Value::as_str);
            let sub_meta = frame.pointer("/params/_meta/io.modelcontextprotocol~1subscriptionId");
            if method == Some("notifications/events/active") && !saw_active {
                assert_eq!(sub_meta, Some(&json!("sub-req-42")));
                assert_eq!(frame["params"]["heartbeatMs"], json!(120));
                assert_eq!(frame["params"]["truncated"], json!(false));
                saw_active = true;
            } else if method == Some("notifications/events/event") && !saw_live_event {
                assert_eq!(sub_meta, Some(&json!("sub-req-42")));
                assert_eq!(frame["params"]["name"], json!("task.events"));
                assert_eq!(frame["params"]["data"]["data"]["hello"], json!("live"));
                assert!(frame["params"]["cursor"].is_string());
                saw_live_event = true;
            } else if method == Some("notifications/events/heartbeat") && !saw_heartbeat {
                assert_eq!(sub_meta, Some(&json!("sub-req-42")));
                assert!(frame["params"]["cursor"].is_string());
                saw_heartbeat = true;
            }
        }

        // Once active arrives, inject a live event into Postgres while the stream is open!
        if saw_active && !injected {
            injected = true;
            let mut tx = fixture.store.engine_tx().await.unwrap();
            let ev = CloudEvent::new(
                format!("daimyo/{ORG}/{PROJECT}"),
                format!("tasks/{task_id}"),
                TASK_STATE_V1,
                0,
                json!({ "hello": "live" }),
            );
            daimyo_store::task_events::append_progress(&mut tx, &task_id, ev, "daimyo.test")
                .await
                .unwrap();
            tx.commit().await.unwrap();
        }
    }
    // Dropping `stream` disconnects the client cleanly without hanging.
    drop(stream);
}

/// Self-signed PKI for local HTTPS webhook receiver tests.
struct TestPki {
    ca_pem: String,
    leaf: rustls::pki_types::CertificateDer<'static>,
    leaf_key: rustls::pki_types::PrivateKeyDer<'static>,
}

fn test_pki() -> TestPki {
    use rcgen::{
        BasicConstraints, CertificateParams, DnType, IsCa, Issuer, KeyPair, KeyUsagePurpose,
    };
    let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    ca_params.key_usages = vec![KeyUsagePurpose::KeyCertSign, KeyUsagePurpose::CrlSign];
    ca_params
        .distinguished_name
        .push(DnType::CommonName, "daimyo mcp webhook test CA");
    let ca_key = KeyPair::generate().unwrap();
    let ca = ca_params.self_signed(&ca_key).unwrap();
    let issuer = Issuer::new(ca_params, ca_key);
    let leaf_key = KeyPair::generate().unwrap();
    let leaf = CertificateParams::new(vec!["127.0.0.1".to_owned()])
        .unwrap()
        .signed_by(&leaf_key, &issuer)
        .unwrap();
    TestPki {
        ca_pem: ca.pem(),
        leaf: leaf.der().clone(),
        leaf_key: rustls::pki_types::PrivateKeyDer::Pkcs8(leaf_key.serialize_der().into()),
    }
}

#[derive(Clone, Debug)]
struct RecordedWebhookRequest {
    method: String,
    path: String,
    headers: HashMap<String, String>,
    body: Vec<u8>,
}

/// Local HTTPS webhook receiver supporting challenge echo, `/.well-known/mcp-webhook-receiver.json`,
/// and injectable status codes (e.g. `410 Gone`).
struct TestWebhookReceiver {
    port: u16,
    requests: Arc<Mutex<Vec<RecordedWebhookRequest>>>,
    next_event_status: Arc<Mutex<u16>>,
}

impl TestWebhookReceiver {
    fn spawn(pki: &TestPki) -> Self {
        let config = Arc::new(
            rustls::ServerConfig::builder_with_provider(Arc::new(
                rustls::crypto::aws_lc_rs::default_provider(),
            ))
            .with_safe_default_protocol_versions()
            .unwrap()
            .with_no_client_auth()
            .with_single_cert(vec![pki.leaf.clone()], pki.leaf_key.clone_key())
            .unwrap(),
        );
        let listener = StdListener::bind("127.0.0.1:0").unwrap();
        let port = listener.local_addr().unwrap().port();
        let requests = Arc::new(Mutex::new(Vec::new()));
        let next_event_status = Arc::new(Mutex::new(200u16));
        let log = Arc::clone(&requests);
        let status_override = Arc::clone(&next_event_status);

        std::thread::spawn(move || {
            for stream in listener.incoming() {
                let Ok(stream) = stream else { break };
                let config = Arc::clone(&config);
                let log = Arc::clone(&log);
                let status_override = Arc::clone(&status_override);
                std::thread::spawn(move || {
                    let Ok(conn) = rustls::ServerConnection::new(config) else {
                        return;
                    };
                    let mut tls = rustls::StreamOwned::new(conn, stream);
                    // Read HTTP/1.1 request head.
                    let mut head = Vec::new();
                    let mut byte = [0u8; 1];
                    while !head.ends_with(b"\r\n\r\n") {
                        match tls.read(&mut byte) {
                            Ok(1) => head.push(byte[0]),
                            _ => return,
                        }
                    }
                    let head_str = String::from_utf8_lossy(&head);
                    let mut lines = head_str.lines();
                    let req_line = lines.next().unwrap_or_default();
                    let mut parts = req_line.split_whitespace();
                    let method = parts.next().unwrap_or_default().to_owned();
                    let path = parts.next().unwrap_or_default().to_owned();
                    let mut headers = HashMap::new();
                    for line in lines {
                        if let Some((k, v)) = line.split_once(':') {
                            headers.insert(k.trim().to_ascii_lowercase(), v.trim().to_owned());
                        }
                    }
                    let content_len: usize = headers
                        .get("content-length")
                        .and_then(|v| v.parse().ok())
                        .unwrap_or(0);
                    let mut body = vec![0u8; content_len];
                    if content_len > 0 && tls.read_exact(&mut body).is_err() {
                        return;
                    }

                    log.lock().unwrap().push(RecordedWebhookRequest {
                        method: method.clone(),
                        path: path.clone(),
                        headers: headers.clone(),
                        body: body.clone(),
                    });

                    let (status, resp_body) =
                        if method == "GET" && path == "/.well-known/mcp-webhook-receiver.json" {
                            (
                                "200 OK",
                                serde_json::to_vec(&json!({ "receivers": ["/wellknown-hook"] }))
                                    .unwrap(),
                            )
                        } else if let Ok(json_body) = serde_json::from_slice::<Value>(&body)
                            && json_body.get("type") == Some(&json!("verification"))
                        {
                            let challenge = json_body["challenge"].as_str().unwrap_or_default();
                            (
                                "200 OK",
                                serde_json::to_vec(&json!({ "challenge": challenge })).unwrap(),
                            )
                        } else {
                            let code = *status_override.lock().unwrap();
                            let line = match code {
                                410 => "410 Gone",
                                413 => "413 Payload Too Large",
                                500 => "500 Internal Server Error",
                                _ => "200 OK",
                            };
                            (line, b"{}".to_vec())
                        };

                    let resp = format!(
                        "HTTP/1.1 {status}\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                        resp_body.len()
                    );
                    let _ = tls.write_all(resp.as_bytes());
                    let _ = tls.write_all(&resp_body);
                    tls.conn.send_close_notify();
                    let _ = tls.flush();
                });
            }
        });

        Self {
            port,
            requests,
            next_event_status,
        }
    }

    fn url(&self, path: &str) -> String {
        format!("https://127.0.0.1:{}{path}", self.port)
    }

    fn take_requests(&self) -> Vec<RecordedWebhookRequest> {
        std::mem::take(&mut *self.requests.lock().unwrap())
    }

    fn set_event_status(&self, code: u16) {
        *self.next_event_status.lock().unwrap() = code;
    }
}

fn verify_standard_webhook_sig(req: &RecordedWebhookRequest, secret: &str) -> bool {
    let id = req
        .headers
        .get("webhook-id")
        .map(String::as_str)
        .unwrap_or("");
    let ts = req
        .headers
        .get("webhook-timestamp")
        .map(String::as_str)
        .unwrap_or("");
    let sig_header = req
        .headers
        .get("webhook-signature")
        .map(String::as_str)
        .unwrap_or("");
    let raw_key = base64::engine::general_purpose::STANDARD
        .decode(secret.strip_prefix("whsec_").unwrap())
        .unwrap();
    let mut mac = Hmac::<Sha256>::new_from_slice(&raw_key).unwrap();
    mac.update(format!("{id}.{ts}.").as_bytes());
    mac.update(&req.body);
    let expected = format!(
        "v1,{}",
        base64::engine::general_purpose::STANDARD.encode(mac.finalize().into_bytes())
    );
    sig_header.split_whitespace().any(|s| s == expected)
}

#[tokio::test]
async fn mcp_events_webhooks_ssrf_challenge_wellknown_delivery_rotation_410_and_unsubscribe() {
    let pki = test_pki();
    let receiver = TestWebhookReceiver::spawn(&pki);
    let secret1 = format!(
        "whsec_{}",
        base64::engine::general_purpose::STANDARD.encode([0x11u8; 32])
    );
    let secret2 = format!(
        "whsec_{}",
        base64::engine::general_purpose::STANDARD.encode([0x22u8; 32])
    );

    // 1. Default strict SSRF protection rejects 127.0.0.1 with CallbackEndpointError (-32027).
    let strict = Fixture::new(McpWebhookConfig::default(), false).await;
    let strict_token = strict.token("alice");
    let ssrf_err: Value = post_mcp_2026(
        &strict.mcp(),
        &strict_token,
        1,
        "events/subscribe",
        Some("approval.events"),
        json!({
            "name": "approval.events",
            "arguments": { "org": ORG },
            "delivery": {
                "mode": "webhook",
                "url": receiver.url("/hook"),
                "secret": secret1,
            }
        }),
        false,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    assert_eq!(ssrf_err["error"]["code"], json!(-32027), "{ssrf_err}");
    assert_eq!(
        ssrf_err["error"]["data"]["reason"],
        json!("connection_refused")
    );
    assert!(
        receiver.take_requests().is_empty(),
        "SSRF-blocked request must never connect to loopback"
    );

    // 2. With private hosts allowed + test CA trusted, test full webhook lifecycle!
    let cfg = McpWebhookConfig {
        allow_private_hosts: true,
        extra_ca_pem: Some(pki.ca_pem.into_bytes()),
        ..McpWebhookConfig::default()
    };
    let fixture = Fixture::new(cfg, false).await;
    let token = fixture.token("alice");

    // Create a task to subscribe to.
    let created: Value = post_mcp_2026(
        &fixture.mcp(),
        &token,
        2,
        "tools/call",
        Some("task_create"),
        json!({
            "name": "task_create",
            "arguments": {
                "org": ORG, "project": PROJECT, "agent": AGENT,
                "operation": OPERATION, "input": { "text": "webhook-task" },
                "idempotencyKey": "webhook-task-1",
            }
        }),
        false,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    let task_id: TaskId = created["result"]["structuredContent"]["id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();

    // Subscribe to `/hook`: undergoes signed challenge verification!
    let sub1: Value = post_mcp_2026(
        &fixture.mcp(),
        &token,
        3,
        "events/subscribe",
        Some("task.events"),
        json!({
            "name": "task.events",
            "arguments": { "taskId": task_id },
            "delivery": {
                "mode": "webhook",
                "url": receiver.url("/hook"),
                "secret": secret1,
            },
            "ttlMs": 120_000,
        }),
        false,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    assert_eq!(sub1["result"]["resultType"], json!("complete"), "{sub1}");
    let sub_id = sub1["result"]["id"].as_str().unwrap().to_owned();
    assert!(sub_id.starts_with("sub_"), "{sub_id}");
    assert!(sub1["result"]["refreshBefore"].is_string());
    assert!(sub1["result"].get("deliveryStatus").is_none());

    let ver_reqs = receiver.take_requests();
    let challenge_req = ver_reqs
        .iter()
        .find(|r| r.method == "POST" && r.path == "/hook")
        .expect("signed challenge POST received");
    assert!(verify_standard_webhook_sig(challenge_req, &secret1));
    assert_eq!(
        challenge_req
            .headers
            .get("x-mcp-subscription-id")
            .map(String::as_str),
        Some(sub_id.as_str())
    );

    // Append event #1 and drive the webhook worker!
    {
        let mut tx = fixture.store.engine_tx().await.unwrap();
        let ev = CloudEvent::new(
            format!("daimyo/{ORG}/{PROJECT}"),
            format!("tasks/{task_id}"),
            TASK_STATE_V1,
            0,
            json!({ "delivery": 1 }),
        );
        daimyo_store::task_events::append_progress(&mut tx, &task_id, ev, "daimyo.test")
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    fixture
        .worker
        .poll_once()
        .await
        .expect("poll_once succeeds");
    let delivered = receiver.take_requests();
    assert_eq!(delivered.len(), 1, "expected 1 webhook event delivery");
    assert!(verify_standard_webhook_sig(&delivered[0], &secret1));
    assert_eq!(
        delivered[0]
            .headers
            .get("x-mcp-subscription-id")
            .map(String::as_str),
        Some(sub_id.as_str())
    );
    let ev_json: Value = serde_json::from_slice(&delivered[0].body).unwrap();
    assert_eq!(ev_json["name"], json!("task.events"));
    assert_eq!(ev_json["data"]["data"]["delivery"], json!(1));
    assert!(ev_json["cursor"].is_string());

    // Refresh subscription with secret rotation (`secret2`) and `ttlMs: null` (no-expiry).
    let sub2: Value = post_mcp_2026(
        &fixture.replica_mcp(),
        &token,
        4,
        "events/subscribe",
        Some("task.events"),
        json!({
            "name": "task.events",
            "arguments": { "taskId": task_id },
            "delivery": {
                "mode": "webhook",
                "url": receiver.url("/hook"),
                "secret": secret2,
            },
            "ttlMs": null,
        }),
        false,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    assert_eq!(sub2["result"]["id"], json!(sub_id));
    assert_eq!(sub2["result"]["refreshBefore"], Value::Null);
    assert_eq!(sub2["result"]["deliveryStatus"]["active"], json!(true));
    assert!(sub2["result"]["deliveryStatus"]["lastDeliveryAt"].is_string());

    // Append event #2: delivery MUST be dual-signed with BOTH `secret2` and `secret1`!
    {
        let mut tx = fixture.store.engine_tx().await.unwrap();
        let ev = CloudEvent::new(
            format!("daimyo/{ORG}/{PROJECT}"),
            format!("tasks/{task_id}"),
            TASK_STATE_V1,
            0,
            json!({ "delivery": 2 }),
        );
        daimyo_store::task_events::append_progress(&mut tx, &task_id, ev, "daimyo.test")
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    fixture
        .worker
        .poll_once()
        .await
        .expect("poll_once succeeds");
    let dual = receiver.take_requests();
    assert_eq!(dual.len(), 1);
    assert!(verify_standard_webhook_sig(&dual[0], &secret2));
    assert!(verify_standard_webhook_sig(&dual[0], &secret1));

    // Event #3 returns `410 Gone` (non-retryable): watermark advances without error/suspension!
    receiver.set_event_status(410);
    {
        let mut tx = fixture.store.engine_tx().await.unwrap();
        let ev = CloudEvent::new(
            format!("daimyo/{ORG}/{PROJECT}"),
            format!("tasks/{task_id}"),
            TASK_STATE_V1,
            0,
            json!({ "delivery": 3 }),
        );
        daimyo_store::task_events::append_progress(&mut tx, &task_id, ev, "daimyo.test")
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    fixture
        .worker
        .poll_once()
        .await
        .expect("poll_once succeeds");
    let gone = receiver.take_requests();
    assert_eq!(gone.len(), 1);
    // A second pass must NOT retry event #3, and DB row stays active with no lastError.
    fixture
        .worker
        .poll_once()
        .await
        .expect("poll_once succeeds");
    assert!(
        receiver.take_requests().is_empty(),
        "410 must not be retried"
    );
    {
        let mut tx = fixture.store.engine_tx().await.unwrap();
        let row = daimyo_store::mcp_subscriptions::get(&mut tx, &sub_id)
            .await
            .unwrap()
            .unwrap();
        assert!(row.active);
        assert!(row.last_error.is_none());
    }

    // 3. `/.well-known/mcp-webhook-receiver.json` authorizes `/wellknown-hook` without challenge POST!
    receiver.set_event_status(200);
    let wk_sub: Value = post_mcp_2026(
        &fixture.mcp(),
        &token,
        5,
        "events/subscribe",
        Some("task.events"),
        json!({
            "name": "task.events",
            "arguments": { "taskId": task_id },
            "delivery": {
                "mode": "webhook",
                "url": receiver.url("/wellknown-hook"),
                "secret": secret1,
            }
        }),
        false,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    assert_eq!(
        wk_sub["result"]["resultType"],
        json!("complete"),
        "{wk_sub}"
    );
    let wk_reqs = receiver.take_requests();
    assert!(
        wk_reqs
            .iter()
            .any(|r| r.method == "GET" && r.path == "/.well-known/mcp-webhook-receiver.json"),
        "expected well-known GET: {wk_reqs:?}"
    );
    assert!(
        !wk_reqs
            .iter()
            .any(|r| r.method == "POST" && r.path == "/wellknown-hook"),
        "well-known match must skip challenge POST: {wk_reqs:?}"
    );

    // 4. `events/unsubscribe` removes the subscription; repeating returns -32023 NotFound.
    let unsub: Value = post_mcp_2026(
        &fixture.mcp(),
        &token,
        6,
        "events/unsubscribe",
        Some("task.events"),
        json!({
            "name": "task.events",
            "arguments": { "taskId": task_id },
            "delivery": { "url": receiver.url("/hook") },
        }),
        false,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    assert_eq!(unsub["result"]["resultType"], json!("complete"), "{unsub}");

    let unsub_again: Value = post_mcp_2026(
        &fixture.mcp(),
        &token,
        7,
        "events/unsubscribe",
        Some("task.events"),
        json!({
            "name": "task.events",
            "arguments": { "taskId": task_id },
            "delivery": { "url": receiver.url("/hook") },
        }),
        false,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    assert_eq!(unsub_again["error"]["code"], json!(-32023));
    assert_eq!(unsub_again["error"]["data"]["kind"], json!("subscription"));
}

#[tokio::test]
async fn mcp_events_poll_covers_session_workflow_and_approval_with_assignee_filter() {
    let fixture = Fixture::new(McpWebhookConfig::default(), true).await;
    let token = fixture.token("alice");

    // 1. `workflow.events`: start a script workflow and verify its run events appear in poll.
    let wf: Value = post_mcp_2026(
        &fixture.mcp(),
        &token,
        1,
        "tools/call",
        Some("workflow_run_script"),
        json!({
            "name": "workflow_run_script",
            "arguments": {
                "org": ORG, "project": PROJECT, "source": "return {};",
                "name": "events-wf-poll",
            }
        }),
        false,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    let wf_run_id = wf["result"]["structuredContent"]["id"]
        .as_str()
        .expect("workflow run id")
        .to_owned();

    // Bootstrap cursor at head, then cancel the workflow so a new run event is emitted.
    let wf_boot: Value = post_mcp_2026(
        &fixture.mcp(),
        &token,
        2,
        "events/poll",
        Some("workflow.events"),
        json!({
            "name": "workflow.events",
            "arguments": { "workflowRunId": wf_run_id },
            "cursor": null,
        }),
        false,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    let wf_cursor = wf_boot["result"]["cursor"].as_str().unwrap().to_owned();

    // Cancel workflow via `tasks/cancel` to trigger a workflow run state outbox event.
    let wf_task_id = format!("wf:{wf_run_id}");
    let _ = post_mcp_2026(
        &fixture.mcp(),
        &token,
        3,
        "tasks/cancel",
        Some(&wf_task_id),
        json!({ "taskId": wf_task_id }),
        true,
        None,
    )
    .await;

    let wf_poll: Value = post_mcp_2026(
        &fixture.mcp(),
        &token,
        4,
        "events/poll",
        Some("workflow.events"),
        json!({
            "name": "workflow.events",
            "arguments": { "workflowRunId": wf_run_id },
            "cursor": wf_cursor,
        }),
        false,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    let wf_events = wf_poll["result"]["events"].as_array().unwrap();
    assert!(
        !wf_events.is_empty(),
        "expected canceled workflow event in poll: {wf_poll}"
    );
    assert_eq!(wf_events[0]["name"], json!("workflow.events"));
    assert_eq!(wf_events[0]["data"]["data"]["state"], json!("canceled"));

    // 2. `approval.events` with `assignee` filter (`me` vs other user).
    let app_boot: Value = post_mcp_2026(
        &fixture.mcp(),
        &token,
        5,
        "events/poll",
        Some("approval.events"),
        json!({
            "name": "approval.events",
            "arguments": { "org": ORG, "assignee": "me" },
            "cursor": null,
        }),
        false,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    let app_cursor = app_boot["result"]["cursor"].as_str().unwrap().to_owned();

    // Insert two approvals (one assigned to alice, one assigned to bob) + their outbox events.
    let alice_app_id = ulid::Ulid::generate().to_string();
    let bob_app_id = ulid::Ulid::generate().to_string();
    {
        let mut tx = fixture.store.engine_tx().await.unwrap();
        for (id, assignee) in [(&alice_app_id, "user:alice"), (&bob_app_id, "user:bob")] {
            daimyo_store::approvals::insert(
                &mut tx,
                &daimyo_store::approvals::NewApproval {
                    id: id.clone(),
                    org: ORG.to_owned(),
                    project: PROJECT.to_owned(),
                    workflow_run_id: wf_run_id.clone(),
                    step_path: "step".to_owned(),
                    title: format!("Approval for {assignee}"),
                    description: None,
                    assignees: vec![assignee.to_owned()],
                    form: json!({}),
                    decisions: vec!["approve".to_owned(), "deny".to_owned()],
                    expires_at: None,
                },
            )
            .await
            .unwrap();
            let ce = CloudEvent::new(
                format!("daimyo/{ORG}/{PROJECT}"),
                format!("approvals/{id}"),
                daimyo_types::events::APPROVAL_V1,
                1,
                json!({
                    "id": id,
                    "kind": "workflow",
                    "workflowRunId": wf_run_id,
                    "stepPath": "step",
                    "state": "open",
                    "decision": null,
                }),
            );
            daimyo_store::outbox::insert(
                &mut tx,
                ORG,
                &format!("daimyo.{ORG}.approvals.{id}"),
                &serde_json::to_value(&ce).unwrap(),
            )
            .await
            .unwrap();
        }
        tx.commit().await.unwrap();
    }

    let app_poll: Value = post_mcp_2026(
        &fixture.mcp(),
        &token,
        6,
        "events/poll",
        Some("approval.events"),
        json!({
            "name": "approval.events",
            "arguments": { "org": ORG, "assignee": "me" },
            "cursor": app_cursor,
        }),
        false,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    let app_events = app_poll["result"]["events"].as_array().unwrap();
    assert_eq!(
        app_events.len(),
        1,
        "only alice's approval returned: {app_poll}"
    );
    assert_eq!(app_events[0]["data"]["data"]["id"], json!(alice_app_id));

    // 3. `session.events`: create session, bootstrap cursor, send turn, poll session events.
    let session: Value = post_mcp_2026(
        &fixture.mcp(),
        &token,
        7,
        "tools/call",
        Some("session_create"),
        json!({
            "name": "session_create",
            "arguments": {
                "org": ORG, "project": PROJECT, "agent": AGENT, "operation": OPERATION
            }
        }),
        false,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    let session_id = session["result"]["structuredContent"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let sess_boot: Value = post_mcp_2026(
        &fixture.mcp(),
        &token,
        8,
        "events/poll",
        Some("session.events"),
        json!({
            "name": "session.events",
            "arguments": { "sessionId": session_id },
            "cursor": null,
        }),
        false,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    let sess_cursor = sess_boot["result"]["cursor"].as_str().unwrap().to_owned();

    let _ = post_mcp_2026(
        &fixture.mcp(),
        &token,
        9,
        "tools/call",
        Some("session_send"),
        json!({
            "name": "session_send",
            "arguments": {
                "sessionId": session_id,
                "input": { "text": "hello session events" },
                "wait": true,
            }
        }),
        false,
        None,
    )
    .await;

    let sess_poll: Value = post_mcp_2026(
        &fixture.mcp(),
        &token,
        10,
        "events/poll",
        Some("session.events"),
        json!({
            "name": "session.events",
            "arguments": { "sessionId": session_id },
            "cursor": sess_cursor,
        }),
        false,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    let sess_events = sess_poll["result"]["events"].as_array().unwrap();
    assert!(
        !sess_events.is_empty(),
        "expected session events after turn: {sess_poll}"
    );
    assert_eq!(sess_events[0]["name"], json!("session.events"));
}

#[tokio::test]
async fn mcp_webhook_suspension_reactivation_and_rls_isolation() {
    let pki = test_pki();
    let receiver = TestWebhookReceiver::spawn(&pki);
    let secret = format!(
        "whsec_{}",
        base64::engine::general_purpose::STANDARD.encode([0x55u8; 32])
    );

    let cfg = McpWebhookConfig {
        allow_private_hosts: true,
        extra_ca_pem: Some(pki.ca_pem.into_bytes()),
        suspend_after: Duration::ZERO,
        retry_base_backoff: Duration::ZERO,
        max_event_attempts: 5,
        ..McpWebhookConfig::default()
    };
    let fixture = Fixture::new(cfg, false).await;
    let token = fixture.token("alice");

    let created: Value = post_mcp_2026(
        &fixture.mcp(),
        &token,
        1,
        "tools/call",
        Some("task_create"),
        json!({
            "name": "task_create",
            "arguments": {
                "org": ORG, "project": PROJECT, "agent": AGENT,
                "operation": OPERATION, "input": { "text": "suspend-test" },
                "idempotencyKey": "suspend-task-1",
            }
        }),
        false,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    let task_id: TaskId = created["result"]["structuredContent"]["id"]
        .as_str()
        .unwrap()
        .parse()
        .unwrap();

    // Subscribe while receiver responds 200 to verification.
    let sub: Value = post_mcp_2026(
        &fixture.mcp(),
        &token,
        2,
        "events/subscribe",
        Some("task.events"),
        json!({
            "name": "task.events",
            "arguments": { "taskId": task_id },
            "delivery": {
                "mode": "webhook",
                "url": receiver.url("/suspend-hook"),
                "secret": secret,
            }
        }),
        false,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    let sub_id = sub["result"]["id"].as_str().unwrap().to_owned();
    receiver.take_requests();

    // Verify Postgres RLS isolates `mcp_event_subscriptions` by org_id!
    {
        let other_org = OrgName::new("other-org").unwrap();
        let mut other_tx = fixture.store.org_tx(&other_org).await.unwrap();
        assert!(
            daimyo_store::mcp_subscriptions::get(&mut other_tx, &sub_id)
                .await
                .unwrap()
                .is_none(),
            "RLS must hide subscription from another org"
        );
        drop(other_tx);

        let own_org = OrgName::new(ORG).unwrap();
        let mut own_tx = fixture.store.org_tx(&own_org).await.unwrap();
        assert!(
            daimyo_store::mcp_subscriptions::get(&mut own_tx, &sub_id)
                .await
                .unwrap()
                .is_some(),
            "RLS must expose subscription to its owning org"
        );
    }

    // Emit an event and make the receiver fail with HTTP 500 across two passes -> suspends!
    receiver.set_event_status(500);
    {
        let mut tx = fixture.store.engine_tx().await.unwrap();
        let ev = CloudEvent::new(
            format!("daimyo/{ORG}/{PROJECT}"),
            format!("tasks/{task_id}"),
            TASK_STATE_V1,
            0,
            json!({ "boom": true }),
        );
        daimyo_store::task_events::append_progress(&mut tx, &task_id, ev, "daimyo.test")
            .await
            .unwrap();
        tx.commit().await.unwrap();
    }
    fixture.worker.poll_once().await.unwrap();
    fixture.worker.poll_once().await.unwrap();
    {
        let mut tx = fixture.store.engine_tx().await.unwrap();
        let row = daimyo_store::mcp_subscriptions::get(&mut tx, &sub_id)
            .await
            .unwrap()
            .unwrap();
        assert!(!row.active, "sustained 500s must suspend subscription");
        assert_eq!(row.last_error.as_deref(), Some("http_5xx"));
        assert!(row.failed_since.is_some());
    }

    // Refreshing the suspended subscription reports `deliveryStatus.active == false`
    // and reactivates it in Postgres!
    receiver.set_event_status(200);
    let refreshed: Value = post_mcp_2026(
        &fixture.mcp(),
        &token,
        3,
        "events/subscribe",
        Some("task.events"),
        json!({
            "name": "task.events",
            "arguments": { "taskId": task_id },
            "delivery": {
                "mode": "webhook",
                "url": receiver.url("/suspend-hook"),
                "secret": secret,
            }
        }),
        false,
        None,
    )
    .await
    .json()
    .await
    .unwrap();
    assert_eq!(
        refreshed["result"]["deliveryStatus"]["active"],
        json!(false)
    );
    assert_eq!(
        refreshed["result"]["deliveryStatus"]["lastError"],
        json!("http_5xx")
    );
    assert!(refreshed["result"]["deliveryStatus"]["failedSince"].is_string());

    // After reactivation, the worker delivers the pending event cleanly!
    receiver.take_requests();
    fixture.worker.poll_once().await.unwrap();
    let delivered = receiver.take_requests();
    assert_eq!(delivered.len(), 1);
    let body: Value = serde_json::from_slice(&delivered[0].body).unwrap();
    assert_eq!(body["data"]["data"]["boom"], json!(true));
}
