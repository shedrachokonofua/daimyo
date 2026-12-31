//! Server-level workflow tests: webhooks, triggers, approvals (§11, §12, §14.1).
//!
//! The fixture serves the same in-process OIDC issuer as `api.rs`, wires the
//! workflow services with a scripted task launcher, and drives the trigger
//! consumer in-process: `POST` a signed CI webhook → the staging-attack
//! workflow runs → two approvals → resolve one `accept` and one `reject`
//! through the API → the workflow is `succeeded` with exactly one `file-issue`
//! task.
//!
//! These need the dev stack: `DAIMYO_TEST_DATABASE_URL`,
//! `DAIMYO_TEST_NATS_URL` and `DAIMYO_TEST_S3_URL`. Each test migrates its own
//! database and consumes its own org.

use std::collections::HashMap;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode};
use axum::{Router, routing::get};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use daimyo_api::{ApiState, StoreAuthz, WorkflowSetup, router};
use daimyo_broker::{Broker, BrokerConfig, LiteLlm, StaticSecrets};
use daimyo_engine::{EngineConfig, EngineDeps};
use daimyo_events::{NatsConfig, NatsConn, NatsRouter, ensure_streams};
use daimyo_identity::{LocalSigner, Signer, TaskTokenIssuer};
use daimyo_launcher::FakeBackend;
use daimyo_store::Store;
use daimyo_types::ids::{OrgName, TaskId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use daimyo_types::task::TaskState;
use http_body_util::BodyExt;
use p256::ecdsa::SigningKey;
use serde_json::{Value, json};
use tower::ServiceExt;
use url::Url;

/// The project the workflow and agents belong to.
const PROJECT: &str = "siege";
/// The workflow under test.
const WORKFLOW: &str = "staging-attack";
/// The webhook the CI posts to.
const WEBHOOK: &str = "ci";
/// The HMAC secret the fixture signs with.
const WEBHOOK_SECRET: &str = "ci-shared-secret";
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
    base: Url,
    key: SigningKey,
}

impl TestIssuer {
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

struct IssuerState {
    key: SigningKey,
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
            "x": URL_SAFE_NO_PAD.encode(point.x().unwrap()),
            "y": URL_SAFE_NO_PAD.encode(point.y().unwrap()),
        }]
    }))
}

/// A scripted launcher: `start_task` is idempotent on the key and completes
/// the task with the operation's scripted output immediately.
struct ScriptedLauncher {
    inner: Mutex<ScriptedInner>,
}

struct ScriptedInner {
    outputs: HashMap<String, Value>,
    tasks: HashMap<String, (TaskState, Value)>,
    by_key: HashMap<String, String>,
    starts: Vec<String>,
    /// Operations whose next start yields a failed task.
    fail_next: Vec<String>,
    /// Operations whose tasks stay running until the test ends them.
    held: Vec<String>,
    /// The failure reason a failed task recorded, by task id.
    failures: HashMap<String, String>,
}

impl ScriptedLauncher {
    fn new(outputs: &[(&str, Value)]) -> Arc<Self> {
        Arc::new(Self {
            inner: Mutex::new(ScriptedInner {
                outputs: outputs
                    .iter()
                    .map(|(key, value)| ((*key).to_owned(), value.clone()))
                    .collect(),
                tasks: HashMap::new(),
                by_key: HashMap::new(),
                starts: Vec::new(),
                fail_next: Vec::new(),
                held: Vec::new(),
                failures: HashMap::new(),
            }),
        })
    }

    /// The next start of `operation` yields a failed task.
    fn fail_next(&self, operation: &str) {
        let mut inner = self.inner.lock().expect("lock");
        inner.fail_next.push(operation.to_owned());
    }

    fn hold(&self, operation: &str) {
        let mut inner = self.inner.lock().expect("lock");
        inner.held.push(operation.to_owned());
    }

    fn set_output(&self, operation: &str, output: Value) {
        let mut inner = self.inner.lock().expect("lock");
        inner.outputs.insert(operation.to_owned(), output);
    }

    fn fail_with(&self, task: &str, message: &str) {
        let mut inner = self.inner.lock().expect("lock");
        if let Some(existing) = inner.tasks.get_mut(task) {
            existing.0 = TaskState::Failed;
        }
        inner.failures.insert(task.to_owned(), message.to_owned());
    }

    fn starts(self: &Arc<Self>) -> Vec<String> {
        self.inner.lock().expect("lock").starts.clone()
    }
}

#[async_trait::async_trait]
impl daimyo_workflow::TaskLauncher for ScriptedLauncher {
    async fn start_task(
        &self,
        _principal: &Principal,
        req: daimyo_workflow::CreateTaskRequest,
    ) -> Result<daimyo_workflow::TaskRef, Problem> {
        let mut inner = self.inner.lock().expect("lock");
        if let Some(existing) = inner.by_key.get(&req.idempotency_key) {
            return Ok(daimyo_workflow::TaskRef {
                id: existing.parse().expect("task id"),
            });
        }
        let id = TaskId::generate();
        let key = format!("{}/{}", req.agent, req.operation);
        let output = inner.outputs.get(&key).cloned().unwrap_or(Value::Null);
        let state = if let Some(at) = inner.fail_next.iter().position(|op| *op == key) {
            inner.fail_next.remove(at);
            TaskState::Failed
        } else if inner.held.contains(&key) {
            TaskState::Running
        } else {
            TaskState::Succeeded
        };
        inner.tasks.insert(id.to_string(), (state, output));
        inner
            .by_key
            .insert(req.idempotency_key.clone(), id.to_string());
        inner
            .starts
            .push(format!("{} {}", req.operation, req.idempotency_key));
        Ok(daimyo_workflow::TaskRef { id })
    }

    async fn task_state(&self, task: &TaskId) -> Result<daimyo_workflow::TaskSnapshot, Problem> {
        let inner = self.inner.lock().expect("lock");
        let existing = inner
            .tasks
            .get(task.as_str())
            .ok_or_else(|| Problem::new(ProblemKind::NotFound))?;
        Ok(daimyo_workflow::TaskSnapshot {
            state: existing.0,
            value: Some(existing.1.clone()),
            failure_message: inner.failures.get(task.as_str()).cloned(),
            failure_reason: None,
        })
    }

    async fn cancel_task(&self, _principal: &Principal, task: &TaskId) -> Result<(), Problem> {
        let mut inner = self.inner.lock().expect("lock");
        if let Some(existing) = inner.tasks.get_mut(task.as_str())
            && !existing.0.is_terminal()
        {
            existing.0 = TaskState::Canceled;
        }
        Ok(())
    }
}

/// An org name unique to this test, so its streams never collide.
fn unique_org() -> OrgName {
    let suffix = ulid::Ulid::generate()
        .to_string()
        .to_lowercase()
        .chars()
        .filter(|c| c.is_ascii_lowercase() || c.is_ascii_digit())
        .take(20)
        .collect::<String>();
    OrgName::new(format!("t{suffix}")).expect("org parses")
}

/// A test fixture: a router, a store, a token minter, a launcher and a consumer.
struct Fixture {
    app: Router,
    store: Store,
    issuer: TestIssuer,
    org: OrgName,
    launcher: Arc<ScriptedLauncher>,
    deps: Arc<daimyo_workflow::WorkflowDeps>,
    nats: NatsRouter,
}

impl Fixture {
    /// The fixture the workflow tests run against: the org carries the
    /// workflow and approval permits as policies.
    async fn new() -> Self {
        Self::seeded(true).await
    }

    /// The fixture with no org `Policy`: the baseline alone answers.
    async fn plain() -> Self {
        Self::seeded(false).await
    }

    async fn seeded(org_policies: bool) -> Self {
        let admin = database_url();
        let database = daimyo_store::create_test_database(&admin)
            .await
            .expect("a test database is created");
        Store::migrate(&database).await.expect("migrations apply");
        let store = Store::connect(&api_url(&database), &engine_url(&database))
            .await
            .expect("the store connects");

        let issuer = TestIssuer::spawn().await;
        let org = unique_org();
        let signer: Arc<dyn Signer> = Arc::new(LocalSigner::generate([org.clone()]));
        let task_issuer = Arc::new(TaskTokenIssuer::new(
            Url::parse(BASE_URL).unwrap(),
            signer.clone(),
        ));
        seed(&store, issuer.url(), &org, org_policies).await;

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
        ensure_streams(nats.for_org(&org), &org)
            .await
            .expect("streams exist");
        let launcher = ScriptedLauncher::new(&[
            (
                "siege/attack",
                json!({"findings": [{"title": "xss"}, {"title": "sqli"}]}),
            ),
            ("siege/file-issue", json!({"issue": "#7"})),
        ]);
        let deps = Arc::new(daimyo_workflow::WorkflowDeps {
            store: store.share(),
            tasks: launcher.clone(),
            replica_id: "test".to_owned(),
            secrets: Arc::new(StaticSecrets::new()),
            http: daimyo_workflow::default_call_http_client(),
            task_issuer: None,
        });

        let broker = Arc::new(Broker::new(
            Arc::new(LiteLlm::new(
                Url::parse("http://127.0.0.1:4000").unwrap(),
                daimyo_types::grants::SecretString::new("sk-dev-placeholder-not-used"),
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
        let engine_deps = Arc::new(EngineDeps {
            store: store.share(),
            live: None,
            backend: Arc::new(FakeBackend::new()),
            broker,
            archive: Some(Arc::new(daimyo_archive::TaskArchive::new(
                daimyo_archive::ObjectStores::new(&daimyo_archive::StorageConfig::from_env()),
            ))),
            metrics: daimyo_engine::Metrics::new(),
            a2a_http: reqwest::Client::new(),
            authz: Arc::new(daimyo_api::BaselineAuthz),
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
        let secrets = Arc::new(StaticSecrets::new().insert(
            format!("orgs/{org}/webhooks/{WEBHOOK}"),
            "token",
            WEBHOOK_SECRET,
        ));
        let state = ApiState::new(
            engine_deps,
            signer.clone(),
            nats.clone(),
            Url::parse(BASE_URL).unwrap(),
            sandbox,
            WorkflowSetup {
                deps: deps.clone(),
                authz: Arc::new(StoreAuthz::new(store.share())),
                secrets,
            },
            None,
        )
        .await
        .expect("the api state builds");
        Self {
            app: router(state),
            store,
            issuer,
            org,
            launcher,
            deps,
            nats,
        }
    }

    async fn call(&self, request: Request<Body>) -> axum::response::Response {
        self.app
            .clone()
            .oneshot(request)
            .await
            .expect("the router answers")
    }

    fn token(&self, user: &str, groups: &[&str]) -> String {
        self.issuer.token(user, groups)
    }

    fn consumer(&self) -> daimyo_workflow::TriggerConsumer {
        daimyo_workflow::TriggerConsumer::new(
            self.deps.clone(),
            Arc::new(StoreAuthz::new(self.store.share())),
            self.nats.clone(),
        )
    }

    /// Polls the trigger consumer until `want` messages are fetched in total.
    async fn drain_triggers(&self, consumer: &daimyo_workflow::TriggerConsumer, want: usize) {
        let org = self.org.clone();
        tokio::time::timeout(Duration::from_secs(20), async {
            let mut fetched = 0;
            while fetched < want {
                fetched += consumer.poll_org(&org).await.expect("poll");
                tokio::task::yield_now().await;
            }
        })
        .await
        .expect("messages arrive");
    }

    /// Advances the workflow run to the state its inputs determine, without
    /// waiting for terminality (approvals may still be open).
    async fn advance(&self, id: &str) {
        daimyo_workflow::advance_until_idle(&self.deps, id)
            .await
            .expect("advance");
    }

    async fn settle(&self, id: &str) -> String {
        for _ in 0..16 {
            daimyo_workflow::advance_until_idle(&self.deps, id)
                .await
                .expect("advance");
            let mut tx = self.store.engine_tx().await.expect("tx");
            let row = daimyo_store::workflow_runs::get(&mut tx, id)
                .await
                .expect("get")
                .expect("row");
            if row.state.is_terminal() {
                return row.state.as_str().to_owned();
            }
        }
        panic!("workflow run {id} did not settle");
    }
}

/// Seeds the org (with a `ci` HMAC webhook), the workflow and approval permits
/// when `org_policies` is set, and the staging-attack workflow with its form
/// inlined.
async fn seed(store: &Store, issuer: &Url, org: &OrgName, org_policies: bool) {
    let mut tx = store.org_tx(org).await.expect("an org transaction");
    daimyo_store::orgs::upsert(
        &mut tx,
        org.as_str(),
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
            "webhooks": [{
                "name": WEBHOOK,
                "verify": { "hmacSha256": { "secret": format!("orgs/{org}/webhooks/{WEBHOOK}") } },
            }],
        }),
        1,
    )
    .await
    .expect("the org is written");
    // One row per permit: a policy text holds a single Cedar policy, the way
    // the controller mirrors one `Policy` resource per row (§7.4). The plain
    // fixture seeds none, so the baseline alone answers.
    let policies: &[(&str, &str)] = if org_policies {
        &[
            (
                "workflow-start",
                r#"permit(principal, action == Action::"workflow::start", resource is Workflow);"#,
            ),
            (
                "workflow-read",
                r#"permit(principal, action == Action::"workflow::read", resource is WorkflowRun);"#,
            ),
            (
                "workflow-cancel",
                r#"permit(principal, action == Action::"workflow::cancel", resource is WorkflowRun);"#,
            ),
            (
                "approval-read",
                r#"permit(principal, action == Action::"approval::read", resource is Approval);"#,
            ),
            (
                "approval-resolve",
                r#"permit(principal, action == Action::"approval::resolve", resource is Approval);"#,
            ),
        ]
    } else {
        &[]
    };
    for &(name, text) in policies {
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
        .expect("the policy is written");
    }
    tx.commit().await.expect("the org transaction commits");

    // The §11.2 staging-attack workflow, with the triage form inlined (the
    // controller inlines `configmap://` forms at mirror time).
    let mut tx = store.engine_tx().await.expect("a workflow transaction");
    daimyo_store::workflows::upsert(
        &mut tx,
        org.as_str(),
        PROJECT,
        WORKFLOW,
        &json!({
            "project": PROJECT,
            "input": {"schema": {"type": "object", "required": ["product", "stagingUrl", "sha"],
                "properties": {"product": {"type": "string"}, "stagingUrl": {"type": "string"}, "sha": {"type": "string"}}}},
            "triggers": [{
                "subject": format!("daimyo.{org}.ext.{WEBHOOK}"),
                "filter": "event.data.status == \"smoke_passed\"",
                "input": "{\"product\": event.data.product, \"stagingUrl\": event.data.url, \"sha\": event.data.sha}"
            }],
            "timeout": "6h",
            "steps": [
                {"id": "attack", "timeout": "2h",
                 "agent": {"agent": "siege", "operation": "attack",
                           "input": "{\"stagingUrl\": input.stagingUrl, \"repo\": \"seven30/\" + input.product, \"sha\": input.sha}"}},
                {"id": "triage",
                 "map": {"items": "steps.attack.output.findings", "maxConcurrency": 5,
                         "steps": [
                             {"id": "review", "timeout": "72h",
                              "approval": {"title": "\"Siege finding: \" + item.title",
                                            "assignees": ["group:seven30-developer"],
                                            "form": {"type": "object", "required": ["notes"],
                                                     "properties": {"notes": {"type": "string"}}},
                                            "decisions": ["accept", "reject"]}},
                             {"id": "file", "condition": "steps.review.output.decision == \"accept\"",
                              "then": [
                                  {"id": "issue",
                                   "agent": {"agent": "siege", "operation": "file-issue",
                                             "input": "{\"finding\": item, \"notes\": steps.review.output.values.notes}"}}
                              ]}
                         ]}}
            ],
        }),
        1,
    )
    .await
    .expect("the workflow is written");
    tx.commit().await.expect("the workflow transaction commits");
}

/// Reads a response as JSON.
async fn json_body(response: axum::response::Response) -> Value {
    let status = response.status();
    let body = response
        .into_body()
        .collect()
        .await
        .expect("a body is read")
        .to_bytes();
    assert!(
        status.is_success(),
        "the response is successful, got {status}: {}",
        String::from_utf8_lossy(&body)
    );
    serde_json::from_slice(&body).expect("the body is JSON")
}

/// Builds a JSON request with an optional bearer token and body.
fn request(method: &str, path: &str, token: Option<&str>, body: Option<Value>) -> Request<Body> {
    let mut builder = Request::builder().method(method).uri(path);
    if let Some(token) = token {
        builder = builder.header("authorization", format!("Bearer {token}"));
    }
    let body = body.map(|body| Body::from(serde_json::to_vec(&body).unwrap()));
    builder
        .header("content-type", "application/json")
        .body(body.unwrap_or_else(Body::empty))
        .expect("a request builds")
}

/// HMAC-SHA256 of `<timestamp>.<body>` under `key`, hex-encoded (§12.4).
fn signature(key: &[u8], timestamp: i64, body: &[u8]) -> String {
    use sha2::{Digest, Sha256};

    let mut block = [0u8; 64];
    block[..key.len()].copy_from_slice(key);
    let mut inner = Sha256::new();
    inner.update(block.map(|byte| byte ^ 0x36));
    inner.update(timestamp.to_string());
    inner.update(b".");
    inner.update(body);
    let inner = inner.finalize();
    let mut outer = Sha256::new();
    outer.update(block.map(|byte| byte ^ 0x5c));
    outer.update(inner);
    hex::encode(outer.finalize())
}

/// The current Unix time in seconds.
fn now() -> i64 {
    chrono::Utc::now().timestamp()
}

/// Builds a raw webhook request with the given signature and timestamp header values.
fn webhook_request(
    org: &OrgName,
    body: &[u8],
    signature: Option<&str>,
    timestamp: Option<i64>,
) -> Request<Body> {
    let mut builder = Request::builder()
        .method("POST")
        .uri(format!("/v1/orgs/{org}/webhooks/{WEBHOOK}"))
        .header("content-type", "application/json");
    if let Some(signature) = signature {
        builder = builder.header("x-daimyo-signature", signature);
    }
    if let Some(timestamp) = timestamp {
        builder = builder.header("x-daimyo-timestamp", timestamp.to_string());
    }
    builder
        .body(Body::from(body.to_vec()))
        .expect("a request builds")
}

/// The workflow runs of the fixture's workflow, newest first.
async fn workflow_runs(
    store: &Store,
    org: &OrgName,
) -> Vec<daimyo_store::workflow_runs::WorkflowRunRow> {
    let mut tx = store.engine_tx().await.expect("tx");
    daimyo_store::workflow_runs::list_by_workflow(&mut tx, org.as_str(), WORKFLOW, None, 10)
        .await
        .expect("list")
}

/// How many messages the org's `TRIGGERS` stream has ever stored.
async fn published_triggers(fixture: &Fixture) -> u64 {
    let js = fixture.nats.for_org(&fixture.org);
    ensure_streams(js, &fixture.org).await.expect("streams");
    let mut stream = js
        .get_stream(format!("TRIGGERS-{}", fixture.org))
        .await
        .expect("the TRIGGERS stream");
    stream
        .info()
        .await
        .expect("stream info")
        .state
        .last_sequence
}

#[tokio::test]
async fn webhook_with_a_bad_signature_is_rejected() {
    let fixture = Fixture::new().await;
    let body =
        br#"{"status":"smoke_passed","product":"marrow","url":"https://staging","sha":"abc"}"#;
    let at = now();
    let bad = format!("sha256={}", signature(b"another-key", at, body));
    let response = fixture
        .call(webhook_request(&fixture.org, body, Some(&bad), Some(at)))
        .await;
    assert_eq!(response.status(), StatusCode::UNAUTHORIZED);
    let missing = fixture
        .call(webhook_request(&fixture.org, body, None, Some(at)))
        .await;
    assert_eq!(missing.status(), StatusCode::UNAUTHORIZED);
    assert!(
        workflow_runs(&fixture.store, &fixture.org).await.is_empty(),
        "rejected webhooks start nothing"
    );
}

#[tokio::test]
async fn replayed_webhook_starts_no_second_workflow_run() {
    let fixture = Fixture::new().await;
    let body =
        br#"{"status":"smoke_passed","product":"marrow","url":"https://staging","sha":"abc"}"#;
    let at = now();
    let good = format!("sha256={}", signature(WEBHOOK_SECRET.as_bytes(), at, body));
    let first = fixture
        .call(webhook_request(&fixture.org, body, Some(&good), Some(at)))
        .await;
    assert_eq!(
        first.status(),
        StatusCode::OK,
        "the first delivery is accepted"
    );
    // The identical request again, and again with the digest in upper case.
    let replay = fixture
        .call(webhook_request(&fixture.org, body, Some(&good), Some(at)))
        .await;
    assert_eq!(
        replay.status(),
        StatusCode::CONFLICT,
        "the replay is refused"
    );
    let upper = format!(
        "sha256={}",
        signature(WEBHOOK_SECRET.as_bytes(), at, body).to_uppercase()
    );
    let replay = fixture
        .call(webhook_request(&fixture.org, body, Some(&upper), Some(at)))
        .await;
    assert_eq!(
        replay.status(),
        StatusCode::CONFLICT,
        "a re-encoded signature is the same delivery"
    );

    assert_eq!(
        published_triggers(&fixture).await,
        1,
        "the replays published nothing"
    );
    let consumer = fixture.consumer();
    fixture.drain_triggers(&consumer, 1).await;
    assert_eq!(
        workflow_runs(&fixture.store, &fixture.org).await.len(),
        1,
        "the replays start no second workflow run"
    );
}

#[tokio::test]
async fn webhook_with_a_stale_timestamp_is_refused() {
    let fixture = Fixture::new().await;
    let body =
        br#"{"status":"smoke_passed","product":"marrow","url":"https://staging","sha":"abc"}"#;
    for at in [now() - 6 * 60, now() + 6 * 60] {
        let signed = format!("sha256={}", signature(WEBHOOK_SECRET.as_bytes(), at, body));
        let response = fixture
            .call(webhook_request(&fixture.org, body, Some(&signed), Some(at)))
            .await;
        assert_eq!(
            response.status(),
            StatusCode::UNAUTHORIZED,
            "a timestamp {at} more than 5 minutes off is refused"
        );
    }
    let response = fixture
        .call(webhook_request(
            &fixture.org,
            body,
            Some(&format!(
                "sha256={}",
                signature(WEBHOOK_SECRET.as_bytes(), now(), body)
            )),
            None,
        ))
        .await;
    assert_eq!(
        response.status(),
        StatusCode::UNAUTHORIZED,
        "a request without a timestamp is refused"
    );
    // The same body signed now is accepted: only the stale timestamp was wrong.
    let at = now();
    let fresh = format!("sha256={}", signature(WEBHOOK_SECRET.as_bytes(), at, body));
    let response = fixture
        .call(webhook_request(&fixture.org, body, Some(&fresh), Some(at)))
        .await;
    assert_eq!(
        response.status(),
        StatusCode::OK,
        "a fresh timestamp verifies"
    );
    assert_eq!(
        published_triggers(&fixture).await,
        1,
        "refused webhooks publish nothing"
    );
}

#[tokio::test]
async fn ci_webhook_runs_the_staging_attack_workflow() {
    let fixture = Fixture::new().await;
    let body =
        br#"{"status":"smoke_passed","product":"marrow","url":"https://staging","sha":"abc"}"#;
    let at = now();
    let good = format!("sha256={}", signature(WEBHOOK_SECRET.as_bytes(), at, body));
    let accepted = json_body(
        fixture
            .call(webhook_request(&fixture.org, body, Some(&good), Some(at)))
            .await,
    )
    .await;
    assert_eq!(
        accepted.get("accepted").and_then(Value::as_bool),
        Some(true)
    );

    // The trigger consumer picks the event up and starts the workflow run.
    let consumer = fixture.consumer();
    fixture.drain_triggers(&consumer, 1).await;
    let wfruns = workflow_runs(&fixture.store, &fixture.org).await;
    assert_eq!(wfruns.len(), 1, "the webhook starts one workflow run");
    assert_eq!(
        wfruns[0].input,
        json!({"product": "marrow", "stagingUrl": "https://staging", "sha": "abc"}),
        "the trigger input is evaluated"
    );
    let id = wfruns[0].id.clone();

    // The attack task runs, then two approvals open.
    fixture.advance(&id).await;
    let token = fixture.token("shdrch", &["group:seven30-developer"]);
    let page = json_body(
        fixture
            .call(request(
                "GET",
                &format!("/v1/approvals?org={}&assignee=me&state=open", fixture.org),
                Some(&token),
                None,
            ))
            .await,
    )
    .await;
    let items = page.get("items").and_then(Value::as_array).expect("items");
    assert_eq!(items.len(), 2, "two triage tasks are open: {page}");
    // Clients render and validate the resolution from the form (§11.4).
    for item in items {
        assert_eq!(item["form"]["required"], json!(["notes"]), "{item}");
    }
    let first = items[0]
        .get("id")
        .and_then(Value::as_str)
        .unwrap()
        .to_owned();
    let second = items[1]
        .get("id")
        .and_then(Value::as_str)
        .unwrap()
        .to_owned();

    // Resolve one `accept` through REST and one `reject` through MCP.
    let resolve = |id: &str, decision: &str| {
        request(
            "POST",
            &format!("/v1/approvals/{id}:resolve"),
            Some(&token),
            Some(json!({"decision": decision, "values": {"notes": "looked"}})),
        )
    };
    // A POST without an action names the unknown action; the approval is not
    // missing, and it stays open for the resolve below.
    let bare = fixture
        .call(request(
            "POST",
            &format!("/v1/approvals/{first}"),
            Some(&token),
            Some(json!({"decision": "accept", "values": {"notes": "looked"}})),
        ))
        .await;
    assert_eq!(bare.status(), StatusCode::NOT_FOUND);
    let body = bare
        .into_body()
        .collect()
        .await
        .expect("a body is read")
        .to_bytes();
    let problem: Value = serde_json::from_slice(&body).expect("the body is JSON");
    assert_eq!(problem["detail"], "unknown action; use :resolve");
    let accepted_approval = json_body(fixture.call(resolve(&first, "accept")).await).await;
    assert_eq!(
        accepted_approval.get("state").and_then(Value::as_str),
        Some("resolved")
    );
    let mcp_resolve = |arguments: Value| {
        let mut call = request(
            "POST",
            "/mcp",
            Some(&token),
            Some(json!({
                "jsonrpc": "2.0", "id": 1, "method": "tools/call",
                "params": {"name": "approval_resolve", "arguments": arguments},
            })),
        );
        let headers = call.headers_mut();
        headers.insert("host", "localhost".parse().unwrap());
        headers.insert("x-daimyo-org", fixture.org.as_str().parse().unwrap());
        headers.insert(
            "accept",
            "application/json, text/event-stream".parse().unwrap(),
        );
        call
    };
    // Omitted values are `{}` (like REST), so the form's own rule answers,
    // not a type error on `null`.
    let missing = json_body(
        fixture
            .call(mcp_resolve(
                json!({"approvalId": second, "decision": "reject"}),
            ))
            .await,
    )
    .await;
    assert_eq!(missing["result"]["isError"], true, "{missing}");
    let detail = missing["result"].to_string();
    assert!(
        detail.contains("notes") && !detail.contains("null is not of type"),
        "the form, not a null, rejects the call: {missing}"
    );
    let rejected = json_body(
        fixture
            .call(mcp_resolve(json!({
                "approvalId": second, "decision": "reject", "values": {"notes": "looked"},
            })))
            .await,
    )
    .await;
    assert_eq!(
        rejected["result"]["structuredContent"]["state"], "resolved",
        "{rejected}"
    );

    // The workflow finishes `succeeded` with exactly one `file-issue` task.
    let state = fixture.settle(&id).await;
    assert_eq!(state, "succeeded", "the workflow succeeds");
    let filed = fixture
        .launcher
        .starts()
        .into_iter()
        .filter(|key| key.starts_with("file-issue "))
        .count();
    assert_eq!(filed, 1, "exactly one file-issue task");
    let run_doc = json_body(
        fixture
            .call(request(
                "GET",
                &format!("/v1/workflow-runs/{id}"),
                Some(&token),
                None,
            ))
            .await,
    )
    .await;
    assert_eq!(
        run_doc.get("state").and_then(Value::as_str),
        Some("succeeded")
    );
}

#[tokio::test]
async fn webhook_without_a_bearer_token_verifies_by_secret() {
    // A request with no bearer token at all reaches verification: an unknown
    // webhook name is 404, not 401 (the route is unauthenticated).
    let fixture = Fixture::new().await;
    let response = fixture
        .call(
            Request::builder()
                .method("POST")
                .uri(format!("/v1/orgs/{}/webhooks/nope", fixture.org))
                .header("content-type", "application/json")
                .body(Body::from("{}"))
                .expect("a request builds"),
        )
        .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn the_openapi_document_lists_the_workflow_paths() {
    let fixture = Fixture::new().await;
    let document = json_body(
        fixture
            .call(request("GET", "/v1/openapi.json", None, None))
            .await,
    )
    .await;
    let paths = document
        .get("paths")
        .and_then(Value::as_object)
        .expect("paths");
    for path in [
        "/v1/orgs/{org}/projects/{project}/workflows/{workflow}/runs",
        "/v1/workflow-runs/{id}",
        "/v1/workflow-runs/{id}/events",
        "/v1/approvals",
        "/v1/orgs/{org}/webhooks/{name}",
    ] {
        assert!(paths.contains_key(path), "the document lists {path}");
    }
}

/// `POST …/workflows/{workflow}/runs` starts a workflow run (§14.1); a
/// repeated `Idempotency-Key` returns the same run, and the run reads back
/// from `/v1/workflow-runs/{id}`. Workflow executions stay "runs": no
/// `…/workflows/{workflow}/tasks` route exists.
#[tokio::test]
async fn the_start_route_serves_workflow_runs() {
    let fixture = Fixture::new().await;
    let token = fixture.token("shdrch", &["group:seven30-developer"]);
    let input = json!({"product": "marrow", "stagingUrl": "https://staging", "sha": "abc"});
    let start = |suffix: &str| {
        Request::builder()
            .method("POST")
            .uri(format!(
                "/v1/orgs/{}/projects/{PROJECT}/workflows/{WORKFLOW}/{suffix}",
                fixture.org
            ))
            .header("authorization", format!("Bearer {token}"))
            .header("content-type", "application/json")
            .header("idempotency-key", "start-route-1")
            .body(Body::from(
                serde_json::to_vec(&json!({"input": input})).unwrap(),
            ))
            .expect("a request builds")
    };
    let started = json_body(fixture.call(start("runs")).await).await;
    let id = started
        .get("id")
        .and_then(Value::as_str)
        .expect("the run has an id")
        .to_owned();
    assert_eq!(
        started.get("workflow").and_then(Value::as_str),
        Some(WORKFLOW)
    );
    assert_eq!(started.get("input"), Some(&input));
    let again = json_body(fixture.call(start("runs")).await).await;
    assert_eq!(
        again.get("id").and_then(Value::as_str),
        Some(id.as_str()),
        "a repeated Idempotency-Key returns the first workflow run"
    );
    let signal = |n: i32| {
        let mut req = request(
            "POST",
            &format!("/v1/workflow-runs/{id}/signals"),
            Some(&token),
            Some(json!({"name":"update","input":n})),
        );
        req.headers_mut()
            .insert("idempotency-key", "revision".parse().unwrap());
        req
    };
    // This fixture grants workflow::cancel to everyone. That permission
    // must not let another user send messages to the owner's run.
    let other = fixture.token("other", &[]);
    let mut denied = signal(1);
    denied
        .headers_mut()
        .insert("authorization", format!("Bearer {other}").parse().unwrap());
    assert_eq!(fixture.call(denied).await.status(), StatusCode::FORBIDDEN);
    let receipt = json_body(fixture.call(signal(1)).await).await;
    assert_eq!(receipt["runId"], id);
    assert_eq!(json_body(fixture.call(signal(1)).await).await, receipt);
    assert_eq!(fixture.call(signal(2)).await.status(), StatusCode::CONFLICT);
    let mut conn = fixture.store.engine_conn().await.unwrap();
    let signals: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM audit WHERE action='workflow::signal' AND resource=$1",
    )
    .bind(format!(
        "orgs/{}/workflows/{WORKFLOW}/runs/{id}",
        fixture.org
    ))
    .fetch_one(&mut *conn)
    .await
    .unwrap();
    assert_eq!(signals, 4, "each allowed and denied signal is audited");
    drop(conn);
    let read = json_body(
        fixture
            .call(request(
                "GET",
                &format!("/v1/workflow-runs/{id}"),
                Some(&token),
                None,
            ))
            .await,
    )
    .await;
    assert_eq!(read.get("id").and_then(Value::as_str), Some(id.as_str()));
    let tasks = fixture.call(start("tasks")).await;
    assert_eq!(
        tasks.status(),
        StatusCode::NOT_FOUND,
        "no `/tasks` start route"
    );
}

/// A good token verifies but a bad one does not, for `gitlabToken` webhooks.
#[tokio::test]
async fn gitlab_token_webhooks_verify_by_header() {
    let fixture = Fixture::new().await;
    // Rewrite the org's webhook declaration to the token form.
    let org = fixture.org.clone();
    let mut tx = fixture.store.org_tx(&org).await.expect("tx");
    let row = daimyo_store::orgs::get(&mut tx, org.as_str())
        .await
        .expect("get")
        .expect("org");
    let mut spec = row.spec;
    spec["webhooks"] = json!([{
        "name": WEBHOOK,
        "verify": {"gitlabToken": {"secret": format!("orgs/{}/webhooks/{WEBHOOK}", fixture.org)}},
    }]);
    daimyo_store::orgs::upsert(&mut tx, org.as_str(), &spec, 2)
        .await
        .expect("upsert");
    tx.commit().await.expect("commit");

    let body = br#"{"object_kind":"push"}"#;
    let delivery = |token: &str| {
        Request::builder()
            .method("POST")
            .uri(format!("/v1/orgs/{}/webhooks/{WEBHOOK}", fixture.org))
            .header("content-type", "application/json")
            .header("x-gitlab-token", token)
            .header(
                "x-gitlab-event-uuid",
                "8b4e9c2e-1f0a-4c55-9d0e-6a2f3b7c1d90",
            )
            .body(Body::from(body.to_vec()))
            .expect("a request builds")
    };
    let status = fixture.call(delivery(WEBHOOK_SECRET)).await.status();
    assert_eq!(status, StatusCode::OK, "a good token verifies");
    assert_eq!(
        fixture.call(delivery(WEBHOOK_SECRET)).await.status(),
        StatusCode::CONFLICT,
        "the same GitLab delivery is accepted once"
    );

    let bad = delivery("wrong");
    assert_eq!(
        fixture.call(bad).await.status(),
        StatusCode::UNAUTHORIZED,
        "a bad token is rejected"
    );
}

/// Script names are DNS labels, `:save` never replaces a workflow, and a run
/// without a name gets a lowercase generated one (§11.5).
#[tokio::test]
async fn script_names_are_dns_labels_and_saves_never_replace() {
    let fixture = Fixture::new().await;
    let token = fixture.token("shdrch", &["group:seven30-developer"]);
    let run_path = format!(
        "/v1/orgs/{}/projects/{PROJECT}/workflow-scripts:run",
        fixture.org
    );
    let save_path = format!(
        "/v1/orgs/{}/projects/{PROJECT}/workflow-scripts:save",
        fixture.org
    );
    let run = |name: Option<&str>, source: &str| {
        let mut body = json!({"source": source});
        if let Some(name) = name {
            body["name"] = json!(name);
        }
        request("POST", &run_path, Some(&token), Some(body))
    };
    let save = |run_id: &str, name: &str| {
        request(
            "POST",
            &save_path,
            Some(&token),
            Some(json!({"workflowRunId": run_id, "name": name})),
        )
    };
    let org = fixture.org.clone();
    let stored = |name: &'static str| {
        let store = fixture.store.share();
        let org = org.clone();
        async move {
            let mut tx = store.engine_tx().await.expect("tx");
            daimyo_store::workflows::get(&mut tx, org.as_str(), name)
                .await
                .expect("read")
        }
    };

    // H2-09: an invalid name is refused, and no workflow is created.
    let bad = fixture.call(run(Some("Bad Name"), "return 1;")).await;
    assert_eq!(bad.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert!(
        stored("Bad Name").await.is_none(),
        "no workflow was created"
    );

    let first = fixture.call(run(Some("h2-echo"), "fail('h2 boom');")).await;
    assert_eq!(first.status(), StatusCode::OK);
    let first = json_body(first).await;
    let first_run = first["id"].as_str().expect("the run has an id").to_owned();

    // H2-09: a save to an invalid name is refused as well.
    let bad_save = fixture.call(save(&first_run, "Bad Name")).await;
    assert_eq!(bad_save.status(), StatusCode::UNPROCESSABLE_ENTITY);

    // H2-01: a save onto a name in use is a conflict, and the workflow stays put.
    let saved = fixture.call(save(&first_run, "h2-saved")).await;
    assert_eq!(saved.status(), StatusCode::OK);
    let other = json_body(
        fixture
            .call(run(Some("h2-other"), "return {other: true};"))
            .await,
    )
    .await;
    let other_run = other["id"].as_str().expect("the run has an id").to_owned();
    let clash = fixture.call(save(&other_run, "h2-saved")).await;
    assert_eq!(clash.status(), StatusCode::CONFLICT);
    let clash = fixture.call(run(Some("h2-saved"), "return 2;")).await;
    assert_eq!(clash.status(), StatusCode::CONFLICT);
    let kept = stored("h2-saved").await.expect("the saved workflow exists");
    assert_eq!(kept.generation, 1);
    assert_eq!(
        kept.spec["script"]["source"]["code"],
        json!("fail('h2 boom');"),
        "the first save's script is still there"
    );

    // A run without a name gets a lowercase generated name.
    let generated = json_body(fixture.call(run(None, "return {};")).await).await;
    let generated = generated["workflow"].as_str().expect("a workflow name");
    assert!(generated.starts_with("script-"), "{generated}");
    assert_eq!(generated, generated.to_ascii_lowercase());
}

/// A retry of `:run` with a name and the same `Idempotency-Key` returns the
/// first run: the name the first attempt took is not a conflict on the retry
/// (§11.5).
#[tokio::test]
async fn script_run_retry_with_a_name_returns_the_same_run() {
    let fixture = Fixture::new().await;
    let token = fixture.token("shdrch", &["group:seven30-developer"]);
    let run_path = format!(
        "/v1/orgs/{}/projects/{PROJECT}/workflow-scripts:run",
        fixture.org
    );
    let run = || {
        Request::builder()
            .method("POST")
            .uri(&run_path)
            .header("authorization", format!("Bearer {token}"))
            .header("content-type", "application/json")
            .header("idempotency-key", "d-q4-retry-1")
            .body(Body::from(
                serde_json::to_vec(&json!({"name": "d-q4-named", "source": "return {};"})).unwrap(),
            ))
            .expect("a request builds")
    };
    let first = fixture.call(run()).await;
    assert_eq!(first.status(), StatusCode::OK);
    let first = json_body(first).await;
    let again = fixture.call(run()).await;
    assert_eq!(
        again.status(),
        StatusCode::OK,
        "a retry with the same key is not a name conflict"
    );
    let again = json_body(again).await;
    assert_eq!(again["id"], first["id"], "the retry returns the first run");
    assert_eq!(again["workflow"], json!("d-q4-named"));
}

/// `:save` names the project in the URL, and a run from another project is
/// refused as `invalid-input` (§11.5).
#[tokio::test]
async fn script_save_is_scoped_to_the_url_project() {
    let fixture = Fixture::new().await;
    let token = fixture.token("shdrch", &["group:seven30-developer"]);
    let run_path = format!(
        "/v1/orgs/{}/projects/{PROJECT}/workflow-scripts:run",
        fixture.org
    );
    let started = json_body(
        fixture
            .call(request(
                "POST",
                &run_path,
                Some(&token),
                Some(json!({"source": "return {};", "name": "h2-scoped"})),
            ))
            .await,
    )
    .await;
    let run_id = started["id"]
        .as_str()
        .expect("the run has an id")
        .to_owned();
    let save = |project: &str, name: &str| {
        request(
            "POST",
            &format!(
                "/v1/orgs/{}/projects/{project}/workflow-scripts:save",
                fixture.org
            ),
            Some(&token),
            Some(json!({"workflowRunId": run_id, "name": name})),
        )
    };
    let elsewhere = fixture.call(save("elsewhere", "h2-elsewhere")).await;
    assert_eq!(elsewhere.status(), StatusCode::UNPROCESSABLE_ENTITY);
    let own = fixture.call(save(PROJECT, "h2-own")).await;
    assert_eq!(own.status(), StatusCode::OK);
}

/// A plain user with no org `Policy` starts a workflow, reads its run and
/// cancels it, and another user reads and cancels none of it. The baseline
/// lets users start and read workflows, and only a run's starter reads and
/// cancels it (§7.4). An ad-hoc script starts under the same rule.
#[tokio::test]
async fn a_plain_user_starts_and_cancels_only_its_own_run() {
    let fixture = Fixture::plain().await;
    let token = fixture.token("shdrch", &[]);
    let other = fixture.token("other", &[]);
    let input = json!({"product": "marrow", "stagingUrl": "https://staging", "sha": "abc"});
    let started = fixture
        .call(request(
            "POST",
            &format!(
                "/v1/orgs/{}/projects/{PROJECT}/workflows/{WORKFLOW}/runs",
                fixture.org
            ),
            Some(&token),
            Some(json!({"input": input})),
        ))
        .await;
    assert!(
        started.status().is_success(),
        "a plain user starts a workflow, got {}",
        started.status()
    );
    let id = json_body(started).await["id"]
        .as_str()
        .expect("the run has an id")
        .to_owned();
    let path = format!("/v1/workflow-runs/{id}");
    let own = fixture
        .call(request("GET", &path, Some(&token), None))
        .await;
    assert_eq!(own.status(), StatusCode::OK, "the starter reads its run");
    let stranger = fixture
        .call(request("GET", &path, Some(&other), None))
        .await;
    assert_eq!(
        stranger.status(),
        StatusCode::FORBIDDEN,
        "another user reads no run of it"
    );
    let refused = fixture
        .call(request(
            "POST",
            &format!("{path}:cancel"),
            Some(&other),
            None,
        ))
        .await;
    assert_eq!(
        refused.status(),
        StatusCode::FORBIDDEN,
        "another user cancels no run of it"
    );
    let cancelled = fixture
        .call(request(
            "POST",
            &format!("{path}:cancel"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(
        cancelled.status(),
        StatusCode::OK,
        "the starter cancels its run"
    );
    assert_eq!(json_body(cancelled).await["state"], json!("canceled"));
    let script = fixture
        .call(request(
            "POST",
            &format!(
                "/v1/orgs/{}/projects/{PROJECT}/workflow-scripts:run",
                fixture.org
            ),
            Some(&token),
            Some(json!({"source": "return {};", "name": "plain-script"})),
        ))
        .await;
    assert!(
        script.status().is_success(),
        "a plain user runs an ad-hoc script, got {}",
        script.status()
    );
}

impl Fixture {
    async fn mirror(&self, name: &str, mut spec: Value) {
        spec["project"] = json!(PROJECT);
        spec["input"] = json!({"schema": {"type": "object"}});
        let mut tx = self.store.engine_tx().await.expect("tx");
        daimyo_store::workflows::upsert(&mut tx, self.org.as_str(), PROJECT, name, &spec, 1)
            .await
            .expect("the workflow is written");
        tx.commit().await.expect("commit");
    }

    async fn start(&self, name: &str, input: Value) -> String {
        let run = daimyo_workflow::WorkflowAdmission::new(
            self.deps.clone(),
            Arc::new(StoreAuthz::new(self.store.share())),
        )
        .start(
            &Principal::User {
                org: self.org.clone(),
                id: "amir".to_owned(),
                groups: Vec::new(),
            },
            daimyo_workflow::StartWorkflow {
                org: self.org.clone(),
                project: PROJECT.parse().unwrap(),
                workflow: name.to_owned(),
                input,
                idempotency_key: None,
                trigger: daimyo_types::task::TriggerInfo::new(
                    daimyo_types::task::TriggerKind::Api,
                    "user:amir",
                ),
            },
        )
        .await
        .expect("the run starts");
        run.id
    }

    /// The data of every queued step event of `run` at `path` in `state`, as
    /// the engine queued them.
    async fn step_events(&self, run: &str, path: &str, state: &str) -> Vec<Value> {
        let mut tx = self.store.engine_tx().await.expect("tx");
        daimyo_store::outbox::fetch_unpublished(&mut tx, 100)
            .await
            .expect("outbox")
            .into_iter()
            .map(|row| row.event["data"].clone())
            .filter(|data| {
                data["workflowRunId"] == run && data["stepPath"] == path && data["state"] == state
            })
            .collect()
    }

    /// Reads a relative API path as a run reader.
    async fn read(&self, path: &str) -> Value {
        let token = self.token("amir", &[]);
        let response = self.call(request("GET", path, Some(&token), None)).await;
        assert_eq!(response.status(), StatusCode::OK);
        let body = response.into_body().collect().await.expect("body");
        serde_json::from_slice(&body.to_bytes()).expect("the body is JSON")
    }
}

/// The path an event's `outputRef` names.
fn reference(event: &Value) -> &str {
    event["outputRef"]["path"].as_str().expect("a reference")
}

#[tokio::test]
async fn event_references_return_the_value_of_their_own_attempt() {
    const STEP: &str = "fetch #1?&=%+";
    let path = format!("steps.{STEP}");
    let fixture = Fixture::new().await;
    let big = json!({"complete": "\u{e9}\"\n".repeat(300_000)});
    fixture.launcher.set_output("siege/big", big.clone());
    fixture.launcher.fail_next("siege/big");
    fixture
        .mirror(
            "attempts",
            json!({"steps": [{
                "id": STEP,
                "agent": {"agent": "siege", "operation": "big", "input": "{}"},
                "retry": {"maxAttempts": 2, "backoff": {"initial": "1s", "max": "1s"}}
            }]}),
        )
        .await;
    let run = fixture.start("attempts", json!({})).await;
    fixture.advance(&run).await;
    let failed = fixture.step_events(&run, &path, "failed").await;
    assert_eq!(failed.len(), 1);
    assert_eq!(failed[0]["attempt"], 1);
    let encoded: String = url::form_urlencoded::byte_serialize(path.as_bytes()).collect();
    let first = format!("/v1/workflow-runs/{run}/steps/output?stepPath={encoded}&attempt=1");
    let before = fixture.read(&first).await;
    assert!(before["output"].is_null() && before["error"].is_string());

    tokio::time::sleep(Duration::from_millis(1_100)).await;
    assert_eq!(fixture.settle(&run).await, "succeeded");
    let succeeded = fixture.step_events(&run, &path, "succeeded").await;
    assert_eq!(succeeded.len(), 1);
    assert_eq!(succeeded[0]["attempt"], 2);
    assert!(succeeded[0]["output"].is_null());
    let second = reference(&succeeded[0]);
    assert!(second == first.replace("attempt=1", "attempt=2"));
    let read = fixture.read(second).await;
    assert!(read["output"] == big && read["error"].is_null());
    assert!(fixture.read(&first).await == before);
    let anonymous = fixture.call(request("GET", second, None, None)).await;
    assert_eq!(anonymous.status(), StatusCode::UNAUTHORIZED);
}

/// The visit a referenced machine event names, selected by the event alone.
async fn resolve_visit(fixture: &Fixture, event: &Value) -> Value {
    let run = fixture.read(reference(event)).await;
    let steps: Vec<&Value> = run["steps"]
        .as_array()
        .expect("steps")
        .iter()
        .filter(|step| step["path"] == event["stepPath"] && step["attempt"] == event["attempt"])
        .collect();
    assert_eq!(steps.len(), 1);
    let visits: Vec<&Value> = steps[0]["input"]["visits"]
        .as_array()
        .expect("visits")
        .iter()
        .filter(|visit| visit["state"]["visit"] == event["outputRef"]["visit"])
        .collect();
    assert_eq!(visits.len(), 1);
    visits[0].clone()
}

#[tokio::test]
async fn event_references_select_one_machine_visit_of_one_attempt() {
    let fixture = Fixture::new().await;
    fixture
        .mirror(
            "visits",
            json!({"steps": [{"id": "machine", "machine": {
                "initial": "'s0'", "input": "'0'", "maxTransitions": 4,
                "states": {
                    "s0": {"transitions": [{"to": "s1", "with": "input.a"}]},
                    "s1": {"transitions": [{"to": "s2", "with": "input.b"}]},
                    "s2": {"transitions": [{"to": "end"}]},
                    "end": {"return": "'done'"}
                }
            }}]}),
        )
        .await;
    let run = fixture
        .start(
            "visits",
            // A CEL result is capped at 1 MiB, so a visit's input stays under it.
            json!({"a": "a".repeat(1_000_000), "b": "b".repeat(1_000_000)}),
        )
        .await;
    assert_eq!(fixture.settle(&run).await, "succeeded");
    let events = fixture.step_events(&run, "steps.machine", "running").await;
    let referenced: Vec<&Value> = events
        .iter()
        .filter(|event| event.get("outputRef").is_some())
        .collect();
    // The third transition carries the second input on, so it is large too.
    assert_eq!(referenced.len(), 3);
    let (one, two) = (referenced[0], referenced[1]);
    assert!(one["outputRef"]["bytes"] == two["outputRef"]["bytes"]);
    assert!(one["outputRef"]["visit"] != two["outputRef"]["visit"]);

    // Another attempt that reuses visit 1 for a different value.
    let mut tx = fixture.store.engine_tx().await.expect("tx");
    sqlx::query(
        "INSERT INTO workflow_steps \
           (workflow_run_id, org_id, step_path, step_id, step_type, state, attempt, input) \
         SELECT workflow_run_id, org_id, step_path, step_id, step_type, state, 2, \
                '{\"visits\":[{\"state\":{\"visit\":1}}]}'::jsonb \
         FROM workflow_steps WHERE workflow_run_id = $1",
    )
    .bind(&run)
    .execute(&mut *tx)
    .await
    .expect("the control attempt is written");
    tx.commit().await.expect("commit");

    let second = resolve_visit(&fixture, two).await;
    let first = resolve_visit(&fixture, one).await;
    // Exactly the visits the engine stored, found by their own numbers.
    let mut tx = fixture.store.engine_tx().await.expect("tx");
    let stored = daimyo_store::workflow_steps::get(&mut tx, &run, "steps.machine", 1)
        .await
        .expect("step")
        .and_then(|row| row.input)
        .expect("visits");
    drop(tx);
    assert!(first == stored["visits"][1] && second == stored["visits"][2]);
    assert!(first["state"]["input"] == json!("a".repeat(1_000_000)));
    assert!(second["state"]["input"] == json!("b".repeat(1_000_000)));
    assert!(first != second);
    assert!(resolve_visit(&fixture, two).await == second);
}

#[tokio::test]
async fn the_output_route_returns_the_whole_error_that_an_event_cut() {
    let fixture = Fixture::new().await;
    fixture.launcher.hold("workflow-runner/job");
    fixture
        .mirror(
            "broken",
            json!({"script": {"source": {"code": "fail('no')"}}}),
        )
        .await;
    let run = fixture.start("broken", json!({})).await;
    fixture.advance(&run).await;
    let task: String = {
        let mut tx = fixture.store.engine_tx().await.expect("tx");
        daimyo_store::workflow_steps::list_by_run(&mut tx, &run)
            .await
            .expect("steps")
            .into_iter()
            .find_map(|row| row.task_id)
            .expect("the runner task")
    };
    let error = "\u{e9}\"\\\n".repeat(300_000);
    fixture.launcher.fail_with(&task, &error);
    assert_eq!(fixture.settle(&run).await, "failed");
    let events = fixture.step_events(&run, "script", "failed").await;
    assert_eq!(events.len(), 1);
    assert!(
        events[0]["error"]
            .as_str()
            .is_some_and(|cut| cut.len() <= 8192)
    );
    let read = fixture
        .read(&format!(
            "/v1/workflow-runs/{run}/steps/output?stepPath=script&attempt=1"
        ))
        .await;
    assert!(read["error"] == json!(error));
}
