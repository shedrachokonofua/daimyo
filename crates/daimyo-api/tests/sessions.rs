//! Session interface tests (M6 Task D, §14.1–14.3).
//!
//! The routes, the A2A context-id mapping and the MCP session tools run
//! against the in-process session service, so they exercise the bindings
//! without a session supervisor. The engine's `Sessions` replaces that
//! service in the server; these tests pin the wire behavior.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use daimyo_api::{ApiState, BaselineAuthz, StoreAuthz, WorkflowSetup};
use daimyo_engine::{EngineConfig, EngineDeps};
use daimyo_events::{NatsConfig, NatsConn, NatsRouter};
use daimyo_identity::{LocalSigner, Signer, TaskTokenIssuer};
use daimyo_store::Store;
use daimyo_types::crd::AgentSpec;
use daimyo_types::ids::{OrgName, TaskId};
use http_body_util::BodyExt;
use serde_json::{Value, json};
use url::Url;

// Reuse the engine's protocol agent so this acceptance exercises the same wire path.
#[allow(dead_code)]
#[path = "../../daimyo-engine/tests/agent/mod.rs"]
mod scripted_agent;

/// The org the fixtures use.
const ORG: &str = "seven30";
/// A second org, for the cross-org tests.
const OTHER: &str = "other";
/// The project the agent belongs to.
const PROJECT: &str = "marrow";
/// The agent the sessions converse with.
const AGENT: &str = "echo";
/// The operation every turn invokes.
const OPERATION: &str = "say";
/// The public base URL the API believes it serves.
const BASE_URL: &str = "http://127.0.0.1:8080";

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

struct TestIssuer {
    url: Url,
    key: p256::ecdsa::SigningKey,
}

impl TestIssuer {
    async fn spawn() -> Self {
        use p256::elliptic_curve::Generate;
        let key = p256::ecdsa::SigningKey::generate();
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = Url::parse(&format!("http://{}", listener.local_addr().unwrap())).unwrap();
        let point = key.verifying_key().to_sec1_point(false);
        let jwk = json!({
            "kty": "EC", "crv": "P-256", "use": "sig", "alg": "ES256", "kid": "test",
            "x": base64::Engine::encode(
                &base64::engine::general_purpose::URL_SAFE_NO_PAD, point.x().unwrap()
            ),
            "y": base64::Engine::encode(
                &base64::engine::general_purpose::URL_SAFE_NO_PAD, point.y().unwrap()
            ),
        });
        let state = Arc::new(IssuerState {
            jwk,
            issuer: url.clone(),
        });
        let app = axum::Router::new()
            .route(
                "/.well-known/openid-configuration",
                axum::routing::get(discovery),
            )
            .route("/jwks.json", axum::routing::get(jwks))
            .with_state(state);
        tokio::spawn(async move {
            axum::serve(listener, app).await.ok();
        });
        Self { url, key }
    }

    fn url(&self) -> &Url {
        &self.url
    }

    fn token(&self, user: &str, groups: &[&str]) -> String {
        self.sign(json!({
            "iss": self.url.as_str().trim_end_matches('/'),
            "sub": user,
            "aud": "daimyo",
            "preferred_username": user,
            "groups": groups,
            "exp": chrono::Utc::now().timestamp() + 3600,
        }))
    }

    fn sign(&self, claims: Value) -> String {
        use p256::ecdsa::signature::Signer;
        let header = base64::Engine::encode(
            &base64::engine::general_purpose::URL_SAFE_NO_PAD,
            br#"{"alg":"ES256","kid":"test","typ":"JWT"}"#,
        );
        let payload = base64::Engine::encode(
            &base64::engine::general_purpose::URL_SAFE_NO_PAD,
            serde_json::to_vec(&claims).unwrap(),
        );
        let signing = format!("{header}.{payload}");
        let signature: p256::ecdsa::Signature = self.key.sign(signing.as_bytes());
        format!(
            "{signing}.{}",
            base64::Engine::encode(
                &base64::engine::general_purpose::URL_SAFE_NO_PAD,
                signature.to_bytes()
            )
        )
    }
}

struct IssuerState {
    jwk: Value,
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
    axum::Json(json!({ "keys": [state.jwk.clone()] }))
}

struct Fixture {
    app: axum::Router,
    issuer: TestIssuer,
    base: String,
    store: Store,
    nats: NatsRouter,
    engine: Arc<EngineDeps>,
}

impl Fixture {
    async fn new() -> Self {
        Self::build(false, std::time::Duration::from_secs(15)).await
    }

    /// A fixture whose engine deps carry the archive, so a turn's file inputs
    /// are checked against the object store (§11c.2).
    async fn with_archive() -> Self {
        Self::build(true, std::time::Duration::from_secs(15)).await
    }

    async fn build(archive: bool, ping_period: std::time::Duration) -> Self {
        Self::build_with(
            archive,
            ping_period,
            daimyo_api::routes::sessions::LOG_BACKSTOP,
            None,
        )
        .await
    }

    async fn build_with_agent(
        archive: bool,
        ping_period: std::time::Duration,
        agent: Option<Url>,
    ) -> Self {
        Self::build_with(
            archive,
            ping_period,
            daimyo_api::routes::sessions::LOG_BACKSTOP,
            agent,
        )
        .await
    }

    async fn build_with(
        archive: bool,
        ping_period: std::time::Duration,
        backstop: std::time::Duration,
        agent: Option<Url>,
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
        // The issuer's discovery document points at itself.
        let signer: Arc<dyn Signer> = Arc::new(LocalSigner::generate([
            OrgName::new(ORG).unwrap(),
            OrgName::new(OTHER).unwrap(),
        ]));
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
        let task_issuer = Arc::new(TaskTokenIssuer::new(
            Url::parse(BASE_URL).unwrap(),
            signer.clone(),
        ));
        let broker = Arc::new(daimyo_broker::Broker::new(
            Arc::new(daimyo_broker::LiteLlm::new(
                Url::parse("http://127.0.0.1:4000").unwrap(),
                daimyo_broker::SecretString::new("sk-dev"),
            )),
            task_issuer,
            daimyo_broker::BrokerConfig::new(
                Url::parse("http://127.0.0.1:4000").unwrap(),
                Url::parse(BASE_URL).unwrap(),
                Url::parse("https://gitlab.home.shdr.ch").unwrap(),
            ),
            Arc::new(daimyo_broker::StaticSecrets::new()),
        ));
        let cfg = EngineConfig::default();
        let search = daimyo_engine::postgres_search_backend(store.share(), broker.clone(), &cfg);
        let deps = Arc::new(EngineDeps {
            store: store.share(),
            live: Some(nats.clone()),
            backend: match agent {
                Some(url) => Arc::new(StreamingBackend { url }),
                None => Arc::new(daimyo_launcher::FakeBackend::new()),
            },
            broker,
            archive: archive.then(|| {
                let stores =
                    daimyo_archive::ObjectStores::new(&daimyo_archive::StorageConfig::from_env());
                Arc::new(daimyo_archive::TaskArchive::new(stores))
            }),
            metrics: daimyo_engine::Metrics::new(),
            a2a_http: reqwest::Client::new(),
            // Org `Policy` rows apply, so a test can add a `forbid`.
            authz: Arc::new(StoreAuthz::new(store.share())),
            cfg,
            sandbox: None,
            workflow: None,
            search,
        });
        let state = ApiState::new(
            deps.clone(),
            signer,
            nats.clone(),
            Url::parse(BASE_URL).unwrap(),
            Arc::new(daimyo_sandbox::SandboxService::new(
                kube::Client::try_from(kube::Config::new("http://127.0.0.1:1".parse().unwrap()))
                    .unwrap(),
                store.share(),
                daimyo_sandbox::SandboxConfig::default(),
            )),
            WorkflowSetup {
                deps: Arc::new(daimyo_workflow::WorkflowDeps {
                    store: store.share(),
                    tasks: Arc::new(RefusingLauncher),
                    replica_id: "sessions-test".to_owned(),
                    secrets: Arc::new(daimyo_broker::StaticSecrets::new()),
                    http: daimyo_workflow::default_call_http_client(),
                    task_issuer: None,
                }),
                authz: Arc::new(BaselineAuthz),
                secrets: Arc::new(daimyo_broker::StaticSecrets::new()),
            },
            None,
        )
        .await
        .expect("the api state builds");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = daimyo_api::routes::router_with_session_ping(state, ping_period, backstop);
        let served = app.clone();
        tokio::spawn(async move {
            axum::serve(listener, served).await.ok();
        });
        Self {
            app,
            issuer,
            base,
            store,
            nats,
            engine: deps,
        }
    }

    async fn call(&self, request: Request<Body>) -> axum::response::Response {
        tower::ServiceExt::oneshot(self.app.clone(), request)
            .await
            .expect("the router answers")
    }

    fn token(&self, user: &str) -> String {
        self.issuer.token(user, &[])
    }
}

async fn seed(store: &Store, issuer: &Url) {
    for org in [ORG, OTHER] {
        let name = OrgName::new(org).unwrap();
        let mut tx = store.org_tx(&name).await.expect("an org transaction");
        daimyo_store::orgs::upsert(
            &mut tx,
            org,
            &json!({
                "issuers": [{
                    "issuer": issuer.as_str().trim_end_matches('/'),
                    "audiences": ["daimyo"],
                    "principal": { "claim": "preferred_username", "prefix": "user:" },
                }],
                "namespaces": { "config": format!("org-{org}"), "tasks": format!("{org}-tasks") },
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
    daimyo_store::agents::upsert(
        &mut tx,
        ORG,
        PROJECT,
        AGENT,
        &serde_json::to_value(agent_spec(true)).unwrap(),
        1,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .expect("the agent is written");
    daimyo_store::revisions::insert(&mut tx, ORG, AGENT, "r-1", "hash", &compiled())
        .await
        .expect("the revision is written");
    daimyo_store::revisions::set_ready(&mut tx, ORG, AGENT, "r-1", true, &json!([]))
        .await
        .expect("the revision is ready");
    // A second ready revision, so `:upgrade` has somewhere to move to.
    daimyo_store::revisions::insert(&mut tx, ORG, AGENT, "r-2", "hash-2", &compiled())
        .await
        .expect("the second revision is written");
    daimyo_store::revisions::set_ready(&mut tx, ORG, AGENT, "r-2", true, &json!([]))
        .await
        .expect("the second revision is ready");
    daimyo_store::endpoints::upsert(&mut tx, ORG, AGENT, "stable", "r-2", None, None)
        .await
        .expect("the endpoint is written");
    tx.commit().await.expect("the agent transaction commits");
}

fn agent_spec(sessions: bool) -> AgentSpec {
    serde_json::from_value(json!({
        "project": PROJECT,
        "contract": "v1",
        "image": "registry.example/echo@sha256:4f",
        "resources": { "cpu": "1", "memory": "1Gi", "workspace": "1Gi" },
        "operations": [{ "name": OPERATION, "deadline": "1h", "inputSchema": { "type": "object" }, "outputSchema": { "type": "object" } }],
        "config": { "bundle": "echo", "version": 1 },
        "sessions": { "enabled": sessions },
    }))
    .unwrap()
}

fn compiled() -> Value {
    json!({
        "image": "registry.example/echo@sha256:4f",
        "contract": "v1",
        "operations": [{
            "name": OPERATION,
            "inputSchema": { "type": "object" },
            "outputSchema": { "type": "object" },
        }],
        "resources": { "cpu": "1", "memory": "1Gi", "workspace": "1Gi" },
        "grants": [], "sandboxes": [], "calls": [],
        "config": { "bundle": "echo", "version": 1 },
        "configContents": {},
        "contentHash": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
    })
}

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

async fn json_body(response: axum::response::Response) -> Value {
    let bytes = response.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap_or(Value::Null)
}

fn sessions_path() -> String {
    format!("/v1/orgs/{ORG}/projects/{PROJECT}/agents/{AGENT}/sessions")
}

/// Creates a session and returns its id.
async fn create_session(fixture: &Fixture, token: &str, key: &str) -> String {
    let mut request = request(
        "POST",
        &sessions_path(),
        Some(token),
        Some(json!({ "operation": OPERATION })),
    );
    request
        .headers_mut()
        .insert("idempotency-key", key.parse().unwrap());
    let response = fixture.call(request).await;
    assert_eq!(response.status(), StatusCode::OK, "{:?}", response.status());
    json_body(response).await["id"].as_str().unwrap().to_owned()
}

#[tokio::test]
async fn creating_a_session_is_idempotent_and_lists() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let first = create_session(&fixture, &token, "key-1").await;
    let again = create_session(&fixture, &token, "key-1").await;
    assert_eq!(first, again, "a repeated key returns the same session");

    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/sessions?org={ORG}"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let page = json_body(response).await;
    assert_eq!(page["items"][0]["id"], first);
    assert_eq!(page["items"][0]["state"], "hot");
    assert_eq!(page["items"][0]["operation"], OPERATION);
}

#[tokio::test]
async fn a_message_queues_a_turn_and_the_events_resume() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let session = create_session(&fixture, &token, "key-2").await;

    let mut sent = request(
        "POST",
        &format!("/v1/sessions/{session}/messages"),
        Some(&token),
        Some(json!({ "input": { "text": "hello" } })),
    );
    sent.headers_mut()
        .insert("idempotency-key", "turn-1".parse().unwrap());
    let response = fixture.call(sent).await;
    assert_eq!(response.status(), StatusCode::OK);
    let turn = json_body(response).await;
    assert_eq!(turn["turn"], 1);
    assert_eq!(turn["session"]["id"], session);
    assert!(turn["task"]["id"].as_str().is_some());

    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/sessions/{session}/events"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers().get(header::CONTENT_TYPE).unwrap(),
        "text/event-stream"
    );
    // The stream stays open while the session does; read the first frames
    // with a deadline instead of the whole body.
    let mut body = http_body_util::BodyExt::into_data_stream(response.into_body());
    use futures::StreamExt;
    let mut text = String::new();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while text.is_empty() && std::time::Instant::now() < deadline {
        if let Ok(Some(chunk)) =
            tokio::time::timeout(std::time::Duration::from_secs(2), body.next()).await
            && let Some(bytes) = chunk.ok()
        {
            text.push_str(&String::from_utf8_lossy(&bytes));
        }
    }
    assert!(
        text.contains("id: 1\n"),
        "the stream opens at sequence 1: {text}"
    );

    let mut resume = request(
        "GET",
        &format!("/v1/sessions/{session}/events?after=1"),
        Some(&token),
        None,
    );
    resume
        .headers_mut()
        .insert("last-event-id", "1".parse().unwrap());
    let response = fixture.call(resume).await;
    assert_eq!(response.status(), StatusCode::OK);
    // A resume is a new open stream, not a closed body: it must not replay
    // the first sequence in its opening frames.
    let mut body = http_body_util::BodyExt::into_data_stream(response.into_body());
    let mut resumed = String::new();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(5);
    while resumed.is_empty() && std::time::Instant::now() < deadline {
        if let Ok(Some(chunk)) =
            tokio::time::timeout(std::time::Duration::from_secs(2), body.next()).await
            && let Some(bytes) = chunk.ok()
        {
            resumed.push_str(&String::from_utf8_lossy(&bytes));
        }
    }
    assert!(
        !resumed.contains("id: 1\n"),
        "Last-Event-ID resumes after the event: {resumed}"
    );
}

#[tokio::test]
async fn closing_and_upgrading_a_session() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let session = create_session(&fixture, &token, "key-3").await;

    let response = fixture
        .call(request(
            "POST",
            &format!("/v1/sessions/{session}:upgrade"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let upgraded = json_body(response).await;
    assert_ne!(upgraded["revision"], "r-1", "upgrade moves the revision");

    let response = fixture
        .call(request(
            "POST",
            &format!("/v1/sessions/{session}:close"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(json_body(response).await["state"], "closed");

    let mut request = request(
        "POST",
        &format!("/v1/sessions/{session}/messages"),
        Some(&token),
        Some(json!({ "input": { "text": "too late" } })),
    );
    request
        .headers_mut()
        .insert("idempotency-key", "turn-late".parse().unwrap());
    let response = fixture.call(request).await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
}

#[tokio::test]
async fn another_principal_cannot_read_the_session() {
    let fixture = Fixture::new().await;
    let session = create_session(&fixture, &fixture.token("alice"), "key-4").await;
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/sessions/{session}"),
            Some(&fixture.token("bob")),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
}

/// Sends one message to `session` as `token` and returns the turn's task id.
async fn send_message(fixture: &Fixture, token: &str, session: &str, key: &str) -> String {
    let mut sent = request(
        "POST",
        &format!("/v1/sessions/{session}/messages"),
        Some(token),
        Some(json!({ "input": { "text": "alice turn" } })),
    );
    sent.headers_mut()
        .insert("idempotency-key", key.parse().unwrap());
    let response = fixture.call(sent).await;
    assert_eq!(response.status(), StatusCode::OK);
    json_body(response).await["task"]["id"]
        .as_str()
        .unwrap()
        .to_owned()
}

/// The ids of the `items` a list route answers to `token`.
async fn listed(fixture: &Fixture, token: &str, path: &str) -> Vec<String> {
    let response = fixture.call(request("GET", path, Some(token), None)).await;
    assert_eq!(response.status(), StatusCode::OK, "{path}");
    json_body(response).await["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|item| item["id"].as_str().map(str::to_owned))
        .collect()
}

/// D9: the baseline keeps a session to its owner, so another org member must
/// neither list it nor read its turns, which are its transcript (§11a.5).
#[tokio::test]
async fn another_principal_neither_lists_the_session_nor_reads_its_turns() {
    let fixture = Fixture::new().await;
    let alice = fixture.token("alice");
    let bob = fixture.token("bob");
    let session = create_session(&fixture, &alice, "key-private").await;
    let turn = send_message(&fixture, &alice, &session, "turn-private").await;
    let own = create_session(&fixture, &bob, "key-bob").await;
    // Newer than bob's, so bob's one-item page has to look past it.
    let newer = create_session(&fixture, &alice, "key-newer").await;

    let sessions = format!("/v1/sessions?org={ORG}");
    let alices = listed(&fixture, &alice, &sessions).await;
    assert!(
        alices.contains(&session) && alices.contains(&newer),
        "{alices:?}"
    );
    assert!(
        !alices.contains(&own),
        "alice lists bob's session: {alices:?}"
    );
    let bobs = listed(&fixture, &bob, &sessions).await;
    assert_eq!(bobs, vec![own.clone()], "bob lists only his own session");
    let first = listed(&fixture, &bob, &format!("{sessions}&limit=1")).await;
    assert_eq!(first, vec![own], "a page refills past unreadable sessions");

    for path in [
        format!("/v1/tasks/{turn}"),
        format!("/v1/tasks/{turn}/events"),
    ] {
        let response = fixture.call(request("GET", &path, Some(&bob), None)).await;
        assert!(
            matches!(
                response.status(),
                StatusCode::FORBIDDEN | StatusCode::NOT_FOUND
            ),
            "bob reads alice's turn at {path}: {}",
            response.status()
        );
        let response = fixture
            .call(request("GET", &path, Some(&alice), None))
            .await;
        assert_eq!(response.status(), StatusCode::OK, "alice reads {path}");
    }

    let tasks = format!("/v1/tasks?org={ORG}");
    assert!(listed(&fixture, &alice, &tasks).await.contains(&turn));
    let bobs = listed(&fixture, &bob, &tasks).await;
    assert!(!bobs.contains(&turn), "bob lists alice's turn: {bobs:?}");

    let read = rpc(
        &fixture.base,
        &bob,
        "tasks/get",
        json!({ "id": turn }),
        "g-1",
    )
    .await;
    assert!(
        read.get("error").is_some() && read.get("result").is_none(),
        "A2A tasks/get answers alice's turn to bob: {read}"
    );
    let read = rpc(
        &fixture.base,
        &alice,
        "tasks/get",
        json!({ "id": turn }),
        "g-2",
    )
    .await;
    assert!(read.get("error").is_none(), "{read}");
}

/// Adds an org policy row; the store-backed authorizer reads it per request.
async fn add_policy(fixture: &Fixture, name: &str, text: &str) {
    let org = OrgName::new(ORG).unwrap();
    let mut tx = fixture
        .store
        .org_tx(&org)
        .await
        .expect("an org transaction");
    daimyo_store::policies::upsert(&mut tx, ORG, name, None, text, chrono::Utc::now(), 1)
        .await
        .expect("the policy is written");
    tx.commit().await.expect("the policy commits");
}

/// D9: a create carrying a message queues a turn, which is `session::use`; a
/// `forbid` on it refuses the create instead of running the turn (§11a.5).
#[tokio::test]
async fn a_forbid_on_session_use_refuses_a_create_with_a_message() {
    let fixture = Fixture::new().await;
    add_policy(
        &fixture,
        "forbid-session-use",
        r#"forbid (principal, action == Action::"session::use", resource is Session);"#,
    )
    .await;
    let alice = fixture.token("alice");

    let mut create = request(
        "POST",
        &sessions_path(),
        Some(&alice),
        Some(json!({ "operation": OPERATION, "message": { "text": "first" } })),
    );
    create
        .headers_mut()
        .insert("idempotency-key", "key-forbid".parse().unwrap());
    let response = fixture.call(create).await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let problem = json_body(response).await;
    assert_eq!(
        problem["policies"],
        json!(["forbid-session-use#0"]),
        "{problem}"
    );

    let context = daimyo_types::ids::SessionId::generate().to_string();
    let sent = rpc(
        &fixture.base,
        &alice,
        "message/send",
        message("m-forbid", &context, "first"),
        "1",
    )
    .await;
    assert!(
        sent.get("error").is_some(),
        "A2A bypasses the forbid: {sent}"
    );

    assert!(
        listed(&fixture, &alice, &format!("/v1/sessions?org={ORG}"))
            .await
            .is_empty(),
        "a refused create leaves no session behind"
    );
    assert!(
        listed(&fixture, &alice, &format!("/v1/tasks?org={ORG}"))
            .await
            .is_empty(),
        "a refused create runs no turn"
    );
    // The forbid names `session::use` only: a create without a message stands.
    create_session(&fixture, &alice, "key-no-message").await;
}

/// D9: `session::use` and `session::read` decisions land in the audit chain,
/// allows and denials alike (§7.4, §11a.5).
#[tokio::test]
async fn session_use_and_read_decisions_are_audited() {
    let fixture = Fixture::new().await;
    let alice = fixture.token("alice");
    let bob = fixture.token("bob");
    let session = create_session(&fixture, &alice, "key-audit").await;
    send_message(&fixture, &alice, &session, "turn-audit").await;
    let path = format!("/v1/sessions/{session}");
    let response = fixture
        .call(request("GET", &path, Some(&alice), None))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let response = fixture.call(request("GET", &path, Some(&bob), None)).await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let mut sent = request(
        "POST",
        &format!("{path}/messages"),
        Some(&bob),
        Some(json!({ "input": { "text": "bob" } })),
    );
    sent.headers_mut()
        .insert("idempotency-key", "turn-bob".parse().unwrap());
    assert_eq!(fixture.call(sent).await.status(), StatusCode::FORBIDDEN);

    let mut conn = fixture.store.engine_tx().await.expect("engine tx");
    let rows: Vec<(String, String)> = sqlx::query_as(
        "SELECT action, decision FROM audit \
         WHERE action IN ('session::use', 'session::read') ORDER BY id",
    )
    .fetch_all(&mut *conn)
    .await
    .expect("audit rows");
    let _ = conn.commit().await;
    for (action, decision) in [
        ("session::use", "allow"),
        ("session::read", "allow"),
        ("session::read", "deny"),
        ("session::use", "deny"),
    ] {
        assert!(
            rows.iter().any(|row| row.0 == action && row.1 == decision),
            "no {action} {decision} row in {rows:?}"
        );
    }
}

#[tokio::test]
async fn the_openapi_document_lists_the_session_paths() {
    let fixture = Fixture::new().await;
    let response = fixture
        .call(request("GET", "/v1/openapi.json", None, None))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let document = json_body(response).await;
    let paths = document["paths"].as_object().unwrap();
    for path in [
        "/v1/orgs/{org}/projects/{project}/agents/{agent}/sessions",
        "/v1/sessions",
        "/v1/sessions/{id}",
        "/v1/sessions/{id}/messages",
        "/v1/sessions/{id}/events",
        "/v1/sessions/{id}:close",
        "/v1/sessions/{id}:upgrade",
    ] {
        assert!(paths.contains_key(path), "missing {path}");
    }
}

/// One A2A JSON-RPC call against the live server.
async fn rpc(base: &str, token: &str, method: &str, params: Value, id: &str) -> Value {
    let response = reqwest::Client::new()
        .post(format!("{base}/a2a/{ORG}/{PROJECT}/{AGENT}"))
        .bearer_auth(token)
        .json(&json!({ "jsonrpc": "2.0", "id": id, "method": method, "params": params }))
        .send()
        .await
        .expect("the facade answers");
    response.json().await.expect("a JSON-RPC envelope")
}

fn message(message_id: &str, context_id: &str, text: &str) -> Value {
    json!({
        "message": {
            "kind": "message", "role": "user", "messageId": message_id,
            "contextId": context_id,
            "parts": [{ "kind": "data", "data": { "operation": OPERATION, "input": { "text": text } } }],
        }
    })
}

#[tokio::test]
async fn two_messages_with_one_context_id_are_one_session() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let context = daimyo_types::ids::SessionId::generate().to_string();

    let first = rpc(
        &fixture.base,
        &token,
        "message/send",
        message("m-1", &context, "one"),
        "1",
    )
    .await;
    let second = rpc(
        &fixture.base,
        &token,
        "message/send",
        message("m-2", &context, "two"),
        "2",
    )
    .await;
    for envelope in [&first, &second] {
        assert!(envelope.get("error").is_none(), "{envelope}");
        assert_eq!(envelope["result"]["contextId"], context, "{envelope}");
        // The facade answers the accepted turn at once; the supervisor owns
        // its completion, so a fresh turn is still running.
        assert_eq!(
            envelope["result"]["status"]["state"], "working",
            "{envelope}"
        );
    }
    assert_ne!(
        first["result"]["id"], second["result"]["id"],
        "each message is its own turn"
    );

    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/sessions?org={ORG}"),
            Some(&token),
            None,
        ))
        .await;
    let page = json_body(response).await;
    let sessions = page["items"].as_array().unwrap();
    assert_eq!(
        sessions.len(),
        1,
        "both messages landed on one session: {page}"
    );
    assert_eq!(sessions[0]["id"], context);
    assert_eq!(sessions[0]["nextTurn"], 3, "two turns were queued: {page}");
}

#[tokio::test]
async fn mcp_session_create_send_and_tail() {
    use std::time::Duration;

    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let mut headers = std::collections::HashMap::new();
    headers.insert(
        http::HeaderName::from_static("x-daimyo-org"),
        http::HeaderValue::from_static(ORG),
    );
    let config =
        rmcp::transport::streamable_http_client::StreamableHttpClientTransportConfig::with_uri(
            format!("{}/mcp", fixture.base),
        )
        .auth_header(token)
        .custom_headers(headers);
    let transport =
        rmcp::transport::streamable_http_client::StreamableHttpClientTransport::from_config(config);
    let client = rmcp::service::serve_client(rmcp::model::ClientConfig::default(), transport)
        .await
        .expect("the mcp client connects");

    let created = mcp_tool(
        &client,
        "session_create",
        json!({
            "org": ORG, "project": PROJECT, "agent": AGENT, "operation": OPERATION,
            "idempotencyKey": "mcp-session-1",
        }),
    )
    .await;
    let session = created["id"].as_str().expect("a session id").to_owned();

    let turn = mcp_tool(
        &client,
        "session_send",
        json!({
            "sessionId": session, "input": { "text": "hi" },
            "idempotencyKey": "mcp-turn-1",
        }),
    )
    .await;
    assert_eq!(turn["turn"], 1, "{turn}");
    // The turn is queued and owned by the supervisor; the tool answers
    // without waiting for it.
    assert!(turn["task"]["id"].as_str().is_some(), "{turn}");
    assert_eq!(turn["waited"], false, "{turn}");
    assert_eq!(turn["timedOut"], false, "{turn}");

    // With `wait`, the answer says whether the wait ran out with the turn
    // still running (§14.3).
    let mut waiting = Box::pin(mcp_tool(
        &client,
        "session_send",
        json!({
            "sessionId": session, "input": { "text": "again" }, "wait": true,
            "idempotencyKey": "mcp-turn-2",
        }),
    ));
    // No supervisor completes the turn in this fixture. Wait until the server
    // subscribes to the second task, after it has set the deadline. Jump
    // only this test runtime's clock, keeping real I/O on either side.
    let subscribed = async {
        loop {
            if let Some(task) = turns_of(&fixture, &session).await.get(1)
                && daimyo_store::log_wake::subscribers_for(&fixture.store, &task.id) > 0
            {
                return;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::select! {
        _ = &mut waiting => panic!("session_send answered before waiting for its task"),
        ready = tokio::time::timeout(Duration::from_secs(10), subscribed) => {
            ready.expect("session_send subscribes to the second task");
        }
    }
    tokio::time::pause();
    tokio::time::advance(Duration::from_secs(30)).await;
    tokio::time::resume();
    let waited = tokio::time::timeout(Duration::from_secs(5), waiting)
        .await
        .expect("session_send answers after its deadline");
    assert_eq!(waited["turn"], 2, "{waited}");
    assert_eq!(waited["waited"], true, "{waited}");
    assert_eq!(waited["timedOut"], true, "{waited}");
    let state = waited["task"]["state"]
        .as_str()
        .expect("a task state")
        .parse::<daimyo_types::task::TaskState>()
        .expect("a known task state");
    assert!(!state.is_terminal(), "{waited}");

    let tail = mcp_tool(
        &client,
        "session_events_tail",
        json!({ "sessionId": session }),
    )
    .await;
    // Without `waitSeconds` the tail still returns the stored log at once
    // (E7-a): the session's own events and both turns' `pending` events.
    let events = tail["events"].as_array().expect("an event list");
    assert!(events.len() >= 3, "{tail}");
    let sequences: Vec<i64> = events
        .iter()
        .map(|event| event["sequence"].as_i64().expect("a sequence"))
        .collect();
    assert_eq!(sequences[0], 1, "{tail}");
    assert!(
        sequences.windows(2).all(|pair| pair[1] == pair[0] + 1),
        "{tail}"
    );
    assert_eq!(tail["nextAfter"], json!(sequences.last()), "{tail}");

    // Caught up and no wait: answers at once with nothing, like
    // `task_events_tail`.
    let started = std::time::Instant::now();
    let caught_up = mcp_tool(
        &client,
        "session_events_tail",
        json!({ "sessionId": session, "after": 1_000_000 }),
    )
    .await;
    assert_eq!(caught_up["events"], json!([]), "{caught_up}");
    assert_eq!(caught_up["nextAfter"], Value::Null, "{caught_up}");
    assert!(started.elapsed() < std::time::Duration::from_secs(5));
    client.cancel().await.expect("the client closes");
}

async fn mcp_tool(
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
        .unwrap_or_else(|err| panic!("tool {name} failed: {err}"));
    assert!(!result.is_error.unwrap_or(false), "{name}: {result:?}");
    result.structured_content.unwrap_or(Value::Null)
}

/// An org file `owner` created: its row, and its object in the org bucket.
async fn upload_owned(fixture: &Fixture, owner: &str, key: &str, bytes: &'static [u8]) {
    let mut tx = fixture.store.engine_tx().await.expect("a transaction");
    daimyo_store::files::insert(
        &mut tx,
        ORG,
        &daimyo_store::files::NewFile {
            key: key.to_owned(),
            owner: format!("user:{owner}"),
            project: None,
            content_type: None,
            expires_at: None,
        },
    )
    .await
    .expect("the row is inserted");
    tx.commit().await.expect("committed");
    let stores = daimyo_archive::ObjectStores::new(&daimyo_archive::StorageConfig::from_env());
    daimyo_archive::journal::write_object(
        &stores,
        "daimyo-dev",
        key,
        bytes::Bytes::from_static(bytes),
    )
    .await
    .expect("the object is written");
}

/// The turns of a session, oldest first.
async fn turns_of(fixture: &Fixture, session: &str) -> Vec<daimyo_store::tasks::TaskRow> {
    let mut tx = fixture.store.engine_tx().await.expect("a transaction");
    let id: daimyo_types::ids::SessionId = session.parse().expect("a session id");
    daimyo_store::sessions::turns(&mut tx, &id)
        .await
        .expect("the turns")
}

/// A message whose file input the caller cannot read is refused, and no turn
/// is queued: the REST route passes `files` to the engine's input check
/// (§11c.2). Before it did, the same body was accepted and the turn ran.
#[tokio::test]
async fn a_message_naming_a_file_the_caller_cannot_read_queues_no_turn() {
    let fixture = Fixture::with_archive().await;
    let token = fixture.token("alice");
    let session = create_session(&fixture, &token, "key-missing-file").await;
    let mut sent = request(
        "POST",
        &format!("/v1/sessions/{session}/messages"),
        Some(&token),
        Some(json!({
            "input": { "text": "read the brief" },
            "files": [{ "key": format!("users/bob/{}", ulid::Ulid::generate()), "path": "brief.txt" }],
        })),
    );
    sent.headers_mut()
        .insert("idempotency-key", "turn-missing-file".parse().unwrap());
    let response = fixture.call(sent).await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);
    let problem = json_body(response).await;
    assert!(
        problem["type"]
            .as_str()
            .is_some_and(|kind| kind.ends_with("/policy-denied")),
        "{problem}"
    );
    assert!(
        turns_of(&fixture, &session).await.is_empty(),
        "no turn was queued"
    );
}

/// A file the caller may read but that does not exist fails the message with
/// not-found, naming the key (§11c.2, campaign 2 E-D7): a 403 is for a real
/// policy denial only.
#[tokio::test]
async fn a_message_naming_a_missing_file_says_which_key_is_missing() {
    let fixture = Fixture::with_archive().await;
    let token = fixture.token("alice");
    let session = create_session(&fixture, &token, "key-absent-file").await;
    let key = format!("users/alice/{}", ulid::Ulid::generate());
    let mut sent = request(
        "POST",
        &format!("/v1/sessions/{session}/messages"),
        Some(&token),
        Some(json!({
            "input": { "text": "read the brief" },
            "files": [{ "key": key, "path": "brief.txt" }],
        })),
    );
    sent.headers_mut()
        .insert("idempotency-key", "turn-absent-file".parse().unwrap());
    let response = fixture.call(sent).await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);
    let problem = json_body(response).await;
    assert!(
        problem["detail"]
            .as_str()
            .is_some_and(|detail| detail.contains(&key)),
        "{problem}"
    );
    assert!(
        turns_of(&fixture, &session).await.is_empty(),
        "no turn was queued"
    );
}

/// A file the caller owns rides on the turn it queues: the turn's task
/// carries the input the launch presigns (§11c.2).
#[tokio::test]
async fn a_message_naming_a_readable_file_queues_a_turn_that_carries_it() {
    let fixture = Fixture::with_archive().await;
    let token = fixture.token("alice");
    let session = create_session(&fixture, &token, "key-readable-file").await;
    let key = format!("users/alice/{}", ulid::Ulid::generate());
    upload_owned(&fixture, "alice", &key, b"for the turn").await;
    let mut sent = request(
        "POST",
        &format!("/v1/sessions/{session}/messages"),
        Some(&token),
        Some(json!({
            "input": { "text": "read it" },
            "files": [{ "key": key, "path": "notes/brief.txt" }],
        })),
    );
    sent.headers_mut()
        .insert("idempotency-key", "turn-readable-file".parse().unwrap());
    let response = fixture.call(sent).await;
    assert_eq!(response.status(), StatusCode::OK);
    let task = json_body(response).await["task"]["id"]
        .as_str()
        .unwrap()
        .to_owned();
    let turns = turns_of(&fixture, &session).await;
    let turn = turns
        .iter()
        .find(|turn| turn.id == task)
        .expect("the turn is queued");
    assert_eq!(
        turn.files,
        json!([{ "key": key, "path": "notes/brief.txt" }])
    );
}

/// A file input naming neither a key nor a prefix is invalid input.
#[tokio::test]
async fn a_file_input_without_a_key_or_prefix_is_invalid_input() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let session = create_session(&fixture, &token, "key-bad-file").await;
    let mut sent = request(
        "POST",
        &format!("/v1/sessions/{session}/messages"),
        Some(&token),
        Some(json!({
            "input": { "text": "read it" },
            "files": [{ "path": "brief.txt" }],
        })),
    );
    sent.headers_mut()
        .insert("idempotency-key", "turn-bad-file".parse().unwrap());
    let response = fixture.call(sent).await;
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
    assert!(
        turns_of(&fixture, &session).await.is_empty(),
        "no turn was queued"
    );
}

#[tokio::test]
async fn warming_a_session_answers_accepted_then_ok_and_closed_conflicts() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let other = fixture.token("bob");
    let session = create_session(&fixture, &token, "key-warm").await;

    // No supervisor runs in this fixture, so a hot session stays hot:
    // warming it is the idempotent no-op.
    let response = fixture
        .call(request(
            "POST",
            &format!("/v1/sessions/{session}:warm"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let warmed = json_body(response).await;
    assert_eq!(warmed["id"], session);
    assert_eq!(warmed["state"], "hot");
    assert!(
        turns_of(&fixture, &session).await.is_empty(),
        "warm queues no turn"
    );

    // Another principal is refused as for any session::use action.
    let response = fixture
        .call(request(
            "POST",
            &format!("/v1/sessions/{session}:warm"),
            Some(&other),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::FORBIDDEN);

    // Unknown session: not found.
    let missing = daimyo_types::ids::SessionId::generate();
    let response = fixture
        .call(request(
            "POST",
            &format!("/v1/sessions/{missing}:warm"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    // Move the row to cold directly (no supervisor here to idle it out),
    // then warm: 202 with the session hot again, still no turn queued.
    {
        let mut tx = fixture.store.engine_tx().await.expect("engine tx");
        let id: daimyo_types::ids::SessionId = session.parse().unwrap();
        let moved = daimyo_store::sessions::transition(
            &mut tx,
            &id,
            daimyo_types::session::SessionState::Hot,
            daimyo_types::session::SessionState::Cold,
        )
        .await
        .expect("transition");
        assert!(moved);
        tx.commit().await.expect("commit");
    }
    let response = fixture
        .call(request(
            "POST",
            &format!("/v1/sessions/{session}:warm"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::ACCEPTED, "cold warm is 202");
    let warmed = json_body(response).await;
    assert_eq!(warmed["state"], "hot");
    assert!(
        turns_of(&fixture, &session).await.is_empty(),
        "warm queues no turn"
    );

    // Warming again is the hot no-op: the 202 above came from the engine
    // reporting the cold->hot transition it made under the row lock, and
    // this 200 from it reporting no transition (no route pre-read).
    let response = fixture
        .call(request(
            "POST",
            &format!("/v1/sessions/{session}:warm"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);

    // Closed: 409 conflict.
    let response = fixture
        .call(request(
            "POST",
            &format!("/v1/sessions/{session}:close"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let response = fixture
        .call(request(
            "POST",
            &format!("/v1/sessions/{session}:warm"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::CONFLICT);
    let problem = json_body(response).await;
    assert_eq!(problem["status"], 409);
}

#[tokio::test]
async fn the_openapi_document_lists_the_warm_path() {
    let fixture = Fixture::new().await;
    let response = fixture
        .call(request("GET", "/v1/openapi.json", None, None))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let document = json_body(response).await;
    let operation = &document["paths"]["/v1/sessions/{id}:warm"]["post"];
    assert!(
        operation.is_object(),
        "warm operation documented: {operation}"
    );
    assert!(operation["responses"].get("202").is_some(), "{operation}");
    assert!(operation["responses"].get("200").is_some(), "{operation}");
    assert!(operation["responses"].get("409").is_some(), "{operation}");
}

/// Packs `files` into one tar.zst journal state object, as the sidecar does.
fn pack_journal(files: &[(&str, &[u8])]) -> Vec<u8> {
    let mut encoder = zstd::stream::write::Encoder::new(Vec::new(), 3).unwrap();
    {
        let mut builder = tar::Builder::new(&mut encoder);
        for (path, bytes) in files {
            let mut header = tar::Header::new_gnu();
            header.set_mode(0o644);
            header.set_size(bytes.len() as u64);
            header.set_mtime(1_700_000_000);
            builder
                .append_data(&mut header, path, std::io::Cursor::new(*bytes))
                .unwrap();
        }
        builder.finish().unwrap();
    }
    encoder.finish().unwrap()
}

/// Writes a two-object journal (base + increment: a file modified across
/// two turns, one deleted) for `session` into the dev bucket, as the
/// sidecar's journal sync would (§8.7), and marks the session cold.
async fn seed_cold_journal(fixture: &Fixture, session: &str) {
    use sha2::{Digest, Sha256};
    let stores = daimyo_archive::ObjectStores::new(&daimyo_archive::StorageConfig::from_env());
    let prefix = daimyo_archive::journal::session_prefix(PROJECT, AGENT, session);
    let base = pack_journal(&[
        ("keep.txt", b"v1"),
        ("gone.txt", b"old"),
        ("dir/a.txt", b"a"),
    ]);
    let inc = pack_journal(&[("keep.txt", b"v2-longer"), ("dir/b.txt", b"b")]);
    let state =
        |key: &str, bytes: &[u8], deleted: Vec<String>| daimyo_archive::journal::StateObject {
            key: key.to_owned(),
            bytes: bytes.len() as u64,
            sha256: hex::encode(Sha256::digest(bytes)),
            turn: None,
            deleted,
        };
    let base_key = format!("{prefix}state/base-1.tar.zst");
    let inc_key = format!("{prefix}state/inc-1-1.tar.zst");
    daimyo_archive::journal::write_object(
        &stores,
        "daimyo-dev",
        &base_key,
        bytes::Bytes::from(base.clone()),
    )
    .await
    .unwrap();
    daimyo_archive::journal::write_object(
        &stores,
        "daimyo-dev",
        &inc_key,
        bytes::Bytes::from(inc.clone()),
    )
    .await
    .unwrap();
    let manifest = daimyo_archive::journal::Manifest {
        version: daimyo_archive::journal::MANIFEST_VERSION,
        last_sequence: 2,
        open_calls: None,
        segments: Vec::new(),
        chains: vec![daimyo_archive::journal::Chain {
            generation: 1,
            base: state(&base_key, &base, Vec::new()),
            increments: vec![state(&inc_key, &inc, vec!["gone.txt".to_owned()])],
        }],
        updated: "2026-10-13T00:00:00Z".to_owned(),
    };
    daimyo_archive::journal::write_object(
        &stores,
        "daimyo-dev",
        &format!("{prefix}manifest.json"),
        bytes::Bytes::from(serde_json::to_vec(&manifest).unwrap()),
    )
    .await
    .unwrap();
    // Cold: no pod, only the journal (and a saved workspace) remain.
    let mut conn = fixture.store.engine_conn().await.unwrap();
    sqlx::query("UPDATE sessions SET state = 'cold', pod_handle = NULL WHERE id = $1")
        .bind(session)
        .execute(&mut *conn)
        .await
        .unwrap();
}

async fn body_bytes(response: axum::response::Response) -> Vec<u8> {
    response
        .into_body()
        .collect()
        .await
        .unwrap()
        .to_bytes()
        .to_vec()
}

#[tokio::test]
async fn a_cold_session_reads_its_workspace_from_the_journal() {
    let fixture = Fixture::with_archive().await;
    let alice = fixture.token("alice");
    let session = create_session(&fixture, &alice, "key-files").await;
    seed_cold_journal(&fixture, &session).await;

    // The file modified across two turns returns the latest bytes.
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/sessions/{session}/files/keep.txt"),
            Some(&alice),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["x-daimyo-workspace-source"], "journal",);
    assert_eq!(
        response.headers()["x-daimyo-workspace-synced-at"],
        "2026-10-13T00:00:00Z"
    );
    assert_eq!(body_bytes(response).await, b"v2-longer");

    // A nested file.
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/sessions/{session}/files/dir/b.txt"),
            Some(&alice),
            None,
        ))
        .await;
    assert_eq!(body_bytes(response).await, b"b");

    // The deleted file is 404.
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/sessions/{session}/files/gone.txt"),
            Some(&alice),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::NOT_FOUND);

    // The listing draws the tree without a tar.
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/sessions/{session}/files?recursive=true"),
            Some(&alice),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["x-daimyo-workspace-source"], "journal");
    let listing = json_body(response).await;
    let entries = listing["entries"].as_array().unwrap();
    let paths: Vec<&str> = entries
        .iter()
        .map(|e| e["path"].as_str().unwrap())
        .collect();
    assert_eq!(
        paths,
        vec!["dir", "dir/a.txt", "dir/b.txt", "keep.txt"],
        "{listing}"
    );
    let keep = entries.iter().find(|e| e["path"] == "keep.txt").unwrap();
    assert_eq!(keep["type"], "file");
    assert_eq!(keep["size"], 9);
    assert!(keep["modified"].is_string(), "{keep}");
    let dir = entries.iter().find(|e| e["path"] == "dir").unwrap();
    assert_eq!(dir["type"], "dir");

    // Non-recursive listing of dir/.
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/sessions/{session}/files?path=dir"),
            Some(&alice),
            None,
        ))
        .await;
    let listing = json_body(response).await;
    let paths: Vec<&str> = listing["entries"]
        .as_array()
        .unwrap()
        .iter()
        .map(|e| e["path"].as_str().unwrap())
        .collect();
    assert_eq!(paths, vec!["dir/a.txt", "dir/b.txt"]);

    // The archive is a tar of the directory, members relative to it.
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/sessions/{session}/archive?path=dir"),
            Some(&alice),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["content-type"], "application/x-tar");
    let tar_bytes = body_bytes(response).await;
    let mut archive = tar::Archive::new(std::io::Cursor::new(tar_bytes));
    let names: Vec<String> = archive
        .entries()
        .unwrap()
        .map(|e| e.unwrap().path().unwrap().to_string_lossy().into_owned())
        .collect();
    assert_eq!(names, vec!["a.txt", "b.txt"]);

    // Path traversal and absolute paths are refused as invalid input.
    for path in [
        format!("/v1/sessions/{session}/files/../secret"),
        format!("/v1/sessions/{session}/files/%2e%2e/secret"),
        format!("/v1/sessions/{session}/files//etc/passwd"),
    ] {
        let response = fixture
            .call(request("GET", &path, Some(&alice), None))
            .await;
        assert!(
            matches!(
                response.status(),
                StatusCode::UNPROCESSABLE_ENTITY | StatusCode::NOT_FOUND
            ),
            "{path}: {}",
            response.status()
        );
        if response.status() == StatusCode::UNPROCESSABLE_ENTITY {
            // ok: invalid-input is the sandbox rule
        }
    }
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/sessions/{session}/files?path=../secret"),
            Some(&alice),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);

    // A non-owner gets the same answer as another session read: 403.
    let bob = fixture.token("bob");
    for path in [
        format!("/v1/sessions/{session}/files/keep.txt"),
        format!("/v1/sessions/{session}/files"),
        format!("/v1/sessions/{session}/archive"),
    ] {
        let response = fixture.call(request("GET", &path, Some(&bob), None)).await;
        assert_eq!(response.status(), StatusCode::FORBIDDEN, "{path}");
    }
}

async fn live_client() -> async_nats::Client {
    async_nats::connect(nats_url())
        .await
        .expect("dev NATS connects")
}

async fn publish_delta(
    client: &async_nats::Client,
    session: &str,
    turn: u32,
    msg: &str,
    block: u32,
    kind: &str,
) {
    let session = session.parse().unwrap();
    let subject = daimyo_types::events::session_live_subject(&OrgName::new(ORG).unwrap(), &session);
    client
        .publish(
            subject,
            serde_json::to_vec(&json!({
                "type": "text_delta", "turn": turn, "msg": msg, "block": block,
                "kind": kind, "offset": 0, "text": "hello",
            }))
            .unwrap()
            .into(),
        )
        .await
        .unwrap();
    client.flush().await.unwrap();
}

#[tokio::test]
async fn live_delta_frame_has_turn_and_no_sse_id() {
    use futures::StreamExt;
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let session = create_session(&fixture, &token, "live-delta").await;
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/sessions/{session}/events?after=1000000"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body().into_data_stream();
    let client = live_client().await;
    publish_delta(&client, &session, 7, "message-1", 2, "text").await;
    let frame = tokio::time::timeout(std::time::Duration::from_secs(2), body.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    let frame = std::str::from_utf8(&frame).unwrap();
    assert!(frame.starts_with("event: delta\n"), "{frame}");
    assert!(
        !frame.lines().any(|line| line.starts_with("id:")),
        "{frame}"
    );
    let data: Value = serde_json::from_str(
        frame
            .lines()
            .find_map(|line| line.strip_prefix("data: "))
            .unwrap(),
    )
    .unwrap();
    assert_eq!(
        data,
        json!({"type":"text_delta", "turn":7, "msg":"message-1", "block":2, "kind":"text", "offset":0, "text":"hello"})
    );
}

#[tokio::test]
async fn replayed_finals_drop_only_the_matching_delta_triple() {
    use futures::StreamExt;
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let session = create_session(&fixture, &token, "live-finalized").await;
    let id = session.parse().unwrap();
    let mut tx = fixture.store.engine_tx().await.unwrap();
    for (block, kind) in [(2, "text"), (3, "reasoning")] {
        let event = daimyo_types::events::CloudEvent::new(
            "/test",
            "/test",
            daimyo_types::events::TASK_EVENT_V1,
            0,
            json!({"type":kind,"turn":7,"msg":"message-1","block":block,"text":"final"}),
        );
        daimyo_store::sessions::append_event(&mut tx, &id, event, None)
            .await
            .unwrap();
    }
    tx.commit().await.unwrap();
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/sessions/{session}/events"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body().into_data_stream();
    let client = live_client().await;
    // These arrive before the response body is polled: replay must win first.
    publish_delta(&client, &session, 7, "message-1", 2, "text").await;
    publish_delta(&client, &session, 7, "message-1", 3, "reasoning").await;
    publish_delta(&client, &session, 8, "message-1", 2, "text").await;
    let frames = tokio::time::timeout(std::time::Duration::from_secs(3), async {
        let mut frames = String::new();
        loop {
            let bytes = body.next().await.unwrap().unwrap();
            frames.push_str(std::str::from_utf8(&bytes).unwrap());
            if frames.contains("event: delta\n") {
                break frames;
            }
        }
    })
    .await
    .unwrap();
    let deltas: Vec<Value> = frames
        .split("\n\n")
        .filter(|frame| frame.starts_with("event: delta\n"))
        .map(|frame| {
            serde_json::from_str(
                frame
                    .lines()
                    .find_map(|line| line.strip_prefix("data: "))
                    .unwrap(),
            )
            .unwrap()
        })
        .collect();
    assert_eq!(deltas.len(), 1, "{frames}");
    assert_eq!(deltas[0]["turn"], 8, "{frames}");
    assert!(
        frames.contains("\"type\":\"text\"") && frames.contains("\"type\":\"reasoning\""),
        "{frames}"
    );
}

#[tokio::test]
async fn a_stored_event_reaches_an_open_stream_by_wake_not_by_poll() {
    use futures::StreamExt;

    // The backstop is an hour out, so the only way the appended event arrives
    // inside this test is the wake waking the stream.
    let fixture = Fixture::build_with(
        false,
        std::time::Duration::from_secs(3600),
        std::time::Duration::from_secs(3600),
        None,
    )
    .await;
    let token = fixture.token("alice");
    let session = create_session(&fixture, &token, "wake-one").await;
    let other = create_session(&fixture, &token, "wake-other").await;
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/sessions/{session}/events?after=1"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    // A second stream of the same session: both must share the one listener.
    let second = fixture
        .call(request(
            "GET",
            &format!("/v1/sessions/{session}/events?after=1"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(second.status(), StatusCode::OK);
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        daimyo_store::log_wake::listener_attached_for(&fixture.store),
    )
    .await
    .expect("the replica's one listener attaches");
    assert_eq!(
        daimyo_store::log_wake::subscribers_for(&fixture.store, &session),
        2,
        "both open streams share the one fan-out entry"
    );
    assert_eq!(
        daimyo_store::log_wake::subscribers_for(&fixture.store, &other),
        0
    );

    let seen = daimyo_store::log_wake::dispatched_for(&fixture.store);
    let mut tx = fixture.store.engine_tx().await.unwrap();
    let foreign = daimyo_types::events::CloudEvent::new(
        "/test",
        "/test",
        daimyo_types::events::SESSION_V1,
        0,
        json!({"state": "other"}),
    );
    daimyo_store::sessions::append_event(&mut tx, &other.parse().unwrap(), foreign, None)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        daimyo_store::log_wake::dispatched_past_for(&fixture.store, seen),
    )
    .await
    .expect("the other session's notification was delivered");

    let mut body = response.into_body().into_data_stream();
    let mut second_body = second.into_body().into_data_stream();
    // The other session's notification must not produce a frame here. Nothing
    // else can: the ping and the backstop are both an hour out.
    assert!(
        tokio::time::timeout(std::time::Duration::from_millis(300), body.next())
            .await
            .is_err(),
        "a notification for another session emits nothing"
    );

    let mut tx = fixture.store.engine_tx().await.unwrap();
    let event = daimyo_types::events::CloudEvent::new(
        "/test",
        "/test",
        daimyo_types::events::SESSION_V1,
        0,
        json!({"state": "woken"}),
    );
    daimyo_store::sessions::append_event(&mut tx, &session.parse().unwrap(), event, None)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    let frame = tokio::time::timeout(std::time::Duration::from_secs(5), body.next())
        .await
        .expect("the wake delivers the stored event well inside the old 1s poll")
        .unwrap()
        .unwrap();
    let frame = String::from_utf8(frame.to_vec()).unwrap();
    assert!(frame.contains("\"state\":\"woken\""), "{frame}");
    let again = tokio::time::timeout(std::time::Duration::from_secs(5), second_body.next())
        .await
        .expect("the second stream wakes from the same listener")
        .unwrap()
        .unwrap();
    let again = String::from_utf8(again.to_vec()).unwrap();
    assert!(again.contains("\"state\":\"woken\""), "{again}");
    assert_eq!(
        daimyo_store::log_wake::subscribers_for(&fixture.store, &session),
        2
    );
}

#[tokio::test]
async fn idle_session_stream_emits_short_injected_ping_comment() {
    use futures::StreamExt;
    let fixture = Fixture::build(false, std::time::Duration::from_millis(20)).await;
    let token = fixture.token("alice");
    let session = create_session(&fixture, &token, "live-ping").await;
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/sessions/{session}/events?after=1000000"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body().into_data_stream();
    let frame = tokio::time::timeout(std::time::Duration::from_secs(2), body.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert_eq!(&frame[..], b": ping\n\n");
}

#[tokio::test]
async fn unavailable_live_broker_still_replays_and_pings() {
    use futures::StreamExt;
    let fixture = Fixture::build(false, std::time::Duration::from_millis(20)).await;
    let token = fixture.token("alice");
    let session = create_session(&fixture, &token, "durable-only").await;
    fixture
        .nats
        .client_for_org(&OrgName::new(ORG).unwrap())
        .drain()
        .await
        .unwrap();
    // This request also compiles Cedar authorization (about 2s alone), outside
    // the handler's separate 1s live-subscription deadline. Allow setup headroom.
    let response = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        fixture.call(request(
            "GET",
            &format!("/v1/sessions/{session}/events"),
            Some(&token),
            None,
        )),
    )
    .await
    .expect("unavailable live delivery does not block durable SSE");
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body().into_data_stream();
    let frames = tokio::time::timeout(std::time::Duration::from_secs(2), async {
        let mut frames = String::new();
        loop {
            let bytes = body.next().await.unwrap().unwrap();
            frames.push_str(std::str::from_utf8(&bytes).unwrap());
            if frames.contains(": ping\n\n") {
                break frames;
            }
        }
    })
    .await
    .unwrap();
    assert!(frames.contains("id: 1\n"), "{frames}");
    assert!(frames.contains("event: daimyo.session.v1\n"), "{frames}");
}

struct StreamingBackend {
    url: Url,
}

#[async_trait::async_trait]
impl daimyo_launcher::Backend for StreamingBackend {
    async fn start(
        &self,
        _spec: &daimyo_launcher::LaunchSpec,
    ) -> Result<(daimyo_launcher::Handle, Url), daimyo_launcher::LaunchError> {
        Ok((
            daimyo_launcher::Handle(json!({"agent":"streaming"})),
            self.url.clone(),
        ))
    }

    async fn locate(
        &self,
        _handle: &daimyo_launcher::Handle,
    ) -> Result<Option<Url>, daimyo_launcher::LaunchError> {
        Ok(Some(self.url.clone()))
    }

    async fn finish(
        &self,
        _handle: &daimyo_launcher::Handle,
    ) -> Result<(), daimyo_launcher::LaunchError> {
        Ok(())
    }

    async fn exec_in_sidecar(
        &self,
        _handle: &daimyo_launcher::Handle,
        _argv: &[String],
        _timeout: std::time::Duration,
    ) -> Result<std::process::Output, daimyo_launcher::LaunchError> {
        Ok(std::process::Output {
            status: std::process::ExitStatus::default(),
            stdout: Vec::new(),
            stderr: Vec::new(),
        })
    }

    async fn replace_grants(
        &self,
        _handle: &daimyo_launcher::Handle,
        _grants: &daimyo_types::grants::GrantsFile,
    ) -> Result<(), daimyo_launcher::LaunchError> {
        Ok(())
    }
}

#[tokio::test]
async fn session_turn_agent_deltas_reach_open_sse_without_durable_storage() {
    use futures::StreamExt;
    let (agent, final_gate) = scripted_agent::ScriptedAgent::spawn_live_final_gated().await;
    let fixture = Fixture::build_with_agent(
        false,
        std::time::Duration::from_secs(15),
        Some(agent.url().clone()),
    )
    .await;
    let token = fixture.token("alice");
    let session = create_session(&fixture, &token, "engine-live-sse").await;
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/sessions/{session}/events"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = response.into_body().into_data_stream();
    let first = tokio::time::timeout(std::time::Duration::from_secs(5), body.next())
        .await
        .unwrap()
        .unwrap()
        .unwrap();
    assert!(std::str::from_utf8(&first).unwrap().contains("id: 1\n"));
    let mut sent = request(
        "POST",
        &format!("/v1/sessions/{session}/messages"),
        Some(&token),
        Some(json!({"input":{"liveDeltas":true,"n":1}})),
    );
    sent.headers_mut()
        .insert("idempotency-key", "engine-live-turn".parse().unwrap());
    let response = fixture.call(sent).await;
    assert_eq!(response.status(), StatusCode::OK);
    let turn = json_body(response).await;
    assert_eq!(turn["turn"], 1);
    let shutdown = tokio_util::sync::CancellationToken::new();
    let engine = daimyo_engine::session::SessionEngine::new(fixture.engine.clone());
    let engine_shutdown = shutdown.clone();
    let engine = tokio::spawn(async move { engine.run(engine_shutdown).await });
    let deltas = tokio::time::timeout(std::time::Duration::from_secs(20), async {
        let mut deltas = Vec::new();
        loop {
            let frame = body.next().await.unwrap().unwrap();
            let frame = std::str::from_utf8(&frame).unwrap();
            if frame.starts_with("event: delta\n") {
                assert!(
                    !frame.lines().any(|line| line.starts_with("id:")),
                    "{frame}"
                );
                let data: Value = serde_json::from_str(
                    frame
                        .lines()
                        .find_map(|line| line.strip_prefix("data: "))
                        .unwrap(),
                )
                .unwrap();
                assert_eq!(data["turn"], 1, "{data}");
                assert_eq!(data["type"], "text_delta", "{data}");
                deltas.push(data);
                if deltas.len() == 4 {
                    final_gate.notify_one();
                }
            } else if frame.contains("\"type\":\"text\"") {
                break deltas;
            }
        }
    })
    .await
    .expect("agent deltas and authoritative final reach the open API stream");
    assert_eq!(deltas.len(), 4, "{deltas:?}");
    let session = session.parse().unwrap();
    let (_, durable) = daimyo_engine::session::session_log_page(&fixture.store, &session, 0, 500)
        .await
        .unwrap();
    assert!(
        durable
            .iter()
            .all(|event| event.data["type"] != "text_delta")
    );
    assert!(
        durable
            .iter()
            .any(|event| event.data["type"] == "text" && event.data["turn"] == 1)
    );
    shutdown.cancel();
    engine.await.expect("session engine stops");
}

/// `POST /v1/sessions/{id}:rewind` (§11a.7).
async fn rewind(
    fixture: &Fixture,
    token: &str,
    session: &str,
    key: &str,
    body: Value,
) -> axum::response::Response {
    let mut request = request(
        "POST",
        &format!("/v1/sessions/{session}:rewind"),
        Some(token),
        Some(body),
    );
    request
        .headers_mut()
        .insert("idempotency-key", key.parse().unwrap());
    fixture.call(request).await
}
/// Runs the session engine until `task` reaches a terminal state, then stops
/// it. A rewind refuses while a turn is queued or running (§11a.7).
async fn finish_turn(fixture: &Fixture, task: &str) {
    let shutdown = tokio_util::sync::CancellationToken::new();
    let engine = daimyo_engine::session::SessionEngine::new(fixture.engine.clone());
    let engine_shutdown = shutdown.clone();
    let running = tokio::spawn(async move { engine.run(engine_shutdown).await });
    let task_id: TaskId = task.parse().unwrap();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(20);
    loop {
        assert!(
            std::time::Instant::now() < deadline,
            "the turn did not finish"
        );
        let mut conn = fixture.store.engine_conn().await.unwrap();
        let row = daimyo_store::tasks::get(&mut conn, &task_id)
            .await
            .unwrap()
            .expect("the turn exists");
        conn.close().await.unwrap();
        if row.state.is_terminal() {
            break;
        }
        tokio::time::sleep(std::time::Duration::from_millis(100)).await;
    }
    shutdown.cancel();
    running.await.expect("the session engine stops");
}

#[tokio::test]
async fn rewinding_a_session_supersedes_and_replays_once() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let session = create_session(&fixture, &token, "rewind-create").await;
    let first = send_message(&fixture, &token, &session, "rewind-turn-1").await;
    finish_turn(&fixture, &first).await;
    let response = rewind(
        &fixture,
        &token,
        &session,
        "rewind-1",
        json!({ "toTurn": 0, "message": { "input": { "n": 2 } } }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let body = json_body(response).await;
    assert_eq!(body["session"]["id"], session);
    let turn = body["turn"]["task"]["turn"].as_u64().unwrap();
    assert!(turn > 0, "the queued turn has a stored number");
    // The same key returns the same turn and does not queue another.
    let again = rewind(
        &fixture,
        &token,
        &session,
        "rewind-1",
        json!({ "toTurn": 0, "message": { "input": { "n": 2 } } }),
    )
    .await;
    let replayed = json_body(again).await;
    assert_eq!(replayed["turn"]["task"]["id"], body["turn"]["task"]["id"]);
    let _ = first;
}

#[tokio::test]
async fn rewinding_past_the_latest_turn_is_invalid() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let session = create_session(&fixture, &token, "rewind-past").await;
    let response = rewind(
        &fixture,
        &token,
        &session,
        "rewind-past-1",
        json!({ "toTurn": 5 }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn listing_sessions_filters_by_forked_from() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let session = create_session(&fixture, &token, "fork-create").await;
    let turn = send_message(&fixture, &token, &session, "fork-turn").await;
    finish_turn(&fixture, &turn).await;
    let mut fork = request(
        "POST",
        &format!("/v1/sessions/{session}:fork"),
        Some(&token),
        Some(json!({ "message": { "input": { "n": 1 } } })),
    );
    fork.headers_mut()
        .insert("idempotency-key", "fork-1".parse().unwrap());
    let response = fixture.call(fork).await;
    assert_eq!(response.status(), StatusCode::OK);
    let forked = json_body(response).await;
    assert_eq!(forked["forkedFrom"], session);
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/sessions?org={ORG}&forkedFrom={session}"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let page = json_body(response).await;
    assert_eq!(page["items"][0]["id"], forked["id"]);
}

/// The session stream across a rewind keeps a monotone cursor and delivers
/// the rewind event (§11a.7).
#[tokio::test]
async fn the_session_stream_delivers_a_rewind_with_a_monotone_cursor() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let session = create_session(&fixture, &token, "sse-rewind-create").await;
    let turn = send_message(&fixture, &token, &session, "sse-rewind-turn").await;
    finish_turn(&fixture, &turn).await;
    let response = rewind(
        &fixture,
        &token,
        &session,
        "sse-rewind-1",
        json!({ "toTurn": 0 }),
    )
    .await;
    assert_eq!(response.status(), StatusCode::OK);
    let response = fixture
        .call(request(
            "GET",
            &format!("/v1/sessions/{session}/events"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(response.status(), StatusCode::OK);
    let mut body = http_body_util::BodyExt::into_data_stream(response.into_body());
    use futures::StreamExt;
    let mut text = String::new();
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while !text.contains("rewound") && std::time::Instant::now() < deadline {
        if let Ok(Some(chunk)) =
            tokio::time::timeout(std::time::Duration::from_secs(2), body.next()).await
            && let Some(bytes) = chunk.ok()
        {
            text.push_str(&String::from_utf8_lossy(&bytes));
        }
    }
    assert!(
        text.contains("rewound"),
        "the rewind event is delivered: {text}"
    );
    let ids: Vec<i64> = text
        .lines()
        .filter_map(|line| line.strip_prefix("id: "))
        .filter_map(|id| id.parse().ok())
        .collect();
    let mut sorted = ids.clone();
    sorted.sort();
    sorted.dedup();
    assert_eq!(
        ids, sorted,
        "the cursor stays monotone across the rewind: {ids:?}"
    );
}

/// Finite recent-events endpoints (`GET /v1/sessions/{id}/events/recent` and
/// `GET /v1/tasks/{id}/events/recent`) tail backwards via `(id, sequence)`,
/// filter by `kinds`, support incremental `after`, and validate inputs.
#[tokio::test]
async fn session_and_task_recent_events_tail_filter_and_increment() {
    let fixture = Fixture::new().await;
    let token = fixture.token("alice");
    let session = create_session(&fixture, &token, "recent-events-create").await;
    let turn = send_message(&fixture, &token, &session, "recent-events-turn").await;
    let task_id: TaskId = turn.parse().unwrap();

    // Append mixed progress events to the turn task: text, tool_call, tool_result, reasoning.
    let source = format!("/orgs/{ORG}/projects/{PROJECT}");
    let subject = format!("agents/{AGENT}/tasks/{task_id}");
    let nats_subject = format!("daimyo.{ORG}.tasks.{PROJECT}.{AGENT}.{task_id}.events");
    let payloads = vec![
        json!({ "type": "text", "text": "thinking 1" }),
        json!({ "type": "tool_call", "id": "c1", "name": "read_file", "args": { "path": "a.rs" } }),
        json!({ "type": "tool_result", "id": "c1", "ok": true, "summary": "read a.rs" }),
        json!({ "type": "reasoning", "text": "deep thought" }),
        json!({ "type": "tool_call", "id": "c2", "name": "bash", "args": { "cmd": "cargo test" } }),
        json!({ "type": "tool_result", "id": "c2", "ok": true, "summary": "all green" }),
        json!({ "type": "text", "text": "done" }),
    ];
    {
        let mut tx = fixture.store.engine_tx().await.unwrap();
        for data in payloads {
            let ev = daimyo_types::events::CloudEvent::new(
                source.clone(),
                subject.clone(),
                daimyo_types::events::TASK_EVENT_V1,
                0,
                data,
            );
            daimyo_store::task_events::append_progress(&mut tx, &task_id, ev, &nats_subject)
                .await
                .unwrap();
        }
        tx.commit().await.unwrap();
    }

    // 1. Session tail filtered to tool_call,tool_result with limit=2 -> returns last 2 (c2 call + result), ascending, hasMore=true.
    let resp = fixture
        .call(request(
            "GET",
            &format!("/v1/sessions/{session}/events/recent?limit=2&kinds=tool_call,tool_result"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body = json_body(resp).await;
    assert_eq!(body["hasMore"], true);
    let head = body["headSequence"].as_i64().unwrap();
    assert!(
        head >= 8,
        "headSequence includes all session events: {body}"
    );
    let events = body["events"].as_array().unwrap();
    assert_eq!(events.len(), 2, "{body}");
    assert_eq!(events[0]["data"]["type"], "tool_call");
    assert_eq!(events[0]["data"]["id"], "c2");
    assert_eq!(events[1]["data"]["type"], "tool_result");
    assert_eq!(events[1]["data"]["id"], "c2");
    assert!(events[0]["sequence"].as_i64().unwrap() < events[1]["sequence"].as_i64().unwrap());

    // 2. Incremental read after headSequence returns 0 events immediately with same headSequence.
    let resp = fixture
        .call(request(
            "GET",
            &format!(
                "/v1/sessions/{session}/events/recent?after={head}&kinds=tool_call,tool_result"
            ),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let inc = json_body(resp).await;
    assert_eq!(inc["headSequence"], head);
    assert_eq!(inc["hasMore"], false);
    assert_eq!(inc["events"].as_array().unwrap().len(), 0);

    // 3. Incremental read from after=0 with limit=2 returns c1 call + c1 result with hasMore=true.
    let resp = fixture
        .call(request(
            "GET",
            &format!(
                "/v1/sessions/{session}/events/recent?after=0&limit=2&kinds=tool_call,tool_result"
            ),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let first = json_body(resp).await;
    assert_eq!(first["hasMore"], true);
    assert_eq!(first["events"][0]["data"]["id"], "c1");
    assert_eq!(first["events"][1]["data"]["id"], "c1");

    // 4. Task recent endpoint returns the matching filtered tail directly from task_events.
    let resp = fixture
        .call(request(
            "GET",
            &format!("/v1/tasks/{task_id}/events/recent?limit=3&kinds=tool_call,tool_result"),
            Some(&token),
            None,
        ))
        .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let task_body = json_body(resp).await;
    assert_eq!(task_body["hasMore"], true);
    let task_events = task_body["events"].as_array().unwrap();
    assert_eq!(task_events.len(), 3, "{task_body}");
    assert_eq!(task_events[0]["data"]["id"], "c1");
    assert_eq!(task_events[0]["data"]["type"], "tool_result");
    assert_eq!(task_events[1]["data"]["id"], "c2");
    assert_eq!(task_events[2]["data"]["id"], "c2");

    // 5. Validation: limit=0, limit=501, after=-1, and bad kinds all return 422.
    for bad in [
        format!("/v1/sessions/{session}/events/recent?limit=0"),
        format!("/v1/sessions/{session}/events/recent?limit=501"),
        format!("/v1/sessions/{session}/events/recent?after=-1"),
        format!("/v1/sessions/{session}/events/recent?kinds=tool_call,bad$kind"),
        format!("/v1/tasks/{task_id}/events/recent?limit=0"),
    ] {
        let resp = fixture.call(request("GET", &bad, Some(&token), None)).await;
        assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY, "{bad}");
    }
}

#[tokio::test]
async fn list_sessions_and_tasks_filter_by_id_and_validate_query() {
    let fixture = Fixture::build(false, std::time::Duration::from_secs(60)).await;
    let alice = fixture.token("alice");
    let bob = fixture.token("bob");

    let s1 = create_session(&fixture, &alice, "id-filter-s1").await;
    let s2 = create_session(&fixture, &alice, "id-filter-s2").await;
    let bob_session = create_session(&fixture, &bob, "id-filter-bob").await;

    let t1 = send_message(&fixture, &alice, &s1, "id-filter-t1").await;
    let t2 = send_message(&fixture, &alice, &s2, "id-filter-t2").await;
    let bob_task = send_message(&fixture, &bob, &bob_session, "id-filter-bob-t").await;

    // 1. GET /v1/sessions?org=...&id=... returns only alice's requested sessions (omits bob's and s2).
    let missing_session = daimyo_types::ids::SessionId::generate().to_string();
    let resp = fixture
        .call(request(
            "GET",
            &format!("/v1/sessions?org={ORG}&id={s1},{bob_session},{missing_session}&limit=200"),
            Some(&alice),
            None,
        ))
        .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body = json_body(resp).await;
    let ids: Vec<&str> = body["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v["id"].as_str())
        .collect();
    assert_eq!(ids, vec![s1.as_str()], "{body}");

    // 2. GET /v1/tasks?org=...&id=... returns only alice's requested tasks (omits bob's and t2).
    let missing_task = daimyo_types::ids::TaskId::generate().to_string();
    let resp = fixture
        .call(request(
            "GET",
            &format!("/v1/tasks?org={ORG}&id={t1},{bob_task},{missing_task}&limit=200"),
            Some(&alice),
            None,
        ))
        .await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body = json_body(resp).await;
    let task_ids: Vec<&str> = body["items"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|v| v["id"].as_str())
        .collect();
    assert_eq!(task_ids, vec![t1.as_str()], "{body}");
    assert_ne!(t1, t2);

    // 3. Invalid or malformed ?id= query returns 422.
    for bad in [
        format!("/v1/sessions?org={ORG}&id=not-a-ulid"),
        format!("/v1/sessions?org={ORG}&id={s1},"),
        format!("/v1/tasks?org={ORG}&id=not-a-ulid"),
        format!("/v1/tasks?org={ORG}&id=,{t1}"),
    ] {
        let resp = fixture.call(request("GET", &bad, Some(&alice), None)).await;
        assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY, "{bad}");
    }
}

#[tokio::test]
async fn send_message_rejects_steer_with_interrupt_and_advertises_steer_capability() {
    let fixture = Fixture::build(false, std::time::Duration::from_secs(60)).await;
    let alice = fixture.token("alice");
    let session = create_session(&fixture, &alice, "steer-api-session").await;

    let got = fixture
        .call(request(
            "GET",
            &format!("/v1/sessions/{session}"),
            Some(&alice),
            None,
        ))
        .await;
    assert_eq!(got.status(), StatusCode::OK);
    let body = json_body(got).await;
    assert_eq!(body["steer"]["supported"], json!(false));

    let mut both = request(
        "POST",
        &format!("/v1/sessions/{session}/messages"),
        Some(&alice),
        Some(json!({ "input": { "text": "clash" }, "interrupt": true, "steer": true })),
    );
    both.headers_mut()
        .insert("idempotency-key", "steer-both".parse().unwrap());
    let resp = fixture.call(both).await;
    assert_eq!(resp.status(), StatusCode::UNPROCESSABLE_ENTITY);

    let mut queued = request(
        "POST",
        &format!("/v1/sessions/{session}/messages"),
        Some(&alice),
        Some(json!({ "input": { "text": "queued" }, "steer": false })),
    );
    queued
        .headers_mut()
        .insert("idempotency-key", "steer-false".parse().unwrap());
    let resp = fixture.call(queued).await;
    assert_eq!(resp.status(), StatusCode::OK);
    let body = json_body(resp).await;
    assert_eq!(body["turn"], json!(1));
    assert!(body.get("steer").is_none());
}
