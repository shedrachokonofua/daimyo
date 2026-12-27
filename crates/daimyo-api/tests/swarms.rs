//! End-to-end HTTP, SSE, human-approver, and `/mcp` integration tests for
//! Runtime Swarms (SPEC-0005 Stage 1B).

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use daimyo_api::{ApiState, StoreAuthz, WorkflowSetup};
use daimyo_engine::{EngineConfig, EngineDeps};
use daimyo_events::{NatsConfig, NatsConn, NatsRouter};
use daimyo_identity::{LocalSigner, Signer, TaskClaims, TaskTokenIssuer};
use daimyo_store::Store;
use daimyo_types::crd::{AgentSpec, AgentTrust};
use daimyo_types::ids::{
    AgentName, OperationName, OrgName, ProjectName, RevisionId, SessionId, SwarmId, TaskId,
};
use daimyo_types::swarm::{SwarmAuthorKind, SwarmEventKind, SwarmIdentity, SwarmState};
use daimyo_types::task::{TriggerInfo, TriggerKind};
use daimyo_types::workload::Workload;
use futures::StreamExt;
use http_body_util::BodyExt;
use serde_json::{Value, json};
use url::Url;

const ORG: &str = "seven30";
const PROJECT: &str = "metatron";
const AGENT: &str = "echo";
const OPERATION: &str = "say";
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

    fn token(&self, sub: &str) -> String {
        use p256::ecdsa::signature::Signer;
        let claims = json!({
            "iss": self.url.as_str().trim_end_matches('/'),
            "sub": sub,
            "aud": "daimyo",
            "preferred_username": sub,
            "exp": chrono::Utc::now().timestamp() + 3600,
        });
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
    base: String,
    user_issuer: TestIssuer,
    svc_issuer: TestIssuer,
    task_issuer: Arc<TaskTokenIssuer>,
    store: Store,
    /// The admin URL of this fixture's database.
    database: String,
}

impl Fixture {
    async fn new() -> Self {
        let admin = database_url();
        let database = daimyo_store::create_test_database(&admin)
            .await
            .expect("create test database");
        Store::migrate(&database).await.expect("migrate");
        let store = Store::connect(&api_url(&database), &engine_url(&database))
            .await
            .expect("connect store");
        let user_issuer = TestIssuer::spawn().await;
        let svc_issuer = TestIssuer::spawn().await;
        let signer: Arc<dyn Signer> = Arc::new(LocalSigner::generate([OrgName::new(ORG).unwrap()]));
        seed(&store, user_issuer.url(), svc_issuer.url()).await;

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
            task_issuer.clone(),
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
            backend: Arc::new(daimyo_launcher::FakeBackend::new()),
            broker,
            archive: None,
            metrics: daimyo_engine::Metrics::new(),
            a2a_http: reqwest::Client::new(),
            authz: Arc::new(StoreAuthz::new(store.share())),
            cfg,
            sandbox: None,
            workflow: None,
            search,
        });
        let state = ApiState::new(
            deps,
            signer,
            nats,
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
                    replica_id: "swarms-api-test".to_owned(),
                    secrets: Arc::new(daimyo_broker::StaticSecrets::new()),
                    http: daimyo_workflow::default_call_http_client(),
                    task_issuer: None,
                }),
                authz: Arc::new(StoreAuthz::new(store.share())),
                secrets: Arc::new(daimyo_broker::StaticSecrets::new()),
            },
            None,
        )
        .await
        .expect("api state builds");
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let base = format!("http://{}", listener.local_addr().unwrap());
        let app = daimyo_api::routes::router_with_session_ping(
            state,
            Duration::from_secs(15),
            Duration::from_millis(200),
        );
        let served = app.clone();
        tokio::spawn(async move {
            axum::serve(listener, served).await.ok();
        });
        Self {
            database,
            app,
            base,
            user_issuer,
            svc_issuer,
            task_issuer,
            store,
        }
    }

    async fn call(&self, request: Request<Body>) -> axum::response::Response {
        tower::ServiceExt::oneshot(self.app.clone(), request)
            .await
            .expect("router answers")
    }

    fn user_token(&self, user: &str) -> String {
        self.user_issuer.token(user)
    }

    fn service_token(&self, svc: &str) -> String {
        self.svc_issuer.token(svc)
    }

    async fn member_token(&self, swarm_id: &str, alias: &str, session_id: &str) -> String {
        self.task_issuer
            .issue(TaskClaims {
                trust: AgentTrust::default(),
                org: OrgName::new(ORG).unwrap(),
                project: ProjectName::new(PROJECT).unwrap(),
                agent: AgentName::new(AGENT).unwrap(),
                workload: Workload::Session(SessionId::new(session_id).unwrap()),
                revision: RevisionId::new("r-1").unwrap(),
                operation: OperationName::new(OPERATION).unwrap(),
                trigger: TriggerInfo::new(TriggerKind::Api, "service:metatron"),
                aud: "daimyo".to_owned(),
                exp: chrono::Utc::now() + chrono::Duration::hours(1),
                act: None,
                swarm: Some(SwarmIdentity {
                    id: SwarmId::new(swarm_id).unwrap(),
                    alias: alias.to_owned(),
                }),
            })
            .await
            .expect("issue member token")
    }

    async fn json_req(
        &self,
        method: &str,
        path: &str,
        token: &str,
        idem: Option<&str>,
        body: Option<Value>,
    ) -> (StatusCode, Value) {
        let mut builder = Request::builder()
            .method(method)
            .uri(path)
            .header(header::AUTHORIZATION, format!("Bearer {token}"));
        if let Some(key) = idem {
            builder = builder.header("Idempotency-Key", key);
        }
        let req = match body {
            Some(v) => builder
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(v.to_string()))
                .unwrap(),
            None => builder.body(Body::empty()).unwrap(),
        };
        let resp = self.call(req).await;
        let status = resp.status();
        let bytes = resp.into_body().collect().await.unwrap().to_bytes();
        let json = serde_json::from_slice(&bytes).unwrap_or(Value::Null);
        (status, json)
    }
}

async fn seed(store: &Store, user_issuer: &Url, svc_issuer: &Url) {
    let org = OrgName::new(ORG).unwrap();
    let mut tx = store.org_tx(&org).await.unwrap();
    daimyo_store::orgs::upsert(
        &mut tx,
        ORG,
        &json!({
            "issuers": [
                {
                    "issuer": user_issuer.as_str().trim_end_matches('/'),
                    "audiences": ["daimyo"],
                    "principal": { "claim": "preferred_username", "prefix": "user:" },
                },
                {
                    "issuer": svc_issuer.as_str().trim_end_matches('/'),
                    "audiences": ["daimyo"],
                    "principal": { "claim": "preferred_username", "prefix": "service:" },
                }
            ],
            "namespaces": { "config": format!("org-{ORG}"), "tasks": format!("{ORG}-tasks") },
            "storage": { "bucket": "daimyo-dev" },
            "secrets": { "openbaoPath": format!("kv/daimyo/{ORG}") },
        }),
        1,
    )
    .await
    .unwrap();
    daimyo_store::projects::upsert(&mut tx, ORG, PROJECT, &json!({}), 1)
        .await
        .unwrap();
    let spec: AgentSpec = serde_json::from_value(json!({
        "project": PROJECT,
        "contract": "v1",
        "image": "registry.example/echo@sha256:4f",
        "resources": { "cpu": "1", "memory": "1Gi", "workspace": "1Gi" },
        "operations": [{ "name": OPERATION, "deadline": "1h", "inputSchema": { "type": "object" }, "outputSchema": { "type": "object" } }],
        "config": { "bundle": "echo", "version": 1 },
        "sessions": { "enabled": true },
    }))
    .unwrap();
    daimyo_store::agents::upsert(
        &mut tx,
        ORG,
        PROJECT,
        AGENT,
        &serde_json::to_value(spec).unwrap(),
        1,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .unwrap();
    let compiled = json!({
        "image": "registry.example/echo@sha256:4f",
        "contract": "v1",
        "operations": [{
            "name": OPERATION,
            "inputSchema": { "type": "object" },
            "outputSchema": { "type": "object" },
        }],
        "resources": { "cpu": "1", "memory": "1Gi", "workspace": "1Gi" },
        "grants": [],
        "sandboxes": [],
        "calls": [],
        "config": { "bundle": "echo", "version": 1 },
        "configContents": {},
        "contentHash": "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef",
        "sessions": { "enabled": true },
    });
    daimyo_store::revisions::insert(&mut tx, ORG, AGENT, "r-1", "hash-1", &compiled)
        .await
        .unwrap();
    daimyo_store::revisions::set_ready(&mut tx, ORG, AGENT, "r-1", true, &json!([]))
        .await
        .unwrap();
    daimyo_store::endpoints::upsert(&mut tx, ORG, AGENT, "stable", "r-1", None, None)
        .await
        .unwrap();
    daimyo_store::policies::upsert(
        &mut tx,
        ORG,
        "allow-approval-resolve",
        None,
        r#"permit(principal, action == Action::"approval::resolve", resource is Approval);"#,
        chrono::Utc::now(),
        1,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
}

#[tokio::test]
async fn swarm_rest_sse_leases_and_human_approver_signoff() {
    let fx = Fixture::new().await;
    let metatron = fx.service_token("metatron");
    let shdrch = fx.user_token("shdrch");
    let stranger = fx.user_token("stranger");

    // 1. Service creates a swarm with cold-born members and human approver `user:shdrch`.
    let (status, created) = fx
        .json_req(
            "POST",
            &format!("/v1/orgs/{ORG}/projects/{PROJECT}/swarms"),
            &metatron,
            Some("sw-create-1"),
            Some(json!({
                "ttl": "2h",
                "budgetUsd": 4.0,
                "memberTurnBudgetUsd": 1.0,
                "maxHops": 6,
                "approvers": ["user:shdrch"],
                "metadata": { "campaign": "camp-7" },
                "members": [
                    { "agent": AGENT, "operation": OPERATION, "alias": "recon" },
                    { "agent": AGENT, "operation": OPERATION, "alias": "auth" }
                ]
            })),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "create response: {created}");
    let swarm_id = created["id"].as_str().unwrap().to_owned();
    let recon_sid = created["members"][0]["sessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    let auth_sid = created["members"][1]["sessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    assert_eq!(created["owner"], "service:metatron");
    assert_eq!(created["members"][0]["state"], "cold");
    assert_eq!(created["members"][1]["state"], "cold");

    // 2. Stranger is denied 403; owner can GET swarm and filter GET /v1/sessions?swarm=.
    let (st, _) = fx
        .json_req(
            "GET",
            &format!("/v1/swarms/{swarm_id}"),
            &stranger,
            None,
            None,
        )
        .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let (st, sessions_page) = fx
        .json_req(
            "GET",
            &format!("/v1/sessions?org={ORG}&swarm={swarm_id}"),
            &metatron,
            None,
            None,
        )
        .await;
    assert_eq!(st, StatusCode::OK, "sessions filter: {sessions_page}");
    assert_eq!(sessions_page["items"].as_array().unwrap().len(), 2);
    assert_eq!(sessions_page["items"][0]["swarmId"], swarm_id);

    // 3. Member `recon` signs in with its ES256 workload JWT (carrying swarm_id + swarm_alias).
    let recon_tok = fx.member_token(&swarm_id, "recon", &recon_sid).await;
    let auth_tok = fx.member_token(&swarm_id, "auth", &auth_sid).await;

    let (st, item) = fx
        .json_req(
            "POST",
            &format!("/v1/swarms/{swarm_id}/items"),
            &recon_tok,
            None,
            Some(json!({
                "title": "Audit OAuth flow",
                "description": "Check state parameter"
            })),
        )
        .await;
    assert_eq!(st, StatusCode::CREATED, "create item: {item}");
    assert_eq!(item["dependencyState"], "ready");
    assert_eq!(item["unsatisfiedBy"], json!([]));
    let item_id = item["id"].as_str().unwrap().to_owned();

    // `recon` claims item -> `in_progress` + `leaseExpiresAt` set.
    let (st, claimed) = fx
        .json_req(
            "PATCH",
            &format!("/v1/swarms/{swarm_id}/items/{item_id}"),
            &recon_tok,
            None,
            Some(json!({
                "version": 1,
                "status": "in_progress",
                "leaseTtl": "10m"
            })),
        )
        .await;
    assert_eq!(st, StatusCode::OK, "claim item: {claimed}");
    assert_eq!(claimed["assignee"], "recon");
    assert!(claimed["leaseExpiresAt"].is_string());

    // `auth` cannot hijack active lease -> 409 Conflict.
    let (st, _) = fx
        .json_req(
            "PATCH",
            &format!("/v1/swarms/{swarm_id}/items/{item_id}"),
            &auth_tok,
            None,
            Some(json!({
                "version": 2,
                "status": "in_progress",
                "assignee": "auth"
            })),
        )
        .await;
    assert_eq!(st, StatusCode::CONFLICT);

    // `recon` explicitly unassigns (`assignee: null`) and moves back to `open`.
    let (st, released) = fx
        .json_req(
            "PATCH",
            &format!("/v1/swarms/{swarm_id}/items/{item_id}"),
            &recon_tok,
            None,
            Some(json!({
                "version": 2,
                "status": "open",
                "assignee": null
            })),
        )
        .await;
    assert_eq!(st, StatusCode::OK, "unassign: {released}");
    assert!(released.get("assignee").is_none());
    assert!(released.get("leaseExpiresAt").is_none());

    // 4. Service-owned swarm + human approver sign-off:
    // Queue an active turn on `auth` via the real session messages route so
    // tool-approval park can find the active turn.
    let (st, turn_doc) = fx
        .json_req(
            "POST",
            &format!("/v1/sessions/{auth_sid}/messages"),
            &metatron,
            Some("auth-turn-1"),
            Some(json!({ "input": { "prompt": "check auth" } })),
        )
        .await;
    assert_eq!(st, StatusCode::OK, "queue auth turn: {turn_doc}");
    let tid = turn_doc["task"]["id"].as_str().unwrap();
    let mut tx = fx.store.engine_tx().await.unwrap();
    sqlx::query("UPDATE tasks SET state = 'running' WHERE id = $1")
        .bind(tid)
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();

    // `auth` parks a tool approval -> rolled up to `approvers: ["user:shdrch"]`.
    let (st, parked) = fx
        .json_req(
            "POST",
            &format!("/v1/sessions/{auth_sid}/tool-approvals"),
            &auth_tok,
            None,
            Some(json!({
                "tool": "bash",
                "arguments": { "cmd": "nmap -sV target" }
            })),
        )
        .await;
    assert_eq!(st, StatusCode::OK, "park tool approval: {parked}");
    let approval_id = parked["approvalId"].as_str().unwrap().to_owned();

    // `GET /v1/approvals?swarm={id}` returns it for owner AND lists `user:shdrch` in assignees.
    let (st, appr_page) = fx
        .json_req(
            "GET",
            &format!("/v1/approvals?org={ORG}&swarm={swarm_id}"),
            &metatron,
            None,
            None,
        )
        .await;
    assert_eq!(st, StatusCode::OK, "list swarm approvals: {appr_page}");
    assert_eq!(appr_page["items"].as_array().unwrap().len(), 1);
    assert_eq!(appr_page["items"][0]["assignees"], json!(["user:shdrch"]));

    // Stranger gets 403 resolving it; `user:shdrch` resolves it directly with human attribution!
    let (st, _) = fx
        .json_req(
            "POST",
            &format!("/v1/approvals/{approval_id}:resolve"),
            &stranger,
            None,
            Some(json!({ "decision": "allow_once" })),
        )
        .await;
    assert_eq!(st, StatusCode::FORBIDDEN);

    let (st, resolved) = fx
        .json_req(
            "POST",
            &format!("/v1/approvals/{approval_id}:resolve"),
            &shdrch,
            None,
            Some(json!({ "decision": "allow_once", "note": "approved for test" })),
        )
        .await;
    assert_eq!(st, StatusCode::OK, "human resolve: {resolved}");
    assert_eq!(resolved["resolvedBy"], "user:shdrch");

    // 5. Open live SSE stream `/v1/swarms/{id}/events`, post a message, then `:close` swarm.
    let client = reqwest::Client::new();
    let sse_resp = client
        .get(format!("{}/v1/swarms/{swarm_id}/events", fx.base))
        .bearer_auth(&metatron)
        .send()
        .await
        .expect("sse connects");
    assert_eq!(sse_resp.status(), StatusCode::OK);
    let mut stream = sse_resp.bytes_stream();

    let (st, msg) = fx
        .json_req(
            "POST",
            &format!("/v1/swarms/{swarm_id}/messages"),
            &recon_tok,
            Some("msg-owner-1"),
            Some(json!({
                "to": ["owner"],
                "body": "Found open redirect on /login"
            })),
        )
        .await;
    assert_eq!(st, StatusCode::CREATED, "post msg: {msg}");
    assert_eq!(msg["event"]["authorKind"], "member");
    assert_eq!(
        msg["event"]["authorPrincipal"],
        format!("session:{ORG}/{PROJECT}/{AGENT}/{recon_sid}")
    );

    let (st, closed) = fx
        .json_req(
            "POST",
            &format!("/v1/swarms/{swarm_id}:close"),
            &metatron,
            None,
            None,
        )
        .await;
    assert_eq!(st, StatusCode::OK, "close swarm: {closed}");
    assert_eq!(closed["state"], "closed");

    // Drain SSE stream until EOF (it must terminate cleanly after `swarm.state` = closed).
    let sse_text = tokio::time::timeout(Duration::from_secs(5), async {
        let mut buf = String::new();
        while let Some(chunk) = stream.next().await {
            buf.push_str(&String::from_utf8_lossy(&chunk.unwrap()));
        }
        buf
    })
    .await
    .expect("SSE stream closes after swarm:close");

    assert!(
        sse_text.contains("event: swarm.message\n"),
        "sse: {sse_text}"
    );
    assert!(
        sse_text.contains("\"authorKind\":\"user\"")
            && sse_text.contains("\"authorPrincipal\":\"user:shdrch\""),
        "human approval event must carry verified user author: {sse_text}"
    );
    assert!(
        sse_text.contains("\"authorKind\":\"member\""),
        "member post must carry verified member author: {sse_text}"
    );
    assert!(
        sse_text.contains("\"state\":\"closed\""),
        "closing event must arrive before stream ends: {sse_text}"
    );
}

#[tokio::test]
async fn swarm_mcp_tools_end_to_end() {
    let fx = Fixture::new().await;
    let user = fx.user_token("shdrch");

    let mcp_call = |tool: &str, args: Value| {
        let fx_app = fx.app.clone();
        let token = user.clone();
        let tool = tool.to_owned();
        async move {
            let body = json!({
                "jsonrpc": "2.0",
                "id": 1,
                "method": "tools/call",
                "params": { "name": tool, "arguments": args }
            });
            let req = Request::post("/mcp")
                .header(header::HOST, "127.0.0.1:8080")
                .header(header::AUTHORIZATION, format!("Bearer {token}"))
                .header(header::CONTENT_TYPE, "application/json")
                .header(header::ACCEPT, "application/json, text/event-stream")
                .body(Body::from(body.to_string()))
                .unwrap();
            let resp = tower::ServiceExt::oneshot(fx_app, req).await.unwrap();
            assert_eq!(resp.status(), StatusCode::OK);
            let bytes = resp.into_body().collect().await.unwrap().to_bytes();
            let text = String::from_utf8_lossy(&bytes);
            // rmcp Streamable HTTP may answer JSON or SSE `data: {...}`.
            let line = text
                .lines()
                .find_map(|l| l.strip_prefix("data: "))
                .unwrap_or(&text);
            let v: Value = serde_json::from_str(line).expect("valid JSON-RPC reply");
            assert_ne!(
                v["result"]["isError"],
                json!(true),
                "MCP tool {tool} errored: {v}"
            );
            v["result"]["structuredContent"].clone()
        }
    };

    let created = mcp_call(
        "swarm_create",
        json!({
            "project": PROJECT,
            "members": [{ "agent": AGENT, "operation": OPERATION, "alias": "lead" }]
        }),
    )
    .await;
    let swarm_id = created["id"].as_str().unwrap().to_owned();
    assert_eq!(created["state"], "open");

    let fetched = mcp_call("swarm_get", json!({ "swarmId": swarm_id })).await;
    assert_eq!(fetched["members"].as_array().unwrap().len(), 1);

    let posted = mcp_call(
        "swarm_post",
        json!({
            "swarmId": swarm_id,
            "to": ["lead"],
            "body": "Kick off investigation"
        }),
    )
    .await;
    assert_eq!(posted["event"]["authorKind"], "user");
    assert_eq!(posted["deliveries"][0]["status"], "queued");

    let read = mcp_call("swarm_read", json!({ "swarmId": swarm_id })).await;
    assert_eq!(read["messages"].as_array().unwrap().len(), 1);

    let items = mcp_call("swarm_items", json!({ "swarmId": swarm_id })).await;
    assert_eq!(items["items"].as_array().unwrap().len(), 0);

    let closed = mcp_call("swarm_close", json!({ "swarmId": swarm_id })).await;
    assert_eq!(closed["state"], "closed");
}

#[tokio::test]
async fn stage2_keyed_sessions_swarms_and_alarms_http_roundtrip() {
    let fx = Fixture::new().await;
    let user = fx.user_token("shdrch");

    // 1. Keyed session create + reuse + ?state=open&key= filter.
    let (status, s1) = fx
        .json_req(
            "POST",
            &format!("/v1/orgs/{ORG}/projects/{PROJECT}/agents/{AGENT}/sessions"),
            &user,
            Some("ks-1"),
            Some(json!({
                "operation": OPERATION,
                "key": "inc:http-1"
            })),
        )
        .await;
    assert_eq!(status, StatusCode::OK, "create keyed session: {s1}");
    assert_eq!(s1["key"], "inc:http-1");
    let sid = s1["id"].as_str().unwrap().to_owned();

    let (status, s1_again) = fx
        .json_req(
            "POST",
            &format!("/v1/orgs/{ORG}/projects/{PROJECT}/agents/{AGENT}/sessions"),
            &user,
            Some("ks-2"),
            Some(json!({
                "operation": OPERATION,
                "key": "inc:http-1"
            })),
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(s1_again["id"], sid, "same active key reuses session");

    let (status, listed) = fx
        .json_req(
            "GET",
            &format!("/v1/sessions?org={ORG}&state=open&key=inc:http-1"),
            &user,
            None,
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "list open keyed sessions: {listed}");
    assert_eq!(listed["items"].as_array().unwrap().len(), 1);
    assert_eq!(listed["items"][0]["id"], sid);

    // 2. Durable session alarms: owner & own non-external session workload succeed; external workload 403.
    let (status, a1) = fx
        .json_req(
            "POST",
            &format!("/v1/sessions/{sid}/alarms"),
            &user,
            None,
            Some(json!({
                "delaySeconds": 60,
                "message": "check post-deploy",
                "payload": {"pr": 48}
            })),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "create alarm as owner: {a1}");
    let alarm_id = a1["id"].as_str().unwrap().to_owned();

    let self_tok = fx
        .task_issuer
        .issue(TaskClaims {
            trust: AgentTrust::default(),
            org: OrgName::new(ORG).unwrap(),
            project: ProjectName::new(PROJECT).unwrap(),
            agent: AgentName::new(AGENT).unwrap(),
            workload: Workload::Session(SessionId::new(&sid).unwrap()),
            revision: RevisionId::new("r-1").unwrap(),
            operation: OperationName::new(OPERATION).unwrap(),
            trigger: TriggerInfo::new(TriggerKind::Api, "user:shdrch"),
            aud: "daimyo".to_owned(),
            exp: chrono::Utc::now() + chrono::Duration::hours(1),
            act: None,
            swarm: None,
        })
        .await
        .unwrap();
    let (status, alarms_list) = fx
        .json_req(
            "GET",
            &format!("/v1/sessions/{sid}/alarms"),
            &self_tok,
            None,
            None,
        )
        .await;
    assert_eq!(
        status,
        StatusCode::OK,
        "list alarms as self workload: {alarms_list}"
    );
    assert_eq!(alarms_list["items"].as_array().unwrap().len(), 1);
    assert_eq!(alarms_list["items"][0]["id"], alarm_id);

    let ext_tok = fx
        .task_issuer
        .issue(TaskClaims {
            trust: AgentTrust::External,
            org: OrgName::new(ORG).unwrap(),
            project: ProjectName::new(PROJECT).unwrap(),
            agent: AgentName::new(AGENT).unwrap(),
            workload: Workload::Session(SessionId::new(&sid).unwrap()),
            revision: RevisionId::new("r-1").unwrap(),
            operation: OperationName::new(OPERATION).unwrap(),
            trigger: TriggerInfo::new(TriggerKind::Api, "user:shdrch"),
            aud: "daimyo".to_owned(),
            exp: chrono::Utc::now() + chrono::Duration::hours(1),
            act: None,
            swarm: None,
        })
        .await
        .unwrap();
    let (status, _) = fx
        .json_req(
            "POST",
            &format!("/v1/sessions/{sid}/alarms"),
            &ext_tok,
            None,
            Some(json!({"delaySeconds": 60, "message": "forbidden"})),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    let (status, _) = fx
        .json_req(
            "DELETE",
            &format!("/v1/sessions/{sid}/alarms/{alarm_id}"),
            &self_tok,
            None,
            None,
        )
        .await;
    assert_eq!(status, StatusCode::NO_CONTENT);

    let (status, alarms_after) = fx
        .json_req(
            "GET",
            &format!("/v1/sessions/{sid}/alarms"),
            &user,
            None,
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert!(alarms_after["items"].as_array().unwrap().is_empty());

    // 3. Keyed swarm create + reuse + ?key= filter.
    let (status, w1) = fx
        .json_req(
            "POST",
            &format!("/v1/orgs/{ORG}/projects/{PROJECT}/swarms"),
            &user,
            Some("ksw-1"),
            Some(json!({ "key": "board:inc-1" })),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "create keyed swarm: {w1}");
    assert_eq!(w1["key"], "board:inc-1");
    let wid = w1["id"].as_str().unwrap().to_owned();

    let (status, w1_again) = fx
        .json_req(
            "POST",
            &format!("/v1/orgs/{ORG}/projects/{PROJECT}/swarms"),
            &user,
            Some("ksw-2"),
            Some(json!({ "key": "board:inc-1" })),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED);
    assert_eq!(w1_again["id"], wid);

    let (status, listed_swarms) = fx
        .json_req(
            "GET",
            &format!("/v1/orgs/{ORG}/projects/{PROJECT}/swarms?key=board:inc-1"),
            &user,
            None,
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(listed_swarms["items"].as_array().unwrap().len(), 1);
    assert_eq!(listed_swarms["items"][0]["id"], wid);
}

/// Swarm sandbox (roadmap #17): a declaration needs a swarm-shared class the
/// caller may create sandboxes of; members of a named role get a member
/// container described, others see none, and only the swarm's own members may call.
#[tokio::test]
async fn swarm_sandboxes_are_declared_on_a_swarm_shared_class_for_named_roles() {
    let fx = Fixture::new().await;
    let image = "registry.example/vm@sha256:0000000000000000000000000000000000000000000000000000000000000000";
    {
        let org = OrgName::new(ORG).unwrap();
        let mut tx = fx.store.org_tx(&org).await.unwrap();
        let class = |swarm: Option<Value>| {
            let mut spec = json!({
                "image": image,
                "resources": { "cpu": "4", "memory": "8Gi", "workspace": "20Gi" },
                "defaultTtl": "1h",
                "maxTtl": "24h",
                "runtimeClassName": "kata-swarm",
            });
            if let Some(swarm) = swarm {
                spec["swarm"] = swarm;
            }
            spec
        };
        let shared = class(Some(json!({
            "description": "Debian trixie, rust 1.99",
            "commands": ["cargo"],
            "caches": [{ "name": "build", "path": "/cache", "size": "20Gi" }],
        })));
        daimyo_store::sandboxes::upsert_class(&mut tx, ORG, "swarm-vm", &shared, 1, true)
            .await
            .unwrap();
        daimyo_store::sandboxes::upsert_class(&mut tx, ORG, "solo", &class(None), 1, true)
            .await
            .unwrap();
        daimyo_store::policies::upsert(
            &mut tx,
            ORG,
            "metatron-sandboxes",
            None,
            r#"permit (principal, action == Action::"sandbox::create", resource is SandboxClass);"#,
            chrono::Utc::now(),
            1,
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }
    let metatron = fx.service_token("metatron");
    let stranger = fx.user_token("stranger");

    // A create naming a class that is not swarm-shared is refused whole.
    let (status, refused) = fx
        .json_req(
            "POST",
            &format!("/v1/orgs/{ORG}/projects/{PROJECT}/swarms"),
            &metatron,
            Some("swarm-sandbox-create-solo"),
            Some(json!({
                "members": [{ "agent": AGENT, "operation": OPERATION, "alias": "builder-1" }],
                "sandbox": { "class": "solo", "roles": ["builder"] },
            })),
        )
        .await;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY, "{refused}");

    let (status, created) = fx
        .json_req(
            "POST",
            &format!("/v1/orgs/{ORG}/projects/{PROJECT}/swarms"),
            &metatron,
            Some("swarm-sandbox-create"),
            Some(json!({
                "members": [
                    { "agent": AGENT, "operation": OPERATION, "alias": "builder-1" },
                    { "agent": AGENT, "operation": OPERATION, "alias": "scout" }
                ],
                "sandbox": { "class": "swarm-vm", "roles": ["builder"] },
            })),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let swarm = created["id"].as_str().unwrap().to_owned();
    let builder_sid = created["members"][0]["sessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    let scout_sid = created["members"][1]["sessionId"]
        .as_str()
        .unwrap()
        .to_owned();

    let (status, decl) = fx
        .json_req(
            "GET",
            &format!("/v1/swarms/{swarm}/sandbox"),
            &metatron,
            None,
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{decl}");
    assert_eq!(
        decl["sandbox"],
        json!({ "class": "swarm-vm", "roles": ["builder"] })
    );
    assert!(
        decl.get("pod").is_none(),
        "no pod before the first call: {decl}"
    );
    let (status, _) = fx
        .json_req(
            "GET",
            &format!("/v1/swarms/{swarm}/sandbox"),
            &stranger,
            None,
            None,
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Invalid roles and a class that is not swarm-shared are refused.
    for (body, want) in [
        (
            json!({ "class": "swarm-vm", "roles": [] }),
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
        (
            json!({ "class": "solo", "roles": ["builder"] }),
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
        (
            json!({ "class": "missing", "roles": ["builder"] }),
            StatusCode::NOT_FOUND,
        ),
        (
            json!({ "class": "swarm-vm", "roles": ["builder"], "extra": 1 }),
            StatusCode::UNPROCESSABLE_ENTITY,
        ),
    ] {
        let (status, problem) = fx
            .json_req(
                "PUT",
                &format!("/v1/swarms/{swarm}/sandbox"),
                &metatron,
                None,
                Some(body.clone()),
            )
            .await;
        assert_eq!(status, want, "{body}: {problem}");
    }

    // The builder sees its container; the scout has none.
    let builder = fx.member_token(&swarm, "builder-1", &builder_sid).await;
    let scout = fx.member_token(&swarm, "scout", &scout_sid).await;
    let (status, me) = fx
        .json_req(
            "GET",
            &format!("/v1/swarms/{swarm}/sandbox/me"),
            &builder,
            None,
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{me}");
    assert_eq!(me["enabled"], true);
    assert_eq!(me["commands"], json!(["cargo"]));
    let description = me["description"].as_str().unwrap();
    assert!(
        description.contains("Debian trixie, rust 1.99"),
        "{description}"
    );
    assert!(description.contains("/cache"), "{description}");
    let (status, me) = fx
        .json_req(
            "GET",
            &format!("/v1/swarms/{swarm}/sandbox/me"),
            &scout,
            None,
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "{me}");
    assert_eq!(me["enabled"], false);
    let (status, refused) = fx
        .json_req(
            "POST",
            &format!("/v1/swarms/{swarm}/sandbox/calls"),
            &scout,
            None,
            Some(json!({ "op": "glob", "pattern": "**" })),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN, "{refused}");
    // Not a member of this swarm: refused before anything is looked up.
    let (status, _) = fx
        .json_req(
            "POST",
            &format!("/v1/swarms/{swarm}/sandbox/calls"),
            &metatron,
            None,
            Some(json!({ "op": "glob", "pattern": "**" })),
        )
        .await;
    assert_eq!(status, StatusCode::FORBIDDEN);

    // Exercise the member route at a checkpoint and again at turn end.
    // This org has no workspace backend, so neither should contact a pod.
    use daimyo_store::swarm_sandbox_slots as slots;
    let mut tx = fx.store.engine_tx().await.unwrap();
    sqlx::query("INSERT INTO sandboxes(id,org_id,class,owner_kind,owner,state,image,expires_at,labels,pod)
        VALUES('sync-test',$1,'swarm-vm','principal','user:test','ready',$2,now()+interval '1 hour','{}','sync-test')")
        .bind(ORG).bind(image).execute(&mut *tx).await.unwrap();
    slots::set_pod(&mut tx, &swarm, ORG, "sync-test", 1, 900)
        .await
        .unwrap();
    let slots::Bind::Bound(slot) =
        slots::bind(&mut tx, &swarm, "sync-test", &builder_sid, "builder-1")
            .await
            .unwrap()
    else {
        panic!("no member container")
    };
    tx.commit().await.unwrap();
    let sync = format!("/v1/swarms/{swarm}/sandbox/sync");
    let (status, body) = fx.json_req("POST", &sync, &builder, None, None).await;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    let mut tx = fx.store.engine_tx().await.unwrap();
    assert!(
        slots::mark_prepared(&mut tx, "sync-test", slot.slot, slot.generation)
            .await
            .unwrap()
    );
    tx.commit().await.unwrap();
    for _ in 0..2 {
        let (status, body) = fx.json_req("POST", &sync, &builder, None, None).await;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body, json!({"committed": 0}));
    }
    // Only a sync that ends the turn parks the container.
    for (query, parked) in [("", false), ("?park=false", false), ("?park=true", true)] {
        let (status, body) = fx
            .json_req("POST", &format!("{sync}{query}"), &builder, None, None)
            .await;
        assert_eq!(status, StatusCode::OK, "{body}");
        let mut conn = fx.store.engine_conn().await.unwrap();
        let held = slots::held_by(&mut conn, &swarm, &builder_sid)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(held.parked_at.is_some(), parked, "{query}");
    }

    // Dropping the declaration turns the builder's off.
    let (status, _) = fx
        .json_req(
            "DELETE",
            &format!("/v1/swarms/{swarm}/sandbox"),
            &metatron,
            None,
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK);
    let (_, me) = fx
        .json_req(
            "GET",
            &format!("/v1/swarms/{swarm}/sandbox/me"),
            &builder,
            None,
            None,
        )
        .await;
    assert_eq!(me["enabled"], false);
}

/// The pod's built-in tools, as a swarm member's runtime calls them.
#[tokio::test]
async fn pod_tools_page_the_board_and_use_attached_data_stores() {
    use daimyo_types::grants::DataStoreGrant;
    use daimyo_types::swarm::SwarmGrant;
    use daimyo_workload::{api::ApiEndpoint, stores, swarm};

    let fx = Fixture::new().await;
    let owner = fx.service_token("metatron");
    let (status, created) = fx
        .json_req(
            "POST",
            &format!("/v1/orgs/{ORG}/projects/{PROJECT}/swarms"),
            &owner,
            Some("pod-tools"),
            Some(json!({
                "ttl": "2h",
                "members": [{ "agent": AGENT, "operation": OPERATION, "alias": "recon" }],
            })),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    let swarm_id = created["id"].as_str().unwrap().to_owned();
    let session = created["members"][0]["sessionId"]
        .as_str()
        .unwrap()
        .to_owned();
    let items_path = format!("/v1/swarms/{swarm_id}/items");
    for n in 0..5 {
        let (status, item) = fx
            .json_req(
                "POST",
                &items_path,
                &owner,
                None,
                Some(json!({
                    "title": format!("item {n}"),
                    "description": "a long brief",
                    "input": { "n": n },
                    "key": format!("scan:{n}"),
                    "group": if n < 3 { "early" } else { "late" },
                })),
            )
            .await;
        assert_eq!(status, StatusCode::CREATED, "{item}");
    }
    // Items made in one transaction share a timestamp, so a page boundary can
    // fall between equal ones.
    let mut tx = fx.store.engine_tx().await.unwrap();
    sqlx::query(
        "UPDATE board_items SET created_at = now() WHERE swarm_id = $1 AND item_key <> 'scan:0'",
    )
    .bind(&swarm_id)
    .execute(&mut *tx)
    .await
    .unwrap();
    sqlx::query(
        "UPDATE board_items SET status = 'failed' WHERE swarm_id = $1 AND item_key = 'scan:4'",
    )
    .bind(&swarm_id)
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let client = reqwest::Client::new();
    let endpoint = ApiEndpoint::direct(
        fx.base.to_string().parse().unwrap(),
        fx.member_token(&swarm_id, "recon", &session).await,
    );
    let grant = SwarmGrant {
        id: swarm_id.parse().unwrap(),
        alias: "recon".into(),
        project: ProjectName::new(PROJECT).unwrap(),
    };
    let board = async |tool: &str, args: Value| {
        swarm::call(&client, &endpoint, &grant, tool, Some(&args))
            .await
            .map(|text| serde_json::from_str::<Value>(&text).unwrap())
    };

    // A walk sees every item once, newest first.
    let mut seen = Vec::new();
    let mut cursor = Value::Null;
    loop {
        let page = board("swarm_item_list", json!({"limit": 2, "cursor": cursor}))
            .await
            .unwrap();
        assert!(page["items"].as_array().unwrap().len() <= 2);
        seen.extend(page["items"].as_array().unwrap().clone());
        cursor = page["nextCursor"].clone();
        if cursor.is_null() {
            break;
        }
    }
    let mut ids: Vec<_> = seen.iter().map(|i| i["id"].as_str().unwrap()).collect();
    assert_eq!(seen.last().unwrap()["key"], "scan:0", "the oldest is last");
    ids.sort_unstable();
    ids.dedup();
    assert_eq!((seen.len(), ids.len()), (5, 5));
    // Rows are summaries.
    let mut fields: Vec<_> = seen[0].as_object().unwrap().keys().cloned().collect();
    fields.sort_unstable();
    assert_eq!(
        fields,
        ["createdAt", "group", "id", "key", "status", "title"]
    );

    // Each filter narrows; a pattern character in a prefix is only text.
    for (filter, wants) in [
        (json!({"status": "failed"}), 1),
        (json!({"group": "early"}), 3),
        (json!({"group": "late", "status": "open"}), 1),
        (json!({"keyPrefix": "scan:"}), 5),
        (json!({"keyPrefix": "scan:3"}), 1),
        (json!({"keyPrefix": "scan_"}), 0),
        (json!({"assignee": "recon"}), 0),
    ] {
        let page = board("swarm_item_list", filter.clone()).await.unwrap();
        assert_eq!(page["items"].as_array().unwrap().len(), wants, "{filter}");
    }
    // Well formed, but naming no item of this swarm.
    let foreign = base64::Engine::encode(
        &base64::engine::general_purpose::URL_SAFE_NO_PAD,
        "k1:01J9Z8GYB2M3N4P5Q6R7S8T9V0",
    );
    for bad in [foreign.as_str(), "nonsense"] {
        board("swarm_item_list", json!({"cursor": bad}))
            .await
            .expect_err("an unknown cursor is refused, not an empty page");
    }

    // One item in full.
    let id = seen.last().unwrap()["id"].clone();
    let full = board("swarm_item_get", json!({"itemId": id}))
        .await
        .unwrap();
    assert_eq!(full["description"], "a long brief");
    assert_eq!(full["input"], json!({"n": 0}));
    assert_eq!(full["version"], 1);

    // Callers that ask for no page still get the whole board, oldest first.
    let (status, all) = fx.json_req("GET", &items_path, &owner, None, None).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(all.as_array().map(Vec::len), Some(5), "{all}");
    assert_eq!(all[0]["key"], "scan:0");
    assert_eq!(all[0]["description"], "a long brief");

    // Data stores the swarm holds: one to write, one to read.
    for (body, access) in [
        (
            json!({"org": ORG, "project": PROJECT, "name": "facts", "kind": "state",
                   "spec": {"projections": {"byPrice": {"collection": "q",
                       "fields": {"price": "price"}, "filter": ["price"], "sort": ["price"]}}}}),
            "write",
        ),
        (
            json!({"org": ORG, "project": PROJECT, "name": "plan", "kind": "doc"}),
            "read",
        ),
    ] {
        let name = body["name"].as_str().unwrap().to_owned();
        let (status, made) = fx
            .json_req("POST", "/v1/data-stores", &owner, None, Some(body))
            .await;
        assert!(status.is_success(), "{made}");
        let mut tx = fx.store.engine_tx().await.unwrap();
        daimyo_store::data_stores::attach(
            &mut tx, ORG, "swarm", &swarm_id, &name, access, None, false, "test",
        )
        .await
        .unwrap();
        tx.commit().await.unwrap();
    }
    let mut conn = fx.store.engine_conn().await.unwrap();
    let held: Vec<_> =
        daimyo_store::data_stores::granted_stores(&mut conn, ORG, "session", &session)
            .await
            .unwrap()
            .into_iter()
            .map(|(name, kind, access)| DataStoreGrant {
                name,
                kind,
                write: access == "write",
            })
            .collect();
    drop(conn);
    assert_eq!(held.len(), 2, "a member holds its swarm's stores: {held:?}");
    let store = async |held: &[DataStoreGrant], tool: &str, args: Value| {
        stores::call(&client, &endpoint, held, tool, Some(&args))
            .await
            .map(|text| serde_json::from_str::<Value>(&text).unwrap())
    };

    let listed = store(&held, "data_stores_list", json!({})).await.unwrap();
    assert_eq!(listed["items"][0]["name"], "facts");
    assert_eq!(
        listed["items"][0]["projections"]["byPrice"]["filter"],
        json!(["price"])
    );
    for (record, price) in [("a:b", 30), ("c", 10)] {
        let receipt = store(
            &held,
            "state_write",
            json!({"store": "facts", "collection": "q", "id": record,
                   "data": {"price": price}, "expectedVersion": 0, "reason": null}),
        )
        .await
        .unwrap();
        assert_eq!(receipt["version"], 1, "{receipt}");
    }
    let key = json!({"store": "facts", "collection": "q", "id": "a:b"});
    let read = store(&held, "state_read", key.clone()).await.unwrap();
    assert_eq!(read["data"], json!({"price": 30}));
    let history = store(&held, "state_history", key).await.unwrap();
    assert_eq!(history["items"].as_array().map(Vec::len), Some(1));
    // An id with a slash stays one record id, not a path to another route.
    let slashed = json!({"store": "facts", "collection": "q", "id": "a/history"});
    let refused = store(&held, "state_read", slashed).await.unwrap_err();
    assert!(refused.contains("the record is unavailable"), "{refused}");
    let page = store(
        &held,
        "state_query",
        json!({"store": "facts", "projection": "byPrice",
               "filter": [{"field": "price", "op": "lt", "value": 20}], "sort": "price"}),
    )
    .await
    .unwrap();
    assert_eq!(page["items"].as_array().map(Vec::len), Some(1), "{page}");

    // The attachment decides, not what the pod's grants file claims.
    let claims_write = [DataStoreGrant {
        name: "plan".into(),
        kind: "doc".into(),
        write: true,
    }];
    let patch = json!({"store": "plan", "doc": "d",
        "ops": [{"op": "set", "path": "a", "value": 1}]});
    store(&held, "doc_patch", patch.clone())
        .await
        .expect_err("the pod knows the store is read-only");
    store(&claims_write, "doc_patch", patch)
        .await
        .expect_err("the control plane refuses the write");
}

/// The places of an app over HTTP: asked for, granted, needed for a swarm,
/// given back, and refused to agents and other people's late calls.
#[tokio::test]
async fn places_in_a_lease_group_http_roundtrip() {
    let fx = Fixture::new().await;
    let cicada = fx.service_token("cicada");
    let mut tx = fx.store.engine_tx().await.unwrap();
    sqlx::query("UPDATE orgs SET spec = spec || $2 WHERE org_id = $1")
        .bind(ORG)
        .bind(json!({"leaseGroups": {"intents": {"capacity": 1, "projects": [PROJECT]}}}))
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    let place = |key: &str| format!("/v1/orgs/{ORG}/projects/{PROJECT}/places/{key}");
    let groups = format!("/v1/orgs/{ORG}/lease-groups");
    let swarms = format!("/v1/orgs/{ORG}/projects/{PROJECT}/swarms");
    let fill = async || {
        let mut tx = fx.store.engine_tx().await.unwrap();
        daimyo_store::lease_groups::fill(&mut tx, ORG, "intents")
            .await
            .unwrap();
        tx.commit().await.unwrap();
    };

    let ask = json!({"group": "intents", "priority": 2, "ttl": "1h"});
    let (st, a) = fx
        .json_req("PUT", &place("a"), &cicada, None, Some(ask.clone()))
        .await;
    assert_eq!(
        (st, &a["state"]),
        (StatusCode::OK, &json!("waiting")),
        "{a}"
    );
    let (st, _) = fx
        .json_req("PUT", &place("b"), &cicada, None, Some(ask.clone()))
        .await;
    assert_eq!(st, StatusCode::OK);
    let swarm = json!({"ttl": "2h", "place": "a", "priority": 2, "fairnessKey": "a",
        "orderKey": "2026-12-21T01:00:00.000000Z:0000000000000000001",
        "members": [{"agent": AGENT, "operation": OPERATION, "alias": "recon"}]});
    let (st, refused) = fx
        .json_req("POST", &swarms, &cicada, Some("s-1"), Some(swarm.clone()))
        .await;
    assert_eq!(
        (st, &refused["code"]),
        (StatusCode::CONFLICT, &json!("place_not_held"))
    );
    fill().await;
    let (st, created) = fx
        .json_req("POST", &swarms, &cicada, Some("s-1"), Some(swarm.clone()))
        .await;
    assert_eq!(st, StatusCode::CREATED, "{created}");
    let (st, replayed) = fx
        .json_req("POST", &swarms, &cicada, Some("s-1"), Some(swarm))
        .await;
    assert_eq!((st, &replayed["id"]), (StatusCode::CREATED, &created["id"]));

    // Creation and repair use the same order key contract.
    let id = created["id"].as_str().unwrap();
    let rank = async || {
        let mut tx = fx.store.engine_tx().await.unwrap();
        daimyo_store::lease_groups::rank_set_by(
            &mut tx,
            daimyo_store::lease_groups::Ranked::Swarm(id),
        )
        .await
        .unwrap()
    };
    assert_eq!(
        rank().await.2.as_deref(),
        Some("2026-12-21T01:00:00.000000Z:0000000000000000001")
    );
    let path = format!("/v1/swarms/{id}/rank");
    let (st, reply) = fx
        .json_req(
            "PUT",
            &path,
            &cicada,
            None,
            Some(json!({
                "priority": 3, "fairnessKey": "a", "orderKey": "earlier"
            })),
        )
        .await;
    assert_eq!(st, StatusCode::NO_CONTENT, "{reply}");
    assert_eq!(
        rank().await,
        (Some(3), Some("a".into()), Some("earlier".into()))
    );
    for invalid in ["".to_owned(), "a\nb".to_owned(), "a".repeat(201)] {
        let (st, _) = fx
            .json_req(
                "PUT",
                &path,
                &cicada,
                None,
                Some(json!({"orderKey": invalid})),
            )
            .await;
        assert_eq!(st, StatusCode::UNPROCESSABLE_ENTITY);
    }
    assert_eq!(rank().await.2.as_deref(), Some("earlier"));

    let (st, view) = fx.json_req("GET", &groups, &cicada, None, None).await;
    assert_eq!(st, StatusCode::OK);
    let group = &view["groups"][0];
    assert_eq!(
        (&group["capacity"], &group["inUse"]),
        (&json!(1), &json!(1)),
        "{view}"
    );
    assert_eq!(group["places"][0]["follows"]["swarm"], created["id"]);
    assert_eq!(group["places"][1]["key"], "b");
    assert_eq!(group["places"][1]["position"], 1);

    let (st, _) = fx
        .json_req("GET", "/v1/orgs/other/lease-groups", &cicada, None, None)
        .await;
    assert_eq!(st, StatusCode::NOT_FOUND, "not an org without groups");
    // An agent of the swarm gets itself no place, and sees nobody's.
    let session = created["members"][0]["sessionId"].as_str().unwrap();
    let agent = fx
        .member_token(created["id"].as_str().unwrap(), "recon", session)
        .await;
    let (st, _) = fx
        .json_req("PUT", &place("c"), &agent, None, Some(ask.clone()))
        .await;
    assert_eq!(st, StatusCode::FORBIDDEN);
    let (st, seen) = fx.json_req("GET", &groups, &agent, None, None).await;
    assert_eq!((st, seen), (StatusCode::OK, json!({"groups": []})));

    let number = a["number"].as_i64().unwrap();
    let late = format!("{}?number={}", place("a"), number - 1);
    let (st, refused) = fx.json_req("DELETE", &late, &cicada, None, None).await;
    assert_eq!(
        (st, &refused["number"]),
        (StatusCode::CONFLICT, &json!(number))
    );
    let rest = format!("{}/rest", place("a"));
    let (st, rested) = fx
        .json_req(
            "POST",
            &rest,
            &cicada,
            None,
            Some(json!({"number": number})),
        )
        .await;
    assert_eq!((st, &rested["state"]), (StatusCode::OK, &json!("resting")));
    fill().await;
    let (st, b) = fx.json_req("GET", &place("b"), &cicada, None, None).await;
    assert_eq!((st, &b["state"]), (StatusCode::OK, &json!("held")));
    let go_on = json!({"group": "intents", "continuing": true});
    let (st, a) = fx
        .json_req("PUT", &place("a"), &cicada, None, Some(go_on))
        .await;
    assert_eq!(
        (st, &a["state"]),
        (StatusCode::OK, &json!("waiting")),
        "{a}"
    );
    let gone = format!("{}?number={}", place("a"), a["number"]);
    let (st, _) = fx.json_req("DELETE", &gone, &cicada, None, None).await;
    assert_eq!(st, StatusCode::NO_CONTENT);
    let (st, _) = fx.json_req("GET", &place("a"), &cicada, None, None).await;
    assert_eq!(st, StatusCode::NOT_FOUND);
    for bad in [
        json!({"group": "nope"}),
        json!({"group": "intents", "priority": 9}),
        json!({"group": "intents", "ttl": "8d"}),
    ] {
        let (st, _) = fx
            .json_req("PUT", &place("d"), &cicada, None, Some(bad))
            .await;
        assert!(st.is_client_error(), "{st}");
    }
}

/// Inserts a machine instance with id `id` for the host.
async fn machine_instance(fx: &Fixture, id: &str, org: &str, host_kind: &str, host_id: &str) {
    let mut tx = fx.store.engine_tx().await.unwrap();
    let inserted = daimyo_store::machines::insert(
        &mut tx,
        &daimyo_store::machines::NewInstance {
            id: id.to_owned(),
            org_id: org.to_owned(),
            project: PROJECT.to_owned(),
            host_kind: host_kind.to_owned(),
            host_id: host_id.to_owned(),
            def: json!({}),
            def_hash: "synthetic".to_owned(),
            revision: None,
            snapshot: json!({}),
            state: "waiting".to_owned(),
            ceiling: json!({}),
            principal: json!({}),
        },
    )
    .await
    .unwrap();
    assert!(inserted, "one instance per host: {host_kind}/{host_id}");
    tx.commit().await.unwrap();
}

/// Opens a machine approval on `instance` the way the machine runtime does.
async fn machine_approval(fx: &Fixture, id: &str, swarm: &str, instance: &str, key: &str) {
    let mut tx = fx.store.engine_tx().await.unwrap();
    daimyo_store::machine_approvals::open(
        &mut tx,
        &daimyo_store::machine_approvals::NewMachineApproval {
            id: id.to_owned(),
            org: ORG.to_owned(),
            project: PROJECT.to_owned(),
            instance_id: instance.to_owned(),
            key: key.to_owned(),
            title: "Synthetic question".to_owned(),
            description: None,
            assignees: vec!["user:shdrch".to_owned()],
            form: json!({}),
            decisions: vec!["approve".to_owned(), "reject".to_owned()],
            expires_at: Some(chrono::Utc::now() + chrono::Duration::hours(1)),
            swarm_id: Some(swarm.to_owned()),
            effect: format!("effect-{id}"),
        },
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();
}

/// Creates a swarm and returns `(swarm, member sessions)`.
async fn swarm_with_members(
    fx: &Fixture,
    token: &str,
    key: &str,
    aliases: &[&str],
) -> (String, Vec<String>) {
    let members: Vec<Value> = aliases
        .iter()
        .map(|alias| json!({ "agent": AGENT, "operation": OPERATION, "alias": alias }))
        .collect();
    let (status, created) = fx
        .json_req(
            "POST",
            &format!("/v1/orgs/{ORG}/projects/{PROJECT}/swarms"),
            token,
            Some(key),
            Some(json!({
                "ttl": "2h",
                "budgetUsd": 4.0,
                "memberTurnBudgetUsd": 1.0,
                "maxHops": 6,
                "approvers": ["user:shdrch"],
                "members": members,
            })),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "create swarm: {created}");
    let sessions = created["members"]
        .as_array()
        .unwrap()
        .iter()
        .map(|member| member["sessionId"].as_str().unwrap().to_owned())
        .collect();
    (created["id"].as_str().unwrap().to_owned(), sessions)
}

/// `machineHost` of every listed approval, by approval id.
fn hosts(page: &Value) -> Vec<(String, Value)> {
    page["items"]
        .as_array()
        .unwrap()
        .iter()
        .map(|item| {
            (
                item["id"].as_str().unwrap().to_owned(),
                item.get("machineHost").cloned().unwrap_or(Value::Null),
            )
        })
        .collect()
}

#[tokio::test]
async fn swarm_approval_listing_names_the_machine_host_to_machine_readers_only() {
    let fx = Fixture::new().await;
    let metatron = fx.service_token("metatron");
    let shdrch = fx.user_token("shdrch");
    let auditor = fx.user_token("auditor");
    let stranger = fx.user_token("stranger");

    let (swarm, members) = swarm_with_members(&fx, &metatron, "host-a", &["recon", "auth"]).await;
    let (other_swarm, other_members) =
        swarm_with_members(&fx, &metatron, "host-b", &["recon"]).await;

    // `auditor` reads this swarm and no session.
    let mut tx = fx.store.engine_tx().await.unwrap();
    daimyo_store::policies::upsert(
        &mut tx,
        ORG,
        "auditor-reads-swarms",
        None,
        r#"permit(principal == User::"user:auditor", action == Action::"swarm::read", resource);"#,
        chrono::Utc::now(),
        1,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    // Valid links: a swarm host and a session host.
    machine_instance(&fx, "instance-swarm", ORG, "swarm", &swarm).await;
    machine_instance(&fx, "instance-session", ORG, "session", &members[0]).await;
    // Links that do not hold for this swarm.
    machine_instance(&fx, "instance-other-swarm", ORG, "swarm", &other_swarm).await;
    machine_instance(
        &fx,
        "instance-other-session",
        ORG,
        "session",
        &other_members[0],
    )
    .await;
    machine_instance(
        &fx,
        "instance-unknown-session",
        ORG,
        "session",
        "session-gone",
    )
    .await;
    machine_instance(
        &fx,
        "instance-other-org",
        "elsewhere",
        "session",
        &members[1],
    )
    .await;
    machine_instance(&fx, "", ORG, "session", "session-empty").await;

    machine_approval(&fx, "apr_01", &swarm, "instance-swarm", "owner-ask:e1:2").await;
    machine_approval(
        &fx,
        "apr_02",
        &swarm,
        "instance-session",
        "owner-release:release:e1r1:group-a:2",
    )
    .await;
    machine_approval(&fx, "apr_03", &swarm, "instance-other-swarm", "k3").await;
    machine_approval(&fx, "apr_04", &swarm, "instance-other-session", "k4").await;
    machine_approval(&fx, "apr_05", &swarm, "instance-unknown-session", "k5").await;
    machine_approval(&fx, "apr_06", &swarm, "instance-other-org", "k6").await;
    machine_approval(&fx, "apr_07", &swarm, "", "k7").await;
    machine_approval(&fx, "apr_08", &swarm, "instance-swarm", "").await;
    // A tool approval keeps its tool-call session and names no machine.
    let mut tx = fx.store.engine_tx().await.unwrap();
    sqlx::query(
        "INSERT INTO approvals (id, org_id, project, kind, title, assignees, decisions, state, \
         expires_at, swarm_id, session_id, task_id, tool, arguments) \
         VALUES ('apr_09', $1, $2, 'tool', 'Synthetic tool call', '{user:shdrch}', \
         '{allow_once,deny}', 'open', now() + interval '1 hour', $3, $4, 'task-tool', 'bash', '{}')",
    )
    .bind(ORG)
    .bind(PROJECT)
    .bind(&swarm)
    .bind(&members[0])
    .execute(&mut *tx)
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let uri = format!("/v1/approvals?org={ORG}&swarm={swarm}&state=open");
    let swarm_host = json!({
        "kind": "swarm",
        "id": swarm,
        "instanceId": "instance-swarm",
        "key": "owner-ask:e1:2",
    });
    let session_host = json!({
        "kind": "session",
        "id": members[0],
        "instanceId": "instance-session",
        "key": "owner-release:release:e1r1:group-a:2",
    });
    let expected = |swarm_host: &Value, session_host: &Value| -> Vec<(String, Value)> {
        (1..=9)
            .rev()
            .map(|n| {
                let host = match n {
                    1 => swarm_host.clone(),
                    2 => session_host.clone(),
                    _ => Value::Null,
                };
                (format!("apr_{n:02}"), host)
            })
            .collect()
    };

    let (status, page) = fx.json_req("GET", &uri, &metatron, None, None).await;
    assert_eq!(status, StatusCode::OK, "owner lists: {page}");
    assert_eq!(hosts(&page), expected(&swarm_host, &session_host));
    assert!(page.get("nextCursor").is_none_or(Value::is_null), "{page}");
    assert_eq!(page["items"][0]["session"], json!(members[0]));
    assert!(page["items"][8].get("session").is_none(), "{page}");

    // Swarm read without session read: only the swarm host is named.
    let (status, page) = fx.json_req("GET", &uri, &auditor, None, None).await;
    assert_eq!(status, StatusCode::OK, "auditor lists: {page}");
    assert_eq!(hosts(&page), expected(&swarm_host, &Value::Null));
    assert!(!page.to_string().contains("owner-release:"), "{page}");

    // An assignee keeps every approval and learns no host or key.
    let (status, page) = fx.json_req("GET", &uri, &shdrch, None, None).await;
    assert_eq!(status, StatusCode::OK, "assignee lists: {page}");
    assert_eq!(hosts(&page), expected(&Value::Null, &Value::Null));
    assert!(!page.to_string().contains("owner-"), "{page}");

    // The inbox without a swarm is not this projection.
    let (status, page) = fx
        .json_req(
            "GET",
            &format!("/v1/approvals?org={ORG}"),
            &shdrch,
            None,
            None,
        )
        .await;
    assert_eq!(status, StatusCode::OK, "inbox: {page}");
    assert_eq!(hosts(&page).len(), 9);
    assert!(!page.to_string().contains("machineHost"), "{page}");

    // Nothing leaks to a stranger or across tenants.
    let (_, page) = fx.json_req("GET", &uri, &stranger, None, None).await;
    assert!(!page.to_string().contains("owner-"), "{page}");
    let elsewhere = format!("/v1/approvals?org=elsewhere&swarm={swarm}&state=open");
    let (status, page) = fx.json_req("GET", &elsewhere, &metatron, None, None).await;
    assert_ne!(status, StatusCode::OK, "other org: {page}");
    assert!(!page.to_string().contains("owner-"), "{page}");

    // A failed host lookup fails the listing instead of answering without it.
    let admin = sqlx::PgPool::connect(&fx.database).await.unwrap();
    sqlx::query("REVOKE SELECT ON machine_instances FROM daimyo_engine")
        .execute(&admin)
        .await
        .unwrap();
    let (status, page) = fx.json_req("GET", &uri, &metatron, None, None).await;
    assert!(status.is_server_error(), "{status}: {page}");
    assert!(page.get("items").is_none(), "{page}");
}

#[tokio::test]
async fn swarm_event_stream_delivers_a_close_that_commits_while_it_reads() {
    let fx = Fixture::new().await;
    let metatron = fx.service_token("metatron");
    let (status, created) = fx
        .json_req(
            "POST",
            &format!("/v1/orgs/{ORG}/projects/{PROJECT}/swarms"),
            &metatron,
            Some("sw-close-race"),
            Some(json!({
                "ttl": "2h",
                "budgetUsd": 1.0,
                "memberTurnBudgetUsd": 1.0,
                "members": [{ "agent": AGENT, "operation": OPERATION, "alias": "recon" }]
            })),
        )
        .await;
    assert_eq!(status, StatusCode::CREATED, "create swarm: {created}");
    let swarm_id = created["id"].as_str().unwrap().to_owned();

    // The body reads nothing until it is polled below.
    let request = Request::get(format!("/v1/swarms/{swarm_id}/events"))
        .header(header::AUTHORIZATION, format!("Bearer {metatron}"))
        .body(Body::empty())
        .unwrap();
    let response = fx.call(request).await;
    assert_eq!(response.status(), StatusCode::OK);

    // Hold the stream between two of its reads: the state read waits for this
    // lock, and the close commits before the lock is gone.
    let mut tx = fx.store.engine_tx().await.unwrap();
    sqlx::query("LOCK TABLE swarms IN ACCESS EXCLUSIVE MODE")
        .execute(&mut *tx)
        .await
        .unwrap();
    let body = tokio::spawn(response.into_body().collect());
    tokio::time::timeout(Duration::from_secs(10), async {
        loop {
            let mut probe = fx.store.engine_tx().await.unwrap();
            let waiting: bool = sqlx::query_scalar(
                "SELECT EXISTS (SELECT 1 FROM pg_locks \
                 WHERE NOT granted AND relation = 'swarms'::regclass \
                   AND database = (SELECT oid FROM pg_database \
                                   WHERE datname = current_database()))",
            )
            .fetch_one(&mut *probe)
            .await
            .unwrap();
            if waiting {
                break;
            }
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    })
    .await
    .expect("the stream reaches the locked table");

    let id = SwarmId::new(&swarm_id).unwrap();
    let org = OrgName::new(ORG).unwrap();
    let project = ProjectName::new(PROJECT).unwrap();
    for (from, to) in [
        (SwarmState::Open, SwarmState::Closing),
        (SwarmState::Closing, SwarmState::Closed),
    ] {
        assert!(
            daimyo_store::swarms::transition(&mut tx, &id, from, to)
                .await
                .unwrap()
        );
    }
    daimyo_store::swarms::append_event(
        &mut tx,
        &id,
        &org,
        &project,
        SwarmEventKind::State,
        "owner",
        SwarmAuthorKind::Service,
        "service:metatron",
        json!({ "state": "closed" }),
        false,
    )
    .await
    .unwrap();
    tx.commit().await.unwrap();

    let sse = tokio::time::timeout(Duration::from_secs(5), body)
        .await
        .expect("stream ends after the close")
        .unwrap()
        .unwrap()
        .to_bytes();
    let sse = String::from_utf8_lossy(&sse);
    assert!(
        sse.contains("\"state\":\"closed\""),
        "closing event must arrive before stream ends: {sse}"
    );
}
