//! End-to-end HTTP, Postgres, and S3 integration tests for immutable file sets
//! (§8.6, §6.2, §4.2, §13, §18.4, decision 150).

use std::sync::Arc;
use std::time::Duration;

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use daimyo_api::{ApiState, StoreAuthz, WorkflowSetup};
use daimyo_archive::{ObjectStores, StorageConfig, TaskArchive};
use daimyo_engine::{EngineConfig, EngineDeps};
use daimyo_events::{NatsConfig, NatsConn, NatsRouter};
use daimyo_identity::{LocalSigner, Signer, TaskClaims, TaskTokenIssuer};
use daimyo_store::Store;
use daimyo_types::crd::{AgentSpec, AgentTrust};
use daimyo_types::file_sets::{VerifiedFileSetEntry, file_set_index_digest};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, TaskId};
use daimyo_types::task::{TaskState, TriggerInfo, TriggerKind};
use daimyo_types::workload::Workload;
use http_body_util::BodyExt;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use url::Url;

const ORG: &str = "seven30";
const PROJECT: &str = "cicada";
const AGENT: &str = "designer";
const OPERATION: &str = "produce";
const BUCKET: &str = "daimyo-dev";
const BASE_URL: &str = "http://127.0.0.1:8080";
const ASSIGNMENT_A: &str = "529500a3-c914-412a-8e17-8482459cec9a";
const ASSIGNMENT_B: &str = "8b4a17e2-1c35-4d91-a210-123456789abc";

fn database_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL")
        .unwrap_or_else(|_| "postgres://daimyo:daimyo@127.0.0.1:5432/daimyo".to_owned())
}

fn nats_url() -> String {
    std::env::var("DAIMYO_TEST_NATS_URL").unwrap_or_else(|_| "nats://127.0.0.1:4222".to_owned())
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
        use base64::Engine as _;
        use base64::engine::general_purpose::URL_SAFE_NO_PAD as B64;
        use p256::ecdsa::{Signature, signature::Signer as _};
        let header = B64.encode(br#"{"alg":"ES256","typ":"JWT","kid":"test"}"#);
        let exp = (chrono::Utc::now() + chrono::Duration::hours(1)).timestamp();
        let claims = B64.encode(
            serde_json::to_vec(&json!({
                "iss": self.url.as_str().trim_end_matches('/'),
                "sub": sub,
                "preferred_username": sub,
                "aud": "daimyo",
                "exp": exp,
            }))
            .unwrap(),
        );
        let signing_input = format!("{header}.{claims}");
        let sig: Signature = self.key.sign(signing_input.as_bytes());
        format!("{signing_input}.{}", B64.encode(sig.to_bytes()))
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
    user_issuer: TestIssuer,
    svc_issuer: TestIssuer,
    task_issuer: Arc<TaskTokenIssuer>,
    store: Store,
    archive: Arc<TaskArchive>,
}

impl Fixture {
    async fn new() -> Self {
        Self::with_owners(Vec::new()).await
    }

    async fn with_owners(owners: Vec<String>) -> Self {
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

        let archive = Arc::new(TaskArchive::new(ObjectStores::new(
            &StorageConfig::from_env(),
        )));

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
        let cfg = EngineConfig {
            file_set_owners: owners,
            ..EngineConfig::default()
        };
        let deps = Arc::new(EngineDeps {
            store: store.share(),
            live: Some(nats.clone()),
            backend: Arc::new(daimyo_launcher::FakeBackend::new()),
            broker: broker.clone(),
            archive: Some(archive.clone()),
            metrics: daimyo_engine::Metrics::new(),
            a2a_http: reqwest::Client::new(),
            authz: Arc::new(StoreAuthz::new(store.share())),
            search: daimyo_engine::postgres_search_backend(store.share(), broker, &cfg),
            cfg,
            sandbox: None,
            workflow: None,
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
                    replica_id: "file-sets-api-test".to_owned(),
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
        let app = daimyo_api::routes::router_with_session_ping(
            state,
            Duration::from_secs(15),
            Duration::from_millis(200),
        );
        Self {
            app,
            user_issuer,
            svc_issuer,
            task_issuer,
            store,
            archive,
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

    async fn task_token(&self, task: &TaskId) -> String {
        self.task_issuer
            .issue(TaskClaims {
                trust: AgentTrust::default(),
                org: OrgName::new(ORG).unwrap(),
                project: ProjectName::new(PROJECT).unwrap(),
                agent: AgentName::new(AGENT).unwrap(),
                workload: Workload::Task(task.clone()),
                revision: RevisionId::new("r-1").unwrap(),
                operation: OperationName::new(OPERATION).unwrap(),
                trigger: TriggerInfo::new(TriggerKind::Api, "service:cicada"),
                aud: "daimyo".to_owned(),
                exp: chrono::Utc::now() + chrono::Duration::hours(1),
                act: None,
                swarm: None,
            })
            .await
            .expect("task token")
    }

    async fn seed_running_task(&self, assignment: Option<&str>) -> TaskId {
        let task = TaskId::generate();
        let mut tx = self.store.engine_tx().await.expect("engine tx");
        daimyo_store::tasks::insert(
            &mut tx,
            &daimyo_store::tasks::NewTask {
                id: task.clone(),
                org: OrgName::new(ORG).unwrap(),
                project: ProjectName::new(PROJECT).unwrap(),
                agent: AgentName::new(AGENT).unwrap(),
                operation: OperationName::new(OPERATION).unwrap(),
                revision: RevisionId::new("r-1").unwrap(),
                state: TaskState::Running,
                input: json!({}),
                trigger: serde_json::to_value(TriggerInfo::new(TriggerKind::Api, "service:cicada"))
                    .unwrap(),
                principal: "service:cicada".to_owned(),
                act: None,
                deadline: chrono::Utc::now() + chrono::Duration::hours(1),
                session_id: None,
                files: json!([]),
                outcome: None,
                endpoint: Some("stable".to_owned()),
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
        .expect("insert task");
        if let Some(assign) = assignment {
            daimyo_store::budgets::set_task_accounting(
                &mut tx,
                &task,
                None,
                None,
                None,
                Some(assign),
            )
            .await
            .expect("set assignment");
        }
        tx.commit().await.expect("commit");
        task
    }

    async fn upload_artifact(&self, task: &TaskId, token: &str, name: &str, bytes: &[u8]) -> Value {
        let req = Request::builder()
            .method("PUT")
            .uri(format!("/v1/tasks/{task}/artifacts/{name}"))
            .header(header::AUTHORIZATION, format!("Bearer {token}"))
            .body(Body::from(bytes.to_vec()))
            .unwrap();
        let resp = self.call(req).await;
        assert_eq!(resp.status(), StatusCode::OK);
        json_body(resp).await
    }
}

async fn seed(store: &Store, user_issuer: &Url, svc_issuer: &Url) {
    let mut tx = store.engine_tx().await.expect("engine tx");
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
            "storage": { "bucket": BUCKET },
            "secrets": { "openbaoPath": format!("kv/daimyo/{ORG}") },
        }),
        1,
    )
    .await
    .expect("upsert org");
    daimyo_store::projects::upsert(&mut tx, ORG, PROJECT, &json!({}), 1)
        .await
        .expect("upsert project");
    let spec: AgentSpec = serde_json::from_value(json!({
        "project": PROJECT,
        "image": "registry.example/designer@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "resources": { "cpu": "1", "memory": "1Gi", "workspace": "1Gi" },
        "operations": [{
            "name": "produce",
            "deadline": "1h",
            "inputSchema": { "type": "object" },
            "outputSchema": { "type": "object" },
        }],
        "sessions": { "enabled": true },
    }))
    .unwrap();
    daimyo_store::agents::upsert(
        &mut tx,
        ORG,
        PROJECT,
        AGENT,
        &serde_json::to_value(&spec).unwrap(),
        1,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .expect("upsert agent");
    let compiled = json!({
        "image": "registry.example/designer@sha256:aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        "contract": "v1",
        "resources": { "cpu": "1", "memory": "1Gi", "workspace": "1Gi" },
        "operations": [{
            "name": "produce",
            "deadline": "1h",
            "inputSchema": { "type": "object" },
            "outputSchema": { "type": "object" },
        }],
        "grants": [],
        "sandboxes": [],
        "calls": [],
        "config": { "bundle": "designer", "version": 1 },
        "configContents": {},
        "sessions": { "enabled": true },
        "contentHash": "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
    });
    daimyo_store::revisions::insert(
        &mut tx,
        ORG,
        AGENT,
        "r-1",
        "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
        &compiled,
    )
    .await
    .expect("insert revision");
    daimyo_store::revisions::set_ready(&mut tx, ORG, AGENT, "r-1", true, &json!([]))
        .await
        .expect("set revision ready");
    daimyo_store::endpoints::upsert(&mut tx, ORG, AGENT, "stable", "r-1", None, None)
        .await
        .expect("upsert endpoint");
    tx.commit().await.expect("commit");
}

fn json_req(
    method: &str,
    uri: &str,
    token: &str,
    idem_key: Option<&str>,
    body: Option<Value>,
) -> Request<Body> {
    let mut b = Request::builder()
        .method(method)
        .uri(uri)
        .header(header::AUTHORIZATION, format!("Bearer {token}"));
    if let Some(k) = idem_key {
        b = b.header("Idempotency-Key", k);
    }
    if let Some(v) = body {
        b = b.header(header::CONTENT_TYPE, "application/json");
        b.body(Body::from(v.to_string())).unwrap()
    } else {
        b.body(Body::empty()).unwrap()
    }
}

async fn json_body(resp: axum::response::Response) -> Value {
    let bytes = resp.into_body().collect().await.unwrap().to_bytes();
    serde_json::from_slice(&bytes).unwrap_or_else(|e| {
        panic!(
            "invalid JSON body ({e}): {}",
            String::from_utf8_lossy(&bytes)
        )
    })
}

fn sha256_hex(bytes: &[u8]) -> String {
    hex::encode(Sha256::digest(bytes))
}

#[tokio::test]
async fn task_seal_inline_and_index_paging_idempotency_retention_and_release() {
    let fx = Fixture::new().await;
    let cicada = fx.service_token("cicada");
    let other_svc = fx.service_token("other");
    let user = fx.user_token("alice");
    let task = fx.seed_running_task(Some(ASSIGNMENT_A)).await;
    let task_tok = fx.task_token(&task).await;

    let png_bytes = b"\x89PNG-screen-one".to_vec();
    let css_bytes = b"body { color: #111; }".to_vec();
    let a1 = fx
        .upload_artifact(&task, &task_tok, "funnel.png", &png_bytes)
        .await;
    let a2 = fx
        .upload_artifact(&task, &task_tok, "tokens.css", &css_bytes)
        .await;
    let h1 = a1["handle"].as_str().unwrap().to_owned();
    let h2 = a2["handle"].as_str().unwrap().to_owned();
    let key1 = a1["key"].as_str().unwrap().to_owned();
    let key2 = a2["key"].as_str().unwrap().to_owned();

    // Agents and users may never create file sets.
    let seal_body = json!({
        "assignment": ASSIGNMENT_A,
        "sourceTask": task.as_str(),
        "sealDigest": sha256_hex(b"seal-1"),
        "source": {
            "kind": "files",
            "files": [
                { "path": "tokens.css", "media": "text/css", "handle": h2 },
                { "path": "screens/funnel.png", "media": "image/png", "handle": h1 },
            ]
        }
    });
    let denied_agent = fx
        .call(json_req(
            "POST",
            &format!("/v1/orgs/{ORG}/file-sets"),
            &task_tok,
            Some("k-agent"),
            Some(seal_body.clone()),
        ))
        .await;
    assert_eq!(denied_agent.status(), StatusCode::FORBIDDEN);
    let denied_user = fx
        .call(json_req(
            "POST",
            &format!("/v1/orgs/{ORG}/file-sets"),
            &user,
            Some("k-user"),
            Some(seal_body.clone()),
        ))
        .await;
    assert_eq!(denied_user.status(), StatusCode::FORBIDDEN);

    // Cicada service creates the file set.
    let created = fx
        .call(json_req(
            "POST",
            &format!("/v1/orgs/{ORG}/file-sets"),
            &cicada,
            Some("seal-key-1"),
            Some(seal_body.clone()),
        ))
        .await;
    assert_eq!(created.status(), StatusCode::CREATED);
    let created_doc = json_body(created).await;
    let fs_id = created_doc["id"].as_str().unwrap().to_owned();
    assert!(fs_id.starts_with("fs_"));
    assert_eq!(created_doc["count"].as_u64(), Some(2));
    assert_eq!(
        created_doc["bytes"].as_u64(),
        Some((png_bytes.len() + css_bytes.len()) as u64)
    );

    let expected_digest = file_set_index_digest(&[
        VerifiedFileSetEntry {
            path: "screens/funnel.png".to_owned(),
            media: "image/png".to_owned(),
            size: png_bytes.len() as u64,
            sha256: sha256_hex(&png_bytes),
        },
        VerifiedFileSetEntry {
            path: "tokens.css".to_owned(),
            media: "text/css".to_owned(),
            size: css_bytes.len() as u64,
            sha256: sha256_hex(&css_bytes),
        },
    ]);
    assert_eq!(
        created_doc["indexDigest"].as_str(),
        Some(expected_digest.as_str())
    );

    // Overwrite source artifacts AND delete the producer task's source keys & versions in S3.
    let _ = fx
        .upload_artifact(&task, &task_tok, "funnel.png", b"OVERWRITTEN")
        .await;
    fx.archive.delete_key(BUCKET, &key1).await.unwrap();
    fx.archive.delete_key(BUCKET, &key2).await.unwrap();
    {
        let mut tx = fx.store.engine_tx().await.unwrap();
        let r1 = daimyo_store::file_sets::get_upload_handle(&mut tx, ORG, &h1)
            .await
            .unwrap()
            .unwrap();
        let r2 = daimyo_store::file_sets::get_upload_handle(&mut tx, ORG, &h2)
            .await
            .unwrap()
            .unwrap();
        tx.commit().await.unwrap();
        fx.archive
            .delete_key(BUCKET, &r1.version_key)
            .await
            .unwrap();
        fx.archive
            .delete_key(BUCKET, &r2.version_key)
            .await
            .unwrap();
    }

    // Replay with the same Idempotency-Key AFTER source expiry/deletion returns 200 and the same id!
    let replayed = fx
        .call(json_req(
            "POST",
            &format!("/v1/orgs/{ORG}/file-sets"),
            &cicada,
            Some("seal-key-1"),
            Some(seal_body.clone()),
        ))
        .await;
    assert_eq!(replayed.status(), StatusCode::OK);
    assert_eq!(
        replayed
            .headers()
            .get("Idempotency-Replayed")
            .and_then(|v| v.to_str().ok()),
        Some("true")
    );
    let replayed_doc = json_body(replayed).await;
    assert_eq!(replayed_doc["id"].as_str(), Some(fs_id.as_str()));
    assert_eq!(
        replayed_doc["indexDigest"].as_str(),
        Some(expected_digest.as_str())
    );

    // Same key with changed body yields 409 idempotency_conflict.
    let mut changed = seal_body.clone();
    changed["sealDigest"] = json!(sha256_hex(b"different-seal"));
    let conflict = fx
        .call(json_req(
            "POST",
            &format!("/v1/orgs/{ORG}/file-sets"),
            &cicada,
            Some("seal-key-1"),
            Some(changed),
        ))
        .await;
    assert_eq!(conflict.status(), StatusCode::CONFLICT);
    assert_eq!(
        json_body(conflict).await["code"].as_str(),
        Some("idempotency_conflict")
    );

    // Paged GET /v1/orgs/{org}/file-sets/{id}?limit=1 returns sorted entries with common full indexDigest.
    let page1 = fx
        .call(json_req(
            "GET",
            &format!("/v1/orgs/{ORG}/file-sets/{fs_id}?limit=1"),
            &cicada,
            None,
            None,
        ))
        .await;
    assert_eq!(page1.status(), StatusCode::OK);
    let p1 = json_body(page1).await;
    assert_eq!(p1["indexDigest"].as_str(), Some(expected_digest.as_str()));
    assert_eq!(p1["files"].as_array().unwrap().len(), 1);
    assert_eq!(p1["files"][0]["path"].as_str(), Some("screens/funnel.png"));
    assert_eq!(p1["nextAfter"].as_str(), Some("screens/funnel.png"));

    let page2 = fx
        .call(json_req(
            "GET",
            &format!("/v1/orgs/{ORG}/file-sets/{fs_id}?after=screens/funnel.png&limit=1"),
            &cicada,
            None,
            None,
        ))
        .await;
    assert_eq!(page2.status(), StatusCode::OK);
    let p2 = json_body(page2).await;
    assert_eq!(p2["indexDigest"].as_str(), Some(expected_digest.as_str()));
    assert_eq!(p2["files"].as_array().unwrap().len(), 1);
    assert_eq!(p2["files"][0]["path"].as_str(), Some("tokens.css"));
    assert!(p2.get("nextAfter").is_none());

    // Individual pinned entry download returns exact original bytes despite source overwrite/deletion!
    let dl = fx
        .call(json_req(
            "GET",
            &format!("/v1/orgs/{ORG}/file-sets/{fs_id}/files/screens/funnel.png"),
            &cicada,
            None,
            None,
        ))
        .await;
    assert_eq!(dl.status(), StatusCode::OK);
    let dl_doc = json_body(dl).await;
    let dl_url = dl_doc["url"].as_str().unwrap();
    let fetched = reqwest::get(dl_url).await.unwrap().bytes().await.unwrap();
    assert_eq!(fetched.as_ref(), png_bytes.as_slice());

    // Another service principal cannot read or release Cicada's file set.
    let other_read = fx
        .call(json_req(
            "GET",
            &format!("/v1/orgs/{ORG}/file-sets/{fs_id}"),
            &other_svc,
            None,
            None,
        ))
        .await;
    assert_eq!(other_read.status(), StatusCode::FORBIDDEN);
    let other_del = fx
        .call(json_req(
            "DELETE",
            &format!("/v1/orgs/{ORG}/file-sets/{fs_id}"),
            &other_svc,
            None,
            None,
        ))
        .await;
    assert_eq!(other_del.status(), StatusCode::FORBIDDEN);
    let agent_del = fx
        .call(json_req(
            "DELETE",
            &format!("/v1/orgs/{ORG}/file-sets/{fs_id}"),
            &task_tok,
            None,
            None,
        ))
        .await;
    assert_eq!(agent_del.status(), StatusCode::FORBIDDEN);

    // Recovery listing filtered by assignment includes keyDigest and state.
    let listed = fx
        .call(json_req(
            "GET",
            &format!("/v1/orgs/{ORG}/file-sets?assignment={ASSIGNMENT_A}"),
            &cicada,
            None,
            None,
        ))
        .await;
    assert_eq!(listed.status(), StatusCode::OK);
    let list_doc = json_body(listed).await;
    assert_eq!(list_doc["items"].as_array().unwrap().len(), 1);
    assert_eq!(list_doc["items"][0]["id"].as_str(), Some(fs_id.as_str()));
    assert_eq!(list_doc["items"][0]["state"].as_str(), Some("active"));
    assert_eq!(
        list_doc["items"][0]["keyDigest"].as_str(),
        Some(daimyo_store::idempotency::key_digest("seal-key-1").as_str())
    );

    // Idempotent release by owner preserves tombstone and yields 410 on replay or download.
    let del1 = fx
        .call(json_req(
            "DELETE",
            &format!("/v1/orgs/{ORG}/file-sets/{fs_id}"),
            &cicada,
            None,
            None,
        ))
        .await;
    assert_eq!(del1.status(), StatusCode::NO_CONTENT);
    let del2 = fx
        .call(json_req(
            "DELETE",
            &format!("/v1/orgs/{ORG}/file-sets/{fs_id}"),
            &cicada,
            None,
            None,
        ))
        .await;
    assert_eq!(del2.status(), StatusCode::NO_CONTENT);

    let gone_replay = fx
        .call(json_req(
            "POST",
            &format!("/v1/orgs/{ORG}/file-sets"),
            &cicada,
            Some("seal-key-1"),
            Some(seal_body),
        ))
        .await;
    assert_eq!(gone_replay.status(), StatusCode::GONE);
    let gone_doc = json_body(gone_replay).await;
    assert_eq!(gone_doc["code"].as_str(), Some("file_set_released"));
    assert_eq!(gone_doc["id"].as_str(), Some(fs_id.as_str()));

    let gone_dl = fx
        .call(json_req(
            "GET",
            &format!("/v1/orgs/{ORG}/file-sets/{fs_id}/files/screens/funnel.png"),
            &cicada,
            None,
            None,
        ))
        .await;
    assert_eq!(gone_dl.status(), StatusCode::GONE);

    let listed_after = fx
        .call(json_req(
            "GET",
            &format!("/v1/orgs/{ORG}/file-sets?assignment={ASSIGNMENT_A}"),
            &cicada,
            None,
            None,
        ))
        .await;
    assert_eq!(
        json_body(listed_after).await["items"][0]["state"].as_str(),
        Some("released")
    );
}

#[tokio::test]
async fn task_seal_via_uploaded_index_handle_and_provenance_rejections() {
    let fx = Fixture::new().await;
    let cicada = fx.service_token("cicada");
    let task_a = fx.seed_running_task(Some(ASSIGNMENT_A)).await;
    let task_b = fx.seed_running_task(Some(ASSIGNMENT_B)).await;
    let tok_a = fx.task_token(&task_a).await;
    let tok_b = fx.task_token(&task_b).await;

    let item = fx
        .upload_artifact(&task_a, &tok_a, "report.md", b"# Report")
        .await;
    let item_handle = item["handle"].as_str().unwrap().to_owned();
    let foreign = fx
        .upload_artifact(&task_b, &tok_b, "foreign.md", b"other")
        .await;
    let foreign_handle = foreign["handle"].as_str().unwrap().to_owned();

    // Valid uploaded UTF-8 JSON index.
    let idx_json = json!({
        "version": 1,
        "files": [
            { "path": "docs/report.md", "media": "text/markdown", "handle": item_handle }
        ]
    })
    .to_string();
    let idx_up = fx
        .upload_artifact(&task_a, &tok_a, "index.json", idx_json.as_bytes())
        .await;
    let idx_handle = idx_up["handle"].as_str().unwrap().to_owned();

    let created = fx
        .call(json_req(
            "POST",
            &format!("/v1/orgs/{ORG}/file-sets"),
            &cicada,
            Some("idx-key-1"),
            Some(json!({
                "assignment": ASSIGNMENT_A,
                "sourceTask": task_a.as_str(),
                "sealDigest": sha256_hex(b"idx-seal"),
                "source": { "kind": "index", "index_handle": idx_handle }
            })),
        ))
        .await;
    assert_eq!(created.status(), StatusCode::CREATED);
    assert_eq!(json_body(created).await["count"].as_u64(), Some(1));

    // Reject foreign task handle inside task_a's seal.
    let wrong_task = fx
        .call(json_req(
            "POST",
            &format!("/v1/orgs/{ORG}/file-sets"),
            &cicada,
            Some("idx-key-foreign"),
            Some(json!({
                "assignment": ASSIGNMENT_A,
                "sourceTask": task_a.as_str(),
                "sealDigest": sha256_hex(b"bad"),
                "source": {
                    "kind": "files",
                    "files": [{ "path": "x.md", "media": "text/markdown", "handle": foreign_handle }]
                }
            })),
        ))
        .await;
    assert_eq!(wrong_task.status(), StatusCode::UNPROCESSABLE_ENTITY);

    // Reject wrong assignment UUID on task_a's seal.
    let wrong_assign = fx
        .call(json_req(
            "POST",
            &format!("/v1/orgs/{ORG}/file-sets"),
            &cicada,
            Some("idx-key-wrong-assign"),
            Some(json!({
                "assignment": ASSIGNMENT_B,
                "sourceTask": task_a.as_str(),
                "sealDigest": sha256_hex(b"bad"),
                "source": {
                    "kind": "files",
                    "files": [{ "path": "x.md", "media": "text/markdown", "handle": item_handle }]
                }
            })),
        ))
        .await;
    assert_eq!(wrong_assign.status(), StatusCode::UNPROCESSABLE_ENTITY);

    // Reject nested index JSON.
    let nested_idx = fx
        .upload_artifact(
            &task_a,
            &tok_a,
            "nested.json",
            br#"{"version":1,"files":[{"path":"a","media":"application/json","indexHandle":"fh_1"}]}"#,
        )
        .await;
    let nested_resp = fx
        .call(json_req(
            "POST",
            &format!("/v1/orgs/{ORG}/file-sets"),
            &cicada,
            Some("idx-key-nested"),
            Some(json!({
                "assignment": ASSIGNMENT_A,
                "sourceTask": task_a.as_str(),
                "sealDigest": sha256_hex(b"nested"),
                "source": { "kind": "index", "indexHandle": nested_idx["handle"] }
            })),
        ))
        .await;
    assert_eq!(nested_resp.status(), StatusCode::UNPROCESSABLE_ENTITY);
}

#[tokio::test]
async fn controller_import_from_org_files_and_expiry_before_retention() {
    let fx = Fixture::with_owners(vec!["service:cicada".to_owned()]).await;
    let cicada = fx.service_token("cicada");
    let other_svc = fx.service_token("other");

    // Non-allowlisted service is rejected when file_set_owners is configured.
    let denied = fx
        .call(json_req(
            "POST",
            &format!("/v1/orgs/{ORG}/file-sets"),
            &other_svc,
            Some("imp-denied"),
            Some(json!({ "source": { "kind": "files", "files": [] } })),
        ))
        .await;
    assert_eq!(denied.status(), StatusCode::FORBIDDEN);

    // Upload a project file as cicada and complete it.
    let key = format!("projects/{PROJECT}/kit-{}.txt", ulid::Ulid::generate());
    let data = b"imported-kit-bytes".to_vec();
    let presign = fx
        .call(json_req(
            "POST",
            &format!("/v1/orgs/{ORG}/files"),
            &cicada,
            None,
            Some(json!({ "key": key, "project": PROJECT, "sizeBytes": data.len() })),
        ))
        .await;
    assert_eq!(presign.status(), StatusCode::OK);
    let url = json_body(presign).await["url"].as_str().unwrap().to_owned();
    assert!(
        reqwest::Client::new()
            .put(&url)
            .body(data.clone())
            .send()
            .await
            .unwrap()
            .status()
            .is_success()
    );

    let comp = fx
        .call(json_req(
            "POST",
            &format!("/v1/orgs/{ORG}/files/{key}:complete"),
            &cicada,
            None,
            Some(json!({ "sizeBytes": data.len() })),
        ))
        .await;
    assert_eq!(comp.status(), StatusCode::OK);
    let handle = json_body(comp).await["handle"].as_str().unwrap().to_owned();

    // Import succeeds within declared project scope.
    let imp = fx
        .call(json_req(
            "POST",
            &format!("/v1/orgs/{ORG}/file-sets"),
            &cicada,
            Some("imp-key-1"),
            Some(json!({
                "sourceScope": { "project": PROJECT },
                "source": {
                    "kind": "files",
                    "files": [{ "path": "kit.txt", "media": "text/plain", "handle": handle }]
                }
            })),
        ))
        .await;
    assert_eq!(imp.status(), StatusCode::CREATED);
    let fs_id = json_body(imp).await["id"].as_str().unwrap().to_owned();

    // Deleting the original org file AFTER import leaves the retained file set readable,
    // while a NEW import of that deleted source fails with 410 source_expired!
    let del = fx
        .call(json_req(
            "DELETE",
            &format!("/v1/orgs/{ORG}/files/{key}"),
            &cicada,
            None,
            None,
        ))
        .await;
    assert_eq!(del.status(), StatusCode::NO_CONTENT);

    let dl = fx
        .call(json_req(
            "GET",
            &format!("/v1/orgs/{ORG}/file-sets/{fs_id}/files/kit.txt"),
            &cicada,
            None,
            None,
        ))
        .await;
    assert_eq!(dl.status(), StatusCode::OK);
    let fetched = reqwest::get(json_body(dl).await["url"].as_str().unwrap())
        .await
        .unwrap()
        .bytes()
        .await
        .unwrap();
    assert_eq!(fetched.as_ref(), data.as_slice());

    let expired_imp = fx
        .call(json_req(
            "POST",
            &format!("/v1/orgs/{ORG}/file-sets"),
            &cicada,
            Some("imp-key-2"),
            Some(json!({
                "source": {
                    "kind": "files",
                    "files": [{ "path": "kit.txt", "media": "text/plain", "handle": handle }]
                }
            })),
        ))
        .await;
    assert_eq!(expired_imp.status(), StatusCode::GONE);
    assert_eq!(
        json_body(expired_imp).await["code"].as_str(),
        Some("source_expired")
    );
}

#[tokio::test]
async fn concurrent_file_set_creates_with_same_key_produce_one_set() {
    let fx = Arc::new(Fixture::new().await);
    let cicada = fx.service_token("cicada");
    let task = fx.seed_running_task(Some(ASSIGNMENT_A)).await;
    let task_tok = fx.task_token(&task).await;
    let art = fx
        .upload_artifact(&task, &task_tok, "out.bin", b"concurrent-bytes")
        .await;
    let handle = art["handle"].as_str().unwrap().to_owned();
    let body = json!({
        "assignment": ASSIGNMENT_A,
        "sourceTask": task.as_str(),
        "sealDigest": sha256_hex(b"concurrent-seal"),
        "source": {
            "kind": "files",
            "files": [{ "path": "out.bin", "media": "application/octet-stream", "handle": handle }]
        }
    });

    let mut joins = Vec::new();
    for _ in 0..8 {
        let fx = fx.clone();
        let cicada = cicada.clone();
        let body = body.clone();
        joins.push(tokio::spawn(async move {
            let resp = fx
                .call(json_req(
                    "POST",
                    &format!("/v1/orgs/{ORG}/file-sets"),
                    &cicada,
                    Some("concurrent-key-1"),
                    Some(body),
                ))
                .await;
            let status = resp.status();
            let doc = json_body(resp).await;
            (status, doc)
        }));
    }
    let mut ids = std::collections::HashSet::new();
    let mut created_count = 0usize;
    let mut replayed_count = 0usize;
    for join in joins {
        let (status, doc) = join.await.unwrap();
        assert!(
            status == StatusCode::CREATED || status == StatusCode::OK,
            "unexpected status {status}: {doc}"
        );
        if status == StatusCode::CREATED {
            created_count += 1;
        } else {
            replayed_count += 1;
        }
        ids.insert(doc["id"].as_str().unwrap().to_owned());
    }
    assert_eq!(
        ids.len(),
        1,
        "all concurrent callers must converge on one id"
    );
    assert_eq!(created_count, 1);
    assert_eq!(replayed_count, 7);
}

#[tokio::test]
async fn file_input_file_set_pinning_subset_overlap_and_session_creation_files() {
    let fx = Fixture::new().await;
    let cicada = fx.service_token("cicada");
    let other_svc = fx.service_token("other");
    let prod_task = fx.seed_running_task(Some(ASSIGNMENT_A)).await;
    let prod_tok = fx.task_token(&prod_task).await;

    let f1 = fx
        .upload_artifact(&prod_task, &prod_tok, "a.txt", b"alpha")
        .await;
    let f2 = fx
        .upload_artifact(&prod_task, &prod_tok, "b.txt", b"beta-two")
        .await;
    let create_fs = fx
        .call(json_req(
            "POST",
            &format!("/v1/orgs/{ORG}/file-sets"),
            &cicada,
            Some("fs-part3-1"),
            Some(json!({
                "assignment": ASSIGNMENT_A,
                "sourceTask": prod_task.as_str(),
                "sealDigest": sha256_hex(b"part3"),
                "source": {
                    "kind": "files",
                    "files": [
                        { "path": "dir/a.txt", "media": "text/plain", "handle": f1["handle"] },
                        { "path": "dir/b.txt", "media": "text/plain", "handle": f2["handle"] },
                    ]
                }
            })),
        ))
        .await;
    assert_eq!(create_fs.status(), StatusCode::CREATED);
    let fs_id = json_body(create_fs).await["id"]
        .as_str()
        .unwrap()
        .to_owned();

    // 1. Task admission with full fileSet vs declared subset pins distinct assignmentDigest values.
    let task_full = fx
        .call(json_req(
            "POST",
            &format!(
                "/v1/orgs/{ORG}/projects/{PROJECT}/agents/{AGENT}/operations/{OPERATION}/tasks"
            ),
            &cicada,
            Some("task-full-1"),
            Some(json!({
                "input": {},
                "assignment": ASSIGNMENT_A,
                "files": [{
                    "fileSet": fs_id,
                    "path": format!("{ASSIGNMENT_A}/design"),
                }]
            })),
        ))
        .await;
    assert_eq!(task_full.status(), StatusCode::OK);
    let full_doc = json_body(task_full).await;
    let full_task_id = full_doc["id"].as_str().unwrap().to_owned();
    let full_digest = full_doc["assignmentDigest"]
        .as_str()
        .expect("assignmentDigest")
        .to_owned();
    assert_eq!(full_digest.len(), 64);

    let task_sub = fx
        .call(json_req(
            "POST",
            &format!(
                "/v1/orgs/{ORG}/projects/{PROJECT}/agents/{AGENT}/operations/{OPERATION}/tasks"
            ),
            &cicada,
            Some("task-sub-1"),
            Some(json!({
                "input": {},
                "assignment": ASSIGNMENT_A,
                "files": [{
                    "fileSet": fs_id,
                    "subset": ["dir/a.txt"],
                    "path": format!("{ASSIGNMENT_A}/design"),
                }]
            })),
        ))
        .await;
    assert_eq!(task_sub.status(), StatusCode::OK);
    let sub_doc = json_body(task_sub).await;
    let sub_digest = sub_doc["assignmentDigest"]
        .as_str()
        .expect("sub assignmentDigest")
        .to_owned();
    assert_ne!(
        full_digest, sub_digest,
        "subset must change assignmentDigest"
    );

    // 2. Overlapping destinations rejected (exact match and nested path).
    let overlap = fx
        .call(json_req(
            "POST",
            &format!(
                "/v1/orgs/{ORG}/projects/{PROJECT}/agents/{AGENT}/operations/{OPERATION}/tasks"
            ),
            &cicada,
            Some("task-overlap-1"),
            Some(json!({
                "input": {},
                "files": [
                    { "fileSet": fs_id, "path": format!("{ASSIGNMENT_A}/slot") },
                    { "fileSet": fs_id, "path": format!("{ASSIGNMENT_A}/slot/nested") },
                ]
            })),
        ))
        .await;
    assert_eq!(overlap.status(), StatusCode::UNPROCESSABLE_ENTITY);

    // 3. Another service principal cannot attach Cicada's file set.
    let unauth = fx
        .call(json_req(
            "POST",
            &format!(
                "/v1/orgs/{ORG}/projects/{PROJECT}/agents/{AGENT}/operations/{OPERATION}/tasks"
            ),
            &other_svc,
            Some("task-unauth-1"),
            Some(json!({
                "input": {},
                "files": [{ "fileSet": fs_id, "path": format!("{ASSIGNMENT_A}/design") }]
            })),
        ))
        .await;
    assert_eq!(unauth.status(), StatusCode::FORBIDDEN);

    // 4. Session creation rejects `files` without an initial `message`, and accepts `files` WITH `message`.
    let sess_no_msg = fx
        .call(json_req(
            "POST",
            &format!("/v1/orgs/{ORG}/projects/{PROJECT}/agents/{AGENT}/sessions"),
            &cicada,
            Some("sess-no-msg"),
            Some(json!({
                "operation": OPERATION,
                "files": [{ "fileSet": fs_id, "path": format!("{ASSIGNMENT_A}/design") }]
            })),
        ))
        .await;
    assert_eq!(sess_no_msg.status(), StatusCode::UNPROCESSABLE_ENTITY);

    let sess_with_files = fx
        .call(json_req(
            "POST",
            &format!("/v1/orgs/{ORG}/projects/{PROJECT}/agents/{AGENT}/sessions"),
            &cicada,
            Some("sess-with-files"),
            Some(json!({
                "operation": OPERATION,
                "message": {},
                "files": [{ "fileSet": fs_id, "path": format!("{ASSIGNMENT_A}/design") }]
            })),
        ))
        .await;
    assert_eq!(sess_with_files.status(), StatusCode::OK);

    // 5. Release the file set: already-admitted consumer retains its DB pin, while new admissions get 410 Gone.
    let rel = fx
        .call(json_req(
            "DELETE",
            &format!("/v1/orgs/{ORG}/file-sets/{fs_id}"),
            &cicada,
            None,
            None,
        ))
        .await;
    assert_eq!(rel.status(), StatusCode::NO_CONTENT);

    {
        let mut tx = fx.store.engine_tx().await.unwrap();
        assert!(
            daimyo_store::file_sets::is_pinned_for_task(&mut tx, ORG, &fs_id, &full_task_id)
                .await
                .unwrap(),
            "already-admitted task must stay pinned after release"
        );
        tx.commit().await.unwrap();
    }

    let after_release = fx
        .call(json_req(
            "POST",
            &format!(
                "/v1/orgs/{ORG}/projects/{PROJECT}/agents/{AGENT}/operations/{OPERATION}/tasks"
            ),
            &cicada,
            Some("task-after-release"),
            Some(json!({
                "input": {},
                "files": [{ "fileSet": fs_id, "path": format!("{ASSIGNMENT_A}/design") }]
            })),
        ))
        .await;
    assert_eq!(after_release.status(), StatusCode::GONE);
}
