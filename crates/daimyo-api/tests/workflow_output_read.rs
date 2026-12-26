//! Integration tests for authorized step-output reads and machine visit selectors.
//!
//! These need the dev stack: `DAIMYO_TEST_DATABASE_URL` and `DAIMYO_TEST_NATS_URL`.
//! Each test migrates its own database and seeds its own orgs.

use std::sync::Arc;

use axum::body::Body;
use axum::http::{Request, StatusCode, header};
use axum::{Router, routing::get};
use base64::Engine;
use base64::engine::general_purpose::URL_SAFE_NO_PAD;
use daimyo_api::{ApiState, StoreAuthz, WorkflowSetup, router};
use daimyo_broker::{Broker, BrokerConfig, LiteLlm, StaticSecrets};
use daimyo_engine::{EngineConfig, EngineDeps};
use daimyo_events::{NatsConfig, NatsConn, NatsRouter};
use daimyo_identity::{LocalSigner, Signer, TaskTokenIssuer};
use daimyo_launcher::FakeBackend;
use daimyo_store::Store;
use daimyo_store::workflow_runs::{self, NewWorkflowRun};
use daimyo_store::workflow_steps::{self, NewWorkflowStep};
use daimyo_types::ids::{OrgName, TaskId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::{Problem, ProblemKind};
use http_body_util::BodyExt;
use p256::ecdsa::SigningKey;
use serde_json::{Value, json};
use tower::ServiceExt;
use url::Url;

const PROJECT: &str = "siege";
const WORKFLOW: &str = "allowed-wf";
const OTHER_WORKFLOW: &str = "other-wf";
const BASE_URL: &str = "http://127.0.0.1:8080";

const INPUT_SENTINEL: &str = "synthetic-input-secret-do-not-expose";
const OUTPUT_ATTEMPT_1_SENTINEL: &str = "synthetic-output-attempt-1";
const OUTPUT_ATTEMPT_2_SENTINEL: &str = "synthetic-output-attempt-2";
const ERROR_ATTEMPT_2_SENTINEL: &str = "synthetic-error-attempt-2";
const VISIT_A3_SENTINEL: &str = "synthetic-visit-a3-marker";
const VISIT_A4_SENTINEL: &str = "synthetic-visit-a4-marker";
const VISIT_B3_SENTINEL: &str = "synthetic-visit-b3-marker";

const RESERVED_STEP_PATH: &str = "map/item[2]?k=v&x=1+2";
const ENCODED_STEP_PATH: &str = "map%2Fitem%5B2%5D%3Fk%3Dv%26x%3D1%2B2";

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

struct UnusedLauncher;

#[async_trait::async_trait]
impl daimyo_workflow::TaskLauncher for UnusedLauncher {
    async fn start_task(
        &self,
        _principal: &Principal,
        _req: daimyo_workflow::CreateTaskRequest,
    ) -> Result<daimyo_workflow::TaskRef, Problem> {
        Err(Problem::new(ProblemKind::Unavailable))
    }

    async fn task_state(&self, _task: &TaskId) -> Result<daimyo_workflow::TaskSnapshot, Problem> {
        Err(Problem::new(ProblemKind::NotFound))
    }

    async fn cancel_task(&self, _principal: &Principal, _task: &TaskId) -> Result<(), Problem> {
        Ok(())
    }
}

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

struct Fixture {
    app: Router,
    store: Store,
    issuer: TestIssuer,
    other_issuer: TestIssuer,
    org: OrgName,
    other_org: OrgName,
}

impl Fixture {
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
        let other_issuer = TestIssuer::spawn().await;
        let org = unique_org();
        let other_org = unique_org();
        let signer: Arc<dyn Signer> =
            Arc::new(LocalSigner::generate([org.clone(), other_org.clone()]));
        let task_issuer = Arc::new(TaskTokenIssuer::new(
            Url::parse(BASE_URL).unwrap(),
            signer.clone(),
        ));

        seed_org(
            &store,
            issuer.url(),
            &org,
            &[(
                "workflow-read-scoped",
                r#"permit(principal == User::"user:scoped-reader", action == Action::"workflow::read", resource in Workflow::"allowed-wf");"#,
            )],
        )
        .await;
        seed_org(
            &store,
            other_issuer.url(),
            &other_org,
            &[(
                "workflow-read-other",
                r#"permit(principal, action == Action::"workflow::read", resource is WorkflowRun);"#,
            )],
        )
        .await;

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

        let deps = Arc::new(daimyo_workflow::WorkflowDeps {
            store: store.share(),
            tasks: Arc::new(UnusedLauncher),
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
            task_issuer,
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
        let state = ApiState::new(
            engine_deps,
            signer,
            nats,
            Url::parse(BASE_URL).unwrap(),
            sandbox,
            WorkflowSetup {
                deps,
                authz: Arc::new(StoreAuthz::new(store.share())),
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
            other_issuer,
            org,
            other_org,
        }
    }

    async fn call(&self, request: Request<Body>) -> (StatusCode, Option<String>, Vec<u8>) {
        let response = self
            .app
            .clone()
            .oneshot(request)
            .await
            .expect("the router answers");
        let status = response.status();
        let content_type = response
            .headers()
            .get(header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .map(str::to_owned);
        let bytes = response
            .into_body()
            .collect()
            .await
            .expect("the body is collected")
            .to_bytes()
            .to_vec();
        (status, content_type, bytes)
    }

    async fn insert_run(&self, org: &OrgName, workflow: &str, owner: &str) -> String {
        let id = ulid::Ulid::generate().to_string();
        let mut tx = self.store.engine_tx().await.expect("engine tx");
        workflow_runs::insert(
            &mut tx,
            &NewWorkflowRun {
                id: id.clone(),
                org: org.as_str().to_owned(),
                project: PROJECT.to_owned(),
                workflow: workflow.to_owned(),
                generation: 1,
                input: json!({ "secret": INPUT_SENTINEL }),
                deadline: None,
                trigger: json!({ "kind": "api", "actor": owner }),
                principal: owner.to_owned(),
                act: None,
            },
        )
        .await
        .expect("run inserted");
        tx.commit().await.expect("run committed");
        id
    }

    async fn insert_step(
        &self,
        run_id: &str,
        step_path: &str,
        step_id: &str,
        step_type: &str,
        attempt: i32,
        input: Value,
    ) {
        let mut tx = self.store.engine_tx().await.expect("engine tx");
        workflow_steps::insert(
            &mut tx,
            &NewWorkflowStep {
                workflow_run_id: run_id.to_owned(),
                org: self.org.as_str().to_owned(),
                step_path: step_path.to_owned(),
                step_id: step_id.to_owned(),
                step_type: step_type.to_owned(),
                input: Some(input),
                task_id: None,
                approval_id: None,
                timer_id: None,
                swarm_id: None,
                endpoint: None,
            },
            attempt,
        )
        .await
        .expect("step inserted");
        tx.commit().await.expect("step committed");
    }
}

async fn seed_org(store: &Store, issuer: &Url, org: &OrgName, policies: &[(&str, &str)]) {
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
        }),
        1,
    )
    .await
    .expect("the org is written");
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
}

fn get_request(uri: &str, token: Option<&str>) -> Request<Body> {
    let mut builder = Request::builder().method("GET").uri(uri);
    if let Some(token) = token {
        builder = builder.header(header::AUTHORIZATION, format!("Bearer {token}"));
    }
    builder.body(Body::empty()).unwrap()
}

fn assert_no_sensitive_content(bytes: &[u8]) {
    let text = String::from_utf8_lossy(bytes);
    for sentinel in [
        INPUT_SENTINEL,
        OUTPUT_ATTEMPT_1_SENTINEL,
        OUTPUT_ATTEMPT_2_SENTINEL,
        ERROR_ATTEMPT_2_SENTINEL,
        VISIT_A3_SENTINEL,
        VISIT_A4_SENTINEL,
        VISIT_B3_SENTINEL,
    ] {
        assert!(!text.contains(sentinel), "response leaked stored content");
    }
}

fn assert_problem_status(
    status: StatusCode,
    content_type: Option<&str>,
    bytes: &[u8],
    expected: StatusCode,
) {
    assert_eq!(status, expected, "unexpected HTTP status");
    assert_eq!(content_type, Some("application/problem+json"));
    let body: Value = serde_json::from_slice(bytes).expect("problem JSON parses");
    assert_eq!(body["status"], expected.as_u16(), "problem status member");
    assert_no_sensitive_content(bytes);
}

#[tokio::test]
async fn step_output_enforces_auth_scope_and_validation() {
    let fx = Fixture::new().await;
    let run_id = fx.insert_run(&fx.org, WORKFLOW, "user:owner").await;
    let other_run_id = fx.insert_run(&fx.org, OTHER_WORKFLOW, "user:owner").await;

    fx.insert_step(
        &run_id,
        RESERVED_STEP_PATH,
        "item",
        "agent",
        1,
        json!({ "secret": INPUT_SENTINEL }),
    )
    .await;
    let mut tx = fx.store.engine_tx().await.expect("engine tx");
    assert!(
        workflow_steps::complete(
            &mut tx,
            &run_id,
            RESERVED_STEP_PATH,
            1,
            &json!({ "marker": OUTPUT_ATTEMPT_1_SENTINEL, "complete": true }),
        )
        .await
        .expect("complete step")
    );
    tx.commit().await.expect("commit");

    let valid_uri =
        format!("/v1/workflow-runs/{run_id}/steps/output?stepPath={ENCODED_STEP_PATH}&attempt=1");
    let absent_attempt_uri =
        format!("/v1/workflow-runs/{run_id}/steps/output?stepPath={ENCODED_STEP_PATH}&attempt=99");
    let other_wf_uri = format!(
        "/v1/workflow-runs/{other_run_id}/steps/output?stepPath={ENCODED_STEP_PATH}&attempt=1"
    );

    let owner_token = fx.issuer.token("owner", &[]);
    let reader_token = fx.issuer.token("scoped-reader", &[]);
    let outsider_token = fx.issuer.token("outsider", &[]);
    let other_org_token = fx.other_issuer.token("reader", &[]);

    // 401 without bearer token, malformed header, or invalid JWT signature.
    let (status, ct, bytes) = fx.call(get_request(&valid_uri, None)).await;
    assert_problem_status(status, ct.as_deref(), &bytes, StatusCode::UNAUTHORIZED);

    let bad_auth = Request::builder()
        .method("GET")
        .uri(&valid_uri)
        .header(header::AUTHORIZATION, "Basic dXNlcjpwYXNz")
        .body(Body::empty())
        .unwrap();
    let (status, ct, bytes) = fx.call(bad_auth).await;
    assert_problem_status(status, ct.as_deref(), &bytes, StatusCode::UNAUTHORIZED);

    let (status, ct, bytes) = fx
        .call(get_request(&valid_uri, Some(&other_org_token)))
        .await;
    assert_problem_status(status, ct.as_deref(), &bytes, StatusCode::UNAUTHORIZED);

    // 403 for caller lacking workflow::read (including absent attempt: authz runs first).
    let (status, ct, bytes) = fx
        .call(get_request(&valid_uri, Some(&outsider_token)))
        .await;
    assert_problem_status(status, ct.as_deref(), &bytes, StatusCode::FORBIDDEN);

    let (status, ct, bytes) = fx
        .call(get_request(&absent_attempt_uri, Some(&outsider_token)))
        .await;
    assert_problem_status(status, ct.as_deref(), &bytes, StatusCode::FORBIDDEN);

    // 403 for caller scoped to allowed-wf reading a run of other-wf.
    let (status, ct, bytes) = fx
        .call(get_request(&other_wf_uri, Some(&reader_token)))
        .await;
    assert_problem_status(status, ct.as_deref(), &bytes, StatusCode::FORBIDDEN);

    // 403 for cross-org caller presenting its own org query parameter.
    let cross_org_uri = format!("{valid_uri}&org={}", fx.other_org);
    let (status, ct, bytes) = fx
        .call(get_request(&cross_org_uri, Some(&other_org_token)))
        .await;
    assert_problem_status(status, ct.as_deref(), &bytes, StatusCode::FORBIDDEN);

    // 404 for missing run and missing attempt.
    let missing_run_uri = format!(
        "/v1/workflow-runs/01JMISSINGRUN000000000000/steps/output?stepPath={ENCODED_STEP_PATH}&attempt=1"
    );
    let (status, ct, bytes) = fx
        .call(get_request(&missing_run_uri, Some(&reader_token)))
        .await;
    assert_problem_status(status, ct.as_deref(), &bytes, StatusCode::NOT_FOUND);

    let (status, ct, bytes) = fx
        .call(get_request(&absent_attempt_uri, Some(&reader_token)))
        .await;
    assert_problem_status(status, ct.as_deref(), &bytes, StatusCode::NOT_FOUND);

    // 400 for missing or malformed query parameters.
    for bad_query in [
        "",
        "?attempt=1",
        "?stepPath=&attempt=1",
        "?stepPath=%20&attempt=1",
        &format!("?stepPath={ENCODED_STEP_PATH}"),
        &format!("?stepPath={ENCODED_STEP_PATH}&attempt=abc"),
        &format!("?stepPath={ENCODED_STEP_PATH}&attempt=1.5"),
    ] {
        let uri = format!("/v1/workflow-runs/{run_id}/steps/output{bad_query}");
        let (status, ct, bytes) = fx.call(get_request(&uri, Some(&reader_token))).await;
        assert_problem_status(status, ct.as_deref(), &bytes, StatusCode::BAD_REQUEST);
    }

    // 200 for authorized scoped reader and run owner.
    for token in [&reader_token, &owner_token] {
        let (status, _, bytes) = fx.call(get_request(&valid_uri, Some(token))).await;
        assert_eq!(status, StatusCode::OK, "authorized read must succeed");
        let body: Value = serde_json::from_slice(&bytes).expect("JSON parses");
        assert!(body.get("input").is_none(), "input must never be exposed");
        assert!(
            !String::from_utf8_lossy(&bytes).contains(INPUT_SENTINEL),
            "response leaked step input"
        );
        assert!(body["error"] == Value::Null, "error must be null");
        assert!(body["output"]["complete"] == true, "output mismatch");
    }
}

#[tokio::test]
async fn step_output_returns_exact_attempt_including_null_and_large_values() {
    let fx = Fixture::new().await;
    let run_id = fx.insert_run(&fx.org, WORKFLOW, "user:owner").await;
    let reader_token = fx.issuer.token("scoped-reader", &[]);

    let large_payload = "x".repeat(1_100_000);
    let expected_output_1 = json!({
        "marker": OUTPUT_ATTEMPT_1_SENTINEL,
        "complete": true,
        "items": [1, "two", { "ok": true }],
    });
    let expected_output_2 = json!({
        "marker": OUTPUT_ATTEMPT_2_SENTINEL,
        "complete": false,
        "payload": large_payload,
    });

    // Attempt 1: structured output, null error.
    fx.insert_step(
        &run_id,
        RESERVED_STEP_PATH,
        "item",
        "agent",
        1,
        json!({ "secret": INPUT_SENTINEL, "attempt": 1 }),
    )
    .await;
    // Attempt 2: >1 MiB output and stored error string.
    fx.insert_step(
        &run_id,
        RESERVED_STEP_PATH,
        "item",
        "agent",
        2,
        json!({ "secret": INPUT_SENTINEL, "attempt": 2 }),
    )
    .await;
    // Attempt 3: existing attempt without output or error.
    fx.insert_step(
        &run_id,
        RESERVED_STEP_PATH,
        "item",
        "agent",
        3,
        json!({ "secret": INPUT_SENTINEL, "attempt": 3 }),
    )
    .await;

    let mut tx = fx.store.engine_tx().await.expect("engine tx");
    assert!(
        workflow_steps::complete(&mut tx, &run_id, RESERVED_STEP_PATH, 1, &expected_output_1)
            .await
            .expect("complete attempt 1")
    );
    assert!(
        workflow_steps::complete(&mut tx, &run_id, RESERVED_STEP_PATH, 2, &expected_output_2)
            .await
            .expect("complete attempt 2")
    );
    sqlx::query(
        "UPDATE workflow_steps SET error = $4 \
         WHERE workflow_run_id = $1 AND step_path = $2 AND attempt = $3",
    )
    .bind(&run_id)
    .bind(RESERVED_STEP_PATH)
    .bind(2_i32)
    .bind(ERROR_ATTEMPT_2_SENTINEL)
    .execute(&mut *tx)
    .await
    .expect("set attempt 2 error");
    tx.commit().await.expect("commit");

    let uri_for = |attempt: i32| {
        format!(
            "/v1/workflow-runs/{run_id}/steps/output?stepPath={ENCODED_STEP_PATH}&attempt={attempt}"
        )
    };

    // Repeated reads of attempt 1 return identical exact output and null error.
    for _ in 0..2 {
        let (status, _, bytes) = fx.call(get_request(&uri_for(1), Some(&reader_token))).await;
        assert_eq!(status, StatusCode::OK, "attempt 1 status");
        let body: Value = serde_json::from_slice(&bytes).expect("JSON parses");
        assert!(body.get("input").is_none(), "input must never be exposed");
        assert_eq!(body.as_object().map(|m| m.len()), Some(2));
        assert!(
            body["output"] == expected_output_1,
            "attempt 1 output mismatch"
        );
        assert!(body["error"] == Value::Null, "attempt 1 error mismatch");
    }

    // Attempt 2 returns full >1 MiB output and exact stored error.
    let (status, _, bytes) = fx.call(get_request(&uri_for(2), Some(&reader_token))).await;
    assert_eq!(status, StatusCode::OK, "attempt 2 status");
    assert!(
        bytes.len() > 1_048_576,
        "full large output must be returned"
    );
    let body: Value = serde_json::from_slice(&bytes).expect("JSON parses");
    assert!(body.get("input").is_none(), "input must never be exposed");
    assert_eq!(body.as_object().map(|m| m.len()), Some(2));
    assert!(
        body["output"] == expected_output_2,
        "attempt 2 output mismatch"
    );
    assert!(
        body["error"] == json!(ERROR_ATTEMPT_2_SENTINEL),
        "attempt 2 error mismatch"
    );

    // Attempt 3 exists with null output and null error (200, not 404).
    let (status, _, bytes) = fx.call(get_request(&uri_for(3), Some(&reader_token))).await;
    assert_eq!(status, StatusCode::OK, "attempt 3 status");
    let body: Value = serde_json::from_slice(&bytes).expect("JSON parses");
    assert!(
        body == json!({ "output": null, "error": null }),
        "attempt 3 null response mismatch"
    );

    // Absent attempt 4 never substitutes another attempt's data.
    let (status, ct, bytes) = fx.call(get_request(&uri_for(4), Some(&reader_token))).await;
    assert_problem_status(status, ct.as_deref(), &bytes, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn run_api_exposes_attempts_and_distinguishes_repeated_machine_visits() {
    let fx = Fixture::new().await;
    let run_id = fx.insert_run(&fx.org, WORKFLOW, "user:owner").await;
    let reader_token = fx.issuer.token("scoped-reader", &[]);
    let outsider_token = fx.issuer.token("outsider", &[]);

    let visit_a1 = json!({
        "state": { "name": "work", "visit": 1, "input": { "marker": "synthetic-visit-a1-marker" } },
        "machine": { "maxTransitions": 5, "transitions": 1, "nextState": "work" }
    });
    let visit_a2 = json!({
        "state": { "name": "work", "visit": 2, "input": { "marker": "synthetic-visit-a2-marker" } },
        "machine": { "maxTransitions": 5, "transitions": 2, "nextState": "work" }
    });
    // Visit 3 and visit 4 have identical serialized byte length.
    let visit_a3 = json!({
        "state": { "name": "work", "visit": 3, "input": { "marker": VISIT_A3_SENTINEL } },
        "machine": { "maxTransitions": 5, "transitions": 3, "nextState": "work" }
    });
    let visit_a4 = json!({
        "state": { "name": "work", "visit": 4, "input": { "marker": VISIT_A4_SENTINEL } },
        "machine": { "maxTransitions": 5, "transitions": 4, "nextState": "done" }
    });
    assert_eq!(
        serde_json::to_vec(&visit_a3).unwrap().len(),
        serde_json::to_vec(&visit_a4).unwrap().len(),
        "visit 3 and visit 4 must have identical byte counts"
    );
    // Second attempt reuses visit number 3 with distinct content.
    let visit_b3 = json!({
        "state": { "name": "work", "visit": 3, "input": { "marker": VISIT_B3_SENTINEL } },
        "machine": { "maxTransitions": 5, "transitions": 3, "nextState": "done" }
    });

    fx.insert_step(
        &run_id,
        "machine",
        "m",
        "machine",
        1,
        json!({ "visits": [visit_a1] }),
    )
    .await;
    let mut tx = fx.store.engine_tx().await.expect("engine tx");
    for visit in [&visit_a2, &visit_a3, &visit_a4] {
        workflow_steps::append_visit(&mut tx, &run_id, "machine", 1, visit)
            .await
            .expect("append visit");
    }
    tx.commit().await.expect("commit visits");

    fx.insert_step(
        &run_id,
        "machine",
        "m",
        "machine",
        2,
        json!({ "visits": [visit_b3] }),
    )
    .await;

    let run_uri = format!("/v1/workflow-runs/{run_id}");

    // Unauthorized caller receives 403 with no run or visit content.
    let (status, ct, bytes) = fx.call(get_request(&run_uri, Some(&outsider_token))).await;
    assert_problem_status(status, ct.as_deref(), &bytes, StatusCode::FORBIDDEN);

    // Authorized caller resolves exact visits by (path, attempt, state.visit).
    let (status, _, bytes) = fx.call(get_request(&run_uri, Some(&reader_token))).await;
    assert_eq!(status, StatusCode::OK, "authorized run read must succeed");
    let body: Value = serde_json::from_slice(&bytes).expect("run JSON parses");
    let steps = body["steps"].as_array().expect("steps array");
    assert_eq!(steps.len(), 2, "both machine attempts must be returned");

    let select_visit = |path: &str, attempt: i64, visit_num: i64| -> Vec<&Value> {
        steps
            .iter()
            .filter(|s| s["path"] == path && s["attempt"].as_i64() == Some(attempt))
            .flat_map(|s| s["input"]["visits"].as_array().into_iter().flatten())
            .filter(|v| v["state"]["visit"].as_i64() == Some(visit_num))
            .collect()
    };

    let matched_a3 = select_visit("machine", 1, 3);
    assert_eq!(matched_a3.len(), 1, "attempt 1 visit 3 must be unique");
    assert!(
        matched_a3[0] == &visit_a3,
        "attempt 1 visit 3 content mismatch"
    );

    let matched_a4 = select_visit("machine", 1, 4);
    assert_eq!(matched_a4.len(), 1, "attempt 1 visit 4 must be unique");
    assert!(
        matched_a4[0] == &visit_a4,
        "attempt 1 visit 4 content mismatch"
    );

    let matched_b3 = select_visit("machine", 2, 3);
    assert_eq!(matched_b3.len(), 1, "attempt 2 visit 3 must be unique");
    assert!(
        matched_b3[0] == &visit_b3,
        "attempt 2 visit 3 content mismatch"
    );
}
