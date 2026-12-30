//! Mint and revoke against a wiremock LiteLLM, a fake Kubernetes API and a
//! fresh database.
//!
//! Needs the dev stack: `task dev:up`, then
//! `DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo cargo test -p daimyo-broker`.

use std::sync::Arc;

use async_trait::async_trait;
use chrono::{Duration, TimeZone, Utc};
use daimyo_identity::{IssueError, Signer, SignerError};
use daimyo_store::Store;
use daimyo_types::crd::{
    GitAccess, GitGrant, GrantSpec, HeaderRef, HttpGrant, KubernetesGrant, ModelGrant, SecretRef,
};
use daimyo_types::grants::{IssuedGrant, SecretBinding};
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId, TaskId};
use daimyo_types::task::{TriggerInfo, TriggerKind};
use daimyo_types::workload::Workload;
use serde_json::{Value, json};
use sqlx::Connection;
use sqlx::postgres::PgConnection;
use url::Url;
use wiremock::matchers::{header, method, path};
use wiremock::{Mock, MockServer, ResponseTemplate};

use daimyo_broker::{Broker, BrokerConfig, KubernetesTokens, MintContext};

/// Signs nothing: the tests only check the claims the broker asks to sign.
struct RecordingSigner;

/// Test double standing in for the shared `SecretStore` (P4, Q1): git grants
/// read the org bot token from here; any other secret is missing.
#[derive(Clone, Default)]
struct StaticSecrets;

#[async_trait::async_trait]
impl daimyo_broker::SecretStore for StaticSecrets {
    async fn read(
        &self,
        path: &str,
        key: &str,
    ) -> daimyo_broker::Result<daimyo_broker::SecretString> {
        if (path, key) == ("orgs/seven30/gitlab", "token") {
            return Ok(daimyo_broker::SecretString::new("glpat-test"));
        }
        Err(daimyo_broker::BrokerError::Secret {
            path: path.to_owned(),
            key: key.to_owned(),
            reason: "openbao returned 404 Not Found".to_owned(),
        })
    }
}

#[async_trait]
impl Signer for RecordingSigner {
    async fn kid(&self, _org: &OrgName) -> Result<String, SignerError> {
        Ok("test-kid".into())
    }

    async fn sign_es256(
        &self,
        _org: &OrgName,
        signing_input: &[u8],
    ) -> Result<(String, Vec<u8>), SignerError> {
        // The payload is the second segment; echo it back so the test can read the claims.
        let payload = std::str::from_utf8(signing_input)
            .unwrap_or_default()
            .split('.')
            .nth(1)
            .unwrap_or_default()
            .to_owned();
        Ok(("test-kid".into(), payload.into_bytes()))
    }

    async fn jwks(&self, _org: &OrgName) -> Result<Value, SignerError> {
        Ok(json!({"keys": []}))
    }
}

/// The maintenance database URL; each test creates its own database inside it.
fn base_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL").unwrap_or_else(|_| {
        panic!(
            "DAIMYO_TEST_DATABASE_URL is not set; start the dev stack with \
             `task dev:up` and export DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo"
        )
    })
}

/// Copies a migrated database and returns a store and a connection on it,
/// both as the owner. The guard drops the database when the test ends.
async fn fresh_db() -> (daimyo_store::TestDatabase, Store, PgConnection) {
    let db = daimyo_store::TestDatabase::create(&base_url())
        .await
        .expect("create test database");
    let owner = db.url.clone();
    let store = Store::connect(&owner, &owner)
        .await
        .expect("connect test store");
    let conn = PgConnection::connect(&owner)
        .await
        .expect("connect test db");
    (db.with_pools(&store), store, conn)
}

fn parse<T: std::str::FromStr>(value: &str) -> T
where
    T::Err: std::fmt::Debug,
{
    value.parse().expect("valid name")
}

/// A task whose deadline is a fixed instant, so the key duration is predictable.
fn context() -> MintContext {
    MintContext {
        trust: Default::default(),
        workload: Workload::Task(TaskId::generate()),
        org: parse::<OrgName>("seven30"),
        project: parse::<ProjectName>("marrow"),
        agent: parse::<AgentName>("marrow"),
        revision: parse::<RevisionId>("r-1"),
        deadline: Utc.with_ymd_and_hms(2026, 10, 8, 12, 0, 0).unwrap(),
        trigger: TriggerInfo::new(TriggerKind::Api, "user:shdrch"),
        session: None,
        effective_model: None,
        narrowed_models: None,
        model_fallbacks: Default::default(),
        swarm: None,
        model_budget_cap_usd: None,
        shared_user: None,
    }
}

fn operation() -> OperationName {
    parse("shape")
}

fn model_grant() -> GrantSpec {
    GrantSpec {
        name: "models".into(),
        model: Some(ModelGrant {
            models: vec!["marrow-author".into(), "marrow-critic".into()],
            budget_usd: Some(5.0),
            gateway: false,
        }),
        git: None,
        http: None,
        mcp: None,
        s3: None,
        tunnel: None,
        kubernetes: None,
    }
}

fn git_grant() -> GrantSpec {
    GrantSpec {
        name: "plan-artifacts".into(),
        model: None,
        git: Some(GitGrant {
            repo: "seven30/plan-artifacts".into(),
            access: GitAccess::Write,
            refs: None,
            expected_old_sha: None,
            fast_forward_only: false,
            allow_push_options: None,
        }),
        http: None,
        mcp: None,
        s3: None,
        tunnel: None,
        kubernetes: None,
    }
}

/// A Kubernetes grant naming a ServiceAccount in the org's `<org>-tasks`
/// namespace.
fn kubernetes_grant(service_account: &str) -> GrantSpec {
    GrantSpec {
        name: "kube".into(),
        model: None,
        git: None,
        http: None,
        mcp: None,
        s3: None,
        tunnel: None,
        kubernetes: Some(KubernetesGrant {
            service_account: service_account.into(),
        }),
    }
}

fn signed_claims(token: &str) -> Value {
    let payload = token.split('.').nth(1).expect("payload segment");
    let bytes = decode_base64url(payload);
    serde_json::from_slice(&bytes).expect("claims json")
}

/// Decodes unpadded base64url, which is all a JWT payload uses.
fn decode_base64url(input: &str) -> Vec<u8> {
    const TABLE: &[u8; 128] = &{
        let mut table = [0xffu8; 128];
        let mut i = 0;
        while i < 26 {
            table[b'A' as usize + i] = i as u8;
            table[b'a' as usize + i] = (26 + i) as u8;
            i += 1;
        }
        i = 0;
        while i < 10 {
            table[b'0' as usize + i] = (52 + i) as u8;
            i += 1;
        }
        table[b'-' as usize] = 62;
        table[b'_' as usize] = 63;
        table
    };
    let mut out = Vec::with_capacity(input.len() * 3 / 4);
    let mut buf = 0u32;
    let mut bits = 0;
    for byte in input.bytes() {
        let value = TABLE[byte as usize];
        assert!(value != 0xff, "payload is base64url");
        buf = (buf << 6) | u32::from(value);
        bits += 6;
        if bits >= 8 {
            bits -= 8;
            out.push((buf >> bits) as u8);
        }
    }
    out
}

struct Fixture {
    broker: Broker,
    litellm: MockServer,
}

async fn fixture() -> Fixture {
    let litellm = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/key/generate"))
        .and(header("authorization", "Bearer sk-admin"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "key": "sk-task-secret",
            "token_id": "hashed-key-id"
        })))
        .mount(&litellm)
        .await;
    Mock::given(method("POST"))
        .and(path("/key/delete"))
        .and(header("authorization", "Bearer sk-admin"))
        .respond_with(
            ResponseTemplate::new(200).set_body_json(json!({"deleted_keys": ["hashed-key-id"]})),
        )
        .mount(&litellm)
        .await;

    let models = Arc::new(daimyo_broker::LiteLlm::new(
        Url::parse(&litellm.uri()).unwrap(),
        daimyo_types::grants::SecretString::new("sk-admin"),
    ));
    let issuer = Arc::new(daimyo_identity::TaskTokenIssuer::new(
        Url::parse("https://daimyo.home.shdr.ch").unwrap(),
        Arc::new(RecordingSigner),
    ));
    let broker = Broker::new(
        models,
        issuer,
        BrokerConfig::new(
            Url::parse("https://litellm.home.shdr.ch").unwrap(),
            Url::parse("https://daimyo.home.shdr.ch").unwrap(),
            Url::parse("https://gitlab.default.shdr.ch").unwrap(),
        ),
        Arc::new(StaticSecrets),
    );
    Fixture { broker, litellm }
}

/// A fake Kubernetes API and the client the broker sends TokenRequests
/// through. It answers `<org>-tasks/dev`'s token request with `bound-token`
/// and expects `expect` of them; a refusal test passes 0.
async fn kubernetes_api(expect: u64) -> (MockServer, KubernetesTokens) {
    let api = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path(
            "/api/v1/namespaces/seven30-tasks/serviceaccounts/dev/token",
        ))
        .respond_with(ResponseTemplate::new(201).set_body_json(json!({
            "apiVersion": "authentication.k8s.io/v1",
            "kind": "TokenRequest",
            "metadata": {},
            "spec": {"audiences": []},
            "status": {
                "token": "bound-token",
                "expirationTimestamp": "2026-10-08T12:05:00Z"
            }
        })))
        .expect(expect)
        .mount(&api)
        .await;
    let client = kube::Client::try_from(kube::Config::new(api.uri().parse().expect("api uri")))
        .expect("kube client");
    let tokens = KubernetesTokens::new(
        client,
        Url::parse(&api.uri()).expect("api url"),
        "test-cluster-ca".into(),
    );
    (api, tokens)
}

#[tokio::test]
async fn mint_resolves_calls_at_the_endpoint_revision_and_skips_unresolved_calls() {
    let fix = fixture().await;
    let task = context();
    let (_db, store, mut conn) = fresh_db().await;
    let caller = json!({"calls": ["worker.run", "worker.ask", "worker.default", "missing.ask", "worker.missing", "invalid"]});
    daimyo_store::revisions::insert(&mut conn, "seven30", "marrow", "r-1", "caller", &caller)
        .await
        .unwrap();
    for (revision, schema) in [
        ("r-1", json!({"type": "string"})),
        (
            "r-2",
            json!({"type": "object", "required": ["destination"]}),
        ),
    ] {
        let compiled = json!({"operations": [{"name": "run", "inputSchema": schema, "deadline": "45m"},
            {"name": "ask", "inputSchema": daimyo_types::crd::HarnessSpec::ask_input_schema(), "deadline": "2h"},
            {"name": "default", "inputSchema": {"type": "object"}}]});
        daimyo_store::revisions::insert(
            &mut conn, "seven30", "worker", revision, revision, &compiled,
        )
        .await
        .unwrap();
        daimyo_store::revisions::set_ready(
            &mut conn,
            "seven30",
            "worker",
            revision,
            true,
            &json!([]),
        )
        .await
        .unwrap();
    }
    daimyo_store::agents::upsert(
        &mut conn,
        "seven30",
        "travel",
        "worker",
        &json!({"description": "Worker description"}),
        1,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .unwrap();
    // The endpoint deliberately pins the older revision, not latest-ready.
    daimyo_store::endpoints::upsert(&mut conn, "seven30", "worker", "stable", "r-1", None, None)
        .await
        .unwrap();
    let file = fix
        .broker
        .mint(&store, &task, None, &[], &operation(), None)
        .await
        .unwrap();
    assert_eq!(file.calls.len(), 3);
    assert_eq!(file.calls[0].call, "worker.run");
    assert_eq!(file.calls[0].org, "seven30");
    assert_eq!(file.calls[0].project, "travel");
    assert_eq!(file.calls[0].agent, "worker");
    assert_eq!(file.calls[0].operation, "run");
    assert_eq!(file.calls[0].description, "Worker description");
    assert_eq!(file.calls[0].input_schema, json!({"type": "string"}));
    assert_eq!(file.calls[0].deadline, "45m");
    assert_eq!(
        file.calls[1].input_schema,
        daimyo_types::crd::HarnessSpec::ask_input_schema()
    );
    assert_eq!(file.calls[1].deadline, "2h");
    assert_eq!(file.calls[2].deadline, "3600s");
}

#[tokio::test]
async fn mint_sends_budget_duration_models_and_metadata_and_always_adds_the_api_grant() {
    let fix = fixture().await;
    let task = context();
    let expected_seconds = (task.deadline + Duration::minutes(5) - Utc::now())
        .num_seconds()
        .max(0);
    let (_db, store, mut conn) = fresh_db().await;

    let file = fix
        .broker
        .mint(
            &store,
            &task,
            None,
            &[model_grant(), git_grant()],
            &operation(),
            None,
        )
        .await
        .expect("mint");

    let requests = fix
        .litellm
        .received_requests()
        .await
        .expect("recorded requests");
    let generate = requests
        .iter()
        .find(|request| request.url.path() == "/key/generate")
        .expect("one generate call");
    let body: Value = generate.body_json().expect("json body");
    assert_eq!(body["max_budget"], json!(5.0));
    assert_eq!(body["models"], json!(["marrow-author", "marrow-critic"]));
    assert_eq!(
        body["metadata"],
        json!({
            "org": "seven30",
            "project": "marrow",
            "agent": "marrow",
            "task": task.workload.to_string(),
        })
    );
    let duration = body["duration"].as_str().expect("duration string");
    let sent: i64 = duration
        .strip_suffix('s')
        .expect("seconds suffix")
        .parse()
        .expect("seconds");
    assert!(
        (sent - expected_seconds).abs() <= 5,
        "duration {sent}s drifted from {expected_seconds}s"
    );

    assert_eq!(file.grants.len(), 3);
    match &file.grants[0] {
        IssuedGrant::Model {
            name,
            upstream,
            token,
            ..
        } => {
            assert_eq!(name, "models");
            assert_eq!(upstream.as_str(), "https://litellm.home.shdr.ch/");
            assert_eq!(token.expose(), "sk-task-secret");
        }
        other => panic!("first grant is the model key, got {other:?}"),
    }
    match &file.grants[1] {
        IssuedGrant::Git {
            name,
            upstream,
            repo,
            access,
            token,
            ..
        } => {
            assert_eq!(name, "plan-artifacts");
            assert_eq!(upstream.as_str(), "https://gitlab.default.shdr.ch/");
            assert_eq!(repo, "seven30/plan-artifacts");
            assert_eq!(*access, GitAccess::Write);
            assert_eq!(token.expose(), "glpat-test");
        }
        other => panic!("second grant is the git credential, got {other:?}"),
    }
    match &file.grants[2] {
        IssuedGrant::DaimyoApi {
            name,
            upstream,
            token,
        } => {
            assert_eq!(name, "daimyo_api");
            assert_eq!(upstream.as_str(), "https://daimyo.home.shdr.ch/");
            let claims = signed_claims(token.expose());
            assert_eq!(claims["aud"], json!("daimyo"));
            assert_eq!(claims["operation"], json!("shape"));
            assert_eq!(
                claims["exp"],
                json!((task.deadline + Duration::minutes(5)).timestamp())
            );
        }
        other => panic!("third grant is the daimyo api token, got {other:?}"),
    }

    let rows: Vec<(String, String, Option<String>)> = sqlx::query_as(
        "SELECT name, kind, external_ref FROM grants_issued WHERE workload_id = $1 AND workload_kind = 'task' ORDER BY name",
    )
    .bind(task.workload.as_str())
    .fetch_all(&mut conn)
    .await
    .expect("rows");
    assert_eq!(
        rows,
        vec![
            ("daimyo_api".into(), "daimyo_api".into(), None),
            (
                "models".into(),
                "model".into(),
                Some("hashed-key-id".into())
            ),
            ("plan-artifacts".into(), "git".into(), None),
        ]
    );
}

#[tokio::test]
async fn revoke_deletes_the_key_and_a_second_revoke_is_a_no_op() {
    let fix = fixture().await;
    let task = context();
    let (_db, store, mut conn) = fresh_db().await;
    fix.broker
        .mint(&store, &task, None, &[model_grant()], &operation(), None)
        .await
        .expect("mint");

    fix.broker
        .revoke(&mut conn, &task.workload)
        .await
        .expect("revoke");

    let requests = fix.litellm.received_requests().await.expect("requests");
    let deletes: Vec<&wiremock::Request> = requests
        .iter()
        .filter(|request| request.url.path() == "/key/delete")
        .collect();
    assert_eq!(deletes.len(), 1);
    assert_eq!(
        deletes[0].body_json::<Value>().unwrap(),
        json!({"keys": ["hashed-key-id"]})
    );

    let open: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM grants_issued WHERE workload_id = $1 AND workload_kind = 'task' AND revoked_at IS NULL",
    )
    .bind(task.workload.as_str())
    .fetch_one(&mut conn)
    .await
    .expect("count");
    assert_eq!(open, 0);

    fix.broker
        .revoke(&mut conn, &task.workload)
        .await
        .expect("second revoke");
    let after = fix.litellm.received_requests().await.expect("requests");
    assert_eq!(
        after
            .iter()
            .filter(|request| request.url.path() == "/key/delete")
            .count(),
        1,
        "a second revoke must not call the gateway again"
    );
}

#[tokio::test]
async fn mint_rejects_a_grant_that_sets_two_kinds() {
    let fix = fixture().await;
    let task = context();
    let (_db, store, _conn) = fresh_db().await;
    let mut grant = model_grant();
    grant.git = Some(GitGrant {
        repo: "seven30/plan-artifacts".into(),
        access: GitAccess::Read,
        refs: None,
        expected_old_sha: None,
        fast_forward_only: false,
        allow_push_options: None,
    });

    let err = fix
        .broker
        .mint(&store, &task, None, &[grant], &operation(), None)
        .await
        .expect_err("ambiguous grant");
    assert!(err.to_string().contains("models"), "{err}");
}

/// An http grant reading `path`.
fn http_grant(path: &str) -> GrantSpec {
    GrantSpec {
        name: "gl".into(),
        model: None,
        git: None,
        http: Some(HttpGrant {
            base_url: Url::parse("https://gitlab.example/api/v4").unwrap(),
            path_prefixes: vec!["/projects".into()],
            auth: Some(daimyo_types::crd::GrantAuth::Secret {
                secret: SecretRef {
                    path: path.into(),
                    key: "token".into(),
                },
                header: HeaderRef {
                    name: "PRIVATE-TOKEN".into(),
                },
                prefix: None,
            }),
            internal: false,
        }),
        mcp: None,
        s3: None,
        tunnel: None,
        kubernetes: None,
    }
}

/// How many requests LiteLLM received on `route`.
async fn gateway_calls(fix: &Fixture, route: &str) -> usize {
    fix.litellm
        .received_requests()
        .await
        .expect("requests")
        .iter()
        .filter(|request| request.url.path() == route)
        .count()
}

/// The E2E D9 regression: a grant that fails after a model key was minted
/// deletes that key and leaves no open grant, instead of leaking one key per
/// retry.
#[tokio::test]
async fn a_failed_mint_deletes_the_key_it_minted() {
    let fix = fixture().await;
    let task = context();
    let (_db, store, mut conn) = fresh_db().await;

    let err = fix
        .broker
        .mint(
            &store,
            &task,
            None,
            &[model_grant(), http_grant("orgs/seven30/missing")],
            &operation(),
            None,
        )
        .await
        .expect_err("the http secret is missing");
    assert!(err.to_string().contains("orgs/seven30/missing"), "{err}");

    assert_eq!(gateway_calls(&fix, "/key/generate").await, 1);
    assert_eq!(
        gateway_calls(&fix, "/key/delete").await,
        1,
        "the minted key is deleted"
    );
    let open: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM grants_issued WHERE workload_id = $1 AND workload_kind = 'task' AND revoked_at IS NULL",
    )
    .bind(task.workload.as_str())
    .fetch_one(&mut conn)
    .await
    .expect("count");
    assert_eq!(open, 0, "nothing the failed mint created stays open");
}

/// The E2E D0 regression: a grant secret outside the org's OpenBao path is
/// refused before anything is minted or read.
#[tokio::test]
async fn mint_refuses_a_secret_outside_the_org_path() {
    let fix = fixture().await;
    let (_db, store, mut conn) = fresh_db().await;
    daimyo_store::orgs::upsert(
        &mut conn,
        "seven30",
        &json!({"secrets": {"openbaoPath": "orgs/seven30"}}),
        1,
    )
    .await
    .expect("org row");

    for path in [
        "orgs/personal/gitlab",
        "orgs/seven30/../personal/gitlab",
        "/orgs/seven30/gitlab",
    ] {
        let task = context();
        let err = fix
            .broker
            .mint(
                &store,
                &task,
                None,
                &[model_grant(), http_grant(path)],
                &operation(),
                None,
            )
            .await
            .expect_err("a secret outside the org is refused");
        assert!(
            matches!(err, daimyo_broker::BrokerError::SecretOutsideOrg { .. }),
            "{path}: {err}"
        );
    }
    assert_eq!(
        gateway_calls(&fix, "/key/generate").await,
        0,
        "no key is minted for a refused grant set"
    );
}

/// The E2E launch-race leak: a second mint for the same task records its
/// own key instead of colliding with the first mint's row, so revoke
/// deletes both.
#[tokio::test]
async fn a_second_mint_for_the_same_task_records_its_own_key() {
    let fix = fixture().await;
    let task = context();
    let (_db, store, mut conn) = fresh_db().await;
    for _ in 0..2 {
        fix.broker
            .mint(&store, &task, None, &[model_grant()], &operation(), None)
            .await
            .expect("mint");
    }
    let models: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM grants_issued WHERE workload_id = $1 AND workload_kind = 'task' AND kind = 'model' AND revoked_at IS NULL",
    )
    .bind(task.workload.as_str())
    .fetch_one(&mut conn)
    .await
    .expect("count");
    assert_eq!(models, 2, "each mint's key is recorded");

    fix.broker
        .revoke(&mut conn, &task.workload)
        .await
        .expect("revoke");
    assert_eq!(gateway_calls(&fix, "/key/delete").await, 2);
}

/// The session mint loop: a holder that minted a new set revokes only the
/// one it replaced, and can revoke a set it could not deliver on its own.
#[tokio::test]
async fn revoking_superseded_sets_keeps_the_current_one() {
    let fix = fixture().await;
    let task = context();
    let (_db, store, mut conn) = fresh_db().await;
    let mut sets = Vec::new();
    for _ in 0..3 {
        sets.push(
            fix.broker
                .mint_set(&store, &task, None, &[model_grant()], &operation(), None)
                .await
                .expect("mint"),
        );
    }
    let current = &sets[2].id;
    assert!(sets[0].id != sets[1].id && sets[1].id != *current);

    fix.broker
        .revoke_superseded(&mut conn, &task.workload, current)
        .await
        .expect("revoke superseded");
    assert_eq!(
        gateway_calls(&fix, "/key/delete").await,
        2,
        "the two replaced keys are deleted"
    );
    let open: Vec<String> = sqlx::query_scalar(
        "SELECT id FROM grants_issued WHERE workload_id = $1 AND workload_kind = 'task' AND revoked_at IS NULL ORDER BY id",
    )
    .bind(task.workload.as_str())
    .fetch_all(&mut conn)
    .await
    .expect("open rows");
    assert_eq!(open.len(), 2, "the current model and API grants: {open:?}");
    assert!(
        open.iter().all(|id| id.ends_with(&format!(":{current}"))),
        "{open:?}"
    );

    fix.broker
        .revoke_set(&mut conn, &task.workload, current)
        .await
        .expect("revoke set");
    assert_eq!(gateway_calls(&fix, "/key/delete").await, 3);
    let open: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM grants_issued WHERE workload_id = $1 AND workload_kind = 'task' AND revoked_at IS NULL",
    )
    .bind(task.workload.as_str())
    .fetch_one(&mut conn)
    .await
    .expect("count");
    assert_eq!(open, 0);
}

/// A `kubernetes` grant against a fake API: the broker sends a TokenRequest
/// bound to the launcher-reserved Secret, the issued file carries the bearer
/// and cluster CA, and the recorded row names only the namespace and
/// ServiceAccount. Revoking marks that row revoked and never calls the API.
#[tokio::test]
async fn kubernetes_mint_issues_a_secret_bound_token_and_revoke_only_marks_the_row() {
    let fix = fixture().await;
    let task = context();
    let (_db, store, mut conn) = fresh_db().await;
    daimyo_store::orgs::upsert(
        &mut conn,
        "seven30",
        &json!({"kubernetes": {"serviceAccounts": ["dev"]}}),
        1,
    )
    .await
    .expect("org row");

    let (api, tokens) = kubernetes_api(1).await;
    let broker = fix.broker.with_kubernetes(tokens);
    let api_url = Url::parse(&api.uri()).expect("api url");
    let binding = SecretBinding {
        name: "task-grants".into(),
        uid: "secret-uid".into(),
    };
    let expected_expiry = (task.deadline + Duration::minutes(5) - Utc::now())
        .num_seconds()
        .max(600);
    let set = broker
        .mint_set_for_secret(
            &store,
            &task,
            None,
            &[kubernetes_grant("dev")],
            &operation(),
            None,
            &binding,
        )
        .await
        .expect("mint");

    let requests = api.received_requests().await.expect("api requests");
    assert_eq!(requests.len(), 1, "the broker makes one TokenRequest");
    assert_eq!(requests[0].method.as_str(), "POST");
    assert_eq!(
        requests[0].url.path(),
        "/api/v1/namespaces/seven30-tasks/serviceaccounts/dev/token"
    );
    let body: Value = requests[0].body_json().expect("token request body");
    assert_eq!(body["spec"]["audiences"], json!([]));
    assert_eq!(
        body["spec"]["boundObjectRef"],
        json!({
            "apiVersion": "v1",
            "kind": "Secret",
            "name": "task-grants",
            "uid": "secret-uid",
        })
    );
    let expiry = body["spec"]["expirationSeconds"]
        .as_i64()
        .expect("expirationSeconds");
    assert!(
        (expiry - expected_expiry).abs() <= 5,
        "expiry {expiry}s drifted from {expected_expiry}s"
    );

    assert_eq!(set.file.grants.len(), 2);
    match &set.file.grants[0] {
        IssuedGrant::Kubernetes {
            name,
            upstream,
            ca_pem,
            token,
        } => {
            assert_eq!(name, "kube");
            assert_eq!(upstream, &api_url);
            assert_eq!(ca_pem, "test-cluster-ca");
            assert_eq!(token.expose(), "bound-token");
        }
        other => panic!("first grant is the Kubernetes credential, got {other:?}"),
    }
    match &set.file.grants[1] {
        IssuedGrant::DaimyoApi { .. } => {}
        other => panic!("second grant is the daimyo api token, got {other:?}"),
    }

    let (kind, external_ref): (String, Option<String>) = sqlx::query_as(
        "SELECT kind, external_ref FROM grants_issued WHERE workload_id = $1 AND name = 'kube'",
    )
    .bind(task.workload.to_string())
    .fetch_one(&mut conn)
    .await
    .expect("kubernetes row");
    assert_eq!(kind, "kubernetes");
    assert_eq!(external_ref.as_deref(), Some("seven30-tasks/dev"));
    let stored: Vec<String> = sqlx::query_scalar(
        "SELECT row_to_json(g)::text FROM grants_issued g WHERE workload_id = $1",
    )
    .bind(task.workload.to_string())
    .fetch_all(&mut conn)
    .await
    .expect("stored rows");
    assert!(
        stored.iter().all(|row| !row.contains("bound-token")),
        "the token must not be stored in grants_issued: {stored:?}"
    );

    broker
        .revoke(&mut conn, &task.workload)
        .await
        .expect("revoke");

    let (kind, external_ref, revoked): (String, Option<String>, bool) = sqlx::query_as(
        "SELECT kind, external_ref, revoked_at IS NOT NULL FROM grants_issued \
         WHERE workload_id = $1 AND name = 'kube'",
    )
    .bind(task.workload.to_string())
    .fetch_one(&mut conn)
    .await
    .expect("revoked row");
    assert_eq!(kind, "kubernetes");
    assert_eq!(external_ref.as_deref(), Some("seven30-tasks/dev"));
    assert!(revoked, "revoke marks the Kubernetes grant revoked");
    let after = api.received_requests().await.expect("api requests");
    assert_eq!(
        after.len(),
        1,
        "revoking a Secret-bound token does not call the API: {after:?}"
    );
}

/// A Kubernetes grant is refused before any TokenRequest when it has no
/// Secret binding or names a ServiceAccount the org does not allowlist.
#[tokio::test]
async fn kubernetes_mint_refuses_a_missing_binding_or_a_disallowed_service_account() {
    let fix = fixture().await;
    let (_db, store, mut conn) = fresh_db().await;
    daimyo_store::orgs::upsert(
        &mut conn,
        "seven30",
        &json!({"kubernetes": {"serviceAccounts": ["dev"]}}),
        1,
    )
    .await
    .expect("org row");

    let (api, tokens) = kubernetes_api(0).await;
    let broker = fix.broker.with_kubernetes(tokens);

    let missing = broker
        .mint(
            &store,
            &context(),
            None,
            &[kubernetes_grant("dev")],
            &operation(),
            None,
        )
        .await
        .expect_err("a Kubernetes grant without the Secret binding is refused");
    assert!(missing.to_string().contains("Secret binding"), "{missing}");

    let binding = SecretBinding {
        name: "task-grants".into(),
        uid: "secret-uid".into(),
    };
    let disallowed = broker
        .mint_set_for_secret(
            &store,
            &context(),
            None,
            &[kubernetes_grant("prod")],
            &operation(),
            None,
            &binding,
        )
        .await
        .expect_err("a ServiceAccount outside the org allowlist is refused");
    assert!(
        disallowed
            .to_string()
            .contains("not in org seven30 kubernetes.serviceAccounts"),
        "{disallowed}"
    );

    assert!(
        api.received_requests()
            .await
            .expect("api requests")
            .is_empty(),
        "neither refusal may send a TokenRequest"
    );
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM grants_issued")
        .fetch_one(&mut conn)
        .await
        .expect("count");
    assert_eq!(rows, 0, "a refused Kubernetes grant records nothing");
}

/// A revision compiled under a wide `allowedRepos` is still refused at mint
/// once the org narrows the list: the ready revision keeps the old grant, so
/// the broker is the backstop.
#[tokio::test]
async fn mint_refuses_a_git_grant_outside_a_narrowed_allowlist() {
    let fix = fixture().await;
    let task = context();
    let (_db, store, mut conn) = fresh_db().await;
    daimyo_store::orgs::upsert(
        &mut conn,
        "seven30",
        &json!({"git": {"allowedRepos": ["other/*"]}, "secrets": {"openbaoPath": "orgs/seven30"}}),
        1,
    )
    .await
    .expect("org row");

    let err = fix
        .broker
        .mint(&store, &task, None, &[git_grant()], &operation(), None)
        .await
        .expect_err("a git grant outside the narrowed allowlist is refused");
    assert!(
        err.to_string().contains("outside org git.allowedRepos"),
        "{err}"
    );
    assert_eq!(
        gateway_calls(&fix, "/key/generate").await,
        0,
        "nothing is minted for a refused git grant"
    );
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM grants_issued")
        .fetch_one(&mut conn)
        .await
        .expect("count");
    assert_eq!(rows, 0, "a refused git grant records nothing");
}

/// Keeps [`IssueError`] in the broker's error conversion so a signature change fails here.
#[allow(dead_code)]
fn _issue_error_is_the_broker_error(err: IssueError) -> daimyo_broker::BrokerError {
    err.into()
}

/// Harness tasks narrow the LiteLLM virtual key's `models` to the effective
/// subset (`[effective_model, ...slots]`) and tag `metadata["model"]` with the
/// effective model, while image agents keep all granted models untouched.
#[tokio::test]
async fn mint_narrows_litellm_models_for_harness_and_keeps_image_grants_intact() {
    let fix = fixture().await;
    let (_db, store, _conn) = fresh_db().await;
    let multi_grant = GrantSpec {
        name: "llm".into(),
        model: Some(ModelGrant {
            models: vec![
                "moira/frontier".into(),
                "moira/strong".into(),
                "moira/balanced".into(),
            ],
            budget_usd: Some(2.0),
            gateway: false,
        }),
        git: None,
        http: None,
        mcp: None,
        s3: None,
        tunnel: None,
        kubernetes: None,
    };

    // Harness task narrowed to moira/frontier.
    let mut harness_ctx = context();
    harness_ctx.effective_model = Some("moira/frontier".into());
    harness_ctx.narrowed_models = Some(vec!["moira/frontier".into()]);
    let minted_harness = fix
        .broker
        .mint(
            &store,
            &harness_ctx,
            None,
            std::slice::from_ref(&multi_grant),
            &operation(),
            None,
        )
        .await
        .expect("harness mint");
    assert!(
        minted_harness
            .grants
            .iter()
            .any(|g| matches!(g, daimyo_types::grants::IssuedGrant::Model { .. }))
    );

    // Image agent (no narrowing) receives all three granted models.
    let image_ctx = context();
    let minted_image = fix
        .broker
        .mint(
            &store,
            &image_ctx,
            None,
            std::slice::from_ref(&multi_grant),
            &operation(),
            None,
        )
        .await
        .expect("image mint");
    assert!(
        minted_image
            .grants
            .iter()
            .any(|g| matches!(g, daimyo_types::grants::IssuedGrant::Model { .. }))
    );

    let requests: Vec<Value> = fix
        .litellm
        .received_requests()
        .await
        .expect("requests")
        .into_iter()
        .filter(|r| r.url.path() == "/key/generate")
        .map(|r| serde_json::from_slice(&r.body).expect("json body"))
        .collect();
    assert_eq!(requests.len(), 2);
    assert_eq!(requests[0]["models"], json!(["moira/frontier"]));
    assert_eq!(requests[0]["metadata"]["model"], json!("moira/frontier"));
    assert_eq!(
        requests[1]["models"],
        json!(["moira/frontier", "moira/strong", "moira/balanced"])
    );
    assert!(requests[1]["metadata"].get("model").is_none());
}

#[tokio::test]
async fn mint_populates_sandboxes_from_revision_for_private_and_omits_for_external() {
    let fix = fixture().await;
    let (_db, store, mut conn) = fresh_db().await;
    let ctx = context();
    daimyo_store::revisions::insert(
        &mut conn,
        ctx.org.as_str(),
        ctx.agent.as_str(),
        ctx.revision.as_str(),
        "h-sandbox-test",
        &json!({"sandboxes": ["linux-dev", "gpu-worker"]}),
    )
    .await
    .expect("insert revision");

    let private_grants = fix
        .broker
        .mint(&store, &ctx, None, &[model_grant()], &operation(), None)
        .await
        .expect("private mint");
    assert_eq!(
        private_grants.sandboxes,
        vec!["linux-dev".to_owned(), "gpu-worker".to_owned()]
    );

    let mut external_ctx = context();
    external_ctx.trust = daimyo_types::crd::AgentTrust::External;
    let external_grants = fix
        .broker
        .mint(
            &store,
            &external_ctx,
            None,
            &[model_grant()],
            &operation(),
            None,
        )
        .await
        .expect("external mint");
    assert!(
        external_grants.sandboxes.is_empty(),
        "external workloads must never receive sandbox grants"
    );
}

#[tokio::test]
async fn mint_names_attached_data_stores_for_private_workloads_only() {
    use daimyo_types::grants::DataStoreGrant;
    let fix = fixture().await;
    let (_db, store, mut conn) = fresh_db().await;
    let ctx = context();
    let task = ctx.workload.task().expect("a task").to_string();
    for (name, kind, access) in [
        ("facts", "state", Some("read")),
        ("plan", "doc", Some("write")),
        ("other", "state", None),
    ] {
        daimyo_store::data_stores::insert(
            &mut conn,
            &daimyo_store::data_stores::NewStore {
                org_id: ctx.org.as_str(),
                name,
                kind,
                project: ctx.project.as_str(),
                scope_kind: "project",
                scope_id: ctx.project.as_str(),
                owner: "user:shdrch",
                spec: &json!({}),
            },
        )
        .await
        .expect("insert store");
        if let Some(access) = access {
            daimyo_store::data_stores::attach(
                &mut conn,
                ctx.org.as_str(),
                "task",
                &task,
                name,
                access,
                None,
                false,
                "user:shdrch",
            )
            .await
            .expect("attach store");
        }
    }
    let grant = |name: &str, kind: &str, write| DataStoreGrant {
        name: name.to_owned(),
        kind: kind.to_owned(),
        write,
    };

    let private = fix
        .broker
        .mint(&store, &ctx, None, &[model_grant()], &operation(), None)
        .await
        .expect("private mint");
    assert_eq!(
        private.data_stores,
        [grant("facts", "state", false), grant("plan", "doc", true)]
    );

    let mut external = ctx.clone();
    external.trust = daimyo_types::crd::AgentTrust::External;
    let external = fix
        .broker
        .mint(
            &store,
            &external,
            None,
            &[model_grant()],
            &operation(),
            None,
        )
        .await
        .expect("external mint");
    assert!(external.data_stores.is_empty());
}

fn gateway_broker(
    litellm_uri: &str,
    cfg: Option<daimyo_broker::ModelGatewayConfig>,
) -> (Broker, Arc<daimyo_identity::LocalSigner>) {
    let org = OrgName::new("seven30").unwrap();
    let signer = Arc::new(daimyo_identity::LocalSigner::generate([org]));
    let issuer = Arc::new(daimyo_identity::TaskTokenIssuer::new(
        Url::parse("https://daimyo.example.test").unwrap(),
        signer.clone(),
    ));
    let models = Arc::new(daimyo_broker::LiteLlm::new(
        Url::parse(litellm_uri).unwrap(),
        daimyo_types::grants::SecretString::new("sk-admin"),
    ));
    let mut broker_cfg = BrokerConfig::new(
        Url::parse("https://litellm.example.test").unwrap(),
        Url::parse("https://daimyo.example.test").unwrap(),
        Url::parse("https://gitlab.example.test").unwrap(),
    );
    broker_cfg.model_gateway = cfg;
    (
        Broker::new(models, issuer, broker_cfg, Arc::new(StaticSecrets)),
        signer,
    )
}

fn gateway_grant(budget_usd: Option<f64>) -> GrantSpec {
    GrantSpec {
        name: "models".into(),
        model: Some(ModelGrant {
            models: vec!["tier/strong".into()],
            budget_usd,
            gateway: true,
        }),
        git: None,
        http: None,
        mcp: None,
        s3: None,
        tunnel: None,
        kubernetes: None,
    }
}

fn gateway_config() -> daimyo_broker::ModelGatewayConfig {
    daimyo_broker::ModelGatewayConfig {
        upstream: Url::parse("https://gateway.example.test/v1").unwrap(),
        audience: "gateway-audience".to_owned(),
        funding_domain: "daimyo".to_owned(),
    }
}

#[tokio::test]
async fn gateway_model_grant_mints_task_token_with_stable_session_allowance_and_no_litellm_key() {
    let litellm = MockServer::start().await;
    let (_db, store, mut conn) = fresh_db().await;
    let (broker, signer) = gateway_broker(&litellm.uri(), Some(gateway_config()));

    // 1. One-shot task mint: gateway upstream, ES256 task token with allowance, no LiteLLM key.
    let mut task_ctx = context();
    task_ctx.deadline = Utc::now() + chrono::Duration::hours(2);
    let task_file = broker
        .mint(
            &store,
            &task_ctx,
            None,
            &[gateway_grant(Some(7.5))],
            &operation(),
            None,
        )
        .await
        .expect("gateway task mint");
    assert!(
        litellm.received_requests().await.unwrap().is_empty(),
        "gateway grant must not call LiteLLM"
    );
    let (task_upstream, task_token, task_fallbacks, task_gateway, task_models) = task_file
        .grants
        .iter()
        .find_map(|g| match g {
            IssuedGrant::Model {
                upstream,
                token,
                fallbacks,
                gateway,
                models,
                ..
            } => Some((upstream, token, fallbacks, *gateway, models)),
            _ => None,
        })
        .expect("model grant");
    assert!(task_gateway);
    assert_eq!(task_upstream.as_str(), "https://gateway.example.test/v1");
    assert!(task_fallbacks.is_empty());
    assert_eq!(task_models, &vec!["tier/strong".to_owned()]);
    let task_claims = signed_claims(task_token.expose());
    let jwks = signer.jwks(&task_ctx.org).await.expect("jwks");
    assert!(
        jwks["keys"][0]["kid"]
            .as_str()
            .is_some_and(|k| !k.is_empty())
    );
    let expected_task_exp =
        u64::try_from((task_ctx.deadline + chrono::Duration::minutes(5)).timestamp()).unwrap();
    assert_eq!(
        task_claims["iss"],
        "https://daimyo.example.test/orgs/seven30"
    );
    assert_eq!(task_claims["aud"], "gateway-audience");
    assert_eq!(task_claims["exp"], expected_task_exp);
    assert_eq!(
        task_claims["allowance"]["id"],
        format!("daimyo:{}:task:{}:models", task_ctx.org, task_ctx.workload)
    );
    assert_eq!(task_claims["allowance"]["domain"], "daimyo");
    assert_eq!(
        task_claims["allowance"]["cap"],
        json!({"unit": "usd", "amount": 7.5})
    );
    assert_eq!(task_claims["allowance"]["exp"], expected_task_exp);

    let ext_ref: Option<String> = sqlx::query_scalar(
        "SELECT external_ref FROM grants_issued WHERE workload_id = $1 AND kind = 'model'",
    )
    .bind(task_ctx.workload.as_str())
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert!(ext_ref.is_none(), "gateway grant has no LiteLLM key");

    let mut task_ctx_rev = task_ctx.clone();
    task_ctx_rev.deadline = Utc::now() + chrono::Duration::hours(2);
    // Revoke succeeds without calling LiteLLM delete.
    broker
        .revoke(&mut conn, &task_ctx_rev.workload)
        .await
        .unwrap();
    assert!(litellm.received_requests().await.unwrap().is_empty());

    // 2. Long-lived session across 8 h renewal + turn-scoped mint inside that session.
    let session = daimyo_types::ids::SessionId::generate();
    let session_expires_at = Utc::now() + chrono::Duration::hours(48);
    daimyo_store::sessions::insert(
        &mut conn,
        &daimyo_store::sessions::NewSession {
            id: session.clone(),
            org: task_ctx.org.clone(),
            project: task_ctx.project.clone(),
            agent: task_ctx.agent.clone(),
            revision: task_ctx.revision.clone(),
            turn_operation: operation(),
            owner: "user:tester".to_owned(),
            state: daimyo_types::session::SessionState::Hot,
            idle_ttl_s: 3600,
            max_lifetime_s: 48 * 3600,
            expires_at: session_expires_at,
        },
    )
    .await
    .expect("create session");

    let expected_session_allowance_exp =
        u64::try_from((session_expires_at + chrono::Duration::minutes(5)).timestamp()).unwrap();
    let expected_session_allowance_id = format!("daimyo:{}:session:{session}:models", task_ctx.org);

    // First 8 h window mint.
    let mut sess_ctx_1 = context();
    sess_ctx_1.workload = Workload::Session(session.clone());
    sess_ctx_1.session = Some(session.clone());
    sess_ctx_1.deadline = Utc::now() + chrono::Duration::hours(8);
    let sess_file_1 = broker
        .mint(
            &store,
            &sess_ctx_1,
            None,
            &[gateway_grant(Some(20.0))],
            &operation(),
            None,
        )
        .await
        .expect("session mint 1");
    let tok1 = sess_file_1
        .grants
        .iter()
        .find_map(|g| match g {
            IssuedGrant::Model { token, .. } => Some(signed_claims(token.expose())),
            _ => None,
        })
        .unwrap();
    assert_eq!(tok1["allowance"]["id"], expected_session_allowance_id);
    assert_eq!(tok1["allowance"]["exp"], expected_session_allowance_exp);
    assert_eq!(tok1["allowance"]["domain"], "daimyo");
    assert!(tok1["exp"].as_u64().unwrap() < expected_session_allowance_exp);

    // Renewed 8 h window mint: token exp advances, allowance id/domain/exp stay identical.
    let mut sess_ctx_2 = sess_ctx_1.clone();
    sess_ctx_2.deadline = sess_ctx_1.deadline + chrono::Duration::hours(8);
    let sess_file_2 = broker
        .mint(
            &store,
            &sess_ctx_2,
            None,
            &[gateway_grant(Some(25.0))],
            &operation(),
            None,
        )
        .await
        .expect("session mint 2");
    let tok2 = sess_file_2
        .grants
        .iter()
        .find_map(|g| match g {
            IssuedGrant::Model { token, .. } => Some(signed_claims(token.expose())),
            _ => None,
        })
        .unwrap();
    assert!(tok2["exp"].as_u64().unwrap() > tok1["exp"].as_u64().unwrap());
    assert_eq!(tok2["allowance"]["id"], tok1["allowance"]["id"]);
    assert_eq!(tok2["allowance"]["domain"], tok1["allowance"]["domain"]);
    assert_eq!(tok2["allowance"]["exp"], tok1["allowance"]["exp"]);

    // Turn-scoped mint inside the session: uses session ID and stored session expires_at,
    // never the turn task ID or turn deadline.
    let mut turn_ctx = context();
    turn_ctx.workload = Workload::Task(TaskId::generate());
    turn_ctx.session = Some(session.clone());
    turn_ctx.deadline = Utc::now() + chrono::Duration::minutes(15);
    let turn_file = broker
        .mint(
            &store,
            &turn_ctx,
            None,
            &[gateway_grant(Some(20.0))],
            &operation(),
            None,
        )
        .await
        .expect("session turn mint");
    let tok_turn = turn_file
        .grants
        .iter()
        .find_map(|g| match g {
            IssuedGrant::Model { token, .. } => Some(signed_claims(token.expose())),
            _ => None,
        })
        .unwrap();
    assert_eq!(tok_turn["allowance"]["id"], expected_session_allowance_id);
    assert_eq!(tok_turn["allowance"]["exp"], expected_session_allowance_exp);
    assert_eq!(
        tok_turn["exp"].as_u64().unwrap(),
        u64::try_from((turn_ctx.deadline + chrono::Duration::minutes(5)).timestamp()).unwrap()
    );
    assert!(
        litellm.received_requests().await.unwrap().is_empty(),
        "zero LiteLLM calls across all gateway mints"
    );
}

#[tokio::test]
async fn gateway_model_grant_fails_closed_for_missing_config_budget_swarm_or_shared_budget() {
    let litellm = MockServer::start().await;
    let (_db, store, mut conn) = fresh_db().await;

    // (d) Missing server gateway config never falls back to LiteLLM.
    let (unconfigured, _) = gateway_broker(&litellm.uri(), None);
    let err = unconfigured
        .mint(
            &store,
            &context(),
            None,
            &[gateway_grant(Some(5.0))],
            &operation(),
            None,
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("model gateway is not configured"), "{err}");

    let (broker, _) = gateway_broker(&litellm.uri(), Some(gateway_config()));

    // (d) Missing or non-positive/non-finite budgetUsd fails closed.
    for bad_budget in [
        None,
        Some(0.0),
        Some(-1.0),
        Some(f64::NAN),
        Some(f64::INFINITY),
    ] {
        let err = broker
            .mint(
                &store,
                &context(),
                None,
                &[gateway_grant(bad_budget)],
                &operation(),
                None,
            )
            .await
            .unwrap_err()
            .to_string();
        assert!(
            err.contains("positive finite budgetUsd"),
            "{bad_budget:?}: {err}"
        );
    }

    // (e) Swarm member fails closed.
    let mut swarm_ctx = context();
    swarm_ctx.swarm = Some(daimyo_types::swarm::SwarmIdentity {
        id: daimyo_types::ids::SwarmId::generate(),
        alias: "worker".to_owned(),
    });
    let err = broker
        .mint(
            &store,
            &swarm_ctx,
            None,
            &[gateway_grant(Some(5.0))],
            &operation(),
            None,
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("swarm"), "{err}");

    // (e) Shared Daimyo budget (shared_user or model_budget_cap_usd) fails closed.
    let mut shared_ctx = context();
    shared_ctx.shared_user = Some(daimyo_broker::SharedUserBudget {
        id: "daimyo-budget:org:team".to_owned(),
        max_budget: 10.0,
    });
    let err = broker
        .mint(
            &store,
            &shared_ctx,
            None,
            &[gateway_grant(Some(5.0))],
            &operation(),
            None,
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("shared Daimyo budgets"), "{err}");

    let mut capped_ctx = context();
    capped_ctx.model_budget_cap_usd = Some(2.0);
    let err = broker
        .mint(
            &store,
            &capped_ctx,
            None,
            &[gateway_grant(Some(5.0))],
            &operation(),
            None,
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("shared Daimyo budgets"), "{err}");

    // (e) Session background jobs budget fails closed.
    let mut bg_ctx = context();
    let bg_session = daimyo_types::ids::SessionId::generate();
    bg_ctx.workload = Workload::Session(bg_session.clone());
    bg_ctx.session = Some(bg_session.clone());
    bg_ctx.revision = parse::<RevisionId>("r-2");
    bg_ctx.deadline = Utc::now() + chrono::Duration::hours(2);
    daimyo_store::sessions::insert(
        &mut conn,
        &daimyo_store::sessions::NewSession {
            id: bg_session,
            org: bg_ctx.org.clone(),
            project: bg_ctx.project.clone(),
            agent: bg_ctx.agent.clone(),
            revision: bg_ctx.revision.clone(),
            turn_operation: operation(),
            owner: "user:tester".to_owned(),
            state: daimyo_types::session::SessionState::Hot,
            idle_ttl_s: 3600,
            max_lifetime_s: 48 * 3600,
            expires_at: Utc::now() + chrono::Duration::hours(48),
        },
    )
    .await
    .unwrap();
    daimyo_store::revisions::insert(
        &mut conn,
        bg_ctx.org.as_str(),
        bg_ctx.agent.as_str(),
        bg_ctx.revision.as_str(),
        "h-bg-gateway",
        &json!({"configContents": {"harness": {"backgroundJobs": {"enabled": true, "budgetUsd": 5.0}}}}),
    )
    .await
    .unwrap();
    let err = broker
        .mint(
            &store,
            &bg_ctx,
            None,
            &[gateway_grant(Some(5.0))],
            &operation(),
            None,
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("shared Daimyo budgets"), "{err}");

    assert!(
        litellm.received_requests().await.unwrap().is_empty(),
        "refused mints must not call LiteLLM"
    );
    // Also verify missing session row fails closed rather than falling back to mint deadline.
    let mut missing_session_ctx = context();
    let missing_session = daimyo_types::ids::SessionId::generate();
    missing_session_ctx.workload = Workload::Session(missing_session.clone());
    missing_session_ctx.session = Some(missing_session);
    missing_session_ctx.revision = parse::<RevisionId>("r-3");
    missing_session_ctx.deadline = Utc::now() + chrono::Duration::hours(2);
    let err = broker
        .mint(
            &store,
            &missing_session_ctx,
            None,
            &[gateway_grant(Some(5.0))],
            &operation(),
            None,
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("is not stored"), "{err}");

    // Stored session bound to a named Daimyo budget (`sessions.budget_id`) fails closed.
    let mut budgeted_ctx = context();
    let budgeted_session = daimyo_types::ids::SessionId::generate();
    budgeted_ctx.workload = Workload::Session(budgeted_session.clone());
    budgeted_ctx.session = Some(budgeted_session.clone());
    budgeted_ctx.revision = parse::<RevisionId>("r-1");
    budgeted_ctx.deadline = Utc::now() + chrono::Duration::hours(2);
    daimyo_store::sessions::insert(
        &mut conn,
        &daimyo_store::sessions::NewSession {
            id: budgeted_session.clone(),
            org: budgeted_ctx.org.clone(),
            project: budgeted_ctx.project.clone(),
            agent: budgeted_ctx.agent.clone(),
            revision: budgeted_ctx.revision.clone(),
            turn_operation: operation(),
            owner: "user:tester".to_owned(),
            state: daimyo_types::session::SessionState::Hot,
            idle_ttl_s: 3600,
            max_lifetime_s: 48 * 3600,
            expires_at: Utc::now() + chrono::Duration::hours(48),
        },
    )
    .await
    .unwrap();
    daimyo_store::budgets::set_session_accounting(
        &mut conn,
        &budgeted_session,
        Some("named-budget"),
        None,
        None,
    )
    .await
    .unwrap();
    let err = broker
        .mint(
            &store,
            &budgeted_ctx,
            None,
            &[gateway_grant(Some(5.0))],
            &operation(),
            None,
        )
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("shared Daimyo budgets"), "{err}");
    assert!(litellm.received_requests().await.unwrap().is_empty());
}

#[tokio::test]
async fn invalid_gateway_grant_prevents_sibling_litellm_key_in_both_orders() {
    let litellm = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/key/generate"))
        .respond_with(ResponseTemplate::new(200).set_body_json(json!({
            "key": "sk-should-never-be-created",
            "token": "tok-should-never-be-created",
        })))
        .mount(&litellm)
        .await;
    let (_db, store, _conn) = fresh_db().await;
    let (broker, _signer) = gateway_broker(&litellm.uri(), Some(gateway_config()));

    let invalid_gw = gateway_grant(Some(0.0));
    let valid_litellm = GrantSpec {
        name: "litellm".to_owned(),
        model: Some(daimyo_types::crd::ModelGrant {
            models: vec!["tier/strong".to_owned()],
            budget_usd: Some(5.0),
            gateway: false,
        }),
        git: None,
        http: None,
        mcp: None,
        s3: None,
        tunnel: None,
        kubernetes: None,
    };

    for grants in [
        vec![invalid_gw.clone(), valid_litellm.clone()],
        vec![valid_litellm, invalid_gw],
    ] {
        let mut ctx = context();
        ctx.deadline = Utc::now() + chrono::Duration::hours(2);
        let err = broker
            .mint(&store, &ctx, None, &grants, &operation(), None)
            .await
            .unwrap_err()
            .to_string();
        assert!(err.contains("positive finite budgetUsd"), "{err}");
        assert!(
            litellm.received_requests().await.unwrap().is_empty(),
            "invalid gateway grant must prevent any sibling LiteLLM key request"
        );
    }
}
