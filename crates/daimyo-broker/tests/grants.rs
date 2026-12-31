//! Git, http and mcp grant minting against a static secret store and a fresh database.
//!
//! Needs the dev stack: `task dev:up`, then
//! `DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo cargo test -p daimyo-broker`.

use std::sync::Arc;

use async_trait::async_trait;
use chrono::Utc;
use daimyo_identity::{Signer, SignerError};
use daimyo_store::Store;
use daimyo_types::crd::{
    GitAccess, GitGrant, GrantAuth, GrantSpec, HeaderRef, HttpGrant, McpGrant, ModelGrant,
    SecretRef, TunnelAuth, TunnelGrant,
};
use daimyo_types::grants::IssuedGrant;
use daimyo_types::ids::{AgentName, OrgName, ProjectName, RevisionId, TaskId};
use daimyo_types::task::{TriggerInfo, TriggerKind};
use daimyo_types::workload::Workload;
use serde_json::{Value, json};
use sqlx::Connection;
use sqlx::postgres::PgConnection;
use url::Url;

use daimyo_broker::{Broker, BrokerConfig, MintContext, ModelKeyRequest, ModelKeys};

/// The org's GitLab bot token the tests plant in the secret store.
const GITLAB_TOKEN: &str = "glpat-bot-token";

/// The http grant's secret the tests plant in the secret store.
const HTTP_TOKEN: &str = "issues-token";

/// The MCP secret the tests plant in the secret store.
const MCP_SECRET: &str = "web-mcp-secret";

struct StubSigner;

#[async_trait]
impl Signer for StubSigner {
    async fn kid(&self, _org: &OrgName) -> Result<String, SignerError> {
        Ok("test-kid".into())
    }

    async fn sign_es256(
        &self,
        _org: &OrgName,
        signing_input: &[u8],
    ) -> Result<(String, Vec<u8>), SignerError> {
        Ok(("test-kid".into(), signing_input.to_vec()))
    }

    async fn jwks(&self, _org: &OrgName) -> Result<Value, SignerError> {
        Ok(json!({"keys": []}))
    }
}

fn base_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL")
        .expect("DAIMYO_TEST_DATABASE_URL; start the dev stack with `task dev:up`")
}

/// A migrated test database, dropped when the test ends so tasks never leak one.
///
/// Copied from the migrated template (`TestDatabase`), not created and migrated
/// from scratch.
struct TestDb {
    inner: daimyo_store::TestDatabase,
}

impl TestDb {
    /// Copies a migrated database.
    async fn new() -> Self {
        let inner = daimyo_store::TestDatabase::create(&base_url())
            .await
            .expect("create test database");
        Self { inner }
    }

    /// The database's URL, as the owner role.
    fn url(&self) -> String {
        self.inner.url.clone()
    }

    /// A connection to the test database.
    async fn connect(&self) -> PgConnection {
        PgConnection::connect(&self.url())
            .await
            .expect("connect test db")
    }

    /// A store on the test database, for the broker's own connections.
    async fn store(&self) -> Store {
        let url = self.url();
        Store::connect(&url, &url)
            .await
            .expect("connect test store")
    }
}

fn parse<T: std::str::FromStr>(value: &str) -> T
where
    T::Err: std::fmt::Debug,
{
    value.parse().expect("valid name")
}

fn context() -> MintContext {
    MintContext {
        trust: Default::default(),
        workload: Workload::Task(TaskId::generate()),
        org: parse::<OrgName>("seven30"),
        project: parse::<ProjectName>("marrow"),
        agent: parse::<AgentName>("marrow"),
        revision: parse::<RevisionId>("r-1"),
        deadline: Utc::now() + chrono::Duration::minutes(30),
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

/// The task id of a [`context`], which is always a task workload.
fn task_id(context: &MintContext) -> TaskId {
    context.workload.task().expect("a task workload").clone()
}

fn git_grant(access: GitAccess) -> GrantSpec {
    GrantSpec {
        name: "plan-artifacts".into(),
        model: None,
        git: Some(GitGrant {
            repo: "seven30/plan-artifacts".into(),
            access,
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

/// An http grant reading a static secret from OpenBao, sent as a declared
/// header.
fn http_secret_grant() -> GrantSpec {
    GrantSpec {
        name: "gitlab-issues".into(),
        model: None,
        git: None,
        http: Some(HttpGrant {
            base_url: Url::parse("https://gitlab.home.shdr.ch/api/v4").unwrap(),
            path_prefixes: vec!["/projects/seven30%2Fbrink/issues".into()],
            auth: Some(GrantAuth::Secret {
                secret: SecretRef {
                    path: "orgs/seven30/gitlab".into(),
                    key: "issues".into(),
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

/// An http grant whose upstream trusts Daimyo's org issuer (§7.2) gets a
/// task token.
fn http_task_token_grant() -> GrantSpec {
    GrantSpec {
        name: "deskplane".into(),
        model: None,
        git: None,
        http: Some(HttpGrant {
            base_url: Url::parse("https://deskplane.home.shdr.ch").unwrap(),
            path_prefixes: vec!["/api/sessions".into()],
            auth: Some(GrantAuth::TaskToken {
                audience: "deskplane".into(),
            }),
            internal: false,
        }),
        mcp: None,
        s3: None,
        tunnel: None,
        kubernetes: None,
    }
}

/// An http upstream without client auth (reachable through network policy
/// only).
fn http_unauthenticated_grant() -> GrantSpec {
    GrantSpec {
        name: "pagerduty".into(),
        model: None,
        git: None,
        http: Some(HttpGrant {
            base_url: Url::parse("https://api.pagerduty.com").unwrap(),
            path_prefixes: vec!["/incidents".into()],
            auth: None,
            internal: false,
        }),
        mcp: None,
        s3: None,
        tunnel: None,
        kubernetes: None,
    }
}

/// An MCP server with a prefixed Authorization credential.
fn mcp_secret_grant() -> GrantSpec {
    GrantSpec {
        name: "web".into(),
        model: None,
        git: None,
        http: None,
        mcp: Some(McpGrant {
            optional: false,
            on_demand: false,
            url: Url::parse("http://web-mcp.example.svc:8000/mcp").unwrap(),
            auth: Some(GrantAuth::Secret {
                secret: SecretRef {
                    path: "orgs/seven30/web-mcp".into(),
                    key: "token".into(),
                },
                header: HeaderRef {
                    name: "Authorization".into(),
                },
                prefix: Some("Bearer".into()),
            }),
            tools: Some(vec!["browser_open".into(), "browser_scrape".into()]),
            files: None,
            events: None,
        }),
        s3: None,
        tunnel: None,
        kubernetes: None,
    }
}

/// An MCP server that trusts Daimyo's org issuer (§7.2) gets a task token.
fn mcp_task_token_grant() -> GrantSpec {
    GrantSpec {
        name: "marrow-mcp".into(),
        model: None,
        git: None,
        http: None,
        mcp: Some(McpGrant {
            optional: false,
            on_demand: false,
            url: Url::parse("http://marrow-mcp.marrow.svc:8100/mcp").unwrap(),
            auth: Some(GrantAuth::TaskToken {
                audience: "marrow-mcp".into(),
            }),
            tools: None,
            files: None,
            events: None,
        }),
        s3: None,
        tunnel: None,
        kubernetes: None,
    }
}

/// An MCP server without client auth (reachable through network policy only).
fn mcp_unauthenticated_grant() -> GrantSpec {
    GrantSpec {
        name: "web".into(),
        model: None,
        git: None,
        http: None,
        mcp: Some(McpGrant {
            optional: false,
            on_demand: false,
            url: Url::parse("http://web-mcp.example.svc:8000/mcp").unwrap(),
            auth: None,
            tools: Some(vec!["scrape".into(), "search_web".into()]),
            files: None,
            events: None,
        }),
        s3: None,
        tunnel: None,
        kubernetes: None,
    }
}

fn tunnel_grant() -> GrantSpec {
    GrantSpec {
        name: "browser-tunnel".into(),
        model: None,
        git: None,
        http: None,
        mcp: None,
        s3: None,
        tunnel: Some(TunnelGrant {
            url: Url::parse("wss://desktop.home.shdr.ch/api/tunnel").unwrap(),
            auth: TunnelAuth::TaskToken {
                audience: "deskplane".into(),
            },
            ports: Some(vec![5173]),
        }),
        kubernetes: None,
    }
}

/// Test double standing in for the shared `SecretStore` (P4, Q1) the broker
/// reads grant credentials through: a fixed `(path, key) -> value` map.
#[derive(Clone, Default)]
struct StaticSecrets {
    values: std::collections::HashMap<(String, String), String>,
}

impl StaticSecrets {
    fn new() -> Self {
        Self::default()
    }

    fn insert(
        mut self,
        path: impl Into<String>,
        key: impl Into<String>,
        value: impl Into<String>,
    ) -> Self {
        self.values.insert((path.into(), key.into()), value.into());
        self
    }
}

#[async_trait]
impl daimyo_broker::SecretStore for StaticSecrets {
    async fn read(
        &self,
        path: &str,
        key: &str,
    ) -> daimyo_broker::Result<daimyo_broker::SecretString> {
        self.values
            .get(&(path.to_owned(), key.to_owned()))
            .map(|value| daimyo_broker::SecretString::new(value.clone()))
            .ok_or_else(|| daimyo_broker::BrokerError::Secret {
                path: path.to_owned(),
                key: key.to_owned(),
                reason: "not in the static map".into(),
            })
    }
}

/// Model gateway double: issues distinct key ids and records every delete a
/// rollback asks for.
#[derive(Default)]
struct RecordingModels {
    next: std::sync::atomic::AtomicUsize,
    deleted: std::sync::Mutex<Vec<String>>,
}

impl RecordingModels {
    fn deleted(&self) -> Vec<String> {
        self.deleted.lock().expect("deleted model keys").clone()
    }
}

#[async_trait]
impl ModelKeys for RecordingModels {
    async fn create(
        &self,
        _request: ModelKeyRequest,
    ) -> daimyo_broker::Result<(String, daimyo_broker::SecretString)> {
        let id = self.next.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
        Ok((
            format!("model-key-{id}"),
            daimyo_broker::SecretString::new("sk-test"),
        ))
    }

    async fn delete(&self, key_id: &str) -> daimyo_broker::Result<()> {
        self.deleted
            .lock()
            .expect("deleted model keys")
            .push(key_id.to_owned());
        Ok(())
    }

    async fn spend(&self, _key_id: &str) -> daimyo_broker::Result<Option<f64>> {
        Ok(None)
    }

    async fn user_spend(&self, _user_id: &str) -> daimyo_broker::Result<Option<f64>> {
        Ok(None)
    }
}

/// Secret provider double: every read waits until the test has seen all
/// concurrent mints arrive, waits again for release, then fails.
struct PausedSecrets {
    entered: Arc<tokio::sync::Barrier>,
    release: Arc<tokio::sync::Barrier>,
}

#[async_trait]
impl daimyo_broker::SecretStore for PausedSecrets {
    async fn read(
        &self,
        path: &str,
        key: &str,
    ) -> daimyo_broker::Result<daimyo_broker::SecretString> {
        assert_eq!(
            (path, key),
            ("orgs/seven30/gitlab", "issues"),
            "the contention test only pauses the http grant's secret"
        );
        self.entered.wait().await;
        self.release.wait().await;
        Err(daimyo_broker::BrokerError::Secret {
            path: path.to_owned(),
            key: key.to_owned(),
            reason: "provider unavailable after release".into(),
        })
    }
}

fn model_grant() -> GrantSpec {
    GrantSpec {
        name: "models".into(),
        model: Some(ModelGrant {
            models: vec!["marrow-author".into()],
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

/// Model gateway double that keeps the team of every request it receives.
#[derive(Default)]
struct TeamRecordingModels {
    teams: std::sync::Mutex<Vec<Option<String>>>,
}

#[async_trait]
impl ModelKeys for TeamRecordingModels {
    async fn create(
        &self,
        request: ModelKeyRequest,
    ) -> daimyo_broker::Result<(String, daimyo_broker::SecretString)> {
        self.teams
            .lock()
            .expect("teams")
            .push(request.team_id.clone());
        Ok((
            "model-key".to_owned(),
            daimyo_broker::SecretString::new("sk-test"),
        ))
    }

    async fn delete(&self, _key_id: &str) -> daimyo_broker::Result<()> {
        Ok(())
    }

    async fn spend(&self, _key_id: &str) -> daimyo_broker::Result<Option<f64>> {
        Ok(None)
    }

    async fn user_spend(&self, _user_id: &str) -> daimyo_broker::Result<Option<f64>> {
        Ok(None)
    }
}

/// The team the broker asked the gateway for when minting one model grant for
/// an org whose mirrored spec is `spec` (`None`: no org row at all).
async fn minted_team(spec: Option<Value>) -> Option<String> {
    let models = Arc::new(TeamRecordingModels::default());
    let broker = broker_with_providers(models.clone(), Arc::new(secrets()));
    let db = TestDb::new().await;
    let store = db.store().await;
    if let Some(spec) = spec {
        let mut conn = db.connect().await;
        daimyo_store::orgs::upsert(&mut conn, "seven30", &spec, 1)
            .await
            .expect("org row");
    }
    broker
        .mint(
            &store,
            &context(),
            None,
            &[model_grant()],
            &parse("shape"),
            None,
        )
        .await
        .expect("mint");
    let teams = models.teams.lock().expect("teams").clone();
    assert_eq!(teams.len(), 1, "one model key is minted");
    teams.into_iter().next().flatten()
}

#[tokio::test]
async fn a_model_key_joins_the_orgs_litellm_team() {
    let spec = json!({"litellm": {"team": "seven30"}});
    assert_eq!(minted_team(Some(spec)).await.as_deref(), Some("seven30"));
}

#[tokio::test]
async fn an_org_without_a_litellm_team_mints_a_key_without_one() {
    assert_eq!(minted_team(Some(json!({}))).await, None);
    assert_eq!(minted_team(None).await, None);
}

fn broker_with_providers(
    models: Arc<dyn ModelKeys>,
    secrets: Arc<dyn daimyo_broker::SecretStore>,
) -> Broker {
    let issuer = Arc::new(daimyo_identity::TaskTokenIssuer::new(
        Url::parse("https://daimyo.home.shdr.ch").unwrap(),
        Arc::new(StubSigner),
    ));
    Broker::new(
        models,
        issuer,
        BrokerConfig::new(
            Url::parse("https://litellm.home.shdr.ch").unwrap(),
            Url::parse("https://daimyo.home.shdr.ch").unwrap(),
            Url::parse("https://gitlab.default.shdr.ch").unwrap(),
        ),
        secrets,
    )
}

fn secrets() -> StaticSecrets {
    StaticSecrets::new()
        .insert("orgs/seven30/gitlab", "token", GITLAB_TOKEN)
        .insert("orgs/seven30/gitlab", "issues", HTTP_TOKEN)
        .insert("orgs/seven30/web-mcp", "token", MCP_SECRET)
}

fn broker() -> Broker {
    broker_with(Arc::new(secrets()))
}

fn broker_with(secrets: Arc<StaticSecrets>) -> Broker {
    broker_with_release(
        secrets,
        Url::parse("http://127.0.0.1:9/api/sessions/release").unwrap(),
    )
}

fn broker_with_release(secrets: Arc<StaticSecrets>, release: Url) -> Broker {
    let models = Arc::new(daimyo_broker::LiteLlm::new(
        Url::parse("http://127.0.0.1:9").unwrap(),
        daimyo_types::grants::SecretString::new("unused"),
    ));
    let issuer = Arc::new(daimyo_identity::TaskTokenIssuer::new(
        Url::parse("https://daimyo.home.shdr.ch").unwrap(),
        Arc::new(StubSigner),
    ));
    let mut config = BrokerConfig::new(
        Url::parse("https://litellm.home.shdr.ch").unwrap(),
        Url::parse("https://daimyo.home.shdr.ch").unwrap(),
        Url::parse("https://gitlab.default.shdr.ch").unwrap(),
    );
    config.deskplane_release_url = Some(release);
    Broker::new(models, issuer, config, secrets)
}

#[tokio::test]
async fn git_grant_uses_the_org_gitlab_token_and_default_base_url() {
    let broker = broker();
    let task = context();
    let db = TestDb::new().await;
    let mut conn = db.connect().await;
    let store = db.store().await;

    let file = broker
        .mint(
            &store,
            &task,
            None,
            &[git_grant(GitAccess::Write)],
            &parse("shape"),
            None,
        )
        .await
        .expect("mint");

    let git_grant = file
        .grants
        .iter()
        .find_map(|grant| match grant {
            IssuedGrant::Git {
                name,
                upstream,
                repo,
                access,
                token,
                ..
            } => Some((name, upstream, repo, access, token)),
            _ => None,
        })
        .expect("a git grant");
    assert_eq!(git_grant.0, "plan-artifacts");
    assert_eq!(git_grant.1.as_str(), "https://gitlab.default.shdr.ch/");
    assert_eq!(git_grant.2, "seven30/plan-artifacts");
    assert_eq!(*git_grant.3, GitAccess::Write);
    assert_eq!(git_grant.4.expose(), GITLAB_TOKEN);

    let row: (String, Option<String>) = sqlx::query_as(
        "SELECT kind, external_ref FROM grants_issued WHERE workload_id = $1 AND name = 'plan-artifacts'",
    )
    .bind(task.workload.as_str())
    .fetch_one(&mut conn)
    .await
    .expect("row");
    assert_eq!(
        row,
        ("git".into(), None),
        "git grants carry no external ref"
    );
}

#[tokio::test]
async fn http_grant_reads_the_declared_secret_and_header() {
    let broker = broker();
    let task = context();
    let db = TestDb::new().await;
    let mut conn = db.connect().await;
    let store = db.store().await;

    let file = broker
        .mint(
            &store,
            &task,
            None,
            &[http_secret_grant()],
            &parse("shape"),
            None,
        )
        .await
        .expect("mint");

    let http = file
        .grants
        .iter()
        .find_map(|grant| match grant {
            IssuedGrant::Http {
                name,
                upstream,
                path_prefixes,
                credential,
                ..
            } => Some((
                name,
                upstream,
                path_prefixes,
                credential.as_ref().expect("a credential"),
            )),
            _ => None,
        })
        .expect("an http grant");
    assert_eq!(http.0, "gitlab-issues");
    assert_eq!(http.1.as_str(), "https://gitlab.home.shdr.ch/api/v4");
    assert_eq!(http.2, &["/projects/seven30%2Fbrink/issues".to_owned()]);
    assert_eq!(http.3.header, "PRIVATE-TOKEN");
    assert_eq!(http.3.token.expose(), HTTP_TOKEN);

    let row: (String, Option<String>) = sqlx::query_as(
        "SELECT kind, external_ref FROM grants_issued WHERE workload_id = $1 AND name = 'gitlab-issues'",
    )
    .bind(task.workload.as_str())
    .fetch_one(&mut conn)
    .await
    .expect("row");
    assert_eq!(row, ("http".into(), None));
}

#[tokio::test]
async fn http_task_token_grant_mints_for_the_configured_audience() {
    let broker = broker();
    let task = context();
    let db = TestDb::new().await;
    let mut conn = db.connect().await;
    let store = db.store().await;

    let file = broker
        .mint(
            &store,
            &task,
            None,
            &[http_task_token_grant()],
            &parse("shape"),
            None,
        )
        .await
        .expect("mint");

    let (name, credential) = file
        .grants
        .iter()
        .find_map(|grant| match grant {
            IssuedGrant::Http {
                name, credential, ..
            } => Some((name, credential.as_ref().expect("a credential"))),
            _ => None,
        })
        .expect("an http grant");
    assert_eq!(name, "deskplane");
    assert_eq!(credential.header, "Authorization");
    let value = credential.token.expose();
    let jwt = value.strip_prefix("Bearer ").expect("bearer task token");
    let claims = token_claims(jwt);
    assert_eq!(claims["aud"], json!("deskplane"));
    assert_eq!(claims["operation"], json!("shape"));
    // The task is the token's subject and the token outlives its deadline
    // by the §7.2 grace.
    assert_eq!(
        claims["sub"],
        format!("task:seven30/marrow/marrow/{}", task.workload)
    );
    assert_eq!(
        claims["exp"],
        json!((task.deadline + chrono::Duration::minutes(5)).timestamp())
    );

    let row: (String, Option<String>) = sqlx::query_as(
        "SELECT kind, external_ref FROM grants_issued WHERE workload_id = $1 AND name = 'deskplane'",
    )
    .bind(task.workload.as_str())
    .fetch_one(&mut conn)
    .await
    .expect("row");
    assert_eq!(row, ("http".into(), None));
}

#[tokio::test]
async fn http_grant_without_auth_mints_no_credential() {
    // A broker with no secrets at all: an unauthenticated http grant must
    // not read OpenBao (any read would fail here).
    let broker = broker_with(Arc::new(StaticSecrets::default()));
    let task = context();
    let db = TestDb::new().await;
    let mut conn = db.connect().await;
    let store = db.store().await;

    let file = broker
        .mint(
            &store,
            &task,
            None,
            &[http_unauthenticated_grant()],
            &parse("shape"),
            None,
        )
        .await
        .expect("mint");
    let (name, credential) = file
        .grants
        .iter()
        .find_map(|grant| match grant {
            IssuedGrant::Http {
                name, credential, ..
            } => Some((name, credential)),
            _ => None,
        })
        .expect("an http grant");
    assert_eq!(name, "pagerduty");
    assert!(credential.is_none(), "no auth means no credential");
    let row: (String, Option<String>) = sqlx::query_as(
        "SELECT kind, external_ref FROM grants_issued WHERE workload_id = $1 AND name = 'pagerduty'",
    )
    .bind(task.workload.as_str())
    .fetch_one(&mut conn)
    .await
    .expect("row");
    assert_eq!(
        row,
        ("http".into(), None),
        "the grant is still recorded for revocation"
    );
}

#[tokio::test]
async fn git_grant_without_any_secret_is_rejected() {
    let broker = broker_with(Arc::new(StaticSecrets::new()));
    let task = context();
    let db = TestDb::new().await;
    let store = db.store().await;

    let err = broker
        .mint(
            &store,
            &task,
            None,
            &[git_grant(GitAccess::Read)],
            &parse("shape"),
            None,
        )
        .await
        .expect_err("no secret");
    assert!(err.to_string().contains("token"), "{err}");
}

#[tokio::test]
async fn a_missing_secret_fails_the_mint() {
    let broker = broker();
    let task = context();
    let db = TestDb::new().await;
    let mut conn = db.connect().await;
    let store = db.store().await;
    let mut grant = http_secret_grant();
    let Some(GrantAuth::Secret { secret, .. }) = grant.http.as_mut().unwrap().auth.as_mut() else {
        panic!("expected a secret auth");
    };
    secret.key = "absent".into();

    let err = broker
        .mint(&store, &task, None, &[grant], &parse("shape"), None)
        .await
        .expect_err("missing secret");
    assert!(err.to_string().contains("absent"), "{err}");
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM grants_issued WHERE workload_id = $1")
        .bind(task.workload.as_str())
        .fetch_one(&mut conn)
        .await
        .expect("count");
    assert_eq!(rows, 0, "a failed mint records nothing");
}

/// Decodes the payload segment of the stub-signed token the tests mint.
fn token_claims(token: &str) -> Value {
    let payload = token.split('.').nth(1).expect("payload segment");
    let decoded: Vec<u8> = {
        let mut out = Vec::new();
        let mut buf = 0u32;
        let mut bits = 0u8;
        for byte in payload.bytes() {
            let value = match byte {
                b'A'..=b'Z' => byte - b'A',
                b'a'..=b'z' => byte - b'a' + 26,
                b'0'..=b'9' => byte - b'0' + 52,
                b'-' => 62,
                b'_' => 63,
                _ => continue,
            } as u32;
            buf = (buf << 6) | value;
            bits += 6;
            if bits >= 8 {
                bits -= 8;
                out.push((buf >> bits) as u8);
                buf &= (1 << bits) - 1;
            }
        }
        out
    };
    serde_json::from_slice(&decoded).expect("claims json")
}

#[tokio::test]
async fn mcp_secret_grant_reads_the_declared_secret_and_prefix() {
    let broker = broker();
    let task = context();
    let db = TestDb::new().await;
    let mut conn = db.connect().await;
    let store = db.store().await;

    let file = broker
        .mint(
            &store,
            &task,
            None,
            &[mcp_secret_grant()],
            &parse("shape"),
            None,
        )
        .await
        .expect("mint");

    let mcp = file
        .grants
        .iter()
        .find_map(|grant| match grant {
            IssuedGrant::Mcp {
                name,
                upstream,
                credential,
                tools,
                ..
            } => Some((
                name,
                upstream,
                credential.as_ref().expect("a credential"),
                tools,
            )),
            _ => None,
        })
        .expect("an mcp grant");
    assert_eq!(mcp.0, "web");
    assert_eq!(mcp.1.as_str(), "http://web-mcp.example.svc:8000/mcp");
    assert_eq!(mcp.2.header, "Authorization");
    assert_eq!(mcp.2.token.expose(), format!("Bearer {MCP_SECRET}"));
    assert_eq!(
        mcp.3.as_deref().map(tool_names),
        Some(vec!["browser_open", "browser_scrape"])
    );

    let row: (String, Option<String>) = sqlx::query_as(
        "SELECT kind, external_ref FROM grants_issued WHERE workload_id = $1 AND name = 'web'",
    )
    .bind(task.workload.as_str())
    .fetch_one(&mut conn)
    .await
    .expect("row");
    assert_eq!(row, ("mcp".into(), None));
}

#[tokio::test]
async fn mcp_task_token_grant_mints_for_the_configured_audience() {
    let broker = broker();
    let task = context();
    let db = TestDb::new().await;
    let store = db.store().await;

    let file = broker
        .mint(
            &store,
            &task,
            None,
            &[mcp_task_token_grant()],
            &parse("shape"),
            None,
        )
        .await
        .expect("mint");

    let (name, credential, tools) = file
        .grants
        .iter()
        .find_map(|grant| match grant {
            IssuedGrant::Mcp {
                name,
                credential,
                tools,
                ..
            } => Some((name, credential.as_ref().expect("a credential"), tools)),
            _ => None,
        })
        .expect("an mcp grant");
    assert_eq!(name, "marrow-mcp");
    assert_eq!(credential.header, "Authorization");
    assert!(tools.is_none());
    let value = credential.token.expose();
    let jwt = value.strip_prefix("Bearer ").expect("bearer task token");
    let claims = token_claims(jwt);
    assert_eq!(claims["aud"], json!("marrow-mcp"));
    assert_eq!(claims["operation"], json!("shape"));
}

#[tokio::test]
async fn mcp_grant_without_auth_mints_no_credential() {
    // A broker with no secrets at all: an unauthenticated mcp grant must not
    // read OpenBao (any read would fail here).
    let broker = broker_with(Arc::new(StaticSecrets::default()));
    let task = context();
    let db = TestDb::new().await;
    let mut conn = db.connect().await;
    let store = db.store().await;
    let file = broker
        .mint(
            &store,
            &task,
            None,
            &[mcp_unauthenticated_grant()],
            &parse("ask"),
            None,
        )
        .await
        .expect("mint");
    let (credential, tools) = file
        .grants
        .iter()
        .find_map(|grant| match grant {
            IssuedGrant::Mcp {
                credential, tools, ..
            } => Some((credential, tools)),
            _ => None,
        })
        .expect("an mcp grant");
    assert!(credential.is_none(), "no auth means no credential");
    assert_eq!(
        tools.as_deref().map(tool_names),
        Some(vec!["scrape", "search_web"])
    );
    let row: (String, Option<String>) = sqlx::query_as(
        "SELECT kind, external_ref FROM grants_issued WHERE workload_id = $1 AND name = 'web'",
    )
    .bind(task.workload.as_str())
    .fetch_one(&mut conn)
    .await
    .expect("row");
    assert_eq!(
        row,
        ("mcp".into(), None),
        "the grant is still recorded for revocation"
    );
}

#[tokio::test]
async fn tunnel_grant_mints_task_token_with_audience_and_records_kind_tunnel() {
    let broker = broker();
    let task = context();
    let db = TestDb::new().await;
    let store = db.store().await;
    let mut conn = db.connect().await;

    let file = broker
        .mint(&store, &task, None, &[tunnel_grant()], &parse("ask"), None)
        .await
        .expect("mint tunnel grant");

    let (upstream, token, ports) = file
        .grants
        .iter()
        .find_map(|grant| match grant {
            IssuedGrant::Tunnel {
                upstream,
                token,
                ports,
                ..
            } => Some((upstream, token, ports)),
            _ => None,
        })
        .expect("a tunnel grant");

    assert_eq!(upstream.as_str(), "wss://desktop.home.shdr.ch/api/tunnel");
    assert_eq!(ports.as_deref(), Some(&[5173][..]));
    let claims = token_claims(token.expose());
    assert_eq!(claims["aud"], "deskplane");
    assert_eq!(claims["org"], task.org.as_str());
    // The task is the token's subject: Deskplane keys the session and tunnel on it.
    assert_eq!(
        claims["sub"],
        format!("task:seven30/marrow/marrow/{}", task.workload)
    );

    let row: (String, Option<String>) = sqlx::query_as(
        "SELECT kind, external_ref FROM grants_issued WHERE workload_id = $1 AND name = 'browser-tunnel'",
    )
    .bind(task.workload.as_str())
    .fetch_one(&mut conn)
    .await
    .expect("grants_issued row");
    assert_eq!(row, ("tunnel".into(), None));
}

#[tokio::test]
async fn mint_rejects_a_grant_that_sets_mcp_and_another_kind() {
    let broker = broker();
    let task = context();
    let db = TestDb::new().await;
    let store = db.store().await;
    let mut grant = mcp_secret_grant();
    grant.git = Some(GitGrant {
        repo: "seven30/plan-artifacts".into(),
        access: GitAccess::Read,
        refs: None,
        expected_old_sha: None,
        fast_forward_only: false,
        allow_push_options: None,
    });

    let err = broker
        .mint(&store, &task, None, &[grant], &parse("shape"), None)
        .await
        .expect_err("ambiguous grant");
    assert!(err.to_string().contains("web"), "{err}");
}

/// The names of an mcp grant's tool entries (§9.4).
fn tool_names(tools: &[daimyo_types::tool_policy::McpTool]) -> Vec<&str> {
    tools
        .iter()
        .map(daimyo_types::tool_policy::McpTool::name)
        .collect()
}

#[tokio::test]
async fn terminal_release_preserves_exact_task_identity_and_other_tasks() {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/sessions/release"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&server)
        .await;
    let broker = broker_with_release(
        Arc::new(secrets()),
        Url::parse(&format!("{}/api/sessions/release", server.uri())).unwrap(),
    );
    let db = TestDb::new().await;
    let store = db.store().await;
    let first = context();
    let other = context();
    let actor = daimyo_types::principal::Actor::new(
        "task:seven30/marrow/parent/parent-task",
        Some(daimyo_types::principal::Actor::new("user:shdrch", None)),
    );
    let file = broker
        .mint(
            &store,
            &first,
            None,
            &[http_task_token_grant()],
            &parse("shape"),
            Some(actor),
        )
        .await
        .unwrap();
    broker
        .mint(
            &store,
            &other,
            None,
            &[http_task_token_grant()],
            &parse("shape"),
            None,
        )
        .await
        .unwrap();
    let original = file
        .grants
        .iter()
        .find_map(|g| match g {
            IssuedGrant::Http {
                credential: Some(c),
                ..
            } => Some(c.token.expose()),
            _ => None,
        })
        .unwrap();
    let mut conn = db.connect().await;
    let snapshot: Value =
        sqlx::query_scalar("SELECT claims FROM deskplane_cleanup WHERE workload_id = $1")
            .bind(first.workload.as_str())
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert!(!snapshot.to_string().contains(original));
    // Grant revocation is independent; only the post-teardown cleanup worker releases browsers.
    broker
        .revoke_except_models(&mut conn, &first.workload)
        .await
        .unwrap();
    broker.revoke(&mut conn, &first.workload).await.unwrap();
    assert!(server.received_requests().await.unwrap().is_empty());
    broker
        .cleanup_workload(&store, &first.workload)
        .await
        .unwrap();
    broker
        .cleanup_workload(&store, &first.workload)
        .await
        .unwrap();
    let pending: Vec<String> = sqlx::query_scalar("SELECT workload_id FROM deskplane_cleanup")
        .fetch_all(&mut conn)
        .await
        .unwrap();
    assert_eq!(pending, vec![other.workload.to_string()]);
    let requests = server.received_requests().await.unwrap();
    assert_eq!(requests.len(), 1);
    assert!(
        requests[0].body.is_empty(),
        "owner comes only from authenticated identity"
    );
    let auth = requests[0]
        .headers
        .get("authorization")
        .unwrap()
        .to_str()
        .unwrap();
    let released = token_claims(auth.strip_prefix("Bearer ").unwrap());
    let original = token_claims(original.strip_prefix("Bearer ").unwrap());
    for key in [
        "iss",
        "sub",
        "aud",
        "org",
        "project",
        "agent",
        "revision",
        "operation",
        "trigger",
        "act",
    ] {
        assert_eq!(released[key], original[key], "identity field {key}");
    }
    assert_eq!(released["aud"], "deskplane");
    assert_eq!(released["purpose"], "deskplane-release");
    assert!(original.get("purpose").is_none());
    assert!(released["exp"].as_i64().unwrap() <= Utc::now().timestamp() + 120);
}

#[tokio::test]
async fn failed_release_is_durable_and_sweep_retries_after_crash() {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/sessions/release"))
        .respond_with(ResponseTemplate::new(503).set_body_string("sensitive upstream body"))
        .mount(&server)
        .await;
    let target = Url::parse(&format!("{}/api/sessions/release", server.uri())).unwrap();
    let broker = broker_with_release(Arc::new(secrets()), target.clone());
    let db = TestDb::new().await;
    let store = db.store().await;
    let task = context();
    broker
        .mint(
            &store,
            &task,
            None,
            &[http_task_token_grant()],
            &parse("shape"),
            None,
        )
        .await
        .unwrap();
    let mut conn = db.connect().await;
    broker.revoke(&mut conn, &task.workload).await.unwrap();
    assert!(
        daimyo_store::grants::list_unrevoked_for(&mut conn, &task.workload)
            .await
            .unwrap()
            .is_empty()
    );
    let err = broker
        .cleanup_workload(&store, &task.workload)
        .await
        .unwrap_err()
        .to_string();
    assert!(err.contains("503"));
    assert!(!err.contains("sensitive upstream body"));
    assert!(!err.contains("Bearer"));
    let pending: i64 =
        sqlx::query_scalar("SELECT count(*) FROM deskplane_cleanup WHERE workload_id = $1")
            .bind(task.workload.as_str())
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(pending, 1);
    server.reset().await;
    Mock::given(method("POST"))
        .and(path("/api/sessions/release"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&server)
        .await;
    // Recreate the broker: no retry state may depend on the process or pod.
    // This task has no owner row, exercising the crash/orphan fallback.
    let restarted = Arc::new(broker_with_release(Arc::new(secrets()), target));
    // A second hook before the durable retry deadline must not issue another call.
    restarted
        .cleanup_workload(&store, &task.workload)
        .await
        .unwrap();
    assert!(server.received_requests().await.unwrap().is_empty());
    sqlx::query("UPDATE deskplane_cleanup SET next_attempt_at = now() WHERE workload_id = $1")
        .bind(task.workload.as_str())
        .execute(&mut conn)
        .await
        .unwrap();
    restarted.cleanup_once(&store).await.unwrap();
    restarted.cleanup_once(&store).await.unwrap();
    let pending: i64 = sqlx::query_scalar("SELECT count(*) FROM deskplane_cleanup")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(pending, 0);
    assert_eq!(
        daimyo_broker::DEFAULT_SWEEP_INTERVAL,
        std::time::Duration::from_secs(300)
    );
}

#[tokio::test]
async fn superseding_a_grant_does_not_release_a_live_task() {
    use daimyo_store::tasks::{self, NewTask};
    use daimyo_types::task::TaskState;
    use wiremock::MockServer;
    let server = MockServer::start().await;
    let broker = broker_with_release(
        Arc::new(secrets()),
        Url::parse(&format!("{}/api/sessions/release", server.uri())).unwrap(),
    );
    let db = TestDb::new().await;
    let store = db.store().await;
    let task = context();
    let mut conn = db.connect().await;
    // The task is still running: superseding or revoking a set must not
    // release the browser session its cleanup intent names.
    tasks::insert(
        &mut conn,
        &NewTask {
            id: task_id(&task),
            org: task.org.clone(),
            project: task.project.clone(),
            agent: task.agent.clone(),
            operation: parse("shape"),
            revision: task.revision.clone(),
            state: TaskState::Running,
            input: json!({}),
            trigger: json!({"kind": "api", "by": "user:shdrch"}),
            principal: "user:shdrch".into(),
            act: None,
            deadline: task.deadline,
            session_id: None,
            files: json!([]),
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
    .unwrap();
    let set = broker
        .mint_set(
            &store,
            &task,
            None,
            &[http_task_token_grant()],
            &parse("shape"),
            None,
        )
        .await
        .unwrap();
    broker
        .revoke_set(&mut conn, &task.workload, &set.id)
        .await
        .unwrap();
    broker
        .mint(
            &store,
            &task,
            None,
            &[http_task_token_grant()],
            &parse("shape"),
            None,
        )
        .await
        .unwrap();
    Arc::new(broker).cleanup_once(&store).await.unwrap();
    assert!(server.received_requests().await.unwrap().is_empty());
    let pending: i64 = sqlx::query_scalar(
        "SELECT count(*) FROM deskplane_cleanup WHERE workload_id = $1 AND workload_kind = 'task'",
    )
    .bind(task.workload.as_str())
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(
        pending, 1,
        "terminal cleanup survives grant renewal/revocation"
    );
}

#[tokio::test]
async fn sweep_releases_every_terminal_state_but_not_a_live_task() {
    use daimyo_store::tasks::{self, NewTask};
    use daimyo_types::task::TaskState;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/sessions/release"))
        .respond_with(ResponseTemplate::new(200))
        .mount(&server)
        .await;
    let broker = broker_with_release(
        Arc::new(secrets()),
        Url::parse(&format!("{}/api/sessions/release", server.uri())).unwrap(),
    );
    let db = TestDb::new().await;
    let store = db.store().await;
    let mut conn = db.connect().await;
    let mut terminal_count = 0;
    let mut blocked = None;
    for state in TaskState::ALL {
        let task = context();
        tasks::insert(
            &mut conn,
            &NewTask {
                id: task_id(&task),
                org: task.org.clone(),
                project: task.project.clone(),
                agent: task.agent.clone(),
                operation: parse("shape"),
                revision: task.revision.clone(),
                state,
                input: json!({}),
                trigger: json!({"kind": "api", "by": "user:shdrch"}),
                principal: "user:shdrch".into(),
                act: None,
                deadline: task.deadline,
                session_id: None,
                files: json!([]),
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
        .unwrap();
        if state == TaskState::TimedOut {
            sqlx::query("UPDATE tasks SET backend_handle = '{}'::jsonb WHERE id = $1")
                .bind(task.workload.as_str())
                .execute(&mut conn)
                .await
                .unwrap();
            blocked = Some(task_id(&task));
        }
        let mut grant = http_task_token_grant();
        // The MCP transport uses the same canonical API release contract.
        grant.http = None;
        grant.mcp = Some(McpGrant {
            optional: false,
            on_demand: false,
            url: Url::parse("https://mcp.example.test/mcp").unwrap(),
            auth: Some(GrantAuth::TaskToken {
                audience: "deskplane".into(),
            }),
            tools: None,
            files: None,
            events: None,
        });
        broker
            .mint(&store, &task, None, &[grant], &parse("shape"), None)
            .await
            .unwrap();
        if state.is_terminal() {
            terminal_count += 1;
        }
    }
    let broker = Arc::new(broker);
    broker.cleanup_once(&store).await.unwrap();
    let requests = server.received_requests().await.unwrap();
    assert_eq!(
        requests.len(),
        terminal_count - 1,
        "a terminal state alone must not release while its pod can still create sessions"
    );
    let pending: i64 = sqlx::query_scalar("SELECT count(*) FROM deskplane_cleanup")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(pending, (TaskState::ALL.len() - terminal_count + 1) as i64);
    let blocked = blocked.unwrap();
    sqlx::query("UPDATE tasks SET backend_handle = NULL WHERE id = $1")
        .bind(blocked.as_str())
        .execute(&mut conn)
        .await
        .unwrap();
    broker
        .cleanup_workload(&store, &Workload::Task(blocked))
        .await
        .unwrap();
    assert_eq!(
        server.received_requests().await.unwrap().len(),
        terminal_count
    );
}

#[tokio::test]
async fn cleanup_refuses_plaintext_remote_targets() {
    let broker = broker_with_release(
        Arc::new(secrets()),
        Url::parse("http://deskplane.example.test/api/sessions/release").unwrap(),
    );
    let db = TestDb::new().await;
    let store = db.store().await;
    let err = broker
        .mint(
            &store,
            &context(),
            None,
            &[http_task_token_grant()],
            &parse("shape"),
            None,
        )
        .await
        .unwrap_err();
    assert!(err.to_string().contains("invalid deskplaneReleaseUrl"));
}

#[tokio::test]
async fn cleanup_uses_its_own_pool_when_the_engine_pool_is_exhausted() {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/sessions/release"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&server)
        .await;
    let broker = Arc::new(broker_with_release(
        Arc::new(secrets()),
        Url::parse(&format!("{}/api/sessions/release", server.uri())).unwrap(),
    ));
    let db = TestDb::new().await;
    let store = db.store().await;
    let task = context();
    broker
        .mint(
            &store,
            &task,
            None,
            &[http_task_token_grant()],
            &parse("shape"),
            None,
        )
        .await
        .unwrap();
    // No task or session row: teardown already completed, so the identity is
    // due. Hold every engine connection to prove cleanup uses its own pool.
    let mut held = Vec::new();
    for _ in 0..10 {
        held.push(store.engine_conn().await.expect("engine connection"));
    }
    tokio::time::timeout(
        std::time::Duration::from_secs(5),
        broker.cleanup_once(&store),
    )
    .await
    .expect("cleanup must not wait for an engine-pool connection")
    .unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
    drop(held);
}

#[tokio::test]
async fn concurrent_cleanup_workers_claim_one_release_attempt() {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/sessions/release"))
        .respond_with(ResponseTemplate::new(200).set_delay(std::time::Duration::from_millis(50)))
        .expect(1)
        .mount(&server)
        .await;
    let broker = broker_with_release(
        Arc::new(secrets()),
        Url::parse(&format!("{}/api/sessions/release", server.uri())).unwrap(),
    );
    let db = TestDb::new().await;
    let store = db.store().await;
    let task = context();
    broker
        .mint(
            &store,
            &task,
            None,
            &[http_task_token_grant()],
            &parse("shape"),
            None,
        )
        .await
        .unwrap();
    let (first, second) = tokio::join!(
        broker.cleanup_workload(&store, &task.workload),
        broker.cleanup_workload(&store, &task.workload)
    );
    first.unwrap();
    second.unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn migrated_session_cleanup_releases_with_the_original_task_subject() {
    use daimyo_store::sessions::{self, NewSession};
    use daimyo_types::session::SessionState;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};

    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/sessions/release"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&server)
        .await;
    let broker = Arc::new(broker_with_release(
        Arc::new(secrets()),
        Url::parse(&format!("{}/api/sessions/release", server.uri())).unwrap(),
    ));
    let db = TestDb::new().await;
    let store = db.store().await;
    let session = daimyo_types::ids::SessionId::generate();
    let mut ctx = context();
    ctx.workload = Workload::Session(session.clone());
    ctx.session = Some(session.clone());
    let subject = format!("task:{}/{}/{}/{}", ctx.org, ctx.project, ctx.agent, session);
    let mut conn = db.connect().await;
    sessions::insert(
        &mut conn,
        &NewSession {
            id: session.clone(),
            org: ctx.org.clone(),
            project: ctx.project.clone(),
            agent: ctx.agent.clone(),
            revision: ctx.revision.clone(),
            turn_operation: parse("shape"),
            owner: subject.clone(),
            state: SessionState::Closed,
            idle_ttl_s: 600,
            max_lifetime_s: 3600,
            expires_at: ctx.deadline,
        },
    )
    .await
    .unwrap();
    broker
        .mint(
            &store,
            &ctx,
            None,
            &[http_task_token_grant()],
            &parse("shape"),
            None,
        )
        .await
        .unwrap();

    // Reconstruct the pre-0045 schema and serialized TaskClaims, then exercise
    // the actual migration rather than duplicating its JSON rewrite in Rust.
    sqlx::raw_sql(
        "UPDATE deskplane_cleanup SET claims = (claims - 'workload') || \
             jsonb_build_object('task', workload_id); \
         ALTER TABLE grants_issued DROP CONSTRAINT grants_issued_workload_kind_check, \
             DROP COLUMN workload_kind; \
         ALTER TABLE grants_issued RENAME COLUMN workload_id TO task_id; \
         ALTER INDEX grants_issued_workload_idx RENAME TO grants_issued_task_idx; \
         ALTER TABLE deskplane_cleanup DROP CONSTRAINT deskplane_cleanup_workload_kind_check, \
             DROP COLUMN workload_kind; \
         ALTER TABLE deskplane_cleanup RENAME COLUMN workload_id TO task_id; \
         ALTER TABLE sandboxes DROP CONSTRAINT sandboxes_owner_kind_check;",
    )
    .execute(&mut conn)
    .await
    .unwrap();
    sqlx::raw_sql(include_str!(
        "../../daimyo-store/migrations/0045_workload_identity.sql"
    ))
    .execute(&mut conn)
    .await
    .unwrap();
    let (kind, snapshot): (String, Value) = sqlx::query_as(
        "SELECT workload_kind, claims FROM deskplane_cleanup WHERE workload_id = $1",
    )
    .bind(session.as_str())
    .fetch_one(&mut conn)
    .await
    .unwrap();
    assert_eq!(kind, "session");
    let claims: daimyo_identity::TaskClaims = serde_json::from_value(snapshot).unwrap();
    assert_eq!(claims.workload.kind().as_str(), "task");
    let owner: String = sqlx::query_scalar("SELECT owner FROM sessions WHERE id = $1")
        .bind(session.as_str())
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(owner, subject.replacen("task:", "session:", 1));

    broker.cleanup_once(&store).await.unwrap();
    let requests = server.received_requests().await.unwrap();
    let auth = requests[0]
        .headers
        .get("authorization")
        .unwrap()
        .to_str()
        .unwrap();
    let released = token_claims(auth.strip_prefix("Bearer ").unwrap());
    assert_eq!(released["sub"], subject);
    assert_eq!(released["purpose"], "deskplane-release");
    let pending: i64 = sqlx::query_scalar("SELECT count(*) FROM deskplane_cleanup")
        .fetch_one(&mut conn)
        .await
        .unwrap();
    assert_eq!(pending, 0);
}

#[tokio::test]
async fn closed_session_waits_for_durable_retiring_pod_completion() {
    use daimyo_store::sessions::{self, NewSession};
    use daimyo_types::session::SessionState;
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/sessions/release"))
        .respond_with(ResponseTemplate::new(200))
        .expect(1)
        .mount(&server)
        .await;
    let broker = Arc::new(broker_with_release(
        Arc::new(secrets()),
        Url::parse(&format!("{}/api/sessions/release", server.uri())).unwrap(),
    ));
    let db = TestDb::new().await;
    let store = db.store().await;
    let session = daimyo_types::ids::SessionId::generate();
    let mut session_context = context();
    // A session pod's grants name the session, not a turn: cleanup waits on the
    // session row and its pod handles.
    session_context.workload = Workload::Session(session.clone());
    session_context.session = Some(session.clone());
    let mut conn = db.connect().await;
    sessions::insert(
        &mut conn,
        &NewSession {
            id: session.clone(),
            org: session_context.org.clone(),
            project: session_context.project.clone(),
            agent: session_context.agent.clone(),
            revision: session_context.revision.clone(),
            turn_operation: parse("shape"),
            owner: "user:shdrch".into(),
            state: SessionState::Closed,
            idle_ttl_s: 600,
            max_lifetime_s: 3600,
            expires_at: session_context.deadline,
        },
    )
    .await
    .unwrap();
    let handle = json!({"pod": "session-test"});
    sessions::set_pod_handle(&mut conn, &session, Some(&handle))
        .await
        .unwrap();
    broker
        .mint(
            &store,
            &session_context,
            None,
            &[http_task_token_grant()],
            &parse("shape"),
            None,
        )
        .await
        .unwrap();
    broker.cleanup_once(&store).await.unwrap();
    assert!(server.received_requests().await.unwrap().is_empty());
    assert_eq!(
        sessions::take_pod_handle(&mut conn, &session)
            .await
            .unwrap(),
        Some(handle.clone())
    );
    assert_eq!(
        sessions::retiring_pod(&mut conn, &session).await.unwrap(),
        Some(handle.clone())
    );
    // The public handle is already NULL during workspace save and a failed finish.
    broker.cleanup_once(&store).await.unwrap();
    assert!(server.received_requests().await.unwrap().is_empty());
    sessions::clear_finished_closed_pod(&mut conn, &session, &json!({"pod": "other"}))
        .await
        .unwrap();
    assert!(
        sessions::retiring_pod(&mut conn, &session)
            .await
            .unwrap()
            .is_some()
    );
    sessions::clear_finished_closed_pod(&mut conn, &session, &handle)
        .await
        .unwrap();
    broker.cleanup_once(&store).await.unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 1);
}

#[tokio::test]
async fn remint_during_release_preserves_new_cleanup_generation() {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};
    let server = MockServer::start().await;
    // The second mint must land while the release is in flight; a starved CI
    // runner can take longer than 100 ms to mint, so hold the release longer.
    Mock::given(method("POST"))
        .and(path("/api/sessions/release"))
        .respond_with(ResponseTemplate::new(200).set_delay(std::time::Duration::from_secs(2)))
        .mount(&server)
        .await;
    let broker = Arc::new(broker_with_release(
        Arc::new(secrets()),
        Url::parse(&format!("{}/api/sessions/release", server.uri())).unwrap(),
    ));
    let db = TestDb::new().await;
    let store = db.store().await;
    let task = context();
    broker
        .mint(
            &store,
            &task,
            None,
            &[http_task_token_grant()],
            &parse("shape"),
            None,
        )
        .await
        .unwrap();
    let pending = {
        let broker = broker.clone();
        let store = store.share();
        let workload = task.workload.clone();
        tokio::spawn(async move { broker.cleanup_workload(&store, &workload).await })
    };
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        while server.received_requests().await.unwrap().is_empty() {
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap();
    broker
        .mint(
            &store,
            &task,
            None,
            &[http_task_token_grant()],
            &parse("shape"),
            None,
        )
        .await
        .unwrap();
    pending.await.unwrap().unwrap();
    let mut conn = db.connect().await;
    let generation: i64 =
        sqlx::query_scalar("SELECT generation FROM deskplane_cleanup WHERE workload_id = $1")
            .bind(task.workload.as_str())
            .fetch_one(&mut conn)
            .await
            .unwrap();
    assert_eq!(generation, 2);
    broker
        .cleanup_workload(&store, &task.workload)
        .await
        .unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 2);
}

#[tokio::test]
async fn permanent_release_errors_park_identity_without_losing_recovery_state() {
    use wiremock::matchers::{method, path};
    use wiremock::{Mock, MockServer, ResponseTemplate};
    let server = MockServer::start().await;
    Mock::given(method("POST"))
        .and(path("/api/sessions/release"))
        .respond_with(ResponseTemplate::new(403))
        .expect(3)
        .mount(&server)
        .await;
    let broker = broker_with_release(
        Arc::new(secrets()),
        Url::parse(&format!("{}/api/sessions/release", server.uri())).unwrap(),
    );
    let db = TestDb::new().await;
    let store = db.store().await;
    let task = context();
    broker
        .mint(
            &store,
            &task,
            None,
            &[http_task_token_grant()],
            &parse("shape"),
            None,
        )
        .await
        .unwrap();
    let mut conn = db.connect().await;
    for _ in 0..3 {
        sqlx::query("UPDATE deskplane_cleanup SET next_attempt_at = now() WHERE workload_id = $1")
            .bind(task.workload.as_str())
            .execute(&mut conn)
            .await
            .unwrap();
        assert!(
            broker
                .cleanup_workload(&store, &task.workload)
                .await
                .is_err()
        );
    }
    let parked: bool = sqlx::query_scalar("SELECT next_attempt_at = 'infinity'::timestamptz FROM deskplane_cleanup WHERE workload_id = $1")
        .bind(task.workload.as_str()).fetch_one(&mut conn).await.unwrap();
    assert!(parked);
    broker
        .cleanup_workload(&store, &task.workload)
        .await
        .unwrap();
    assert_eq!(server.received_requests().await.unwrap().len(), 3);
}

/// Regression for provider waits exhausting the engine pool: more mints than
/// the old pool's ten connections pause inside the secret provider after each
/// has recorded a model key. An unrelated engine query must still complete;
/// when the provider then fails, every model key is deleted and its row is
/// left revoked rather than open.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn concurrent_secret_waits_do_not_exhaust_engine_pool_and_roll_back_model_rows() {
    const CONCURRENT_MINTS: usize = 11;

    let entered = Arc::new(tokio::sync::Barrier::new(CONCURRENT_MINTS + 1));
    let release = Arc::new(tokio::sync::Barrier::new(CONCURRENT_MINTS + 1));
    let models = Arc::new(RecordingModels::default());
    let provider = Arc::new(PausedSecrets {
        entered: entered.clone(),
        release: release.clone(),
    });
    let broker = Arc::new(broker_with_providers(models.clone(), provider));
    let db = TestDb::new().await;
    let store = db.store().await;
    let contexts: Vec<MintContext> = (0..CONCURRENT_MINTS).map(|_| context()).collect();
    let workload_ids: Vec<String> = contexts
        .iter()
        .map(|task| task.workload.as_str().to_owned())
        .collect();
    let handles: Vec<_> = contexts
        .into_iter()
        .map(|task| {
            let broker = broker.clone();
            let store = store.share();
            tokio::spawn(async move {
                let operation = parse("shape");
                broker
                    .mint(
                        &store,
                        &task,
                        None,
                        &[model_grant(), http_secret_grant()],
                        &operation,
                        None,
                    )
                    .await
            })
        })
        .collect();

    tokio::time::timeout(std::time::Duration::from_secs(5), entered.wait())
        .await
        .expect("every mint reaches the paused secret provider");
    tokio::time::timeout(std::time::Duration::from_secs(5), async {
        let mut conn = store.engine_conn().await.expect("engine connection");
        let selected: i32 = sqlx::query_scalar("SELECT 1")
            .fetch_one(&mut *conn)
            .await
            .expect("unrelated engine query");
        assert_eq!(selected, 1);
    })
    .await
    .expect("an unrelated engine query completes while secret reads are paused");
    release.wait().await;

    for handle in handles {
        let err = handle
            .await
            .expect("mint task")
            .expect_err("the released secret provider fails the mint");
        assert!(
            err.to_string()
                .contains("provider unavailable after release"),
            "{err}"
        );
    }

    let deleted = models.deleted();
    assert_eq!(
        deleted.len(),
        CONCURRENT_MINTS,
        "rollback deletes every model key once: {deleted:?}"
    );
    let deleted: std::collections::BTreeSet<&String> = deleted.iter().collect();
    let expected_deleted: std::collections::BTreeSet<String> = (0..CONCURRENT_MINTS)
        .map(|id| format!("model-key-{id}"))
        .collect();
    let expected_deleted: std::collections::BTreeSet<&String> = expected_deleted.iter().collect();
    assert_eq!(deleted, expected_deleted);

    let mut conn = db.connect().await;
    let (total, open, revoked_models): (i64, i64, i64) = sqlx::query_as(
        "SELECT count(*)::bigint, \
                count(*) FILTER (WHERE revoked_at IS NULL)::bigint, \
                count(*) FILTER (WHERE kind = 'model' AND revoked_at IS NOT NULL)::bigint \
         FROM grants_issued WHERE workload_id = ANY($1::text[])",
    )
    .bind(&workload_ids)
    .fetch_one(&mut conn)
    .await
    .expect("grant rows");
    assert_eq!(
        total, CONCURRENT_MINTS as i64,
        "one recorded model row per mint"
    );
    assert_eq!(open, 0, "rollback leaves no grant unrevoked");
    assert_eq!(
        revoked_models, CONCURRENT_MINTS as i64,
        "rollback marks every preceding model row revoked"
    );
}
