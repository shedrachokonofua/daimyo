//! Git, http and mcp grant minting against a static secret store and a fresh database.
//!
//! Needs the dev stack: `task dev:up`, then
//! `DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo cargo test -p daimyo-broker`.

use std::sync::Arc;

use async_trait::async_trait;
use chrono::Utc;
use daimyo_identity::{Signer, SignerError};
use daimyo_store::Store;
use daimyo_types::contract::TaskContext;
use daimyo_types::crd::{
    GitAccess, GitGrant, GrantAuth, GrantSpec, HeaderRef, HttpGrant, McpGrant, SecretRef,
    TunnelAuth, TunnelGrant,
};
use daimyo_types::grants::IssuedGrant;
use daimyo_types::ids::{AgentName, OrgName, ProjectName, RevisionId, TaskId};
use daimyo_types::task::{TriggerInfo, TriggerKind};
use serde_json::{Value, json};
use sqlx::Connection;
use sqlx::postgres::PgConnection;
use url::Url;

use daimyo_broker::{Broker, BrokerConfig};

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

fn context() -> TaskContext {
    TaskContext {
        id: TaskId::generate(),
        org: parse::<OrgName>("seven30"),
        project: parse::<ProjectName>("marrow"),
        agent: parse::<AgentName>("marrow"),
        revision: parse::<RevisionId>("r-1"),
        config_version: 7,
        deadline: Utc::now() + chrono::Duration::minutes(30),
        trigger: TriggerInfo::new(TriggerKind::Api, "user:shdrch"),
        session: None,
        resume: None,
    }
}

fn git_grant(access: GitAccess) -> GrantSpec {
    GrantSpec {
        name: "plan-artifacts".into(),
        model: None,
        git: Some(GitGrant {
            repo: "seven30/plan-artifacts".into(),
            access,
        }),
        http: None,
        mcp: None,
        s3: None,
        tunnel: None,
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
        }),
        mcp: None,
        s3: None,
        tunnel: None,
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
        }),
        mcp: None,
        s3: None,
        tunnel: None,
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
        }),
        mcp: None,
        s3: None,
        tunnel: None,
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
        }),
        s3: None,
        tunnel: None,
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
            url: Url::parse("http://marrow-mcp.marrow.svc:8100/mcp").unwrap(),
            auth: Some(GrantAuth::TaskToken {
                audience: "marrow-mcp".into(),
            }),
            tools: None,
        }),
        s3: None,
        tunnel: None,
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
            url: Url::parse("http://web-mcp.example.svc:8000/mcp").unwrap(),
            auth: None,
            tools: Some(vec!["scrape".into(), "search_web".into()]),
        }),
        s3: None,
        tunnel: None,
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
    let models = Arc::new(daimyo_broker::LiteLlm::new(
        Url::parse("http://127.0.0.1:9").unwrap(),
        daimyo_types::grants::SecretString::new("unused"),
    ));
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
        "SELECT kind, external_ref FROM grants_issued WHERE task_id = $1 AND name = 'plan-artifacts'",
    )
    .bind(task.id.as_str())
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
        "SELECT kind, external_ref FROM grants_issued WHERE task_id = $1 AND name = 'gitlab-issues'",
    )
    .bind(task.id.as_str())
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
        format!("task:seven30/marrow/marrow/{}", task.id)
    );
    assert_eq!(
        claims["exp"],
        json!((task.deadline + chrono::Duration::minutes(5)).timestamp())
    );

    let row: (String, Option<String>) = sqlx::query_as(
        "SELECT kind, external_ref FROM grants_issued WHERE task_id = $1 AND name = 'deskplane'",
    )
    .bind(task.id.as_str())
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
        "SELECT kind, external_ref FROM grants_issued WHERE task_id = $1 AND name = 'pagerduty'",
    )
    .bind(task.id.as_str())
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
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM grants_issued WHERE task_id = $1")
        .bind(task.id.as_str())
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
        "SELECT kind, external_ref FROM grants_issued WHERE task_id = $1 AND name = 'web'",
    )
    .bind(task.id.as_str())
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
        "SELECT kind, external_ref FROM grants_issued WHERE task_id = $1 AND name = 'web'",
    )
    .bind(task.id.as_str())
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
        format!("task:seven30/marrow/marrow/{}", task.id)
    );

    let row: (String, Option<String>) = sqlx::query_as(
        "SELECT kind, external_ref FROM grants_issued WHERE task_id = $1 AND name = 'browser-tunnel'",
    )
    .bind(task.id.as_str())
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
