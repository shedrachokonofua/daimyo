//! Git and http grant minting against a static secret store and a fresh database.
//!
//! Needs the dev stack: `task dev:up`, then
//! `DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo cargo test -p daimyo-broker`.

use std::sync::Arc;

use async_trait::async_trait;
use chrono::Utc;
use daimyo_identity::{Signer, SignerError};
use daimyo_store::Store;
use daimyo_types::contract::RunContext;
use daimyo_types::crd::{GitAccess, GitGrant, GrantSpec, HeaderRef, HttpGrant, SecretRef};
use daimyo_types::grants::IssuedGrant;
use daimyo_types::ids::{AgentName, OrgName, ProjectName, RevisionId, RunId};
use daimyo_types::run::{TriggerInfo, TriggerKind};
use serde_json::{Value, json};
use sqlx::Connection;
use sqlx::postgres::PgConnection;
use url::Url;

use daimyo_broker::{Broker, BrokerConfig};

/// The org's GitLab bot token the tests plant in the secret store.
const GITLAB_TOKEN: &str = "glpat-bot-token";

/// The http grant's secret the tests plant in the secret store.
const HTTP_TOKEN: &str = "issues-token";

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

/// Swaps the database segment of a `postgres://user:pass@host:port/db` URL.
fn replace_database(url: &str, database: &str) -> String {
    match url.rsplit_once('/') {
        Some((prefix, _)) => format!("{prefix}/{database}"),
        None => url.to_owned(),
    }
}

/// A migrated test database, dropped when the test ends so runs never leak one.
struct TestDb {
    admin_url: String,
    name: String,
}

impl TestDb {
    /// Creates and migrates a fresh database.
    async fn new() -> Self {
        let admin_url = base_url();
        let name = format!("daimyo_test_{}", RunId::generate().as_str().to_lowercase());
        let mut conn = PgConnection::connect(&admin_url).await.expect("connect");
        sqlx::query(sqlx::AssertSqlSafe(format!("CREATE DATABASE {name}")))
            .execute(&mut conn)
            .await
            .expect("create database");
        conn.close().await.expect("close");
        let url = replace_database(&admin_url, &name);
        Store::migrate(&url).await.expect("migrate");
        Self { admin_url, name }
    }

    /// The database's URL, as the owner role.
    fn url(&self) -> String {
        replace_database(&self.admin_url, &self.name)
    }

    /// A connection to the test database.
    async fn connect(&self) -> PgConnection {
        PgConnection::connect(&self.url())
            .await
            .expect("connect test db")
    }
}

impl Drop for TestDb {
    fn drop(&mut self) {
        // Dropping needs its own connection: the test's are already gone.
        let admin_url = self.admin_url.clone();
        let name = self.name.clone();
        std::thread::spawn(move || {
            let runtime = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime");
            runtime.block_on(async move {
                let Ok(mut conn) = PgConnection::connect(&admin_url).await else {
                    return;
                };
                let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
                    "SELECT pg_terminate_backend(pid) FROM pg_stat_activity WHERE datname = '{name}'"
                )))
                .execute(&mut conn)
                .await;
                let _ = sqlx::query(sqlx::AssertSqlSafe(format!(
                    "DROP DATABASE IF EXISTS {name}"
                )))
                .execute(&mut conn)
                .await;
            });
        });
    }
}

fn parse<T: std::str::FromStr>(value: &str) -> T
where
    T::Err: std::fmt::Debug,
{
    value.parse().expect("valid name")
}

fn context() -> RunContext {
    RunContext {
        id: RunId::generate(),
        org: parse::<OrgName>("seven30"),
        project: parse::<ProjectName>("marrow"),
        agent: parse::<AgentName>("marrow"),
        revision: parse::<RevisionId>("r-1"),
        config_version: 7,
        deadline: Utc::now() + chrono::Duration::minutes(30),
        trigger: TriggerInfo::new(TriggerKind::Api, "user:shdrch"),
        session: None,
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
    }
}

fn http_grant() -> GrantSpec {
    GrantSpec {
        name: "gitlab-issues".into(),
        model: None,
        git: None,
        http: Some(HttpGrant {
            base_url: Url::parse("https://gitlab.home.shdr.ch/api/v4").unwrap(),
            path_prefixes: vec!["/projects/seven30%2Fbrink/issues".into()],
            secret: SecretRef {
                path: "orgs/seven30/gitlab".into(),
                key: "issues".into(),
            },
            header: HeaderRef {
                name: "PRIVATE-TOKEN".into(),
            },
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
}

fn broker() -> Broker {
    broker_with(Arc::new(secrets()))
}

fn broker_with(secrets: Arc<StaticSecrets>) -> Broker {
    let models = Arc::new(daimyo_broker::LiteLlm::new(
        Url::parse("http://127.0.0.1:9").unwrap(),
        daimyo_types::grants::SecretString::new("unused"),
    ));
    let issuer = Arc::new(daimyo_identity::RunTokenIssuer::new(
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
    let run = context();
    let db = TestDb::new().await;
    let mut conn = db.connect().await;

    let file = broker
        .mint(
            &mut conn,
            &run,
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
        "SELECT kind, external_ref FROM grants_issued WHERE run_id = $1 AND name = 'plan-artifacts'",
    )
    .bind(run.id.as_str())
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
    let run = context();
    let db = TestDb::new().await;
    let mut conn = db.connect().await;

    let file = broker
        .mint(&mut conn, &run, &[http_grant()], &parse("shape"), None)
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
                header,
                token,
            } => Some((name, upstream, path_prefixes, header, token)),
            _ => None,
        })
        .expect("an http grant");
    assert_eq!(http.0, "gitlab-issues");
    assert_eq!(http.1.as_str(), "https://gitlab.home.shdr.ch/api/v4");
    assert_eq!(http.2, &["/projects/seven30%2Fbrink/issues".to_owned()]);
    assert_eq!(http.3, "PRIVATE-TOKEN");
    assert_eq!(http.4.expose(), HTTP_TOKEN);

    let row: (String, Option<String>) = sqlx::query_as(
        "SELECT kind, external_ref FROM grants_issued WHERE run_id = $1 AND name = 'gitlab-issues'",
    )
    .bind(run.id.as_str())
    .fetch_one(&mut conn)
    .await
    .expect("row");
    assert_eq!(row, ("http".into(), None));
}

#[tokio::test]
async fn git_grant_without_any_secret_is_rejected() {
    let broker = broker_with(Arc::new(StaticSecrets::new()));
    let run = context();
    let db = TestDb::new().await;
    let mut conn = db.connect().await;

    let err = broker
        .mint(
            &mut conn,
            &run,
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
    let run = context();
    let db = TestDb::new().await;
    let mut conn = db.connect().await;
    let mut grant = http_grant();
    grant.http.as_mut().unwrap().secret.key = "absent".into();

    let err = broker
        .mint(&mut conn, &run, &[grant], &parse("shape"), None)
        .await
        .expect_err("missing secret");
    assert!(err.to_string().contains("absent"), "{err}");
    let rows: i64 = sqlx::query_scalar("SELECT count(*) FROM grants_issued WHERE run_id = $1")
        .bind(run.id.as_str())
        .fetch_one(&mut conn)
        .await
        .expect("count");
    assert_eq!(rows, 0, "a failed mint records nothing");
}
