//! Canary endpoint integration tests (§15.3, M5 Task D).
//!
//! These need the dev stack: `task dev:up`, then
//! `DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo
//! cargo test -p daimyo-engine --test canary`. Each test copies a migrated
//! database from the template.
//!
//! `daimyo-config` already proves the boundary draws of
//! `resolve_endpoint` with seeded RNGs (weight 0 never selects the canary,
//! 100 always does). These tests drive the whole admission path with the
//! system RNG instead: an `Agent.spec.endpoints.canary {revision, weight}`
//! pair is upserted, and every task `Admission::create_task` returns pins the
//! revision the weight dictates — the task view reports which revision ran.
mod support;

use std::sync::Arc;
use std::time::Duration;

use async_trait::async_trait;
use daimyo_broker::{Broker, BrokerConfig, ModelKeyRequest, ModelKeys, StaticSecrets};
use daimyo_config::CompiledOperation;
use daimyo_engine::{Admission, AuthzSource, CreateTask, EngineConfig, EngineDeps};
use daimyo_identity::{LocalSigner, Signer, TaskTokenIssuer};
use daimyo_launcher::FakeBackend;
use daimyo_store::Store;
use daimyo_types::crd::{ConfigRef, GrantSpec, ModelGrant, Resources};
use daimyo_types::grants::SecretString;
use daimyo_types::ids::{AgentName, OperationName, OrgName, ProjectName, RevisionId};
use daimyo_types::principal::Principal;
use daimyo_types::problem::Problem;
use daimyo_types::task::{TriggerInfo, TriggerKind};
use serde_json::json;
use sqlx::Connection;
use sqlx::postgres::PgConnection;
use url::Url;

/// The org every test runs in.
const ORG: &str = "seven30";
/// The project the canary agent belongs to.
const PROJECT: &str = "marrow";
/// The agent whose stable and canary revisions the tests split.
const AGENT: &str = "marrow";

/// The maintenance database URL; tests create their own database inside it.
fn base_url() -> String {
    std::env::var("DAIMYO_TEST_DATABASE_URL").unwrap_or_else(|_| {
        panic!(
            "DAIMYO_TEST_DATABASE_URL is not set; start the dev stack with \
             `task dev:up` and export DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo"
        )
    })
}

/// Rewrites a `postgres://user:pass@host:port/db` URL for another role and database.
fn url_for(base: &str, role: &str, database: &str) -> String {
    let (scheme, rest) = base.split_once("://").expect("url with scheme");
    let (creds, tail) = rest.split_once('@').expect("url with credentials");
    let password = creds.split_once(':').map(|(_, p)| p).unwrap_or("daimyo");
    let (hostport, _) = tail.split_once('/').unwrap_or((tail, ""));
    format!("{scheme}://{role}:{password}@{hostport}/{database}")
}

/// One test's database, admission wiring and seed data.
struct Harness {
    _cleanup: support::CleanupFixture,
    // Owns the test database: dropped (and the database with it) when the
    // test ends.
    _db: daimyo_store::TestDatabase,
    owner_url: String,
    admission: Admission,
    org: OrgName,
    project: ProjectName,
}

/// A model gateway that answers but never spends.
struct StaticKeys;

#[async_trait]
impl ModelKeys for StaticKeys {
    async fn create(&self, _req: ModelKeyRequest) -> daimyo_broker::Result<(String, SecretString)> {
        Ok(("key-canary".to_owned(), SecretString::new("sk-test")))
    }

    async fn delete(&self, _key_id: &str) -> daimyo_broker::Result<()> {
        Ok(())
    }

    async fn spend(&self, _key_id: &str) -> daimyo_broker::Result<Option<f64>> {
        Ok(Some(0.01))
    }
    async fn user_spend(&self, _user_id: &str) -> daimyo_broker::Result<Option<f64>> {
        Ok(None)
    }
}

/// The baseline authorizer; the tests load no `Policy` resources.
struct BaselineAuthz(Arc<daimyo_authz::Authorizer>);

#[async_trait]
impl AuthzSource for BaselineAuthz {
    async fn authorizer(&self, _org: &OrgName) -> Result<Arc<daimyo_authz::Authorizer>, Problem> {
        Ok(self.0.clone())
    }
}

impl Harness {
    /// Copies a migrated database, seeds the org, the agent and both revisions.
    async fn new() -> Self {
        // `TestDatabase` is already migrated (copied from the template); only
        // connect and seed. The guard drops the database when the test ends.
        let db = daimyo_store::TestDatabase::create(&base_url())
            .await
            .expect("create test database");
        let owner_url = db.url.clone();
        let db_name = owner_url.rsplit('/').next().unwrap_or("daimyo").to_owned();
        let store = Store::connect(&url_for(&owner_url, "daimyo_api", &db_name), &owner_url)
            .await
            .expect("connect");
        let db = db.with_pools(&store);
        let org = OrgName::new(ORG).unwrap();
        let project = ProjectName::new(PROJECT).unwrap();

        let spec = json!({
            "issuers": [],
            "namespaces": { "config": "org-seven30", "tasks": "seven30-tasks" },
            "quotas": { "concurrentTasks": 50 },
            "budget": {},
            "storage": { "bucket": "daimyo-seven30" },
            "secrets": { "openbaoPath": "orgs/seven30" },
            "webhooks": [],
        });
        let mut conn = PgConnection::connect(&owner_url).await.expect("connect");
        daimyo_store::orgs::upsert(&mut conn, ORG, &spec, 1)
            .await
            .expect("org");
        seed_revisions(&mut conn, &org).await;
        conn.close().await.expect("close");

        let cleanup = support::CleanupFixture::new(
            support::cleanup_enabled(),
            Arc::new(std::sync::atomic::AtomicBool::new(false)),
        )
        .await;
        let signer: Arc<dyn Signer> = Arc::new(LocalSigner::generate([org.clone()]));
        let issuer = Arc::new(TaskTokenIssuer::new(
            Url::parse("https://daimyo.test").expect("url"),
            signer,
        ));
        let broker = Arc::new(Broker::new(
            Arc::new(StaticKeys),
            issuer,
            cleanup.configure(BrokerConfig::new(
                Url::parse("http://litellm.test").expect("url"),
                Url::parse("http://daimyo.test").expect("url"),
                Url::parse("http://git.test").expect("url"),
            )),
            Arc::new(StaticSecrets::new()),
        ));
        cleanup.start_worker(broker.clone(), store.share());
        let authorizer = Arc::new(daimyo_authz::Authorizer::new(&[]).expect("baseline loads"));
        let cfg = EngineConfig {
            replica_id: format!("canary-{}", ulid::Ulid::generate()),
            poll_interval: Duration::from_millis(20),
            ..EngineConfig::default()
        };
        let search = daimyo_engine::postgres_search_backend(store.share(), broker.clone(), &cfg);
        let deps = Arc::new(EngineDeps {
            store: store.share(),
            live: None,
            backend: Arc::new(FakeBackend::new()),
            broker,
            archive: None,
            metrics: daimyo_engine::Metrics::new(),
            a2a_http: reqwest::Client::new(),
            authz: Arc::new(BaselineAuthz(authorizer)),
            cfg,
            sandbox: None,
            workflow: None,
            search,
        });
        Self {
            _cleanup: cleanup,
            _db: db,
            owner_url,
            admission: Admission::new(deps),
            org,
            project,
        }
    }

    /// The principal every test acts as.
    fn principal(&self) -> Principal {
        Principal::User {
            org: self.org.clone(),
            id: "shdrch".to_owned(),
            groups: Vec::new(),
        }
    }

    /// A create request for the agent under test.
    fn request(&self) -> CreateTask {
        CreateTask {
            memory: Vec::new(),
            org: self.org.clone(),
            project: self.project.clone(),
            agent: AgentName::new(AGENT).unwrap(),
            operation: OperationName::new("say").unwrap(),
            input: json!({"opportunity": "0550"}),
            endpoint: None,
            idempotency_key: ulid::Ulid::generate().to_string(),
            trigger: TriggerInfo::new(TriggerKind::Api, "user:shdrch"),
            deadline: None,
            request_id: None,
            files: Vec::new(),
            outcome: None,
            background: false,
            parent_tool_call_id: None,
            model: None,
            reasoning_effort: None,
            ..Default::default()
        }
    }

    /// Admits `count` tasks and returns the revisions their views pin.
    async fn admitted_revisions(&self, count: usize) -> Vec<String> {
        let principal = self.principal();
        let mut revisions = Vec::with_capacity(count);
        for _ in 0..count {
            let view = self
                .admission
                .create_task(&principal, &self.request())
                .await
                .expect("the task is admitted");
            revisions.push(view.revision.to_string());
        }
        revisions
    }

    /// Points the agent's `stable` endpoint at the canary with `weight`.
    async fn set_canary(&self, weight: i32) {
        let mut conn = PgConnection::connect(&self.owner_url)
            .await
            .expect("connect");
        daimyo_store::endpoints::upsert(
            &mut conn,
            ORG,
            AGENT,
            "stable",
            "r-1",
            Some("r-2"),
            Some(weight),
        )
        .await
        .expect("endpoint");
        conn.close().await.expect("close");
    }
}

/// Seeds the agent with two ready revisions and a `stable` endpoint on `r-1`.
///
/// The two revisions differ only in their config bundle contents, which is
/// what an evaluation compares (§15.3); their content hashes are distinct.
async fn seed_revisions(conn: &mut PgConnection, org: &OrgName) {
    daimyo_store::agents::upsert(
        conn,
        org.as_str(),
        PROJECT,
        AGENT,
        &json!({}),
        1,
        daimyo_store::mirror::Origin::Crd,
    )
    .await
    .expect("agent");
    for (id, config_contents, hash) in [
        ("r-1", json!({"prompt": "be useful"}), "hash-stable"),
        ("r-2", json!({"prompt": "be sharper"}), "hash-canary"),
    ] {
        let compiled = daimyo_config::CompiledRevision {
            requirements: Vec::new(),
            session_machine: None,
            trust: Default::default(),
            image: "registry.gitlab.home.shdr.ch/seven30/marrow@sha256:4f".to_owned(),
            harness: None,
            harness_image_custom: false,
            tool_policies: None,
            contract: "v1".to_owned(),
            operations: vec![CompiledOperation {
                name: OperationName::new("say").unwrap(),
                input_schema: json!({"type": "object"}),
                output_schema: json!({"type": "object", "required": ["echo"]}),
                deadline: None,
            }],
            resources: Resources {
                cpu: "1".to_owned(),
                memory: "2Gi".to_owned(),
                workspace: "4Gi".to_owned(),
                requests: None,
            },
            grants: vec![GrantSpec {
                name: "models".to_owned(),
                model: Some(ModelGrant {
                    models: vec!["marrow-author".to_owned()],
                    budget_usd: Some(5.0),
                    gateway: false,
                }),
                git: None,
                http: None,
                mcp: None,
                s3: None,
                tunnel: None,
                kubernetes: None,
            }],
            sandboxes: Vec::new(),
            calls: Vec::new(),
            durability: None,
            config: Some(ConfigRef {
                bundle: "marrow".to_owned(),
                version: 7,
            }),
            config_contents,
            content_hash: hash.to_owned(),
            memory: Vec::new(),
            mounts: Vec::new(),
            git_author: None,
        };
        let compiled = serde_json::to_value(&compiled).expect("compiled revision serializes");
        daimyo_store::revisions::insert(conn, org.as_str(), AGENT, id, hash, &compiled)
            .await
            .expect("revision");
        daimyo_store::revisions::set_ready(conn, org.as_str(), AGENT, id, true, &json!([]))
            .await
            .expect("ready");
    }
    daimyo_store::endpoints::upsert(conn, org.as_str(), AGENT, "stable", "r-1", None, None)
        .await
        .expect("endpoint");
}

#[tokio::test]
async fn weight_100_routes_every_new_task_to_the_canary() {
    let harness = Harness::new().await;
    harness.set_canary(100).await;

    let revisions = harness.admitted_revisions(8).await;
    assert!(
        revisions.iter().all(|revision| revision == "r-2"),
        "weight 100 must pin the canary revision for every task, got {revisions:?}"
    );
}

#[tokio::test]
async fn weight_0_routes_no_new_task_to_the_canary() {
    let harness = Harness::new().await;
    harness.set_canary(0).await;

    let revisions = harness.admitted_revisions(8).await;
    assert!(
        revisions.iter().all(|revision| revision == "r-1"),
        "weight 0 must pin the stable revision for every task, got {revisions:?}"
    );
}

#[tokio::test]
async fn the_task_view_reports_which_revision_ran() {
    let harness = Harness::new().await;
    harness.set_canary(100).await;

    let principal = harness.principal();
    let view = harness
        .admission
        .create_task(&principal, &harness.request())
        .await
        .expect("the task is admitted");
    assert_eq!(view.revision, RevisionId::new("r-2").unwrap());
    assert_eq!(view.agent.as_str(), AGENT);
    assert_eq!(view.org.as_str(), ORG);

    // The stored row pins the same revision the view reports.
    let mut conn = PgConnection::connect(&harness.owner_url)
        .await
        .expect("connect");
    let row = daimyo_store::tasks::get(&mut conn, &view.id)
        .await
        .expect("get")
        .expect("row");
    conn.close().await.expect("close");
    assert_eq!(row.revision, "r-2");

    // A read through admission agrees (§14.1: the task document carries the revision).
    let read = harness
        .admission
        .get(&principal, &view.id)
        .await
        .expect("read");
    assert_eq!(read.revision, view.revision);
}

#[tokio::test]
async fn a_canary_without_weight_changes_nothing() {
    let harness = Harness::new().await;
    // The seeded endpoint has no canary; a weightless extra endpoint named
    // `canary` must not disturb the stable routing (§15.3).
    let mut conn = PgConnection::connect(&harness.owner_url)
        .await
        .expect("connect");
    daimyo_store::endpoints::upsert(&mut conn, ORG, AGENT, "canary", "r-2", None, None)
        .await
        .expect("endpoint");
    conn.close().await.expect("close");

    let revisions = harness.admitted_revisions(4).await;
    assert!(
        revisions.iter().all(|revision| revision == "r-1"),
        "a canary endpoint without a weight is never selected, got {revisions:?}"
    );
}

#[tokio::test]
async fn an_unready_canary_falls_back_to_the_stable_revision() {
    let harness = Harness::new().await;
    let mut conn = PgConnection::connect(&harness.owner_url)
        .await
        .expect("connect");
    daimyo_store::revisions::set_ready(&mut conn, ORG, AGENT, "r-2", false, &json!([]))
        .await
        .expect("not ready");
    conn.close().await.expect("close");
    harness.set_canary(100).await;

    let revisions = harness.admitted_revisions(4).await;
    assert!(
        revisions.iter().all(|revision| revision == "r-1"),
        "an unready canary must fall back to stable, got {revisions:?}"
    );
}
