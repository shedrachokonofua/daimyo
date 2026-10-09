//! The revocation sweep against a fresh database (§9.3).
//!
//! Needs the dev stack: `task dev:up`, then
//! `DAIMYO_TEST_DATABASE_URL=postgres://daimyo:daimyo@localhost:5432/daimyo cargo test -p daimyo-broker`.

use std::sync::Arc;
use std::time::Duration;

use parking_lot::Mutex;

use async_trait::async_trait;
use chrono::Utc;
use std::future::Future;
use std::pin::Pin;

use daimyo_broker::{Broker, BrokerConfig, ModelKeyRequest, ModelKeys};
use daimyo_identity::{Signer, SignerError};
use daimyo_store::Store;
use daimyo_store::tasks::{self, NewTask};
use daimyo_types::contract::TaskContext;
use daimyo_types::crd::{GrantSpec, ModelGrant};
use daimyo_types::grants::SecretString;
use daimyo_types::ids::{AgentName, OrgName, ProjectName, RevisionId, TaskId};
use daimyo_types::task::{TaskState, TriggerInfo, TriggerKind};
use serde_json::{Value, json};
use sqlx::Connection;
use sqlx::postgres::PgConnection;
use tokio_util::sync::CancellationToken;
use url::Url;

/// Test double standing in for the shared `SecretStore` (P4, Q1).
#[derive(Clone, Default)]
struct StaticSecrets;

impl StaticSecrets {
    fn new() -> Self {
        Self
    }
}

#[async_trait]
impl daimyo_broker::SecretStore for StaticSecrets {
    async fn read(
        &self,
        _path: &str,
        _key: &str,
    ) -> daimyo_broker::Result<daimyo_broker::SecretString> {
        panic!("sweep tests plant grants directly and read no secrets")
    }
}

/// The engine's backend-finish callback (§9.3): finishes one terminal task's
/// backend resources, idempotently.
pub type FinishTasks =
    Arc<dyn Fn(&TaskId) -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

#[derive(Default)]
struct RecordingModels {
    deleted: Mutex<Vec<String>>,
}

#[async_trait]
impl ModelKeys for RecordingModels {
    async fn create(&self, _req: ModelKeyRequest) -> daimyo_broker::Result<(String, SecretString)> {
        Ok(("unused".into(), SecretString::new("unused")))
    }

    async fn delete(&self, key_id: &str) -> daimyo_broker::Result<()> {
        self.deleted.lock().push(key_id.to_owned());
        Ok(())
    }

    async fn spend(&self, _key_id: &str) -> daimyo_broker::Result<Option<f64>> {
        Ok(None)
    }
}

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

/// A migrated test database, dropped when the test ends so tasks never leak one.
struct TestDb {
    admin_url: String,
    name: String,
}

impl TestDb {
    /// Creates and migrates a fresh database.
    async fn new() -> Self {
        let admin_url = base_url();
        let name = format!("daimyo_test_{}", TaskId::generate().as_str().to_lowercase());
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

    /// A store whose engine and api pools point at the test database.
    async fn store(&self) -> Store {
        let url = self.url();
        Store::connect(&url, &url).await.expect("connect test db")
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
    }
}

#[allow(dead_code)]
fn _model_grant_shape() -> GrantSpec {
    GrantSpec {
        name: "models".into(),
        model: Some(ModelGrant {
            models: vec!["echo".into()],
            budget_usd: None,
        }),
        git: None,
        http: None,
        mcp: None,
    }
}

/// Inserts the task row a sweep's candidate query joins against.
async fn insert_task(
    conn: &mut PgConnection,
    task: &TaskContext,
    state: TaskState,
    handle: Option<Value>,
) {
    tasks::insert(
        conn,
        &NewTask {
            id: task.id.clone(),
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
        },
    )
    .await
    .expect("insert task");
    if let Some(handle) = handle {
        sqlx::query("UPDATE tasks SET backend_handle = $2 WHERE id = $1")
            .bind(task.id.as_str())
            .bind(handle)
            .execute(&mut *conn)
            .await
            .expect("set handle");
    }
}

struct Harness {
    broker: Broker,
    models: Arc<RecordingModels>,
    store: Store,
    /// Held so the test database outlives the store that talks to it.
    _db: TestDb,
}

async fn harness() -> Harness {
    let db = TestDb::new().await;
    let store = db.store().await;
    let models = Arc::new(RecordingModels::default());
    let issuer = Arc::new(daimyo_identity::TaskTokenIssuer::new(
        Url::parse("https://daimyo.home.shdr.ch").unwrap(),
        Arc::new(StubSigner),
    ));
    let broker = Broker::new(
        models.clone(),
        issuer,
        BrokerConfig::new(
            Url::parse("https://litellm.home.shdr.ch").unwrap(),
            Url::parse("https://daimyo.home.shdr.ch").unwrap(),
            Url::parse("https://gitlab.default.shdr.ch").unwrap(),
        ),
        Arc::new(StaticSecrets::new()),
    );
    Harness {
        broker,
        models,
        store,
        _db: db,
    }
}

/// Mints the model grant directly, bypassing LiteLLM, so the test controls the key id.
async fn mint_model(
    harness: &Harness,
    task: &TaskContext,
    key_id: &str,
    expires_at: chrono::DateTime<Utc>,
) {
    let mut tx = harness.store.engine_tx().await.expect("tx");
    daimyo_store::grants::insert(
        &mut tx,
        task.org.as_str(),
        &daimyo_store::grants::GrantRow {
            id: format!("{}:models", task.id),
            task_id: task.id.to_string(),
            name: "models".into(),
            kind: "model".into(),
            external_ref: Some(key_id.to_owned()),
            expires_at,
            revoked_at: None,
        },
    )
    .await
    .expect("insert grant");
    tx.commit().await.expect("commit");
}

fn finish_recording(finished: Arc<Mutex<Vec<String>>>) -> FinishTasks {
    Arc::new(move |task: &TaskId| {
        finished.lock().push(task.to_string());
        Box::pin(async {})
    })
}

#[tokio::test]
async fn sweep_revokes_expired_and_terminal_task_grants_exactly_once() {
    let harness = harness().await;
    let finished = Arc::new(Mutex::new(Vec::new()));

    // A live task whose grant already expired.
    let expired = context();
    let mut tx = harness.store.engine_tx().await.unwrap();
    insert_task(&mut tx, &expired, TaskState::Running, None).await;
    tx.commit().await.unwrap();
    mint_model(
        &harness,
        &expired,
        "key-expired",
        Utc::now() - chrono::Duration::minutes(1),
    )
    .await;

    // A finished task whose grant is still open.
    let terminal = context();
    let mut tx = harness.store.engine_tx().await.unwrap();
    insert_task(
        &mut tx,
        &terminal,
        TaskState::Succeeded,
        Some(json!({"pod": "task-1"})),
    )
    .await;
    tx.commit().await.unwrap();
    mint_model(
        &harness,
        &terminal,
        "key-terminal",
        Utc::now() + chrono::Duration::hours(1),
    )
    .await;

    // A live task whose grant is still valid: the sweep must leave it alone.
    let live = context();
    let mut tx = harness.store.engine_tx().await.unwrap();
    insert_task(&mut tx, &live, TaskState::Running, None).await;
    tx.commit().await.unwrap();
    mint_model(
        &harness,
        &live,
        "key-live",
        Utc::now() + chrono::Duration::hours(1),
    )
    .await;

    let finish = finish_recording(finished.clone());
    let report = harness
        .broker
        .sweep(&harness.store, &finish)
        .await
        .expect("sweep");
    assert_eq!(
        report.revoked, 2,
        "expired and terminal grants, not the live one"
    );
    assert_eq!(report.tasks, 2);
    assert_eq!(
        report.finished, 1,
        "only the terminal task still has a backend handle"
    );
    assert_eq!(finished.lock().as_slice(), &[terminal.id.to_string()]);

    let mut deleted = harness.models.deleted.lock().clone();
    deleted.sort();
    assert_eq!(
        deleted,
        vec!["key-expired".to_owned(), "key-terminal".to_owned()]
    );

    let mut tx = harness.store.engine_tx().await.unwrap();
    let open: Vec<String> =
        sqlx::query_scalar("SELECT name FROM grants_issued WHERE revoked_at IS NULL ORDER BY name")
            .fetch_all(&mut *tx)
            .await
            .unwrap();
    assert_eq!(open, vec!["models".to_owned()]);

    let again = harness
        .broker
        .sweep(&harness.store, &finish)
        .await
        .expect("second sweep");
    assert_eq!(again.revoked, 0, "a second sweep revokes nothing again");
    assert_eq!(
        harness.models.deleted.lock().len(),
        2,
        "a second sweep deletes no key again"
    );
    // The engine clears the handle after finishing; until then the sweep retries it.
    assert_eq!(again.finished, 1);
}

#[tokio::test]
async fn sweep_ignores_a_grant_whose_task_is_still_running() {
    let harness = harness().await;
    let task = context();
    let mut tx = harness.store.engine_tx().await.unwrap();
    insert_task(&mut tx, &task, TaskState::Running, None).await;
    tx.commit().await.unwrap();
    mint_model(
        &harness,
        &task,
        "key-live",
        Utc::now() + chrono::Duration::hours(1),
    )
    .await;

    let finish = finish_recording(Arc::new(Mutex::new(Vec::new())));
    let report = harness
        .broker
        .sweep(&harness.store, &finish)
        .await
        .expect("sweep");
    assert_eq!((report.revoked, report.tasks, report.finished), (0, 0, 0));
    assert!(harness.models.deleted.lock().is_empty());
}

#[tokio::test]
async fn sweeper_holds_the_lock_and_stops_on_shutdown() {
    let harness = harness().await;
    let finish = finish_recording(Arc::new(Mutex::new(Vec::new())));
    let shutdown = CancellationToken::new();

    let broker = Arc::new(harness.broker);
    let running = broker.clone();
    let store = harness.store.share();
    let stop = shutdown.clone();
    let sweeper = tokio::spawn(async move {
        running
            .task_sweeper(store, Duration::from_millis(20), finish, stop)
            .await
    });

    // The lock is held for the sweeper's whole life.
    tokio::time::sleep(Duration::from_millis(50)).await;
    let second = harness
        .store
        .try_advisory_lock(daimyo_store::LockKey::Sweeps)
        .await
        .unwrap();
    assert!(second.is_none(), "the sweeper holds LockKey::Sweeps");

    shutdown.cancel();
    sweeper.await.unwrap().expect("sweeper exits cleanly");

    let after = harness
        .store
        .try_advisory_lock(daimyo_store::LockKey::Sweeps)
        .await
        .unwrap();
    assert!(after.is_some(), "shutdown releases the lock");
}
