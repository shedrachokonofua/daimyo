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

use daimyo_broker::{Broker, BrokerConfig, MintContext, ModelKeyRequest, ModelKeys};
use daimyo_identity::{Signer, SignerError};
use daimyo_store::Store;
use daimyo_store::tasks::{self, NewTask};
use daimyo_types::crd::{GrantSpec, ModelGrant};
use daimyo_types::grants::SecretString;
use daimyo_types::ids::{AgentName, OrgName, ProjectName, RevisionId, SessionId, TaskId};
use daimyo_types::task::{TaskState, TriggerInfo, TriggerKind};
use daimyo_types::workload::Workload;
use serde_json::{Value, json};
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
    async fn user_spend(&self, _user_id: &str) -> daimyo_broker::Result<Option<f64>> {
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

    /// A store whose engine and api pools point at the test database.
    async fn store(&self) -> Store {
        let url = self.url();
        Store::connect(&url, &url).await.expect("connect test db")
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

#[allow(dead_code)]
fn _model_grant_shape() -> GrantSpec {
    GrantSpec {
        name: "models".into(),
        model: Some(ModelGrant {
            models: vec!["echo".into()],
            budget_usd: None,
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

/// Inserts the task row a sweep's candidate query joins against.
async fn insert_task(
    conn: &mut PgConnection,
    task: &MintContext,
    state: TaskState,
    handle: Option<Value>,
) {
    tasks::insert(
        conn,
        &NewTask {
            id: task.workload.task().unwrap().clone(),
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
            files: serde_json::json!([]),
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
    .expect("insert task");
    if let Some(handle) = handle {
        sqlx::query("UPDATE tasks SET backend_handle = $2 WHERE id = $1")
            .bind(task.workload.as_str())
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

#[tokio::test]
async fn disabled_deskplane_cleanup_needs_no_store() {
    let h = harness().await;
    let broker = Arc::new(h.broker);
    h.store.close().await;
    assert!(h.store.engine_conn().await.is_err(), "the pool is closed");

    broker
        .cleanup_workload(&h.store, &Workload::Task(TaskId::generate()))
        .await
        .expect("disabled task cleanup does not acquire a connection");
    broker
        .cleanup_once(&h.store)
        .await
        .expect("disabled cleanup batch does not acquire a connection");
    broker
        .cleanup_sweeper(h.store.share(), CancellationToken::new())
        .await
        .expect("disabled cleanup sweeper does not acquire its lock");
}

/// Mints the model grant directly, bypassing LiteLLM, so the test controls the key id.
async fn mint_model(
    store: &Store,
    task: &MintContext,
    key_id: &str,
    expires_at: chrono::DateTime<Utc>,
) {
    let mut tx = store.engine_tx().await.expect("tx");
    daimyo_store::grants::insert(
        &mut tx,
        task.org.as_str(),
        &daimyo_store::grants::GrantRow {
            id: format!("{}:models", task.workload),
            workload: task.workload.clone(),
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

/// A no-op per-tick callback.
fn no_tick() -> daimyo_broker::SweepTick {
    Arc::new(|| Box::pin(async {}))
}

/// A per-tick callback that counts its calls.
fn tick_counting(ticks: Arc<Mutex<u64>>) -> daimyo_broker::SweepTick {
    Arc::new(move || {
        *ticks.lock() += 1;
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
        &harness.store,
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
        &harness.store,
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
        &harness.store,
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
    assert_eq!(report.workloads, 2);
    assert_eq!(
        report.finished, 1,
        "only the terminal task still has a backend handle"
    );
    assert_eq!(finished.lock().as_slice(), &[terminal.workload.as_str()]);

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
        &harness.store,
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
    assert_eq!(
        (report.revoked, report.workloads, report.finished),
        (0, 0, 0)
    );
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
            .task_sweeper(store, Duration::from_millis(20), finish, no_tick(), stop)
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

#[tokio::test]
async fn the_tick_callback_runs_on_every_sweep_while_the_lock_is_held() {
    let harness = harness().await;
    let ticks = Arc::new(Mutex::new(0u64));
    let shutdown = CancellationToken::new();

    let broker = Arc::new(harness.broker);
    let running = broker.clone();
    let store = harness.store.share();
    let stop = shutdown.clone();
    let sweep_ticks = tick_counting(ticks.clone());
    let sweeper = tokio::spawn(async move {
        running
            .task_sweeper(
                store,
                Duration::from_millis(20),
                finish_recording(Arc::new(Mutex::new(Vec::new()))),
                sweep_ticks,
                stop,
            )
            .await
    });

    // The tick runs once per sweep while the lock is held; wait (bounded)
    // for a second one to prove the callback repeats.
    for _ in 0..40 {
        if *ticks.lock() >= 2 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    shutdown.cancel();
    sweeper.await.unwrap().expect("sweeper exits cleanly");

    let count = *ticks.lock();
    assert!(count >= 2, "the tick ran on every sweep: {count}");
}

/// Plants a terminal task whose model grant was never revoked: the state a
/// replica leaves when it dies after the terminal commit and before revoking.
async fn crashed_task(store: &Store, key_id: &str) -> MintContext {
    let task = context();
    let mut tx = store.engine_tx().await.unwrap();
    insert_task(&mut tx, &task, TaskState::Failed, None).await;
    tx.commit().await.unwrap();
    mint_model(
        store,
        &task,
        key_id,
        Utc::now() + chrono::Duration::hours(1),
    )
    .await;
    task
}

/// How many grants of `task` are still unrevoked.
async fn open_grants(store: &Store, task: &MintContext) -> i64 {
    let mut conn = store.engine_conn().await.unwrap();
    sqlx::query_scalar(
        "SELECT count(*) FROM grants_issued WHERE workload_id = $1 AND revoked_at IS NULL",
    )
    .bind(task.workload.as_str())
    .fetch_one(&mut *conn)
    .await
    .unwrap()
}

/// Polls until `task` has no open grant, for at most `within`.
async fn revoked_within(store: &Store, task: &MintContext, within: Duration) -> bool {
    let deadline = tokio::time::Instant::now() + within;
    loop {
        if open_grants(store, task).await == 0 {
            return true;
        }
        if tokio::time::Instant::now() >= deadline {
            return false;
        }
        tokio::time::sleep(Duration::from_millis(20)).await;
    }
}

/// Spawns the sweeper on `broker` with `every` as its interval.
fn spawn_sweeper(
    broker: &Arc<Broker>,
    store: &Store,
    every: Duration,
    shutdown: &CancellationToken,
) -> tokio::task::JoinHandle<daimyo_broker::Result<()>> {
    let running = broker.clone();
    let store = store.share();
    let stop = shutdown.clone();
    let finish = finish_recording(Arc::new(Mutex::new(Vec::new())));
    tokio::spawn(async move {
        running
            .task_sweeper(store, every, finish, no_tick(), stop)
            .await
    })
}

/// The E2E C9 regression: after a crash, the replica that starts the sweeper
/// revokes the grants of terminal tasks within one interval, not one
/// interval after it first waits.
#[tokio::test]
async fn sweeper_revokes_a_crashed_tasks_grants_within_one_interval() {
    let harness = harness().await;
    let task = crashed_task(&harness.store, "key-crashed").await;
    let shutdown = CancellationToken::new();
    let broker = Arc::new(harness.broker);
    let sweeper = spawn_sweeper(&broker, &harness.store, Duration::from_secs(10), &shutdown);

    assert!(
        revoked_within(&harness.store, &task, Duration::from_secs(5)).await,
        "the first sweep runs as soon as the sweeper holds its lock"
    );
    assert_eq!(
        harness.models.deleted.lock().as_slice(),
        &["key-crashed".to_owned()]
    );

    shutdown.cancel();
    sweeper.await.unwrap().expect("sweeper exits cleanly");
}

/// A replica whose sweeper finds the lock held keeps retrying, and sweeps
/// once the holder lets go.
#[tokio::test]
async fn sweeper_retries_the_lock_until_the_holder_lets_go() {
    let harness = harness().await;
    let task = crashed_task(&harness.store, "key-waiting").await;
    let held = harness
        .store
        .try_advisory_lock(daimyo_store::LockKey::Sweeps)
        .await
        .unwrap()
        .expect("the test holds the sweep lock first");
    let shutdown = CancellationToken::new();
    let broker = Arc::new(harness.broker);
    let sweeper = spawn_sweeper(
        &broker,
        &harness.store,
        Duration::from_millis(100),
        &shutdown,
    );

    tokio::time::sleep(Duration::from_millis(300)).await;
    assert_eq!(
        open_grants(&harness.store, &task).await,
        1,
        "the lock is held elsewhere"
    );
    assert!(
        !sweeper.is_finished(),
        "the sweeper keeps retrying the lock"
    );

    held.release().await.unwrap();
    assert!(
        revoked_within(&harness.store, &task, Duration::from_secs(5)).await,
        "the sweeper takes the freed lock and sweeps"
    );

    shutdown.cancel();
    sweeper.await.unwrap().expect("sweeper exits cleanly");
}

/// How many sessions of this test database hold the advisory lock `$1`.
const LOCK_HOLDERS: &str = "SELECT count(*) FROM pg_locks \
     WHERE locktype = 'advisory' AND granted AND objsubid = 1 \
     AND ((classid::bigint << 32) | objid::bigint) = $1 \
     AND database = (SELECT oid FROM pg_database WHERE datname = current_database())";

/// Terminates the sessions of this test database holding the advisory lock
/// `$1`, waiting until they are gone, and counts them.
const TERMINATE_LOCK_HOLDERS: &str = "SELECT count(pg_terminate_backend(pid, 5000)) \
     FROM pg_locks \
     WHERE locktype = 'advisory' AND granted AND objsubid = 1 \
     AND ((classid::bigint << 32) | objid::bigint) = $1 \
     AND database = (SELECT oid FROM pg_database WHERE datname = current_database())";

/// Runs `sql` with `key` bound as `$1` and returns its count.
async fn count_for_lock(store: &Store, sql: &'static str, key: daimyo_store::LockKey) -> i64 {
    let mut conn = store.engine_conn().await.unwrap();
    sqlx::query_scalar(sql)
        .bind(key.as_i64())
        .fetch_one(&mut *conn)
        .await
        .unwrap()
}

/// The E2E K-D12 regression: when the session holding the sweeper's lock
/// dies and another replica takes the lock, the sweeper stops sweeping
/// instead of running beside the new holder, and takes the lock back and
/// sweeps once that replica lets go.
#[tokio::test]
async fn a_sweeper_whose_lock_session_dies_stops_and_reacquires() {
    let harness = harness().await;
    let shutdown = CancellationToken::new();
    let broker = Arc::new(harness.broker);
    let sweeper = spawn_sweeper(
        &broker,
        &harness.store,
        Duration::from_millis(100),
        &shutdown,
    );
    let key = daimyo_store::LockKey::Sweeps;
    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    while count_for_lock(&harness.store, LOCK_HOLDERS, key).await == 0 {
        assert!(
            tokio::time::Instant::now() < deadline,
            "the sweeper takes its lock"
        );
        tokio::time::sleep(Duration::from_millis(20)).await;
    }

    // A Postgres blip: the session holding the sweeper's lock dies.
    assert_eq!(
        count_for_lock(&harness.store, TERMINATE_LOCK_HOLDERS, key).await,
        1
    );
    let other_replica = harness
        .store
        .try_advisory_lock(key)
        .await
        .unwrap()
        .expect("another replica takes the freed lock");
    // Long enough for the sweeper's guard to notice the dead session.
    tokio::time::sleep(daimyo_store::LOCK_CHECK_EVERY * 3).await;

    let task = crashed_task(&harness.store, "key-after-blip").await;
    tokio::time::sleep(Duration::from_millis(500)).await;
    assert_eq!(
        open_grants(&harness.store, &task).await,
        1,
        "a sweeper that lost its lock no longer sweeps"
    );
    assert!(!sweeper.is_finished(), "the sweeper retries its lock");

    other_replica.release().await.unwrap();
    assert!(
        revoked_within(&harness.store, &task, Duration::from_secs(5)).await,
        "the sweeper takes its lock back and sweeps"
    );

    shutdown.cancel();
    sweeper.await.unwrap().expect("sweeper exits cleanly");
}

/// The E2E D8 regression: the sandbox reaper and the grant sweeper run side
/// by side in one process, each under its own lock.
#[tokio::test]
async fn reaper_and_sweeper_both_run_in_one_process() {
    let harness = harness().await;
    let task = crashed_task(&harness.store, "key-side-by-side").await;
    let shutdown = CancellationToken::new();

    // The reaper starts first, as it does in the server's wiring.
    let kube = kube::Client::try_from(kube::Config::new("http://127.0.0.1:1".parse().unwrap()))
        .expect("kube client");
    let reaper = Arc::new(daimyo_sandbox::SandboxService::new(
        kube,
        harness.store.share(),
        daimyo_sandbox::SandboxConfig::default(),
    ));
    let reaper_stop = shutdown.clone();
    let reaper = tokio::spawn(async move { reaper.task_reaper(reaper_stop).await });
    tokio::time::sleep(Duration::from_millis(200)).await;

    let broker = Arc::new(harness.broker);
    let sweeper = spawn_sweeper(&broker, &harness.store, Duration::from_secs(10), &shutdown);
    assert!(
        revoked_within(&harness.store, &task, Duration::from_secs(5)).await,
        "the sweeper runs while the reaper holds its own lock"
    );
    for key in [
        daimyo_store::LockKey::Sweeps,
        daimyo_store::LockKey::SandboxReaper,
    ] {
        let taken = harness.store.try_advisory_lock(key).await.unwrap();
        assert!(taken.is_none(), "{key:?} is held by its loop");
    }

    shutdown.cancel();
    sweeper.await.unwrap().expect("sweeper exits cleanly");
    reaper.await.unwrap();
}

/// Plants one model grant owned by `owner` directly.
async fn mint_owned(store: &Store, owner: &Workload, key_id: &str) {
    let mut tx = store.engine_tx().await.expect("tx");
    daimyo_store::grants::insert(
        &mut tx,
        "seven30",
        &daimyo_store::grants::GrantRow {
            id: format!("{owner}:models:{key_id}"),
            workload: owner.clone(),
            name: "models".into(),
            kind: "model".into(),
            external_ref: Some(key_id.to_owned()),
            expires_at: Utc::now() + chrono::Duration::hours(1),
            revoked_at: None,
        },
    )
    .await
    .expect("insert grant");
    tx.commit().await.expect("commit");
}
/// Inserts a session row in `state`; session ids share the task id format.
async fn insert_session(store: &Store, id: &str, state: &str) {
    let mut tx = store.engine_tx().await.expect("tx");
    sqlx::query(
        "INSERT INTO sessions (id, org_id, project, agent, revision, turn_operation, owner, \
         state, idle_ttl_s, max_lifetime_s, expires_at) \
         VALUES ($1, 'seven30', 'marrow', 'marrow', 'r-1', 'chat', 'user:shdrch', $2, 600, 3600, \
         now() + interval '1 hour')",
    )
    .bind(id)
    .bind(state)
    .execute(&mut *tx)
    .await
    .expect("insert session");
    tx.commit().await.expect("commit");
}
async fn open_keys(store: &Store) -> Vec<String> {
    let mut tx = store.engine_tx().await.unwrap();
    sqlx::query_scalar(
        "SELECT external_ref FROM grants_issued WHERE revoked_at IS NULL ORDER BY external_ref",
    )
    .fetch_all(&mut *tx)
    .await
    .unwrap()
}
/// Session grants are keyed by the session id; the sweep once took a missing
/// task row for an orphan and revoked a hot session's set seconds after it
/// was minted (prod, session 01M4KCCKH8V25W35301P2C54P9). The kind is what
/// stops that: a live session's grants stay, a closed session's are reaped.
#[tokio::test]
async fn sweep_keeps_live_session_grants_and_revokes_closed_orphan_and_terminal_ones() {
    let harness = harness().await;
    let hot = Workload::Session(SessionId::generate());
    let cold = Workload::Session(SessionId::generate());
    let closed = Workload::Session(SessionId::generate());
    let orphan = Workload::Session(SessionId::generate());
    let terminal = context();
    insert_session(&harness.store, hot.as_str(), "hot").await;
    insert_session(&harness.store, cold.as_str(), "cold").await;
    insert_session(&harness.store, closed.as_str(), "closed").await;
    let mut tx = harness.store.engine_tx().await.unwrap();
    insert_task(&mut tx, &terminal, TaskState::Succeeded, None).await;
    tx.commit().await.unwrap();
    // A handoff can outlive the old grant. Expiring that grant must not
    // revoke its replacement, even though they share a name and session.
    mint_owned(&harness.store, &hot, "key-expired").await;
    let mut tx = harness.store.engine_tx().await.unwrap();
    sqlx::query("UPDATE grants_issued SET expires_at = now() WHERE external_ref = 'key-expired'")
        .execute(&mut *tx)
        .await
        .unwrap();
    tx.commit().await.unwrap();
    mint_owned(&harness.store, &hot, "key-hot").await;
    mint_owned(&harness.store, &cold, "key-cold").await;
    mint_owned(&harness.store, &closed, "key-closed").await;
    mint_owned(&harness.store, &orphan, "key-orphan").await;
    mint_owned(&harness.store, &terminal.workload, "key-terminal").await;
    let finish = finish_recording(Arc::new(Mutex::new(Vec::new())));
    for _ in 0..3 {
        harness
            .broker
            .sweep(&harness.store, &finish)
            .await
            .expect("sweep");
    }
    let mut deleted = harness.models.deleted.lock().clone();
    deleted.sort();
    assert_eq!(
        deleted,
        vec![
            "key-closed".to_owned(),
            "key-expired".to_owned(),
            "key-orphan".to_owned(),
            "key-terminal".to_owned()
        ]
    );
    assert_eq!(
        open_keys(&harness.store).await,
        vec!["key-cold".to_owned(), "key-hot".to_owned()],
        "a live session's grants survive the sweep"
    );
}
